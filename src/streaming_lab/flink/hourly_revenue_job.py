"""Hourly revenue from orders: one PyFlink job, with switches for the Flink scenarios.

Orders arrive as JSON on a Kafka topic (the OrderEvent wire format). The job groups
them into one-hour windows by event time (the time written in the order, not the
time the job reads it) and writes one JSON record per hour to an output topic. S12
uses the same job with one-day windows.

A watermark is the job's claim "I have seen every order up to this time". Flink
closes an hour when the watermark passes its end. An order that arrives after that
is late. The switches choose what happens next; tests_flink/ runs each wrong and
right combination and docs/FINDINGS.md lists the numbers.

Runs in a local mini-cluster (one JVM started by PyFlink) at parallelism 1.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal

from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.common.job_client import JobClient
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import CheckpointingMode, OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import TumblingEventTimeWindows

from streaming_lab.events.schema import OrderEvent

HOUR_MS = 3_600_000
DAY_MS = 24 * HOUR_MS
# The shop is in Taipei: UTC+8 all year, no daylight saving time.
SHOP_UTC_OFFSET_MS = 8 * HOUR_MS
# Long enough that no periodic checkpoint fires during a test: the only snapshot
# is the savepoint a test takes by hand.
CHECKPOINT_INTERVAL_MS = HOUR_MS


@dataclass(frozen=True)
class JobParams:
    bootstrap: str
    in_topic: str
    out_topic: str
    # S6: send late orders to a side output instead of dropping them.
    late_side_output: bool = False
    # S8: keep a closed hour open for this long; a late order makes it fire again.
    allowed_lateness_ms: int = 0
    # S9: also report the shop's revenue since its midnight. "instance" keeps the total
    # in a Python attribute, "state" in Flink keyed state, "off" leaves it out.
    day_total: str = "off"
    # S11: count each event_id once per window.
    dedup_event_id: bool = False
    # S12: window length, and how far the window start is moved from UTC.
    window_ms: int = HOUR_MS
    window_offset_ms: int = 0


class OrderEventTime(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return json.loads(value)["event_time_ms"]


class HourlyRevenue(ProcessWindowFunction):
    def __init__(self, day_total: str, dedup_event_id: bool):
        self.day_total = day_total
        self.dedup_event_id = dedup_event_id
        # Same pattern as self.last_window_count in
        # _materials/flink-reference/jobs/realtime_metrics_job.py (lines 34, 48-51).
        self.last_total = None

    def process(self, key, context, elements):
        orders = [OrderEvent.from_json(e) for e in elements]
        if self.dedup_event_id:
            orders = list({o.event_id: o for o in orders}.values())
        revenue = sum((o.gmv_delta() for o in orders), Decimal(0))
        day_total = None
        if self.day_total == "instance":
            self.last_total = _add_to_day(self.last_total, context.window().start, revenue)
            day_total = self.last_total.split()[1]
        elif self.day_total == "state":
            state = context.global_state().get_state(
                ValueStateDescriptor("last_total", Types.STRING())
            )
            last_total = _add_to_day(state.value(), context.window().start, revenue)
            state.update(last_total)
            day_total = last_total.split()[1]
        yield json.dumps(
            {
                "kind": "hour",
                "hour_start_ms": context.window().start,
                "event_id": "",
                "revenue": f"{revenue:.2f}",
                "day_total": day_total,
            }
        )


def _add_to_day(last: str | None, hour_start_ms: int, revenue: Decimal) -> str:
    """Add an hour to the running total "<day number> <total>"; a new shop day starts at 0."""
    day = (hour_start_ms + SHOP_UTC_OFFSET_MS) // DAY_MS
    last_day, last_total = last.split() if last else (None, "0")
    total = revenue + (Decimal(last_total) if last_day == str(day) else 0)
    return f"{day} {total:.2f}"


def _late_record(order_json: str) -> str:
    e = OrderEvent.from_json(order_json)
    return json.dumps(
        {
            "kind": "late",
            "hour_start_ms": e.event_time_ms - e.event_time_ms % HOUR_MS,
            "event_id": e.event_id,
            "revenue": f"{e.gmv_delta():.2f}",
            "day_total": None,
        }
    )


def start(params: JobParams, restore_from: str | None = None) -> JobClient:
    """Build the job and submit it without waiting for it to end."""
    conf = Configuration()
    if restore_from:
        conf.set_string("execution.savepoint.path", restore_from)
    # Python operators hand records over in bundles; a short bundle time only
    # shortens the wait in tests.
    conf.set_string("python.fn-execution.bundle.time", "100")
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(1)
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(params.bootstrap)
        .set_topics(params.in_topic)
        .set_group_id(f"flink_{params.in_topic}")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    orders = (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "orders-source")
        .uid("orders-source")
        .assign_timestamps_and_watermarks(
            WatermarkStrategy.for_monotonous_timestamps().with_timestamp_assigner(OrderEventTime())
        )
    )

    late_tag = OutputTag("late-orders", Types.STRING())
    windowed = orders.key_by(lambda _: "all", key_type=Types.STRING()).window(
        TumblingEventTimeWindows.of(
            Time.milliseconds(params.window_ms), Time.milliseconds(params.window_offset_ms)
        )
    )
    if params.allowed_lateness_ms:
        windowed = windowed.allowed_lateness(params.allowed_lateness_ms)
    if params.late_side_output:
        windowed = windowed.side_output_late_data(late_tag)
    hours = windowed.process(
        HourlyRevenue(params.day_total, params.dedup_event_id), output_type=Types.STRING()
    ).uid("hourly-revenue")

    out = hours
    if params.late_side_output:
        late = hours.get_side_output(late_tag).map(_late_record, output_type=Types.STRING())
        out = hours.union(late)

    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(params.bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(params.out_topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )
    out.sink_to(sink).uid("revenue-sink")
    return env.execute_async(f"hourly-revenue-{params.in_topic}")
