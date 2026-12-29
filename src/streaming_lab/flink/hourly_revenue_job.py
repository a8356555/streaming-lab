"""Hourly revenue from orders: one PyFlink job, with switches for the Flink scenarios.

Orders arrive as JSON on a Kafka topic (the OrderEvent wire format). The job groups
them into one-hour windows by event time (the time written in the order, not the
time the job reads it) and writes one JSON record per hour to an output topic.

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
    # S9: also report the previous hour's revenue. "instance" keeps it in a Python
    # attribute, "state" in Flink keyed state, "off" leaves it out.
    prev_hour: str = "off"


class OrderEventTime(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return json.loads(value)["event_time_ms"]


class HourlyRevenue(ProcessWindowFunction):
    def __init__(self, prev_hour: str):
        self.prev_hour = prev_hour
        # Same pattern as self.last_window_count in
        # _materials/flink-reference/jobs/realtime_metrics_job.py (lines 34, 48-51).
        self.last_revenue = None

    def process(self, key, context, elements):
        revenue = sum((OrderEvent.from_json(e).gmv_delta() for e in elements), Decimal(0))
        prev = None
        if self.prev_hour == "instance":
            prev = self.last_revenue
            self.last_revenue = f"{revenue:.2f}"
        elif self.prev_hour == "state":
            state = context.global_state().get_state(
                ValueStateDescriptor("last_revenue", Types.STRING())
            )
            prev = state.value()
            state.update(f"{revenue:.2f}")
        yield json.dumps(
            {
                "kind": "hour",
                "hour_start_ms": context.window().start,
                "event_id": "",
                "revenue": f"{revenue:.2f}",
                "prev_revenue": prev,
            }
        )


def _late_record(order_json: str) -> str:
    e = OrderEvent.from_json(order_json)
    return json.dumps(
        {
            "kind": "late",
            "hour_start_ms": e.event_time_ms - e.event_time_ms % HOUR_MS,
            "event_id": e.event_id,
            "revenue": f"{e.gmv_delta():.2f}",
            "prev_revenue": None,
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
        TumblingEventTimeWindows.of(Time.milliseconds(HOUR_MS))
    )
    if params.allowed_lateness_ms:
        windowed = windowed.allowed_lateness(params.allowed_lateness_ms)
    if params.late_side_output:
        windowed = windowed.side_output_late_data(late_tag)
    hours = windowed.process(HourlyRevenue(params.prev_hour), output_type=Types.STRING()).uid(
        "hourly-revenue"
    )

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
