"""Harness for the Flink scenarios. Runs inside the flink container.

Each test gets its own input topic, output topic and ClickHouse sink table. The
test process starts the job in a local mini-cluster and keeps the JobClient, so it
can take a savepoint and cancel the job.

Sink: the job writes JSON records to the output topic. ClickHouse reads that topic
(Kafka engine) into one table per test:
  * "append": MergeTree. Every record the job writes is a row.
  * "keyed":  ReplacingMergeTree keyed by (kind, hour, event_id). Read with FINAL,
    the row with the highest output-topic offset wins.

No test waits a fixed time. Every wait polls the sink until a named row is there.
"""
from __future__ import annotations

import dataclasses
import os
import time
import uuid
from collections import defaultdict
from decimal import Decimal

import clickhouse_connect
import pytest
from confluent_kafka import Producer

from streaming_lab.config import CONFIG
from streaming_lab.events import admin
from streaming_lab.events.schema import ORDER_CREATED, OrderEvent
from streaming_lab.flink.hourly_revenue_job import HOUR_MS, JobParams, start

BASE_MS = 1_699_999_200_000  # start of hour 0, a whole hour in UTC
WAIT_S = 60.0


@dataclasses.dataclass(frozen=True)
class Row:
    kind: str
    hour: int
    event_id: str
    revenue: Decimal
    day_total: Decimal | None
    out_offset: int


class Lab:
    def __init__(self, sink: str):
        s = uuid.uuid4().hex[:8]
        self.sink = sink
        self.in_topic = f"fl_orders_{s}"
        self.out_topic = f"fl_out_{s}"
        self.table = f"fl_revenue_{s}"
        self.savepoint_dir = f"file:///tmp/flink-savepoints/{s}"
        self.sent: list[OrderEvent] = []
        self._jobs = []
        self._built = 0
        self._producer = Producer(
            {"bootstrap.servers": CONFIG.kafka_bootstrap, "enable.idempotence": True}
        )
        self.ch = clickhouse_connect.get_client(
            host=CONFIG.ch_host, port=CONFIG.ch_port, database=CONFIG.ch_database
        )
        for t in (self.in_topic, self.out_topic):
            admin.create_topic(dataclasses.replace(CONFIG, topic=t), partitions=1)
        self._create_sink()

    # --- input ---

    def order(self, hour: int, minute: int, amount: str) -> OrderEvent:
        self._built += 1
        n = self._built
        return OrderEvent(
            event_id=f"e{n}",
            order_id=f"o{n}",
            event_type=ORDER_CREATED,
            amount=Decimal(amount),
            user_id=1,
            event_time_ms=BASE_MS + hour * HOUR_MS + minute * 60_000,
        )

    def send(self, *orders: OrderEvent) -> None:
        for o in orders:
            self._producer.produce(self.in_topic, value=o.to_json().encode())
        self._producer.flush()
        self.sent.extend(orders)

    def resend(self, order: OrderEvent) -> None:
        """Send an order that was sent before. Not a new order, so truth() does not count it."""
        self._producer.produce(self.in_topic, value=order.to_json().encode())
        self._producer.flush()

    def truth(self) -> dict[int, Decimal]:
        """Revenue per hour from the orders this test sent. Does not touch Flink."""
        out: dict[int, Decimal] = defaultdict(Decimal)
        for o in self.sent:
            out[(o.event_time_ms - BASE_MS) // HOUR_MS] += o.gmv_delta()
        return dict(out)

    # --- job ---

    def start(self, restore_from: str | None = None, **switches):
        params = JobParams(
            bootstrap=CONFIG.kafka_bootstrap,
            in_topic=self.in_topic,
            out_topic=self.out_topic,
            **switches,
        )
        job = start(params, restore_from=restore_from)
        self._jobs.append(job)
        return job

    def savepoint(self, job) -> str:
        return job.trigger_savepoint(self.savepoint_dir).result()

    def cancel(self, job) -> None:
        """Cancel and block until the job has ended."""
        job.cancel().result()
        try:
            job.get_job_execution_result().result()
        except Exception:
            pass  # a cancelled job reports its end as an error
        self._jobs.remove(job)

    # --- sink ---

    def _create_sink(self) -> None:
        cols = (
            "kind String, hour_start_ms Int64, event_id String, "
            "revenue Decimal(18,2), day_total Nullable(Decimal(18,2))"
        )
        engine = {
            "append": "MergeTree ORDER BY (kind, hour_start_ms, event_id, out_offset)",
            "keyed": "ReplacingMergeTree(out_offset) ORDER BY (kind, hour_start_ms, event_id)",
        }[self.sink]
        self.ch.command(
            f"""CREATE TABLE {self.table}_queue ({cols}) ENGINE = Kafka SETTINGS
                kafka_broker_list = '{CONFIG.kafka_bootstrap}',
                kafka_topic_list = '{self.out_topic}',
                kafka_group_name = 'ch_{self.table}',
                kafka_format = 'JSONEachRow',
                kafka_num_consumers = 1,
                kafka_flush_interval_ms = 200"""
        )
        self.ch.command(f"CREATE TABLE {self.table} ({cols}, out_offset UInt64) ENGINE = {engine}")
        self.ch.command(
            f"""CREATE MATERIALIZED VIEW {self.table}_mv TO {self.table} AS
                SELECT kind, hour_start_ms, event_id, revenue, day_total, _offset AS out_offset
                FROM {self.table}_queue"""
        )

    def rows(self, kind: str = "hour") -> list[Row]:
        final = "FINAL" if self.sink == "keyed" else ""
        res = self.ch.query(
            f"SELECT kind, hour_start_ms, event_id, revenue, day_total, out_offset "
            f"FROM {self.table} {final} WHERE kind = '{kind}' ORDER BY out_offset"
        ).result_rows
        return [Row(r[0], (r[1] - BASE_MS) // HOUR_MS, r[2], r[3], r[4], r[5]) for r in res]

    def revenue(self, hour: int) -> Decimal:
        """What a report reading this sink would show: the sum over the hour's rows."""
        return sum((r.revenue for r in self.rows() if r.hour == hour), Decimal(0))

    def wait_rows(self, what: str, ready, kind: str = "hour") -> list[Row]:
        """Poll the sink until ready(rows) is true. Fails after WAIT_S."""
        deadline = time.monotonic() + WAIT_S
        while True:
            rows = self.rows(kind)
            if ready(rows):
                return rows
            if time.monotonic() > deadline:
                raise AssertionError(f"sink never showed {what}; last rows: {rows}")
            time.sleep(0.1)

    def wait_hour(self, hour: int) -> list[Row]:
        return self.wait_rows(f"a row for hour {hour}", lambda rs: any(r.hour == hour for r in rs))

    def close(self) -> None:
        for job in list(self._jobs):
            self.cancel(job)
        self.ch.command(f"DROP VIEW IF EXISTS {self.table}_mv")
        self.ch.command(f"DROP TABLE IF EXISTS {self.table}_queue")
        self.ch.command(f"DROP TABLE IF EXISTS {self.table}")
        for t in (self.in_topic, self.out_topic):
            admin.delete_topic(dataclasses.replace(CONFIG, topic=t))


@pytest.fixture
def lab(request):
    """One isolated lab per test. Choose the sink with @pytest.mark.sink("keyed")."""
    marker = request.node.get_closest_marker("sink")
    lab = Lab(sink=marker.args[0] if marker else "append")
    yield lab
    lab.close()
