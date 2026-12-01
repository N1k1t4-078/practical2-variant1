"""Consume Debezium PostgreSQL events and materialize an Iceberg SCD2 table.

The consumer uses at-least-once Kafka delivery. event_id is deterministic for
(topic, partition, offset), and Silver checks it before applying a version.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from decimal import Decimal, InvalidOperation
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from trino.dbapi import connect

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
LOG = logging.getLogger("account-scd2")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "bank-cdc.public.accounts")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "bank-cdc.dlq")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "account-scd2-materializer")
TRINO_HOST = os.getenv("TRINO_HOST", "trino")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
TRINO_USER = os.getenv("TRINO_USER", "cdc-materializer")
BATCH_MAX = int(os.getenv("BATCH_MAX_RECORDS", "50"))
BATCH_WINDOW = float(os.getenv("BATCH_WINDOW_SECONDS", "2"))
BRONZE = "lakekeeper.bronze.account_cdc_events"
SILVER = "lakekeeper.silver.account_scd2"


def sql_string(value: Any) -> str:
    """Return a safely quoted SQL string literal."""
    if value is None:
        return "CAST(NULL AS VARCHAR)"
    return "'" + str(value).replace("'", "''") + "'"


def sql_bigint(value: Any) -> str:
    return "CAST(NULL AS BIGINT)" if value is None else f"CAST({int(value)} AS BIGINT)"


def sql_decimal(value: Any) -> str:
    if value is None:
        return "CAST(NULL AS DECIMAL(14, 2))"
    try:
        amount = Decimal(str(value)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid account balance: {value!r}") from exc
    return f"CAST('{amount:f}' AS DECIMAL(14, 2))"


def sql_event_time(ts_ms: int) -> str:
    return f"from_unixtime(CAST({int(ts_ms)} AS DOUBLE) / 1000.0)"


class TrinoSink:
    def __init__(self) -> None:
        self.connection = connect(
            host=TRINO_HOST,
            port=TRINO_PORT,
            user=TRINO_USER,
            catalog="lakekeeper",
            schema="bronze",
            http_scheme="http",
        )

    def execute(self, statement: str, fetch: bool = False):
        cursor = self.connection.cursor()
        try:
            cursor.execute(statement)
            return cursor.fetchall() if fetch else None
        finally:
            cursor.close()

    def ensure_tables(self) -> None:
        self.execute("CREATE SCHEMA IF NOT EXISTS lakekeeper.bronze")
        self.execute("CREATE SCHEMA IF NOT EXISTS lakekeeper.silver")
        self.execute("CREATE SCHEMA IF NOT EXISTS lakekeeper.gold")
        self.execute(f"""CREATE TABLE IF NOT EXISTS {BRONZE} (
            event_id VARCHAR, account_id BIGINT, operation VARCHAR,
            source_ts_ms BIGINT, source_lsn BIGINT, before_json VARCHAR,
            after_json VARCHAR, event_json VARCHAR, kafka_topic VARCHAR,
            kafka_partition INTEGER, kafka_offset BIGINT,
            ingested_at TIMESTAMP(3) WITH TIME ZONE
        ) WITH (format='PARQUET', compression_codec='ZSTD')""")
        self.execute(f"""CREATE TABLE IF NOT EXISTS {SILVER} (
            event_id VARCHAR, account_id BIGINT, owner_name VARCHAR,
            account_status VARCHAR, city VARCHAR, balance DECIMAL(14, 2),
            is_deleted BOOLEAN, valid_from TIMESTAMP(3) WITH TIME ZONE,
            valid_to TIMESTAMP(3) WITH TIME ZONE, is_current BOOLEAN,
            source_lsn BIGINT, source_ts_ms BIGINT
        ) WITH (format='PARQUET', compression_codec='ZSTD')""")
        LOG.info("Iceberg tables are ready")

    def event_already_applied(self, event_id: str) -> bool:
        rows = self.execute(
            f"SELECT count(*) FROM {SILVER} WHERE event_id={sql_string(event_id)}",
            fetch=True,
        )
        return bool(rows and rows[0][0] > 0)

    def insert_bronze(self, event_id: str, account_id: int, op: str, ts_ms: int,
                      lsn: int | None, before: dict | None, after: dict | None,
                      payload: dict, topic: str, partition: int, offset: int) -> None:
        values = f"""VALUES (
            {sql_string(event_id)}, {sql_bigint(account_id)}, {sql_string(op)},
            {sql_bigint(ts_ms)}, {sql_bigint(lsn)}, {sql_string(json.dumps(before))},
            {sql_string(json.dumps(after))}, {sql_string(json.dumps(payload))},
            {sql_string(topic)}, {int(partition)}, {int(offset)}, current_timestamp
        )"""
        self.execute(f"INSERT INTO {BRONZE} {values}")

    def apply_scd2(self, event_id: str, account_id: int, state: dict,
                   deleted: bool, ts_ms: int, lsn: int | None) -> bool:
        if self.event_already_applied(event_id):
            LOG.info("Duplicate event skipped: %s", event_id[:12])
            return False

        effective_lsn = int(lsn) if lsn is not None else 0
        current = self.execute(
            f"SELECT max(source_lsn) FROM {SILVER} "
            f"WHERE account_id={account_id} AND is_current=true",
            fetch=True,
        )
        current_lsn = current[0][0] if current else None
        if current_lsn is not None and lsn is not None and int(lsn) < int(current_lsn):
            raise ValueError(f"Out-of-order LSN for account {account_id}: {lsn} < {current_lsn}")

        event_time = sql_event_time(ts_ms)
        self.execute(
            f"UPDATE {SILVER} SET valid_to={event_time}, is_current=false "
            f"WHERE account_id={account_id} AND is_current=true"
        )
        insert = f"""INSERT INTO {SILVER}
        SELECT {sql_string(event_id)}, {account_id},
               {sql_string(state.get('owner_name'))},
               {sql_string(state.get('account_status'))},
               {sql_string(state.get('city'))},
               {sql_decimal(state.get('balance'))},
               CAST({'true' if deleted else 'false'} AS BOOLEAN),
               {event_time}, CAST(NULL AS TIMESTAMP(3) WITH TIME ZONE),
               CAST(true AS BOOLEAN), {sql_bigint(effective_lsn)}, {sql_bigint(ts_ms)}"""
        self.execute(insert)
        return True


def event_id(topic: str, partition: int, offset: int) -> str:
    raw = f"{topic}|{partition}|{offset}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def send_to_dlq(producer: KafkaProducer, message, reason: str) -> None:
    envelope = {
        "reason": reason,
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
        "key": message.key.decode("utf-8", "replace") if message.key else None,
        "value": message.value.decode("utf-8", "replace") if message.value else None,
    }
    producer.send(DLQ_TOPIC, key=message.key or b"unknown",
                  value=json.dumps(envelope).encode("utf-8")).get(timeout=10)
    LOG.exception("Event moved to DLQ: %s", reason)


def process_message(sink: TrinoSink, producer: KafkaProducer, message) -> None:
    if message.value is None:
        return
    try:
        raw_event = json.loads(message.value.decode("utf-8"))
        if not isinstance(raw_event, dict):
            raise ValueError("Debezium message is not a JSON object")

        # Kafka Connect JsonConverter may emit either a flat Debezium envelope
        # (schemas disabled) or a schema wrapper with the row event under
        # {"schema": ..., "payload": {...}}. Accept both representations.
        payload = raw_event
        nested = raw_event.get("payload")
        if isinstance(nested, dict):
            payload = nested
        elif isinstance(nested, str):
            decoded_nested = json.loads(nested)
            if isinstance(decoded_nested, dict):
                payload = decoded_nested

        op = payload.get("op")
        if op not in {"r", "c", "u", "d"}:
            raise ValueError(
                f"Unsupported Debezium operation: {op!r}; "
                f"top-level keys={list(raw_event.keys())}, "
                f"envelope keys={list(payload.keys())}"
            )
        before = payload.get("before")
        after = payload.get("after")
        state = before if op == "d" else after
        if not isinstance(state, dict) or state.get("account_id") is None:
            raise ValueError("CDC envelope has no account_id in before/after")
        account_id = int(state["account_id"])
        source = payload.get("source") or {}
        ts_ms = int(source.get("ts_ms") or payload.get("ts_ms") or time.time() * 1000)
        lsn = source.get("lsn")
        lsn = int(lsn) if lsn is not None else None
        eid = event_id(message.topic, message.partition, message.offset)

        if sink.event_already_applied(eid):
            return
        sink.insert_bronze(eid, account_id, op, ts_ms, lsn, before, after,
                           raw_event, message.topic, message.partition, message.offset)
        applied = sink.apply_scd2(eid, account_id, state, op == "d", ts_ms, lsn)
        if applied:
            LOG.info("Applied CDC op=%s account_id=%s event=%s",
                     op, account_id, eid[:12])
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
        send_to_dlq(producer, message, str(exc))


def wait_for_trino() -> TrinoSink:
    while True:
        try:
            sink = TrinoSink()
            sink.ensure_tables()
            return sink
        except Exception as exc:
            LOG.warning("Waiting for Trino/Lakekeeper: %s", exc)
            time.sleep(5)


def main() -> None:
    sink = wait_for_trino()
    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest"),
        consumer_timeout_ms=0,
        max_poll_records=BATCH_MAX,
    )
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP)
    consumer.subscribe([TOPIC])
    LOG.info("Consuming %s as group %s", TOPIC, GROUP_ID)

    try:
        while True:
            polled = consumer.poll(timeout_ms=1000, max_records=BATCH_MAX)
            if not polled:
                continue
            records = []
            for tp in sorted(polled, key=lambda x: (x.topic, x.partition)):
                records.extend(sorted(polled[tp], key=lambda x: x.offset))
            deadline = time.monotonic() + BATCH_WINDOW
            while len(records) < BATCH_MAX and time.monotonic() < deadline:
                extra = consumer.poll(timeout_ms=200, max_records=BATCH_MAX - len(records))
                for tp in sorted(extra, key=lambda x: (x.topic, x.partition)):
                    records.extend(sorted(extra[tp], key=lambda x: x.offset))

            try:
                for message in records:
                    process_message(sink, producer, message)
                producer.flush(10)
                consumer.commit()
                LOG.info("Committed micro-batch with %d Kafka records", len(records))
            except Exception:
                LOG.exception("Micro-batch failed; Kafka offsets were not committed")
                time.sleep(3)
                sink = wait_for_trino()
    except KeyboardInterrupt:
        LOG.info("Stopping consumer")
    finally:
        consumer.close()
        producer.flush(10)
        producer.close()


if __name__ == "__main__":
    main()
