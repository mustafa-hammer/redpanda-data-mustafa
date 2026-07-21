"""Reasoning worker: consume quakes.filtered, reason over each event, UPSERT the brief.

Delivery: offsets are committed only AFTER the DB write succeeds (enable.auto.commit=False). That
makes it at-least-once — a crash between the write and the commit reprocesses the message, and the
idempotent UPSERT makes reprocessing harmless. A crash before the write simply reprocesses too.

Without an API key the worker commits NO offsets: it can't attribute events, so it leaves the
backlog un-acked and holds it for a restart once a key is set, rather than advancing past events
it never reasoned over (which would strand them at 'pending' forever).
"""

import json
import logging
import os
import signal

from confluent_kafka import Consumer, KafkaError

import db
from reason import reason, reasoning_available, route

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("worker")

BROKERS = os.environ.get("REDPANDA_BROKERS", "redpanda:9092")
TOPIC = os.environ.get("QUAKES_TOPIC", "quakes.filtered")
GROUP = os.environ.get("CONSUMER_GROUP", "quake-reasoner")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://quakes:quakes@postgres:5432/quakes")

_running = True


def _stop(signum, _frame):
    global _running
    log.info("signal %s received, shutting down", signum)
    _running = False


def main() -> None:
    """Consume quakes.filtered, reason over each event, and UPSERT the result to the store."""
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    consumer = Consumer(
        {
            "bootstrap.servers": BROKERS,
            "group.id": GROUP,
            "auto.offset.reset": "earliest",  # process the backlog on first run
            "enable.auto.commit": False,  # we commit by hand, after the DB write
        }
    )
    consumer.subscribe([TOPIC])
    conn = db.connect(DATABASE_URL)
    log.info("worker started: brokers=%s topic=%s group=%s", BROKERS, TOPIC, GROUP)

    # Without an API key we can't attribute events. Rather than crash-loop on the first one, run in a
    # store-only mode: consume but commit no offsets, leaving events at 'pending' (Connect already
    # wrote those rows). The backlog is held un-acked so a restart once a key is set reprocesses it;
    # meanwhile the seeded sample data still serves, so the stack is usable for a keyless walkthrough.
    reasoning_enabled = reasoning_available()
    if not reasoning_enabled:
        log.warning(
            "ANTHROPIC_API_KEY not set — reasoning disabled; events are stored as 'pending' and "
            "their offsets are left uncommitted. Set the key and restart to attribute them."
        )

    try:
        while _running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("consume error: %s", msg.error())
                continue

            try:
                event = json.loads(msg.value())
            except (ValueError, TypeError) as exc:
                # Connect validates before the topic, so this is unexpected. Commit past it rather
                # than let one bad message block the partition forever.
                log.error("skipping unparseable message at offset %s: %s", msg.offset(), exc)
                consumer.commit(msg, asynchronous=False)
                continue

            # Route first: skip events not worth an LLM call. Same write-then-commit ordering as
            # the briefed path, so a crash reprocesses rather than drops. Wrapped so an unexpected
            # failure (DB write, reasoning, auth) is logged with the event id before it propagates.
            try:
                if not reasoning_enabled:
                    # No key: we can't attribute events, so advance NO offsets. The row stays
                    # 'pending' (Connect wrote it) and the message stays in the backlog, so a
                    # restart once a key is set reprocesses it. Committing here would strand the
                    # event at 'pending' forever — Connect dedupes and never re-emits, so a
                    # committed message is gone for good. Checked before routing so no commit path
                    # (skip or brief) can advance the partition past a still-'pending' event.
                    log.info("pending id=%s place=%r (no API key)", event.get("id"), event.get("place"))
                    continue

                if not route(event, conn):
                    db.mark_skipped(conn, event)  # write FIRST
                    consumer.commit(msg, asynchronous=False)  # then commit the offset
                    log.info("skipped id=%s place=%r", event.get("id"), event.get("place"))
                    continue

                brief, status = reason(event, conn)
                db.upsert_brief(conn, event, brief, status)  # write FIRST
                consumer.commit(msg, asynchronous=False)  # then commit the offset
                log.info(
                    "reasoned id=%s place=%r label=%s status=%s conf=%.2f",
                    event.get("id"), event.get("place"), brief.label, status, brief.confidence,
                )
            except Exception as exc:
                # Describe the failure with the event id, then re-raise. The offset was NOT committed,
                # so a restart reprocesses this event rather than silently dropping it.
                log.exception("failed processing id=%s: %s", event.get("id"), exc)
                raise
    finally:
        consumer.close()
        conn.close()
        log.info("worker stopped")


if __name__ == "__main__":
    main()
