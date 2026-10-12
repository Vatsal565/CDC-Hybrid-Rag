"""Inspect and replay events parked in the dead-letter topic.

  python -m services.dlt_replayer list              every parked event, pending or replayed
  python -m services.dlt_replayer replay            re-send all pending events, mark them done
  python -m services.dlt_replayer replay --doc-id 7 re-send one doc's events (any status);
                                                    progress is not recorded
  add --dry-run to replay to see what would be sent

Fix the cause first (data, code or config); events that still can't be applied are simply
parked again. Replaying is always safe: the indexer skips anything older than what it holds.
"""

import argparse
import sys

from confluent_kafka import Consumer, Producer, TopicPartition

from common.config import settings
from services.dlt_replayer.replayer import Record, read, republish


def consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": settings.dlt_replayer_group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )


def committed(c: Consumer, topic: str) -> dict[int, int]:
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    marks = c.committed([TopicPartition(topic, p) for p in parts], timeout=10)
    return {m.partition: max(m.offset, 0) for m in marks}


def show(records: list[Record], done: dict[int, int]) -> None:
    if not records:
        print("the DLT is empty")
        return
    print(f"{'dlt offset':>11}  {'status':8} {'parked at':26} {'doc':>8} {'lsn':>12} hidden  error")
    for r in records:
        h = r.headers
        status = "replayed" if r.dlt_offset < done.get(r.dlt_partition, 0) else "pending"
        print(
            f"{r.dlt_partition:>3}:{r.dlt_offset:<7}  {status:8} {h.get('dlt.parked_at', '')[:26]:26} "
            f"{h.get('dlt.doc_id', '-'):>8} {h.get('dlt.lsn', '-'):>12} "
            f"{h.get('dlt.hidden', '-'):6}  {h.get('dlt.error', '')}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list")
    replay = sub.add_parser("replay")
    replay.add_argument("--doc-id", type=int, action="append", help="only these docs (repeatable)")
    replay.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    topic = settings.dlt_topic
    c = consumer()
    try:
        done = committed(c, topic)
        if args.command == "list":
            show(read(c, topic, dict.fromkeys(done, 0)), done)
            return 0

        if args.doc_id:
            wanted = set(args.doc_id)
            records = [r for r in read(c, topic, dict.fromkeys(done, 0)) if r.doc_id in wanted]
        else:
            records = read(c, topic, done)  # pending only
        if not records:
            print("nothing to replay")
            return 0
        show(records, {} if args.doc_id else done)
        if args.dry_run:
            print(f"dry run: would re-send {len(records)} events")
            return 0
        producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})
        sent = republish(producer, records, topic, target_topic=settings.cdc_topic)
        if not args.doc_id:
            last = {}
            for r in records:
                last[r.dlt_partition] = max(last.get(r.dlt_partition, 0), r.dlt_offset + 1)
            c.commit(
                offsets=[TopicPartition(topic, p, o) for p, o in last.items()], asynchronous=False
            )
        print(f"re-sent {sent} events to their original partitions; the indexer applies them")
        return 0
    finally:
        c.close()


if __name__ == "__main__":
    sys.exit(main())
