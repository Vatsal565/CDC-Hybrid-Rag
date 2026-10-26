"""Stand-ins for Kafka and the processor, shared by the loop and DLT tests."""

from dataclasses import dataclass

from services.indexer.errors import StoreError
from services.indexer.processor import BatchResult


@dataclass(frozen=True)
class TP:
    topic: str
    partition: int
    offset: int = -1


class Msg:
    def __init__(self, partition, offset, topic="cdc", key=b"k", value=b"v", headers=None):
        self._t, self._p, self._o, self._k, self._v = topic, partition, offset, key, value
        self._h = headers or []

    def headers(self):
        return self._h

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def key(self):
        return self._k

    def value(self):
        return self._v

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, messages, partitions=(0,)):
        self.queue = list(messages)
        self.parts = [TP("cdc", p) for p in partitions]
        self.paused: set[int] = set()
        self.commits: list[list] = []
        self.on_poll = None  # hook: runs on every poll, e.g. to rebalance during a pause
        self.high = 0  # the partitions' end offset, for lag
        self.committed_offset = -1001  # what the group has committed (-1001: nothing)
        self.watermark_error = None

    def assignment(self):
        return list(self.parts)

    def _next(self):
        mine = {tp.partition for tp in self.parts} - self.paused
        for i, m in enumerate(self.queue):
            if m.partition() in mine:
                return self.queue.pop(i)
        return None

    def poll(self, timeout=None):
        if self.on_poll:
            self.on_poll(self)
        return self._next()

    def consume(self, num_messages=1, timeout=None):
        out = []
        while len(out) < num_messages and (m := self._next()):
            out.append(m)
        return out

    def pause(self, tps):
        self.paused |= {tp.partition for tp in tps}

    def resume(self, tps):
        self.paused -= {tp.partition for tp in tps}

    def commit(self, offsets, asynchronous):
        self.commits.append(sorted(offsets))

    def get_watermark_offsets(self, tp, timeout=None, cached=False):
        if self.watermark_error:
            raise self.watermark_error
        return 0, self.high

    def committed(self, tps, timeout=None):
        return [TP(tp.topic, tp.partition, self.committed_offset) for tp in tps]


class FakeProducer:
    def __init__(self, failures=0):
        self.failures = failures  # how many flushes report undelivered messages
        self.pending, self.sent, self.partitions = [], [], []

    def produce(self, topic, key, value, headers, on_delivery, partition=None):
        self.partitions.append(partition)
        self.pending.append((topic, key, value, dict(headers), on_delivery))

    def flush(self, timeout):
        pending, self.pending = self.pending, []
        if self.failures:
            self.failures -= 1
            for *_, cb in pending:
                cb("broker unavailable", None)
            return 0
        for topic, key, value, headers, cb in pending:
            self.sent.append((topic, key, value, headers))
            cb(None, None)
        return 0


class FlakyProcessor:
    """Fails with the given exceptions in order, then succeeds."""

    def __init__(self, *failures):
        self.failures = list(failures)
        self.batches = []

    def process(self, events):
        if self.failures:
            raise self.failures.pop(0)
        self.batches.append(list(events))
        return BatchResult(received=len(events), applied=len(events))


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        self.now += 0.1  # every look at the clock moves time on, so waits end
        return self.now


class FakeChunks:
    """An in-memory chunk store with the same delete semantics as stores.py."""

    def __init__(self, name="store", log=None, fail_on_upsert=False):
        self.name, self.fail_on_upsert = name, fail_on_upsert
        self.log = log if log is not None else []
        self.chunks = {}

    def upsert(self, chunks, vectors):
        assert len(chunks) == len(vectors)
        if self.fail_on_upsert:
            raise ConnectionError(f"{self.name} down")
        self.log.append(f"{self.name}.upsert")
        self.chunks.update({c.chunk_id: c for c in chunks})

    def delete_older(self, docs):
        self.log.append(f"{self.name}.delete_older")
        self.chunks = {
            k: c
            for k, c in self.chunks.items()
            if not (c.doc_id in docs and c.lsn < docs[c.doc_id])
        }

    def delete_docs(self, doc_ids):
        self.log.append(f"{self.name}.delete_docs")
        gone = set(doc_ids)
        self.chunks = {k: c for k, c in self.chunks.items() if c.doc_id not in gone}

    def doc(self, doc_id):
        return sorted(
            (c for c in self.chunks.values() if c.doc_id == doc_id), key=lambda c: c.chunk_no
        )


class FakeVersions:
    """doc_versions in memory, rejecting non-newer writes with a 409 like the real one."""

    def __init__(self, log=None):
        self.log = log if log is not None else []
        self.records = {}

    def get(self, doc_ids):
        return {d: self.records[d][0] for d in doc_ids if d in self.records}

    def lookup(self, doc_ids):
        return {
            d: (self.records[d][0], len(self.records[d]) > 2 and self.records[d][2])
            for d in doc_ids
            if d in self.records
        }

    def put(self, versions):
        for d, record in versions.items():
            if d in self.records and record[0] <= self.records[d][0]:
                raise StoreError("doc_versions put", statuses=(409,))
        self.log.append("versions.put")
        self.records.update(versions)
