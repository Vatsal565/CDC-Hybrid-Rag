"""Stand-ins for Kafka and the processor, shared by the loop and DLT tests."""

from dataclasses import dataclass

from services.indexer.processor import BatchResult


@dataclass(frozen=True)
class TP:
    topic: str
    partition: int
    offset: int = -1


class Msg:
    def __init__(self, partition, offset, topic="cdc", key=b"k", value=b"v"):
        self._t, self._p, self._o, self._k, self._v = topic, partition, offset, key, value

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


class FakeProducer:
    def __init__(self, failures=0):
        self.failures = failures  # how many flushes report undelivered messages
        self.pending, self.sent = [], []

    def produce(self, topic, key, value, headers, on_delivery):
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
