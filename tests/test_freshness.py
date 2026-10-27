"""The freshness benchmark's own logic: percentiles, probe rows, and the poller that records
when each row first shows up in each store. No stack needed."""

import math
import random
import time

from eval import freshness
from services.indexer.chunking import split_text


def test_percentiles_are_nearest_rank():
    xs = [float(x) for x in range(1, 11)]
    assert freshness.percentile(xs, 50) == 5.0
    assert freshness.percentile(xs, 95) == 10.0
    assert freshness.percentile(list(reversed(xs)), 10) == 1.0  # order doesn't matter
    assert freshness.percentile([0.5], 99) == 0.5
    assert math.isnan(freshness.percentile([], 50))
    assert freshness.stats([2.0, 1.0]) == {"n": 2, "p50": 1.0, "p95": 2.0, "p99": 2.0, "max": 2.0}


def test_a_probe_row_is_one_chunk_that_carries_the_run_tag():
    text = freshness.body("zqfreshabc", 3, random.Random(1))
    assert text.startswith("zqfreshabc freshness probe 3.")
    assert len(split_text(text)) == 1
    assert text == freshness.body("zqfreshabc", 3, random.Random(1))  # seeded


class Visible:
    """Stands in for one store: which docs a search finds right now; can fail once."""

    def __init__(self):
        self.docs: set[int] = set()
        self.fail_next = False

    def __call__(self, ids):
        if self.fail_next:
            self.fail_next = False
            raise ConnectionError("store down for a moment")
        return self.docs & set(ids)


def wait(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not pred() and time.monotonic() < deadline:
        time.sleep(0.01)
    return pred()


def test_the_poller_records_when_each_row_first_shows_up_in_each_store():
    poller = freshness.Poller(None, None, "chunks", "chunks")
    os_view, qd_view = Visible(), Visible()
    poller.in_opensearch, poller.in_qdrant = os_view, qd_view
    poller.start()
    try:
        poller.add(1)
        poller.add(2)
        qd_view.docs |= {1, 2}  # Qdrant first, as usual (OpenSearch waits for a refresh)
        assert wait(lambda: len(poller.seen["qdrant"]) == 2)
        assert poller.outstanding() == 2  # not searchable until it's in both
        os_view.fail_next = True  # a failed poll is retried, not fatal
        before = time.monotonic()
        os_view.docs |= {1}
        assert wait(lambda: 1 in poller.seen["opensearch"])
        assert poller.seen["opensearch"][1] >= before
        assert poller.outstanding() == 1 and poller.errors == 1
        first = poller.seen["opensearch"][1]
        os_view.docs |= {2}
        assert wait(lambda: poller.outstanding() == 0)
        assert poller.seen["opensearch"][1] == first  # the first sighting is kept
    finally:
        poller.done.set()
        poller.join(timeout=5)
    assert not poller.is_alive()
