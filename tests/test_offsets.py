from services.indexer.offsets import behind_retention, next_offsets, owned


class Msg:
    def __init__(self, partition, offset, topic="cdc"):
        self._t, self._p, self._o = topic, partition, offset

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o


def test_owned_drops_messages_from_revoked_partitions():
    batch = [Msg(0, 5), Msg(1, 7), Msg(0, 6)]
    assert [(m.partition(), m.offset()) for m in owned(batch, {("cdc", 0)})] == [(0, 5), (0, 6)]


def test_next_offsets_commits_one_past_the_highest_applied_offset_per_partition():
    batch = [Msg(0, 5), Msg(1, 7), Msg(0, 6), Msg(1, 3)]
    assert next_offsets(batch) == {("cdc", 0): 7, ("cdc", 1): 8}


def test_behind_retention():
    assert behind_retention(committed=10, low_watermark=50)
    assert not behind_retention(committed=50, low_watermark=50)
    assert not behind_retention(committed=-1001, low_watermark=50)  # no committed offset yet
