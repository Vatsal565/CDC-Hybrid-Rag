from datetime import UTC, datetime, timedelta, timezone

import pytest

from common.auth import Caller
from common.filters import build

CALLER = Caller("eid_1", "slack", ("ActionGenie",))


def test_tenant_and_acl_in_both_forms():
    f = build(CALLER)
    principals = ["eid_1", "group:ActionGenie"]
    assert f.opensearch == [
        {"term": {"tenant_id": "slack"}},
        {"terms": {"acl": principals}},
    ]
    assert f.qdrant == {
        "must": [
            {"key": "tenant_id", "match": {"value": "slack"}},
            {"key": "acl", "match": {"any": principals}},
        ]
    }


def test_date_window_is_added_to_both_in_utc():
    since = datetime(2024, 1, 1, 5, 30, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    until = datetime(2024, 2, 1, tzinfo=UTC)
    f = build(CALLER, since, until)
    window = {"gte": "2024-01-01T00:00:00+00:00", "lt": "2024-02-01T00:00:00+00:00"}
    assert f.opensearch[2] == {"range": {"updated_at": window}}
    assert f.qdrant["must"][2] == {"key": "updated_at", "range": window}
    assert len(build(CALLER, since=since).qdrant["must"]) == 3


@pytest.mark.parametrize(
    "caller",
    [
        Caller("eid_1", "", ("ActionGenie",)),
        Caller("eid_1", "  ", ("ActionGenie",)),
        Caller("", "slack", ()),
        Caller("eid_1", "slack", ("",)),
    ],
)
def test_never_builds_without_tenant_and_principals(caller):
    with pytest.raises(ValueError):
        build(caller)


def test_bad_windows_are_rejected():
    with pytest.raises(ValueError):
        build(CALLER, since=datetime(2024, 1, 1, tzinfo=UTC).replace(tzinfo=None))  # naive
    with pytest.raises(ValueError):
        build(CALLER, datetime(2024, 2, 1, tzinfo=UTC), datetime(2024, 1, 1, tzinfo=UTC))


def test_every_filter_has_the_tenant_and_acl_conditions():
    for f in (build(CALLER), build(CALLER, since=datetime(2024, 1, 1, tzinfo=UTC))):
        assert f.opensearch[:2] == build(CALLER).opensearch
        assert f.qdrant["must"][:2] == build(CALLER).qdrant["must"]
