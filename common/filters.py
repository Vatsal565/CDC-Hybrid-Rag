"""The one tenant/ACL filter both retrievers use (plan decision #5).

`build` turns a verified caller into the same conditions in two forms:
  OpenSearch  clauses for `bool.filter`: term tenant_id, terms acl, optional range updated_at
  Qdrant      a REST-shaped filter: must = [match tenant_id, match any acl, optional range]

The filter runs inside each search, so results are ranked only among the caller's documents;
nothing is filtered afterwards. It never comes back without the tenant and ACL conditions: an
empty `bool.filter` or `must` would match every tenant's chunks.
The Qdrant form is a plain dict so this module needs no client library; the query API turns it
into `qdrant_client.models.Filter`.
"""

from dataclasses import dataclass
from datetime import UTC, datetime

from common.auth import Caller


@dataclass(frozen=True)
class SearchFilter:
    opensearch: list[dict]
    qdrant: dict


def build(
    caller: Caller, since: datetime | None = None, until: datetime | None = None
) -> SearchFilter:
    """Documents of the caller's tenant whose ACL names one of the caller's principals,
    optionally updated in [since, until)."""
    if not _filled(caller.tenant):
        raise ValueError("refusing to build a filter without a tenant")
    if not _filled(caller.sub) or not all(_filled(g) for g in caller.groups):
        raise ValueError("refusing to build a filter with a blank principal")
    principals = caller.principals
    opensearch = [
        {"term": {"tenant_id": caller.tenant}},
        {"terms": {"acl": principals}},
    ]
    qdrant = [
        {"key": "tenant_id", "match": {"value": caller.tenant}},
        {"key": "acl", "match": {"any": principals}},
    ]
    window = _window(since, until)
    if window:
        opensearch.append({"range": {"updated_at": window}})
        qdrant.append({"key": "updated_at", "range": window})
    return SearchFilter(opensearch, {"must": qdrant})


def _filled(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _window(since: datetime | None, until: datetime | None) -> dict:
    for value in (since, until):
        if value is not None and value.tzinfo is None:
            raise ValueError("since/until need a timezone, e.g. 2024-01-31T00:00:00Z")
    if since and until and since >= until:
        raise ValueError("since must be before until")
    bounds = (("gte", since), ("lt", until))
    return {op: value.astimezone(UTC).isoformat() for op, value in bounds if value is not None}
