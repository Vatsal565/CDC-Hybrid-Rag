from datetime import UTC, datetime

import pytest

from scripts.load_herb import product_rows

EMPLOYEES = {"eid_a": {"org": "sales"}, "eid_b": {"org": "sales"}, "eid_x": {"org": "tableau"}}


def slack(msg_id, text, ts="2026-04-08T01:47:00"):
    return {
        "Channel": {"name": "planning-demo", "channelID": "ch-1"},
        "Message": {"User": {"userId": "eid_a", "timestamp": ts, "text": text}},
        "ThreadReplies": [],
        "id": msg_id,
    }


PRODUCT = {
    "team": ["eid_a", "eid_b"],
    "slack": [slack("20260408-0-aaaaa", "kickoff")],
    "documents": [
        {
            "content": "Executive summary.",
            "date": "2026-04-09T02:36:00",
            "author": "eid_b",
            "type": "Market Research Report",
            "id": "demo_market_research_report",
            "feedback": "- add numbers",
        }
    ],
    "meeting_transcripts": [
        {
            "transcript": "Julia: hello",
            "date": "2026-04-15T22:52:00",
            "document_type": "Market Research Report",
            "participants": ["eid_a", "eid_b"],
            "id": "Demo_planning_1",
        }
    ],
    "meeting_chats": [{"text": "2026-04-15T22:52:00\nJulia: link", "id": "Demo_planning_1_chat"}],
    "urls": [
        {"link": "https://example.com/a", "description": "An article", "id": "example_com_a"},
        {"link": "https://example.com/a", "description": "Shared again", "id": "example_com_a"},
    ],
    "prs": [
        {
            "title": "Add insights",
            "summary": "Adds the insights panel.",
            "link": "https://github.com/x/Demo/pull/1",
            "merged": "False",
            "number": "1",
            "state": "open",
            "user": {"login": "eid_a"},
            "created_at": "2026-06-15T03:16:00",
            "reviews": [{"state": "APPROVED", "user": {"login": "eid_b"}, "comment": "LGTM"}],
            "id": "pr_1",
        }
    ],
}


def test_maps_every_artifact_type_into_one_tenant():
    tenant, rows, duplicates = product_rows("Demo", PRODUCT, EMPLOYEES)
    assert tenant == "sales"
    assert duplicates == 1  # the second copy of example_com_a
    by_type = {r["source_type"]: r for r in rows}
    assert set(by_type) == {"slack", "document", "meeting_transcript", "meeting_chat", "url", "pr"}
    assert all(r["tenant_id"] == "sales" for r in rows)
    assert all(r["acl_principals"] == ["group:Demo"] for r in rows)
    assert by_type["slack"]["source_id"] == "Demo/20260408-0-aaaaa"


def test_bodies_carry_authors_and_timestamps_are_utc():
    _, rows, _ = product_rows("Demo", PRODUCT, EMPLOYEES)
    by_type = {r["source_type"]: r for r in rows}
    assert by_type["slack"]["body"] == "eid_a: kickoff"
    assert "Author: eid_b" in by_type["document"]["body"]
    assert "Feedback:\n- add numbers" in by_type["document"]["body"]
    assert "Review by eid_b (APPROVED): LGTM" in by_type["pr"]["body"]
    assert by_type["meeting_chat"]["created_at"] == datetime(2026, 4, 15, 22, 52, tzinfo=UTC)
    assert by_type["url"]["created_at"] is None  # URLs carry no date; the loader uses now()


def test_rejects_team_spanning_organizations():
    mixed = {**PRODUCT, "team": ["eid_a", "eid_x"]}
    with pytest.raises(ValueError, match="several organizations"):
        product_rows("Demo", mixed, EMPLOYEES)
