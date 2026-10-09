"""Load the HERB dataset into Postgres `documents`, one row per artifact.

Downloads Salesforce/HERB from Hugging Face into data/herb on first run. The dataset is
CC BY-NC 4.0, so it stays out of git. Mapping (docs/dataset.md):

  tenant_id       organization of the product team (6 tenants)
  acl_principals  ["group:<Product>"]
  source_type     slack | document | meeting_transcript | meeting_chat | url | pr
  source_id       "<Product>/<artifact id>", the id HERB questions cite

Each product loads in its own transaction. Re-running skips rows that already exist.

Usage: python scripts/load_herb.py [--data-dir DIR] [--products A,B] [--dry-run]
"""

import argparse
import json
import sys
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from common.config import settings

ROOT = Path(__file__).resolve().parent.parent
COLUMNS = ["tenant_id", "title", "body", "acl_principals", "source_type", "source_id", "created_at"]

STAGE_SQL = """
CREATE TEMP TABLE herb_stage (
    tenant_id TEXT, title TEXT, body TEXT, acl_principals TEXT[],
    source_type TEXT, source_id TEXT, created_at TIMESTAMPTZ
) ON COMMIT DROP
"""
INSERT_SQL = """
INSERT INTO documents (tenant_id, title, body, acl_principals, source_type, source_id,
                       created_at, updated_at)
SELECT tenant_id, title, body, acl_principals, source_type, source_id,
       COALESCE(created_at, now()), COALESCE(created_at, now())
FROM herb_stage
ORDER BY created_at NULLS LAST, source_id
ON CONFLICT (source_type, source_id) DO NOTHING
"""


def parse_ts(value: str | None) -> datetime | None:
    try:
        return datetime.fromisoformat(value).replace(tzinfo=UTC) if value else None
    except ValueError:
        return None


def slack_row(product: str, a: dict) -> tuple:
    msg = a["Message"]["User"]
    title = f"{product} #{a['Channel']['name']}"
    return "slack", a["id"], title, f"{msg['userId']}: {msg['text']}", msg["timestamp"]


def document_row(product: str, a: dict) -> tuple:
    body = f"Author: {a['author']}\n\n{a['content']}"
    if a.get("feedback"):
        body += f"\n\nFeedback:\n{a['feedback']}"
    return "document", a["id"], f"{product} {a['type']}", body, a["date"]


def transcript_row(product: str, a: dict) -> tuple:
    body = f"Participants: {', '.join(a['participants'])}\n\n{a['transcript']}"
    return (
        "meeting_transcript",
        a["id"],
        f"{product} meeting: {a['document_type']}",
        body,
        a["date"],
    )


def chat_row(product: str, a: dict) -> tuple:
    first_line = a["text"].split("\n", 1)[0]
    return "meeting_chat", a["id"], f"{product} meeting chat", a["text"], first_line


def url_row(product: str, a: dict) -> tuple:
    return "url", a["id"], a["link"], f"{a['description']}\n{a['link']}", None


def pr_row(product: str, a: dict) -> tuple:
    lines = [
        f"Author: {a['user']['login']}",
        f"State: {a['state']}, merged: {a['merged']}",
        f"Link: {a['link']}",
        "",
        a["summary"],
    ]
    for r in a.get("reviews") or []:
        lines.append(f"Review by {r['user']['login']} ({r['state']}): {r.get('comment', '')}")
    return (
        "pr",
        a["id"],
        f"{product} PR #{a['number']}: {a['title']}",
        "\n".join(lines),
        a["created_at"],
    )


BUILDERS = {
    "slack": slack_row,
    "documents": document_row,
    "meeting_transcripts": transcript_row,
    "meeting_chats": chat_row,
    "urls": url_row,
    "prs": pr_row,
}


def product_rows(product: str, data: dict, employees: dict) -> tuple[str, list[dict], int]:
    """Return (tenant_id, rows, duplicates skipped) for one HERB product file."""
    orgs = Counter(employees[e]["org"] for e in data["team"] if e in employees)
    if len(orgs) != 1:
        raise ValueError(f"{product}: team spans several organizations {dict(orgs)}")
    tenant = next(iter(orgs))
    rows, seen, duplicates = [], set(), 0
    for key, build in BUILDERS.items():
        for artifact in data.get(key, []):
            source_type, artifact_id, title, body, ts = build(product, artifact)
            source_id = f"{product}/{artifact_id}"
            if (source_type, source_id) in seen:
                duplicates += 1
                continue
            seen.add((source_type, source_id))
            rows.append(
                {
                    "tenant_id": tenant,
                    "title": title,
                    "body": body,
                    "acl_principals": [f"group:{product}"],
                    "source_type": source_type,
                    "source_id": source_id,
                    "created_at": parse_ts(ts),
                }
            )
    return tenant, rows, duplicates


def ensure_downloaded(data_dir: Path) -> None:
    if (data_dir / "products").is_dir():
        return
    from huggingface_hub import snapshot_download

    print(f"downloading Salesforce/HERB (CC BY-NC 4.0) into {data_dir} ...")
    snapshot_download(repo_id="Salesforce/HERB", repo_type="dataset", local_dir=data_dir)


def load(batches: list[tuple[str, str, list[dict]]]) -> dict[str, int]:
    import psycopg

    inserted = {}
    with psycopg.connect(settings.postgres_dsn, autocommit=True) as conn:
        for product, _tenant, rows in batches:
            with conn.transaction():
                conn.execute(STAGE_SQL)
                with conn.cursor().copy(f"COPY herb_stage ({', '.join(COLUMNS)}) FROM STDIN") as cp:
                    cp.set_types(["text", "text", "text", "text[]", "text", "text", "timestamptz"])
                    for row in rows:
                        cp.write_row([row[c] for c in COLUMNS])
                inserted[product] = conn.execute(INSERT_SQL).rowcount
    return inserted


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data" / "herb")
    parser.add_argument("--products", help="comma-separated product names (default: all)")
    parser.add_argument("--dry-run", action="store_true", help="map and count, don't write")
    args = parser.parse_args()

    ensure_downloaded(args.data_dir)
    employees = json.loads((args.data_dir / "metadata" / "employee.json").read_text())
    files = sorted((args.data_dir / "products").glob("*.json"))
    if args.products:
        wanted = set(args.products.split(","))
        files = [f for f in files if f.stem in wanted]
        if missing := wanted - {f.stem for f in files}:
            print(f"unknown products: {', '.join(sorted(missing))}")
            return 1

    batches, by_type, duplicates = [], Counter(), 0
    for f in files:
        tenant, rows, dups = product_rows(f.stem, json.loads(f.read_text()), employees)
        batches.append((f.stem, tenant, rows))
        by_type.update(r["source_type"] for r in rows)
        duplicates += dups

    by_tenant = Counter()
    for _product, tenant, rows in batches:
        by_tenant[tenant] += len(rows)
    total = sum(by_tenant.values())
    print(f"HERB: {len(batches)} products, {total} rows, {duplicates} duplicate artifacts skipped")
    print("  by type:   " + ", ".join(f"{t} {n}" for t, n in by_type.most_common()))
    print("  by tenant: " + ", ".join(f"{t} {n}" for t, n in sorted(by_tenant.items())))
    if args.dry_run:
        return 0

    inserted = load(batches)
    new = sum(inserted.values())
    print(f"inserted {new} rows ({total - new} already present)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
