"""make eval (plan Phase 6): the four goals of docs/project_idea.md, measured, in one table.

  freshness  python -m eval.freshness: rows written at a steady rate; commit -> searchable
             p50/p95/p99 in both stores (target p95 < 5s)
  recall     python -m eval.recall --suite all: semantic (HERB's 815 questions), exact-ID and
             mixed queries (eval/golden_ids.py); BM25 vs vector vs hybrid at k = 5, 10, 20
  isolation  python -m eval.leakage --skip-outages: random employees x cross-tenant and fuzz
             queries x every mode, through the API, the index filters alone and the /answer
             context, judged by Postgres; bad tokens; synthetic rows; revocation timing
  dlq        python scripts/reliability_check.py --skip-outages --skip-schema-change: the
             Phase 2 DLT scenarios on throwaway topics and indexes (park, hide, replay, stale
             replays skipped, no data loss)

Each step runs in its own process (so its models are freed before the next one loads), prints
its detail as it goes and writes a JSON summary; the table at the end is built from those.

Writes and deletes test rows (tenants eval-fresh, leak-a, leak-b) and makes a few /answer calls
(LLM quota; --answers 0 skips them). Stops nothing unless --full, which adds the outage sections
of the isolation and DLT checks (they stop Qdrant, then OpenSearch) and the schema change
(ALTER TABLE on the live table): ask before running it. --quick asks fewer queries. Needs the
stack, `make indexer`, `make canary` and `make api`.

Usage: python -m eval.run [--quick] [--full] [--push] [--answers N] [--only freshness,recall]
                          [--out PATH]
exit 0 = every goal met
"""

import argparse
import json
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STEPS = ("freshness", "recall", "isolation", "dlq")
RECALL_FLOOR = 0.75  # the HybridRecallLow alert's floor (docker/prometheus/alerts.yml)
MODES = ("bm25", "vector", "hybrid")
KS = (5, 10, 20)


def commands(args, out: Path) -> dict[str, list[str]]:
    py = sys.executable
    cmds = {
        "freshness": [py, "-m", "eval.freshness"],
        "recall": [py, "-m", "eval.recall", "--suite", "all"],
        "isolation": [py, "-m", "eval.leakage", "--answers", str(args.answers)],
        "dlq": [py, "scripts/reliability_check.py"],
    }
    if args.quick:
        cmds["freshness"] += ["--rows", "60"]
        cmds["recall"] += ["--limit", "5", "--per-kind", "10"]
        cmds["isolation"] += ["--users", "10"]
    if args.push:
        cmds["recall"].append("--push")
    if not args.full:
        cmds["isolation"].append("--skip-outages")
        cmds["dlq"] += ["--skip-outages", "--skip-schema-change"]
    return {step: cmd + ["--json", str(out / f"{step}.json")] for step, cmd in cmds.items()}


def verdicts(res: dict, exits: dict) -> list[tuple[str, str, str, str, str]]:
    """(step, goal, target, measured, result); a step that didn't run or crashed says so."""
    rows = []

    def missing(step: str) -> str:
        return "not run" if step not in exits else f"ERROR (exit {exits[step]}, no summary)"

    f = res.get("freshness")
    target = "p95 commit -> searchable < 5s"
    if f:
        s = f["searchable"]
        measured = (
            f"p50 {s['p50']:.2f}s  p95 {s['p95']:.2f}s  p99 {s['p99']:.2f}s  "
            f"({f['rows']} rows at {f['rate']:g}/s; {f['missing']} never searchable)"
        )
        rows.append(("freshness", "freshness", target, measured, "PASS" if f["ok"] else "FAIL"))
    else:
        rows.append(("freshness", "freshness", target, "", missing("freshness")))

    r = res.get("recall")
    target = f"report the 3 modes; hybrid hit@10 >= {RECALL_FLOOR:.0%}"
    if r and "golden" in r:
        hybrid = r["golden"]["all"]["hybrid"]["hit@10"]
        best = max(MODES, key=lambda m: r["golden"]["all"][m]["hit@10"])
        measured = f"golden hybrid hit@10 {hybrid:.1%} (best mode at 10: {best}); table below"
        rows.append(
            ("recall", "recall@k", target, measured, "PASS" if hybrid >= RECALL_FLOOR else "LOW")
        )
    else:
        rows.append(("recall", "recall@k", target, "", missing("recall")))

    i = res.get("isolation")
    target = "0 results outside the caller's tenant/ACL"
    if i:
        sw, ans = i["sweep"], i.get("answers")
        leaks = sw["api_leaks"] + sw["filter_leaks"] + (ans["leaks"] if ans else 0)
        measured = f"{leaks} leaks in {sw['results']:,} results"
        if ans:
            measured += f", {ans['passages']} /answer passages ({ans['judged']}/{ans['asked']})"
        else:
            measured += ", /answer context not checked"
        measured += f"; {i['checks'] - len(i['failed'])}/{i['checks']} checks"
        rows.append(
            ("isolation", "tenant isolation", target, measured, "PASS" if i["ok"] else "FAIL")
        )
    else:
        rows.append(("isolation", "tenant isolation", target, "", missing("isolation")))

    d = res.get("dlq")
    target = "parked events recovered, no data loss"
    if d:
        measured = f"{d['passed']}/{d['checks']} checks"
        measured += " (with outages)" if d["outages"] else " (scenarios 1-4: DLT)"
        rows.append(("dlq", "DLQ recovery", target, measured, "PASS" if d["ok"] else "FAIL"))
    else:
        rows.append(("dlq", "DLQ recovery", target, "", missing("dlq")))
    return rows


def recall_rows(r: dict) -> list[tuple[str, str, list[str]]]:
    """(query class, mode, [hit@5, hit@10, hit@20, MRR]) for the recall table."""
    groups = []
    if "golden" in r:
        groups.append((f"semantic: HERB ({r['golden']['all']['queries']})", r["golden"]["all"]))
    for cls, label in (("exact", "exact-ID"), ("mixed", "mixed")):
        if cls in r.get("ids", {}):
            groups.append((f"{label} ({r['ids'][cls]['queries']})", r["ids"][cls]))
    out = []
    for label, g in groups:
        for n, mode in enumerate(MODES):
            cells = [f"{g[mode][f'hit@{k}']:.1%}" for k in KS] + [f"{g[mode]['mrr']:.3f}"]
            out.append((label if n == 0 else "", mode, cells))
    return out


def render(res: dict, exits: dict, header: str) -> str:
    lines = ["", header, "", f"  {'goal':<18}{'result':<8}measured (target below)"]
    for _, goal, target, measured, result in verdicts(res, exits):
        lines.append(f"  {goal:<18}{result:<8}{measured}")
        lines.append(f"  {'':<26}target: {target}")
    if res.get("recall"):
        table = recall_rows(res["recall"])
        w = max(len(c) for c, _, _ in table)
        lines += ["", "  recall: hit@k = a relevant document among the top k results"]
        lines.append(
            f"  {'queries':<{w}}  {'mode':<7}"
            + "".join(f"{f'hit@{k}':>8}" for k in KS)
            + f"{'MRR@20':>8}"
        )
        for cls, mode, cells in table:
            lines.append(f"  {cls:<{w}}  {mode:<7}" + "".join(f"{c:>8}" for c in cells))
    return "\n".join(lines)


def serving(api: str) -> bool:
    try:
        with urllib.request.urlopen(f"{api}/healthz", timeout=5) as resp:
            return bool(json.load(resp).get("serving"))
    except (OSError, ValueError):
        return False


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--quick", action="store_true", help="fewer rows, queries and users")
    ap.add_argument("--full", action="store_true", help="add outages and the schema change")
    ap.add_argument("--push", action="store_true", help="push recall to the Pushgateway")
    ap.add_argument("--answers", type=int, default=10, help="/answer calls (0: skip)")
    ap.add_argument("--only", default=",".join(STEPS), help="comma-separated steps")
    ap.add_argument("--out", metavar="PATH", help="also write every step's numbers as JSON")
    args = ap.parse_args()
    steps = [s.strip() for s in args.only.split(",") if s.strip()]
    if unknown := set(steps) - set(STEPS):
        ap.error(f"unknown steps {sorted(unknown)}; choose from {', '.join(STEPS)}")
    if not serving("http://127.0.0.1:8000"):
        print("the API isn't serving: run make indexer, make canary and make api first")
        return 1

    started = datetime.now().astimezone()
    res, exits, took = {}, {}, {}
    with tempfile.TemporaryDirectory(prefix="eval-") as tmp:
        cmds = commands(args, Path(tmp))
        for step in steps:
            print(f"\n=== {step}: {' '.join(cmds[step][1:-2])}", flush=True)
            t0 = time.monotonic()
            exits[step] = subprocess.run(cmds[step], cwd=ROOT, check=False).returncode
            took[step] = time.monotonic() - t0
            summary = Path(tmp) / f"{step}.json"
            if summary.exists():
                res[step] = json.loads(summary.read_text())

    kind = "full" if args.full else "quick" if args.quick else "standard"
    spent = ", ".join(f"{s} {took[s] / 60:.1f} min" for s in steps)
    header = f"Phase 6 evaluation, {kind} run, {started:%Y-%m-%d %H:%M} ({spent})"
    print(render(res, exits, header))
    if args.out:
        Path(args.out).write_text(
            json.dumps({"started": started.isoformat(), "run": kind, "results": res}, indent=1)
        )
    met = [result == "PASS" for step, *_, result in verdicts(res, exits) if step in steps]
    return 0 if all(met) else 1


if __name__ == "__main__":
    sys.exit(main())
