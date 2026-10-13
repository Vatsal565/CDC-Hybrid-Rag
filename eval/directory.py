"""HERB's employees as query-API callers, mirroring how scripts/load_herb.py sets ACLs.

A product's rows get tenant = the organization of its team and ACL ["group:<Product>"], so an
employee's tenant is their organization and their groups are the products whose team lists
them (1 to 4 each). Every team sits inside one organization, so the two always agree.
"""

import json
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parent.parent / "data" / "herb"


@dataclass(frozen=True)
class Person:
    sub: str
    tenant: str
    groups: tuple[str, ...]


def load(data_dir: Path = DATA_DIR) -> dict[str, Person]:
    employees = json.loads((data_dir / "metadata" / "employee.json").read_text())
    groups: dict[str, list[str]] = defaultdict(list)
    for f in sorted((data_dir / "products").glob("*.json")):
        for e in json.loads(f.read_text())["team"]:
            if e in employees:
                groups[e].append(f.stem)
    return {e: Person(e, employees[e]["org"], tuple(sorted(gs))) for e, gs in groups.items()}
