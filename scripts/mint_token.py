"""Print a dev token for the query API (accepted only when it runs with AUTH_DEV_MODE=1).

  python scripts/mint_token.py eid_9b023657          a HERB employee: their org and teams
  python scripts/mint_token.py --sub u1 --tenant slack --group ActionGenie   anything else
  python scripts/mint_token.py --list                a few employees per tenant

Use it as `Authorization: Bearer <token>`. Signed with AUTH_SECRET, or the random secret in
.auth-dev-secret that the API reads too.
"""

import argparse
import sys
from collections import defaultdict

from common.auth import dev_secret, mint
from eval.directory import load


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("employee", nargs="?", help="HERB employee id, e.g. eid_9b023657")
    parser.add_argument("--sub")
    parser.add_argument("--tenant")
    parser.add_argument("--group", action="append", default=[], help="repeatable")
    parser.add_argument(
        "--ttl", type=int, default=900, help="seconds (default 900; the API refuses > 3600)"
    )
    parser.add_argument("--list", action="store_true")
    args = parser.parse_args()

    if args.list:
        by_tenant = defaultdict(list)
        for p in load().values():
            by_tenant[p.tenant].append(p)
        for tenant, people in sorted(by_tenant.items()):
            for p in sorted(people, key=lambda p: (-len(p.groups), p.sub))[:3]:
                print(f"{tenant:10} {p.sub}  {', '.join(p.groups)}")
        return 0
    if args.employee:
        person = load().get(args.employee)
        if person is None:
            print(f"unknown employee {args.employee!r}; try --list", file=sys.stderr)
            return 1
        sub, tenant, groups = person.sub, person.tenant, list(person.groups)
    elif args.sub and args.tenant:
        sub, tenant, groups = args.sub, args.tenant, args.group
    else:
        parser.error("give an employee id, or --sub and --tenant")
    print(mint(sub, tenant, groups, dev_secret(), ttl_s=args.ttl))
    return 0


if __name__ == "__main__":
    sys.exit(main())
