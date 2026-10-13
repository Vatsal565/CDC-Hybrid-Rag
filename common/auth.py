"""Caller identity for the query API, taken only from a verified JWT (plan decision #5).

Tenant and principals come from the token's claims, never from the request: the API has no
other way to learn them. A token is accepted only if it is HS256-signed with the shared
secret, unexpired, issued by and for this service, and carries:

  sub     the user id, also a principal itself (documents can name users in their ACL)
  tenant  the caller's tenant; names starting with "__" are internal (the canary) and refused
  groups  group names; each becomes the principal "group:<name>", in the exact case given

Index filters match principals exactly and case-sensitively, so values are refused rather than
normalized: blank or padded strings, and a `sub` that would read as a group principal.
Groups are fixed for a token's lifetime, so removing someone from a team takes effect only
when their token expires: lifetimes over `max_ttl_s` (AUTH_MAX_TTL_S, 1h) are refused.
Only dev tokens exist (scripts/mint_token.py); a real identity provider would replace
`verify`'s key and algorithm (asymmetric, with a JWKS), not the claim checks.
"""

import os
import secrets
import time
from dataclasses import dataclass
from pathlib import Path

import jwt

from common.config import settings

ALGORITHM = "HS256"  # pinned: the token's own header never chooses the algorithm
REQUIRED_CLAIMS = ["exp", "iat", "aud", "iss", "sub", "tenant", "groups"]
MAX_GROUPS = 256
MAX_LEN = 256
LEEWAY_S = 10
DEV_SECRET_FILE = Path(__file__).resolve().parent.parent / ".auth-dev-secret"


class AuthError(ValueError):
    """The token can't be trusted. The message says why, for logs; callers only see a 401."""


@dataclass(frozen=True)
class Caller:
    sub: str
    tenant: str
    groups: tuple[str, ...]

    @property
    def principals(self) -> list[str]:
        """What a document's ACL must contain one of: the user id, then "group:<name>"."""
        return [self.sub, *(f"group:{g}" for g in self.groups)]


def verify(token: str, secret: str, audience: str, issuer: str, max_ttl_s: int = 3600) -> Caller:
    if not token:
        raise AuthError("no token")
    try:
        claims = jwt.decode(
            token,
            secret,
            algorithms=[ALGORITHM],
            audience=audience,
            issuer=issuer,
            leeway=LEEWAY_S,
            options={"require": REQUIRED_CLAIMS},
        )
    except jwt.PyJWTError as exc:
        raise AuthError(f"invalid token: {type(exc).__name__}") from None
    if claims["exp"] - claims["iat"] > max_ttl_s:
        raise AuthError(f"token lifetime exceeds {max_ttl_s}s")
    sub = _text(claims["sub"], "sub")
    if sub.lower().startswith("group:"):
        raise AuthError("sub must not look like a group principal")
    tenant = _text(claims["tenant"], "tenant")
    if tenant.startswith("__"):
        raise AuthError("tenant is reserved for internal use")
    groups = claims["groups"]
    if not isinstance(groups, list) or len(groups) > MAX_GROUPS:
        raise AuthError(f"groups must be a list of at most {MAX_GROUPS} names")
    return Caller(sub, tenant, tuple(_text(g, "group") for g in groups))


def _text(value, what: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise AuthError(f"{what} is missing or blank")
    if value != value.strip() or len(value) > MAX_LEN:
        raise AuthError(f"{what} has surrounding whitespace or is too long")
    return value


def mint(
    sub: str,
    tenant: str,
    groups: list[str],
    secret: str,
    audience: str = settings.auth_audience,
    issuer: str = settings.auth_issuer,
    ttl_s: int = 900,
    **extra,
) -> str:
    """A dev token. `extra` overrides or adds claims (tests use it to build bad tokens)."""
    now = int(time.time())
    claims = {
        "sub": sub,
        "tenant": tenant,
        "groups": groups,
        "aud": audience,
        "iss": issuer,
        "iat": now,
        "exp": now + ttl_s,
    }
    claims.update(extra)
    return jwt.encode({k: v for k, v in claims.items() if v is not None}, secret, ALGORITHM)


def dev_secret(path: Path = DEV_SECRET_FILE) -> str:
    """AUTH_SECRET if set, else a random secret created once in `path` (owner-only)."""
    if settings.auth_secret:
        return settings.auth_secret
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return path.read_text().strip()
    with os.fdopen(fd, "w") as f:
        f.write(secrets.token_urlsafe(48))
    return path.read_text().strip()
