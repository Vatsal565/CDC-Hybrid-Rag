import time

import jwt
import pytest

from common.auth import AuthError, Caller, dev_secret, mint, verify

SECRET = "test-secret-" + "x" * 60
AUD, ISS = "cdc-hybrid-rag", "cdc-hybrid-rag-dev"


def token(**overrides) -> str:
    base = {"sub": "eid_1", "tenant": "slack", "groups": ["ActionGenie", "CoachForce"]}
    base.update(overrides)
    return mint(base.pop("sub"), base.pop("tenant"), base.pop("groups"), SECRET, AUD, ISS, **base)


def check(t: str) -> Caller:
    return verify(t, SECRET, AUD, ISS)


def test_valid_token_gives_tenant_and_principals_in_exact_case():
    caller = check(token())
    assert caller == Caller("eid_1", "slack", ("ActionGenie", "CoachForce"))
    assert caller.principals == ["eid_1", "group:ActionGenie", "group:CoachForce"]


def test_no_groups_still_has_the_user_principal():
    assert check(token(groups=[])).principals == ["eid_1"]


@pytest.mark.parametrize("missing", ["sub", "tenant", "groups", "exp", "iat", "aud", "iss"])
def test_missing_claim_is_rejected(missing):
    with pytest.raises(AuthError):
        check(token(**{missing: None}))


@pytest.mark.parametrize(
    "claims",
    [
        {"tenant": ""},
        {"tenant": "   "},
        {"tenant": " slack"},
        {"tenant": 7},
        {"tenant": "__canary__"},
        {"sub": "group:ActionGenie"},
        {"sub": "GROUP:ActionGenie"},
        {"sub": ""},
        {"groups": "ActionGenie"},
        {"groups": [""]},
        {"groups": ["ActionGenie "]},
        {"groups": [None]},
        {"groups": ["g"] * 257},
        {"tenant": "t" * 257},
    ],
)
def test_bad_claim_values_are_rejected(claims):
    with pytest.raises(AuthError):
        check(token(**claims))


def test_expired_wrong_audience_wrong_issuer_and_future_iat_are_rejected():
    now = int(time.time())
    for bad in (
        token(exp=now - 60),
        token(aud="another-service"),
        token(iss="someone-else"),
        token(iat=now + 3600),
    ):
        with pytest.raises(AuthError):
            check(bad)


def test_wrong_secret_is_rejected():
    forged = mint("eid_1", "slack", ["ActionGenie"], "another-secret-" + "y" * 60, AUD, ISS)
    with pytest.raises(AuthError):
        check(forged)


def test_algorithm_is_pinned():
    claims = jwt.decode(token(), SECRET, algorithms=["HS256"], audience=AUD)
    unsigned = jwt.encode(claims, None, algorithm="none")
    other_hmac = jwt.encode(claims, SECRET, algorithm="HS512")
    for bad in (unsigned, other_hmac, "", "not-a-jwt"):
        with pytest.raises(AuthError):
            check(bad)


def test_dev_secret_is_created_once_and_owner_only(tmp_path):
    path = tmp_path / "secret"
    first = dev_secret(path)
    assert len(first) >= 32
    assert dev_secret(path) == first
    assert path.stat().st_mode & 0o777 == 0o600


def test_lifetime_over_the_limit_is_rejected():
    now = int(time.time())
    assert check(token(iat=now, exp=now + 3600)).sub == "eid_1"
    with pytest.raises(AuthError, match="lifetime"):
        check(token(iat=now, exp=now + 3601))
    with pytest.raises(AuthError, match="lifetime"):
        verify(token(iat=now, exp=now + 901), SECRET, AUD, ISS, max_ttl_s=900)
