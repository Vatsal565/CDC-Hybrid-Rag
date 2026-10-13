"""The canary row (plan decision #7): one row the canary service updates every few seconds.

The query API reads the row's `updated_at` back from both stores; if either copy is older
than the revocation SLA, changes (including ACL revocations) aren't reaching that store and
the API refuses to serve. The tenant starts with "__", which no token may carry
(common/auth.py), so no caller can ever see the row.
"""

TENANT = "__canary__"
ACL = ["group:__canary__"]
SOURCE_TYPE = SOURCE_ID = "canary"
