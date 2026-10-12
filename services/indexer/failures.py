"""Sort indexer failures into what to do about them (implementation_plan.md Phase 2).

- SYSTEMIC: a store or Kafka is unavailable. Every event would fail the same way, so pause
  and retry the batch until it works; never park good events in the DLT because of an outage.
- POISON: this one event can't be applied (bad row, undecodable message, a document the store
  rejects). Park it in the DLT and carry on with the rest.
- FATAL: something an operator must fix (TRUNCATE, a second writer, broken indexes). Stop.

Client libraries are imported only if installed, so this module and its tests run in CI.
"""

from enum import Enum

from services.indexer.errors import (
    DeliveryFailed,
    IndexStateError,
    StoreError,
    UnexplainedFailure,
)
from services.indexer.events import BadEvent


class Failure(Enum):
    SYSTEMIC = "systemic"
    POISON = "poison"
    FATAL = "fatal"


def _optional(module: str, *names: str) -> tuple:
    try:
        mod = __import__(module, fromlist=list(names))
        return tuple(getattr(mod, n) for n in names)
    except ImportError:
        return tuple(type(f"_Missing{n}", (Exception,), {}) for n in names)


(OSConnectionError, OSConnectionTimeout, OSTransportError) = _optional(
    "opensearchpy.exceptions", "ConnectionError", "ConnectionTimeout", "TransportError"
)
(QdrantUnreachable, QdrantUnexpectedResponse) = _optional(
    "qdrant_client.http.exceptions", "ResponseHandlingException", "UnexpectedResponse"
)
(KafkaException,) = _optional("confluent_kafka", "KafkaException")
(SerializationError,) = _optional("confluent_kafka.serialization", "SerializationError")
(SchemaRegistryError,) = _optional("confluent_kafka.schema_registry.error", "SchemaRegistryError")
# The Schema Registry client uses a vendored httpx ("httpx2"); qdrant-client uses httpx.
(HttpxTransportError,) = _optional("httpx", "TransportError")
(Httpx2TransportError,) = _optional("httpx2", "TransportError")


def _status_kind(status: object) -> Failure:
    if isinstance(status, int) and (status >= 500 or status == 429):
        return Failure.SYSTEMIC
    if isinstance(status, int) and 400 <= status < 500:
        return Failure.POISON
    return Failure.SYSTEMIC  # no HTTP status at all: the request never got an answer


def classify(exc: BaseException) -> Failure:
    if isinstance(exc, IndexStateError):
        return Failure.FATAL
    if isinstance(exc, DeliveryFailed):
        return Failure.FATAL if exc.permanent else Failure.SYSTEMIC
    if isinstance(exc, UnexplainedFailure):
        return Failure.SYSTEMIC
    if isinstance(exc, BadEvent):
        return Failure.FATAL if exc.fatal else Failure.POISON
    if isinstance(exc, StoreError):
        if exc.statuses and all(s == 409 for s in exc.statuses):
            return Failure.FATAL  # doc_versions moved past us: another writer is active
        if not exc.statuses or any(_status_kind(s) is Failure.SYSTEMIC for s in exc.statuses):
            return Failure.SYSTEMIC
        return Failure.POISON
    if isinstance(exc, (OSConnectionError, OSConnectionTimeout, QdrantUnreachable)):
        return Failure.SYSTEMIC
    if isinstance(exc, OSTransportError):
        return _status_kind(getattr(exc, "status_code", None))
    if isinstance(exc, QdrantUnexpectedResponse):
        return _status_kind(getattr(exc, "status_code", None))
    # SerializationError (malformed message bytes) subclasses KafkaException: check it first,
    # or a bad message would be retried forever as if Kafka were down.
    if isinstance(exc, SerializationError):
        return Failure.POISON
    if isinstance(exc, KafkaException):
        error = exc.args[0] if exc.args else None
        return Failure.FATAL if getattr(error, "fatal", lambda: False)() else Failure.SYSTEMIC
    if isinstance(exc, SchemaRegistryError):  # e.g. 404: the message names an unknown schema
        return _status_kind(getattr(exc, "http_status_code", None))
    if isinstance(exc, (HttpxTransportError, Httpx2TransportError)):
        return Failure.SYSTEMIC  # e.g. Schema Registry unreachable
    if isinstance(exc, (ConnectionError, TimeoutError, OSError)):
        return Failure.SYSTEMIC
    return Failure.POISON  # unrecognised: retried first (loop.py), parked if it persists


def unexplained(exc: BaseException) -> bool:
    """True if classify only guessed POISON because it didn't recognise the error. Such errors
    may come from the indexer itself (a model or code fault, e.g. GPU out of memory), so the
    loop retries them before parking. Known bad-event errors (BadEvent, a 4xx from a store,
    malformed or unknown-schema messages) are parked at once, however many there are."""
    recognised = (
        BadEvent,
        StoreError,
        OSTransportError,
        QdrantUnexpectedResponse,
        SerializationError,
        SchemaRegistryError,
    )
    return classify(exc) is Failure.POISON and not isinstance(exc, recognised)


def describe(exc: BaseException) -> str:
    """Content-free description for logs and DLT headers. BadEvent and StoreError messages
    are written without row content; for anything else only the type is safe to repeat."""
    if isinstance(exc, (BadEvent, StoreError, DeliveryFailed, UnexplainedFailure)):
        return f"{type(exc).__name__}: {exc}"
    return type(exc).__name__
