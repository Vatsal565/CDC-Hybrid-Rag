import pytest

from services.indexer.errors import IndexStateError, StoreError
from services.indexer.events import BadEvent
from services.indexer.failures import Failure, classify, describe


@pytest.mark.parametrize(
    ("exc", "kind"),
    [
        (BadEvent("doc 1: blank tenant_id", doc_id=1, lsn=5), Failure.POISON),
        (BadEvent("TRUNCATE on documents", fatal=True), Failure.FATAL),
        (IndexStateError("doc_versions exists but qdrant/chunks is missing"), Failure.FATAL),
        (StoreError("doc_versions put", statuses=(409, 409)), Failure.FATAL),
        (StoreError("chunk upsert", statuses=(503,)), Failure.SYSTEMIC),
        (StoreError("chunk upsert", statuses=(429,)), Failure.SYSTEMIC),
        (StoreError("chunk upsert", statuses=(400, 503)), Failure.SYSTEMIC),
        (StoreError("chunk upsert", statuses=(400,)), Failure.POISON),
        (StoreError("delete_by_query incomplete"), Failure.SYSTEMIC),
        (ConnectionError("refused"), Failure.SYSTEMIC),
        (TimeoutError(), Failure.SYSTEMIC),
        (KeyError("body"), Failure.POISON),
    ],
)
def test_classify(exc, kind):
    assert classify(exc) is kind


def test_client_library_errors():
    opensearch = pytest.importorskip("opensearchpy.exceptions")
    qdrant = pytest.importorskip("qdrant_client.http.exceptions")
    kafka = pytest.importorskip("confluent_kafka")
    assert classify(opensearch.ConnectionError("N/A", "refused", None)) is Failure.SYSTEMIC
    assert classify(opensearch.TransportError(503, "unavailable", {})) is Failure.SYSTEMIC
    assert classify(opensearch.TransportError(400, "mapper_parsing", {})) is Failure.POISON
    assert classify(qdrant.ResponseHandlingException(OSError("refused"))) is Failure.SYSTEMIC
    transport = kafka.KafkaError(kafka.KafkaError._TRANSPORT)
    assert classify(kafka.KafkaException(transport)) is Failure.SYSTEMIC


def test_decode_errors_bad_message_vs_registry_down():
    """Exception types observed live from AvroDeserializer (confluent-kafka 2.16)."""
    serialization = pytest.importorskip("confluent_kafka.serialization")
    registry = pytest.importorskip("confluent_kafka.schema_registry.error")
    httpx2 = pytest.importorskip("httpx2")
    malformed = serialization.SerializationError("Unexpected magic byte")
    assert classify(malformed) is Failure.POISON  # a KafkaException subclass, yet not an outage
    unknown_schema = registry.SchemaRegistryError(404, 40403, "Schema not found")
    assert classify(unknown_schema) is Failure.POISON
    assert classify(registry.SchemaRegistryError(503, 50003, "down")) is Failure.SYSTEMIC
    assert classify(httpx2.ConnectError("All connection attempts failed")) is Failure.SYSTEMIC


def test_describe_never_repeats_arbitrary_exception_text():
    secret = "Q3 pricing: Enterprise plan costs 40 USD"
    assert describe(KeyError(secret)) == "KeyError"
    assert describe(BadEvent("doc 7: blank tenant_id")) == "BadEvent: doc 7: blank tenant_id"


def test_mget_shard_errors_are_an_outage_not_a_missing_version():
    """A stale event must not pass the version check because a shard was unavailable."""
    pytest.importorskip("opensearchpy")
    from services.indexer.stores import OpenSearchVersions

    class Client:
        def mget(self, index, body):
            return {
                "docs": [{"_id": "7", "error": {"type": "no_shard_available_action_exception"}}]
            }

    with pytest.raises(StoreError) as caught:
        OpenSearchVersions(Client(), "doc_versions").get([7])
    assert classify(caught.value) is Failure.SYSTEMIC
