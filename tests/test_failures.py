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


def test_describe_never_repeats_arbitrary_exception_text():
    secret = "Q3 pricing: Enterprise plan costs 40 USD"
    assert describe(KeyError(secret)) == "KeyError"
    assert describe(BadEvent("doc 7: blank tenant_id")) == "BadEvent: doc 7: blank tenant_id"
