import logging

from services.indexer.worker import run

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
for noisy in ("httpx", "httpx2"):  # qdrant-client and the schema registry log every request
    logging.getLogger(noisy).setLevel(logging.WARNING)
# opensearch-py logs every failed request with a traceback; the loop's "paused:" line says it.
logging.getLogger("opensearch").setLevel(logging.ERROR)
run()
