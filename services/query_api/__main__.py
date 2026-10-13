"""Run the query API on 127.0.0.1:8000 (make api). One worker: the embedding model loads once."""

import logging

import uvicorn

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
for noisy in ("httpx", "httpx2"):  # qdrant-client logs every request
    logging.getLogger(noisy).setLevel(logging.WARNING)
logging.getLogger("opensearch").setLevel(logging.ERROR)  # the 503 log line says it

uvicorn.run(
    "services.query_api.app:build", factory=True, host="127.0.0.1", port=8000, log_config=None
)
