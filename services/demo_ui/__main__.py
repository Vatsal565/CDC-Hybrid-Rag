"""Run the demo console on 127.0.0.1:8090 (make ui). Needs `make api` running."""

import logging
import os

import uvicorn

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)  # it logs every proxied request

uvicorn.run(
    "services.demo_ui.app:build",
    factory=True,
    host="127.0.0.1",
    port=int(os.getenv("DEMO_UI_PORT", "8090")),
    log_config=None,
)
