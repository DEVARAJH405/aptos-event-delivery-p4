"""CLI entrypoint for launching the API server or a Delivery Worker."""

from __future__ import annotations

import argparse
import asyncio
import logging

from app.api import create_app
from app.config import Settings
from app.logging_utils import configure_logging
from app.storage.sql_store import create_store
from app.worker import DeliveryWorker

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-tenant event delivery platform")
    parser.add_argument("role", choices=["api", "worker"], help="Process role to run")
    parser.add_argument("--worker-id", default=None, help="Explicit worker ID")
    parser.add_argument("--port", type=int, default=None, help="Override listen port")
    parser.add_argument(
        "--no-http", action="store_true", help="Disable worker metrics/health HTTP server"
    )
    args = parser.parse_args()

    configure_logging()
    settings = Settings.from_env()
    store = create_store(settings)

    if args.role == "api":
        port = args.port or settings.api_port
        app = create_app(store=store, settings=settings)
        logger.info("Starting API server on %s:%d", settings.api_host, port)
        app.run(host=settings.api_host, port=port, threaded=True)
    else:
        if args.port is not None:
            settings.worker_metrics_port = args.port
        worker = DeliveryWorker(
            store=store,
            settings=settings,
            worker_id=args.worker_id or settings.worker_id or None,
        )

        async def _runner() -> None:
            loop = asyncio.get_running_loop()
            worker.install_signal_handlers(loop)
            await worker.run(start_http_server=not args.no_http)

        logger.info("Starting delivery worker %s", worker.worker_id)
        asyncio.run(_runner())


if __name__ == "__main__":
    main()
