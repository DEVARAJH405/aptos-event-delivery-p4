"""Optional Redis Pub/Sub wakeup bus for sub-millisecond worker notification."""

from __future__ import annotations

import logging
import threading
from typing import Callable

logger = logging.getLogger(__name__)


class WakeupBus:
    """Publishes and subscribes to ingestion wakeup signals when REDIS_URL is configured."""

    CHANNEL = "events:wakeup"

    def __init__(self, redis_url: str = "") -> None:
        self.redis_url = redis_url.strip()
        self._pub_client = None
        if self.redis_url:
            try:
                import redis

                self._pub_client = redis.Redis.from_url(
                    self.redis_url, decode_responses=True, socket_timeout=1.0
                )
            except Exception as exc:
                logger.warning("Redis wakeup disabled (%s); falling back to polling", exc)
                self._pub_client = None

    def notify(self, tenant_id: str) -> None:
        if self._pub_client is None:
            return
        try:
            self._pub_client.publish(self.CHANNEL, tenant_id)
        except Exception:
            pass

    def start_listener(self, on_wakeup: Callable[[], None]) -> threading.Event | None:
        """Start background Redis Pub/Sub listener thread; returns stop event if active."""
        if not self.redis_url:
            return None
        try:
            import redis
        except ImportError:
            return None

        stop_flag = threading.Event()

        def _listen() -> None:
            while not stop_flag.is_set():
                try:
                    client = redis.Redis.from_url(
                        self.redis_url, decode_responses=True, socket_timeout=2.0
                    )
                    pubsub = client.pubsub(ignore_subscribe_messages=True)
                    pubsub.subscribe(self.CHANNEL)
                    while not stop_flag.is_set():
                        msg = pubsub.get_message(timeout=1.0)
                        if msg is not None:
                            on_wakeup()
                    pubsub.close()
                    client.close()
                except Exception:
                    stop_flag.wait(1.0)

        t = threading.Thread(target=_listen, daemon=True)
        t.start()
        return stop_flag
