"""Background worker that promotes due retries and delivers signed webhooks."""

import logging
import signal
import time

import httpx

from app.config import get_settings
from app.database import SessionLocal
from app.queue import RedisDeliveryQueue
from app.services import process_delivery

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [worker] %(message)s")
logger = logging.getLogger(__name__)


def run_worker() -> None:
    """Continuously drain the Redis delivery queue until SIGINT/SIGTERM."""
    settings = get_settings()
    queue = RedisDeliveryQueue(
        redis_url=settings.redis_url,
        queue_key=settings.redis_queue_key,
        retry_zset_key=settings.redis_retry_zset_key,
    )
    running = True

    def _stop(signum, _frame) -> None:
        nonlocal running
        logger.info("Received signal %s; shutting down gracefully...", signum)
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Webhook worker started (max_attempts=%d).", settings.max_delivery_attempts)
    with httpx.Client() as http_client:
        while running:
            try:
                promoted = queue.promote_due_retries()
                if promoted:
                    logger.info("Promoted %d due retry delivery(s).", promoted)

                delivery_id = queue.pop(timeout_seconds=1)
                if delivery_id is None:
                    continue

                with SessionLocal() as db:
                    delivery = process_delivery(db, queue, http_client, delivery_id, settings)
                    if delivery is not None:
                        logger.info(
                            "Processed delivery=%s status=%s attempts=%d",
                            delivery.id,
                            delivery.status,
                            delivery.attempt_count,
                        )
            except Exception:
                logger.exception("Unexpected error in worker loop; backing off 1s.")
                time.sleep(1)


if __name__ == "__main__":
    run_worker()
