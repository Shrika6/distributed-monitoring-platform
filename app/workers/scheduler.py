import asyncio
import logging
from datetime import datetime, timezone
from typing import Awaitable, Callable

from app.core.config import Settings
from app.models.health import WorkerHealth
from app.services.kafka_service import KafkaService
from app.services.kubernetes_service import KubernetesService

logger = logging.getLogger(__name__)


class MetricsScheduler:
    def __init__(
        self,
        settings: Settings,
        kubernetes_service: KubernetesService,
        kafka_service: KafkaService,
    ) -> None:
        self._settings = settings
        self._kubernetes_service = kubernetes_service
        self._kafka_service = kafka_service
        self._running = False
        self._tasks: list[asyncio.Task[None]] = []
        self._status: dict[str, WorkerHealth] = {
            "k8s": WorkerHealth(),
            "kafka": WorkerHealth(),
        }

    async def start(self) -> None:
        if self._running:
            return

        self._running = True
        self._tasks = [
            asyncio.create_task(
                self._run_loop(
                    worker_name="k8s",
                    interval_seconds=self._settings.worker_k8s_interval_seconds,
                    operation=self._kubernetes_service.refresh_cluster_cache,
                ),
                name="k8s_worker",
            ),
            asyncio.create_task(
                self._run_loop(
                    worker_name="kafka",
                    interval_seconds=self._settings.worker_kafka_interval_seconds,
                    operation=self._kafka_service.refresh_all_group_lag_cache,
                ),
                name="kafka_worker",
            ),
        ]
        logger.info("Metrics scheduler started")

    async def stop(self) -> None:
        if not self._running:
            return

        self._running = False
        for task in self._tasks:
            task.cancel()

        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("Metrics scheduler stopped")

    async def _run_loop(
        self,
        worker_name: str,
        interval_seconds: int,
        operation: Callable[[], Awaitable[None]],
    ) -> None:
        while self._running:
            started_at = datetime.now(timezone.utc)
            try:
                await operation()
                self._status[worker_name] = WorkerHealth(last_success=started_at, last_error=None)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Worker '%s' failed: %s", worker_name, exc)
                self._status[worker_name] = WorkerHealth(
                    last_success=self._status[worker_name].last_success,
                    last_error=str(exc),
                )

            await asyncio.sleep(interval_seconds)

    def get_status(self) -> dict[str, WorkerHealth]:
        return self._status
