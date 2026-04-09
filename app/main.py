from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.cache.redis_client import RedisCache
from app.core.config import get_settings
from app.core.logging import configure_logging, logger
from app.routes.health_routes import router as health_router
from app.routes.kafka_routes import router as kafka_router
from app.routes.k8s_routes import router as k8s_router
from app.routes.metrics_routes import router as metrics_router
from app.services.kafka_service import KafkaService
from app.services.kubernetes_service import KubernetesService
from app.services.metrics_service import MetricsService
from app.workers.scheduler import MetricsScheduler


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(settings.log_level)

    redis_cache = RedisCache(
        redis_url=settings.redis_url,
        default_ttl_seconds=settings.redis_ttl_seconds,
    )
    await redis_cache.connect()

    kubernetes_service = KubernetesService(settings=settings, cache=redis_cache)
    kafka_service = KafkaService(settings=settings, cache=redis_cache)
    metrics_service = MetricsService(
        kubernetes_service=kubernetes_service,
        kafka_service=kafka_service,
    )

    scheduler = MetricsScheduler(
        settings=settings,
        kubernetes_service=kubernetes_service,
        kafka_service=kafka_service,
    )

    app.state.settings = settings
    app.state.redis_cache = redis_cache
    app.state.kubernetes_service = kubernetes_service
    app.state.kafka_service = kafka_service
    app.state.metrics_service = metrics_service
    app.state.metrics_scheduler = scheduler

    await scheduler.start()
    logger.info("Application startup complete")

    try:
        yield
    finally:
        await scheduler.stop()
        await redis_cache.close()
        logger.info("Application shutdown complete")


settings = get_settings()
app = FastAPI(title=settings.app_name, version="1.0.0", lifespan=lifespan)

app.include_router(health_router)
app.include_router(k8s_router)
app.include_router(kafka_router)
if settings.enable_metrics_endpoint:
    app.include_router(metrics_router)
