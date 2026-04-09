from fastapi import Request

from app.cache.redis_client import RedisCache
from app.services.kafka_service import KafkaService
from app.services.kubernetes_service import KubernetesService
from app.services.metrics_service import MetricsService
from app.workers.scheduler import MetricsScheduler


def get_redis_cache(request: Request) -> RedisCache:
    return request.app.state.redis_cache


def get_kubernetes_service(request: Request) -> KubernetesService:
    return request.app.state.kubernetes_service


def get_kafka_service(request: Request) -> KafkaService:
    return request.app.state.kafka_service


def get_metrics_service(request: Request) -> MetricsService:
    return request.app.state.metrics_service


def get_scheduler(request: Request) -> MetricsScheduler:
    return request.app.state.metrics_scheduler
