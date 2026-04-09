from datetime import datetime, timezone

from fastapi import APIRouter, Depends

from app.models.health import HealthResponse
from app.routes.dependencies import get_redis_cache, get_scheduler
from app.workers.scheduler import MetricsScheduler
from app.cache.redis_client import RedisCache

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def health_check(
    redis_cache: RedisCache = Depends(get_redis_cache),
    scheduler: MetricsScheduler = Depends(get_scheduler),
) -> HealthResponse:
    redis_ok = await redis_cache.ping()
    status = "ok" if redis_ok else "degraded"
    return HealthResponse(
        status=status,
        redis=redis_ok,
        workers=scheduler.get_status(),
        timestamp=datetime.now(timezone.utc),
    )
