from fastapi import APIRouter, Depends

from app.models.metrics import PlatformMetricsResponse
from app.routes.dependencies import get_metrics_service
from app.services.metrics_service import MetricsService

router = APIRouter(tags=["metrics"])


@router.get("/metrics", response_model=PlatformMetricsResponse)
async def get_metrics(
    metrics_service: MetricsService = Depends(get_metrics_service),
) -> PlatformMetricsResponse:
    return await metrics_service.get_platform_metrics()
