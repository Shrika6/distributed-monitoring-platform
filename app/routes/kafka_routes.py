from fastapi import APIRouter, Depends, HTTPException

from app.models.kafka import ConsumerGroupLagResponse, ConsumerGroupsResponse
from app.routes.dependencies import get_kafka_service
from app.services.kafka_service import KafkaService

router = APIRouter(prefix="/kafka", tags=["kafka"])


@router.get("/groups", response_model=ConsumerGroupsResponse)
async def list_consumer_groups(
    kafka_service: KafkaService = Depends(get_kafka_service),
) -> ConsumerGroupsResponse:
    groups = await kafka_service.get_cached_groups()
    if groups is None:
        raise HTTPException(
            status_code=503,
            detail="Kafka group metrics are not in cache yet. Wait for the worker refresh.",
        )
    return groups


@router.get("/lag/{group}", response_model=ConsumerGroupLagResponse)
async def get_group_lag(
    group: str,
    kafka_service: KafkaService = Depends(get_kafka_service),
) -> ConsumerGroupLagResponse:
    lag_payload = await kafka_service.get_cached_group_lag(group)
    if lag_payload is None:
        raise HTTPException(status_code=404, detail=f"Lag data for group '{group}' not found in cache")
    return lag_payload
