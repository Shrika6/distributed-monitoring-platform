from datetime import datetime

from pydantic import BaseModel, Field


class PartitionLag(BaseModel):
    topic: str
    partition: int
    committed_offset: int
    latest_offset: int
    lag: int = Field(ge=0)


class ConsumerGroupLagResponse(BaseModel):
    group: str
    partitions: list[PartitionLag]
    total_lag: int = Field(ge=0)
    cached_at: datetime
    source: str = "redis"


class ConsumerGroupsResponse(BaseModel):
    groups: list[str]
    cached_at: datetime
    source: str = "redis"
