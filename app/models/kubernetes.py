from datetime import datetime

from pydantic import BaseModel, Field


class PodMetric(BaseModel):
    name: str
    namespace: str
    phase: str
    restart_count: int = Field(ge=0)
    node_name: str | None = None
    updated_at: datetime


class PodListResponse(BaseModel):
    items: list[PodMetric]
    source: str = "redis"
    cached_at: datetime


class NodeMetric(BaseModel):
    name: str
    ready: bool
    unschedulable: bool
    kubelet_version: str | None = None
    updated_at: datetime


class NodeListResponse(BaseModel):
    items: list[NodeMetric]
    source: str = "redis"
    cached_at: datetime


class DeploymentMetric(BaseModel):
    name: str
    namespace: str
    desired_replicas: int = Field(ge=0)
    available_replicas: int = Field(ge=0)
    unavailable_replicas: int = Field(ge=0)
    updated_at: datetime


class DeploymentListResponse(BaseModel):
    items: list[DeploymentMetric]
    source: str = "redis"
    cached_at: datetime
