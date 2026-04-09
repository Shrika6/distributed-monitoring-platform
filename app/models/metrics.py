from datetime import datetime

from pydantic import BaseModel, Field


class PlatformMetricsResponse(BaseModel):
    kubernetes_pod_count: int = Field(ge=0)
    kubernetes_node_count: int = Field(ge=0)
    kubernetes_deployment_count: int = Field(ge=0)
    kafka_group_count: int = Field(ge=0)
    total_kafka_lag: int = Field(ge=0)
    generated_at: datetime
    source: str = "redis"
