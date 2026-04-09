from datetime import datetime

from pydantic import BaseModel


class WorkerHealth(BaseModel):
    last_success: datetime | None = None
    last_error: str | None = None


class HealthResponse(BaseModel):
    status: str
    redis: bool
    workers: dict[str, WorkerHealth]
    timestamp: datetime
