from datetime import datetime, timezone

from app.services.kafka_service import KafkaService
from app.services.kubernetes_service import KubernetesService
from app.models.metrics import PlatformMetricsResponse


class MetricsService:
    def __init__(self, kubernetes_service: KubernetesService, kafka_service: KafkaService) -> None:
        self._kubernetes_service = kubernetes_service
        self._kafka_service = kafka_service

    async def get_platform_metrics(self) -> PlatformMetricsResponse:
        pods_payload = await self._kubernetes_service.get_cached_pods()
        nodes_payload = await self._kubernetes_service.get_cached_nodes()
        deployments_payload = await self._kubernetes_service.get_cached_deployments()
        groups_payload = await self._kafka_service.get_cached_groups()

        pod_count = len(pods_payload.items) if pods_payload else 0
        node_count = len(nodes_payload.items) if nodes_payload else 0
        deployment_count = len(deployments_payload.items) if deployments_payload else 0
        group_count = len(groups_payload.groups) if groups_payload else 0
        total_lag = await self._kafka_service.get_total_cached_lag()

        return PlatformMetricsResponse(
            kubernetes_pod_count=pod_count,
            kubernetes_node_count=node_count,
            kubernetes_deployment_count=deployment_count,
            kafka_group_count=group_count,
            total_kafka_lag=total_lag,
            generated_at=datetime.now(timezone.utc),
            source="redis",
        )
