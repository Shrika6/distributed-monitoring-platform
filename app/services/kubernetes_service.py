import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

from kubernetes import client as k8s_client
from kubernetes import config as k8s_config
from kubernetes.config.config_exception import ConfigException

from app.cache.redis_client import RedisCache
from app.core.config import Settings
from app.core.retry import run_with_retry
from app.models.kubernetes import (
    DeploymentListResponse,
    DeploymentMetric,
    NodeListResponse,
    NodeMetric,
    PodListResponse,
    PodMetric,
)

logger = logging.getLogger(__name__)


class KubernetesService:
    PODS_CACHE_KEY = "k8s:pods"
    POD_CACHE_PREFIX = "k8s:pod:"
    NODES_CACHE_KEY = "k8s:nodes"
    DEPLOYMENTS_CACHE_KEY = "k8s:deployments"

    def __init__(self, settings: Settings, cache: RedisCache) -> None:
        self._settings = settings
        self._cache = cache
        self._core_api: k8s_client.CoreV1Api | None = None
        self._apps_api: k8s_client.AppsV1Api | None = None
        self._bootstrap_lock = asyncio.Lock()

    async def _ensure_client(self) -> None:
        if self._core_api is not None and self._apps_api is not None:
            return

        async with self._bootstrap_lock:
            if self._core_api is not None and self._apps_api is not None:
                return

            def load_clients() -> tuple[k8s_client.CoreV1Api, k8s_client.AppsV1Api]:
                try:
                    k8s_config.load_kube_config()
                    logger.info("Kubernetes client configured using kubeconfig")
                except ConfigException:
                    k8s_config.load_incluster_config()
                    logger.info("Kubernetes client configured using in-cluster config")
                return k8s_client.CoreV1Api(), k8s_client.AppsV1Api()

            self._core_api, self._apps_api = await asyncio.to_thread(load_clients)

    async def _fetch_live_pods(self) -> list[PodMetric]:
        await self._ensure_client()

        def list_pods() -> list[Any]:
            assert self._core_api is not None
            timeout = self._settings.k8s_request_timeout_seconds
            namespace = self._settings.k8s_namespace

            if namespace:
                response = self._core_api.list_namespaced_pod(
                    namespace=namespace,
                    _request_timeout=timeout,
                )
            else:
                response = self._core_api.list_pod_for_all_namespaces(_request_timeout=timeout)

            return list(response.items)

        pod_objects = await asyncio.to_thread(list_pods)
        now = datetime.now(timezone.utc)

        pods: list[PodMetric] = []
        for pod in pod_objects:
            restart_count = 0
            statuses = pod.status.container_statuses or []
            for status in statuses:
                restart_count += status.restart_count

            pods.append(
                PodMetric(
                    name=pod.metadata.name,
                    namespace=pod.metadata.namespace,
                    phase=pod.status.phase or "Unknown",
                    restart_count=restart_count,
                    node_name=pod.spec.node_name,
                    updated_at=now,
                )
            )

        return pods

    async def _fetch_live_nodes(self) -> list[NodeMetric]:
        await self._ensure_client()

        def list_nodes() -> list[Any]:
            assert self._core_api is not None
            timeout = self._settings.k8s_request_timeout_seconds
            response = self._core_api.list_node(_request_timeout=timeout)
            return list(response.items)

        node_objects = await asyncio.to_thread(list_nodes)
        now = datetime.now(timezone.utc)

        nodes: list[NodeMetric] = []
        for node in node_objects:
            conditions = node.status.conditions or []
            ready = any(cond.type == "Ready" and cond.status == "True" for cond in conditions)
            nodes.append(
                NodeMetric(
                    name=node.metadata.name,
                    ready=ready,
                    unschedulable=bool(node.spec.unschedulable),
                    kubelet_version=getattr(node.status.node_info, "kubelet_version", None),
                    updated_at=now,
                )
            )

        return nodes

    async def _fetch_live_deployments(self) -> list[DeploymentMetric]:
        await self._ensure_client()

        def list_deployments() -> list[Any]:
            assert self._apps_api is not None
            timeout = self._settings.k8s_request_timeout_seconds
            namespace = self._settings.k8s_namespace

            if namespace:
                response = self._apps_api.list_namespaced_deployment(
                    namespace=namespace,
                    _request_timeout=timeout,
                )
            else:
                response = self._apps_api.list_deployment_for_all_namespaces(
                    _request_timeout=timeout,
                )

            return list(response.items)

        deployment_objects = await asyncio.to_thread(list_deployments)
        now = datetime.now(timezone.utc)

        deployments: list[DeploymentMetric] = []
        for deployment in deployment_objects:
            desired = int(deployment.spec.replicas or 0)
            available = int(deployment.status.available_replicas or 0)
            unavailable = int(deployment.status.unavailable_replicas or max(desired - available, 0))

            deployments.append(
                DeploymentMetric(
                    name=deployment.metadata.name,
                    namespace=deployment.metadata.namespace,
                    desired_replicas=desired,
                    available_replicas=available,
                    unavailable_replicas=unavailable,
                    updated_at=now,
                )
            )

        return deployments

    async def refresh_cluster_cache(self) -> None:
        async def operation() -> tuple[list[PodMetric], list[NodeMetric], list[DeploymentMetric]]:
            pods = await self._fetch_live_pods()
            nodes = await self._fetch_live_nodes()
            deployments = await self._fetch_live_deployments()
            return pods, nodes, deployments

        pods, nodes, deployments = await run_with_retry(
            action_name="k8s_cluster_fetch",
            operation=operation,
            timeout_seconds=self._settings.k8s_request_timeout_seconds,
        )

        cached_at = datetime.now(timezone.utc)
        await self._cache.set_json(
            self.PODS_CACHE_KEY,
            {
                "items": [pod.model_dump(mode="json") for pod in pods],
                "cached_at": cached_at.isoformat(),
                "source": "redis",
            },
        )

        await self._cache.set_json(
            self.NODES_CACHE_KEY,
            {
                "items": [node.model_dump(mode="json") for node in nodes],
                "cached_at": cached_at.isoformat(),
                "source": "redis",
            },
        )

        await self._cache.set_json(
            self.DEPLOYMENTS_CACHE_KEY,
            {
                "items": [deployment.model_dump(mode="json") for deployment in deployments],
                "cached_at": cached_at.isoformat(),
                "source": "redis",
            },
        )

        for pod in pods:
            pod_payload = pod.model_dump(mode="json")
            await self._cache.set_json(f"{self.POD_CACHE_PREFIX}{pod.name}", pod_payload)

        logger.info(
            "Cached Kubernetes metrics: pods=%d, nodes=%d, deployments=%d",
            len(pods),
            len(nodes),
            len(deployments),
        )

    async def refresh_pod_cache(self) -> None:
        await self.refresh_cluster_cache()

    async def get_cached_pods(self) -> PodListResponse | None:
        payload = await self._cache.get_json(self.PODS_CACHE_KEY)
        if payload is None:
            return None

        return PodListResponse.model_validate(payload)

    async def get_cached_pod(self, name: str) -> PodMetric | None:
        payload = await self._cache.get_json(f"{self.POD_CACHE_PREFIX}{name}")
        if payload is not None:
            return PodMetric.model_validate(payload)

        pods_data = await self.get_cached_pods()
        if pods_data is None:
            return None

        for pod in pods_data.items:
            if pod.name == name:
                return pod

        return None

    async def get_cached_nodes(self) -> NodeListResponse | None:
        payload = await self._cache.get_json(self.NODES_CACHE_KEY)
        if payload is None:
            return None

        return NodeListResponse.model_validate(payload)

    async def get_cached_deployments(self) -> DeploymentListResponse | None:
        payload = await self._cache.get_json(self.DEPLOYMENTS_CACHE_KEY)
        if payload is None:
            return None

        return DeploymentListResponse.model_validate(payload)
