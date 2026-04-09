from fastapi import APIRouter, Depends, HTTPException

from app.models.kubernetes import (
    DeploymentListResponse,
    NodeListResponse,
    PodListResponse,
    PodMetric,
)
from app.routes.dependencies import get_kubernetes_service
from app.services.kubernetes_service import KubernetesService

router = APIRouter(prefix="/k8s", tags=["kubernetes"])


@router.get("/pods", response_model=PodListResponse)
async def list_pods(
    kubernetes_service: KubernetesService = Depends(get_kubernetes_service),
) -> PodListResponse:
    pods = await kubernetes_service.get_cached_pods()
    if pods is None:
        raise HTTPException(
            status_code=503,
            detail="Kubernetes pod metrics are not in cache yet. Wait for the worker refresh.",
        )
    return pods


@router.get("/pods/{name}", response_model=PodMetric)
async def get_pod(
    name: str,
    kubernetes_service: KubernetesService = Depends(get_kubernetes_service),
) -> PodMetric:
    pod = await kubernetes_service.get_cached_pod(name)
    if pod is None:
        raise HTTPException(status_code=404, detail=f"Pod '{name}' not found in cache")
    return pod


@router.get("/nodes", response_model=NodeListResponse)
async def list_nodes(
    kubernetes_service: KubernetesService = Depends(get_kubernetes_service),
) -> NodeListResponse:
    nodes = await kubernetes_service.get_cached_nodes()
    if nodes is None:
        raise HTTPException(
            status_code=503,
            detail="Kubernetes node metrics are not in cache yet. Wait for the worker refresh.",
        )
    return nodes


@router.get("/deployments", response_model=DeploymentListResponse)
async def list_deployments(
    kubernetes_service: KubernetesService = Depends(get_kubernetes_service),
) -> DeploymentListResponse:
    deployments = await kubernetes_service.get_cached_deployments()
    if deployments is None:
        raise HTTPException(
            status_code=503,
            detail="Kubernetes deployment metrics are not in cache yet. Wait for the worker refresh.",
        )
    return deployments
