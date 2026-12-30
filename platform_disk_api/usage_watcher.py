from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Iterable
from contextlib import aclosing
from dataclasses import dataclass
from datetime import datetime

from apolo_kube_client import (
    KubeClient,
    KubeClientSelector,
    KubeClientUnauthorized,
    ResourceGone,
    V1Pod,
)
from neuro_logging import init_logging, new_trace_cm, setup_sentry

from platform_disk_api.config import DiskUsageWatcherConfig
from platform_disk_api.config_factory import EnvironConfigFactory
from platform_disk_api.service import DiskNotFound, Service
from platform_disk_api.utils import utc_now


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PVCVolumeMetrics:
    namespace: str
    pvc_name: str
    used_bytes: int


async def update_last_used(
    service: Service, pvc_names: Iterable[tuple[str, str]], time: datetime
) -> None:
    for namespace, pvc_name in pvc_names:
        try:
            await service.mark_disk_usage(namespace, pvc_name, time)
        except DiskNotFound:
            pass


async def get_pvc_volumes_metrics(
    kube_client: KubeClient,
) -> AsyncGenerator[PVCVolumeMetrics]:
    node_list = await kube_client.core_v1.node.get_list()
    for node in node_list.items:
        try:
            assert node.metadata.name is not None
            stats = await kube_client.core_v1.node.get_stats_summary(node.metadata.name)
        except Exception as exc:
            logger.exception(
                "Failed to get stats for node %s: %s", node.metadata.name, exc
            )
            continue

        for pod in stats.pods:
            for volume in pod.volume:
                if volume.pvc_ref is None:
                    continue
                try:
                    yield PVCVolumeMetrics(
                        namespace=pod.pod_ref.namespace,
                        pvc_name=volume.pvc_ref.name,
                        used_bytes=volume.used_bytes,
                    )
                except KeyError:
                    pass


async def _pause_before_retry(delay: int) -> int:
    await asyncio.sleep(delay)
    return min(delay * 2, 60)


def _pod_pvcs(pod: V1Pod) -> set[tuple[str, str]]:
    assert pod.spec is not None
    pvcs = set()
    for volume in pod.spec.volumes:
        if volume.persistent_volume_claim:
            assert pod.metadata.namespace
            pvcs.add(
                (pod.metadata.namespace, volume.persistent_volume_claim.claim_name)
            )
    return pvcs


async def _list_pod_pvcs(
    kube_client: KubeClient,
) -> tuple[set[tuple[str, str]], str | None, datetime]:
    pod_list = await kube_client.core_v1.pod.get_list(all_namespaces=True)
    now = utc_now()
    namespace_pvcs = set()
    for pod in pod_list.items:
        namespace_pvcs.update(_pod_pvcs(pod))
    return namespace_pvcs, pod_list.metadata.resource_version, now


async def _list_disk_usage(service: Service, kube_client: KubeClient) -> str | None:
    async with new_trace_cm(name="watch_disk_usage_start"):
        namespace_pvcs, resource_version, now = await _list_pod_pvcs(kube_client)
        await update_last_used(service, namespace_pvcs, now)
        return resource_version


async def watch_disk_usage(service: Service) -> None:
    resource_version: str | None = None
    kube_client = service._kube_client_selector.host_client
    retry_delay = 1
    while True:
        try:
            if resource_version is None:
                resource_version = await _list_disk_usage(service, kube_client)

            watch = kube_client.core_v1.pod.watch(
                all_namespaces=True, resource_version=resource_version
            )
            async with aclosing(watch.stream()) as event_stream:
                async for event in event_stream:
                    async with new_trace_cm(name="watch_disk_usage"):
                        await update_last_used(
                            service, _pod_pvcs(event.object), utc_now()
                        )
                    retry_delay = 1
            logger.info("Pod watch stream stopped")
            resource_version = None
        except asyncio.CancelledError:
            raise
        except ResourceGone:
            resource_version = None
        except KubeClientUnauthorized:
            logger.info("Kube client unauthorized")
        except Exception:
            resource_version = None
            logger.exception("Failed to update disk usage")
        retry_delay = await _pause_before_retry(retry_delay)


async def watch_used_bytes(service: Service, check_interval: float = 60) -> None:
    kube_client = service._kube_client_selector.host_client
    retry_delay = 1
    while True:
        try:
            async with new_trace_cm(name="watch_used_bytes"):
                async with aclosing(get_pvc_volumes_metrics(kube_client)) as stat_agen:
                    async for stat in stat_agen:
                        try:
                            await service.update_disk_used_bytes(
                                stat.namespace, stat.pvc_name, stat.used_bytes
                            )
                        except DiskNotFound:
                            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Failed to update used bytes")
            retry_delay = await _pause_before_retry(retry_delay)
        else:
            retry_delay = 1
            await asyncio.sleep(check_interval)


async def watch_lifespan_ended(service: Service, check_interval: float = 600) -> None:
    retry_delay = 1
    while True:
        try:
            async with new_trace_cm(name="watch_lifespan_ended"):
                for disk in await service.get_all_disks():
                    if disk.life_span is None:
                        continue
                    lifespan_start = disk.last_usage or disk.created_at
                    if lifespan_start + disk.life_span < utc_now():
                        await service.remove_disk(disk)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Failed to check lifespan")
            retry_delay = await _pause_before_retry(retry_delay)
        else:
            retry_delay = 1
            await asyncio.sleep(check_interval)


async def async_main(config: DiskUsageWatcherConfig) -> None:
    async with KubeClientSelector(config=config.kube) as kube_client_selector:
        # We are not going to create disks using this service
        # instance, so its safe to provide invalid storage
        # class name
        service = Service(kube_client_selector, "fake invalid value")
        async with asyncio.TaskGroup() as tg:
            tg.create_task(watch_disk_usage(service))
            tg.create_task(watch_lifespan_ended(service))
            tg.create_task(watch_used_bytes(service))


def main() -> None:  # pragma: no coverage
    init_logging()
    config = EnvironConfigFactory().create_disk_usage_watcher()
    logging.info("Loaded config: %r", config)
    setup_sentry()
    asyncio.run(async_main(config))
