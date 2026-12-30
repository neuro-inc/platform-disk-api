import asyncio
import gc
import logging
import weakref
from collections.abc import AsyncGenerator, Callable, Coroutine
from datetime import datetime
from typing import Any
from unittest.mock import ANY, AsyncMock, Mock, call

import pytest
from apolo_kube_client import KubeClientUnauthorized, ResourceGone

from platform_disk_api.service import Service
from platform_disk_api.usage_watcher import (
    _list_disk_usage,
    watch_disk_usage,
    watch_lifespan_ended,
    watch_used_bytes,
)


@pytest.fixture
def sleep(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    return sleep


@pytest.mark.parametrize("error", [RuntimeError, ResourceGone, KubeClientUnauthorized])
async def test_failed_reads_back_off(sleep: AsyncMock, error: type[Exception]) -> None:
    service = Mock()
    pods = service._kube_client_selector.host_client.core_v1.pod
    delays = [1, 2, 4, 8, 16, 32, 60, 60]
    pods.get_list = AsyncMock(
        side_effect=[error] * len(delays) + [asyncio.CancelledError]
    )

    with pytest.raises(asyncio.CancelledError):
        await watch_disk_usage(service)

    assert pods.get_list.await_count == len(delays) + 1
    assert sleep.await_args_list == [call(delay) for delay in delays]
    pods.watch.assert_not_called()


async def test_stopped_stream_relists_after_pause(
    sleep: AsyncMock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="platform_disk_api.usage_watcher")
    service = Mock()
    pods = service._kube_client_selector.host_client.core_v1.pod
    versions = ["10", "20", "30"]
    pods.get_list = AsyncMock(
        side_effect=[
            Mock(items=[], metadata=Mock(resource_version=v)) for v in versions
        ]
    )

    async def stream() -> AsyncGenerator[Mock]:
        if pods.watch.call_count == 3:
            yield Mock(**{"object.spec.volumes": []})

    pods.watch.return_value.stream.side_effect = stream
    sleep.side_effect = [None, None, asyncio.CancelledError]

    with pytest.raises(asyncio.CancelledError):
        await watch_disk_usage(service)

    assert sleep.await_args_list == [call(1), call(2), call(1)]
    assert caplog.messages.count("Pod watch stream stopped") == 3
    assert pods.get_list.await_count == 3
    assert pods.watch.call_args_list == [
        call(all_namespaces=True, resource_version=v) for v in versions
    ]


async def test_failing_watch_event_grows_pause(sleep: AsyncMock) -> None:
    service = Mock()
    service.mark_disk_usage = AsyncMock(side_effect=RuntimeError)
    pods = service._kube_client_selector.host_client.core_v1.pod
    pod = Mock(metadata=Mock(namespace="ns"))
    pod.spec.volumes = [Mock(persistent_volume_claim=Mock(claim_name="claim"))]
    pods.get_list = AsyncMock(
        side_effect=[
            Mock(items=items, metadata=Mock(resource_version="10"))
            for items in ([], [], [pod], [pod])
        ]
    )

    async def stream() -> AsyncGenerator[Mock]:
        yield Mock(object=pod)

    pods.watch.return_value.stream.side_effect = stream
    sleep.side_effect = [None, None, None, asyncio.CancelledError]

    with pytest.raises(asyncio.CancelledError):
        await watch_disk_usage(service)

    assert sleep.await_args_list == [call(1), call(2), call(4), call(8)]
    assert pods.get_list.await_args_list == [call(all_namespaces=True)] * 4
    assert pods.watch.call_count == 2
    assert service.mark_disk_usage.await_args_list == [call("ns", "claim", ANY)] * 4


async def test_watch_event_marks_claim_of_event(sleep: AsyncMock) -> None:
    service = Mock()
    service.mark_disk_usage = AsyncMock()
    pods = service._kube_client_selector.host_client.core_v1.pod
    pods.get_list = AsyncMock(return_value=Mock(items=[]))
    pod = Mock(metadata=Mock(namespace="ns"))
    pod.spec.volumes = [Mock(persistent_volume_claim=Mock(claim_name="claim"))]

    async def stream() -> AsyncGenerator[Mock]:
        yield Mock(object=pod)

    pods.watch.return_value.stream.side_effect = stream
    sleep.side_effect = asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await watch_disk_usage(service)

    service.mark_disk_usage.assert_awaited_once_with("ns", "claim", ANY)


async def test_pod_list_released_before_mark_disk_usage() -> None:
    service = Mock()
    kube_client = Mock()
    reference: weakref.ReferenceType[Mock]

    async def get_list(*, all_namespaces: bool) -> Mock:
        nonlocal reference
        volume = Mock(persistent_volume_claim=Mock(claim_name="claim"))
        pod = Mock(metadata=Mock(namespace="ns"))
        pod.spec.volumes = [volume]
        pod_list = Mock(items=[pod], metadata=Mock(resource_version="10"))
        reference = weakref.ref(pod_list)
        return pod_list

    async def mark_disk_usage(namespace: str, pvc_name: str, time: datetime) -> None:
        gc.collect()
        assert reference() is None
        assert (namespace, pvc_name) == ("ns", "claim")

    kube_client.core_v1.pod.get_list = get_list
    service.mark_disk_usage = AsyncMock(side_effect=mark_disk_usage)

    assert await _list_disk_usage(service, kube_client) == "10"
    service.mark_disk_usage.assert_awaited_once()


async def test_pod_list_released_during_watch(sleep: AsyncMock) -> None:
    service = Mock()
    pods = service._kube_client_selector.host_client.core_v1.pod
    reference: weakref.ReferenceType[Mock]
    released = False

    async def get_list(*, all_namespaces: bool) -> Mock:
        nonlocal reference
        pod_list = Mock(items=[], metadata=Mock(resource_version="10"))
        reference = weakref.ref(pod_list)
        return pod_list

    async def stream() -> AsyncGenerator[Mock]:
        nonlocal released
        gc.collect()
        released = reference() is None
        yield Mock(**{"object.spec.volumes": []})

    pods.get_list = get_list
    pods.watch.return_value.stream.side_effect = stream
    sleep.side_effect = asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await watch_disk_usage(service)

    assert released


@pytest.mark.parametrize("watcher", [watch_used_bytes, watch_lifespan_ended])
async def test_polling_pauses_after_failure(
    sleep: AsyncMock, watcher: Callable[[Service, float], Coroutine[Any, Any, None]]
) -> None:
    service = Mock()
    result = Mock(items=[]) if watcher is watch_used_bytes else ()
    read = AsyncMock(
        side_effect=[
            RuntimeError,
            RuntimeError,
            result,
            RuntimeError,
            asyncio.CancelledError,
        ]
    )
    if watcher is watch_used_bytes:
        service._kube_client_selector.host_client.core_v1.node.get_list = read
    else:
        service.get_all_disks = read

    with pytest.raises(asyncio.CancelledError):
        await watcher(service, 0.1)

    assert sleep.await_args_list == [call(1), call(2), call(0.1), call(1)]


@pytest.mark.parametrize(
    "watcher", [watch_disk_usage, watch_used_bytes, watch_lifespan_ended]
)
async def test_cancel_stops_watcher(
    sleep: AsyncMock, watcher: Callable[[Service], Coroutine[Any, Any, None]]
) -> None:
    service = Mock()
    core = service._kube_client_selector.host_client.core_v1
    read = AsyncMock(side_effect=RuntimeError)
    core.pod.get_list = core.node.get_list = service.get_all_disks = read
    paused = asyncio.Event()

    async def pause(delay: float) -> None:
        paused.set()
        await asyncio.Future[None]()

    sleep.side_effect = pause
    task = asyncio.create_task(watcher(service))
    await paused.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert read.await_count == 1
