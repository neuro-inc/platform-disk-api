from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from unittest.mock import Mock, create_autospec

import pytest
from aiohttp import web
from apolo_kube_client import KubeConfig
from jose import jwt
from pytest_aiohttp.plugin import AiohttpClient, AiohttpServer

from platform_disk_api.api import create_app
from platform_disk_api.config import (
    AuthConfig,
    Config,
    CORSConfig,
    DiskConfig,
    ServerConfig,
)
from platform_disk_api.service import Disk, Service


DISK = Disk(
    id="disk-1",
    storage=1,
    owner="alice",
    project_name="alice",
    org_name="org",
    name=None,
    status=Disk.Status.READY,
    created_at=datetime(2026, 1, 1, tzinfo=UTC),
    last_usage=None,
    life_span=None,
    used_bytes=None,
)
DISK_PATH = "/api/v1/disk"
LEGACY_DISK = replace(DISK, id="disk-legacy", org_name="")
CALLER_HEADERS = {
    "Authorization": f"Bearer {jwt.encode({'identity': 'alice'}, 'test')}"
}
SERVICE_AUTHORIZATION = "Bearer service-token"


@dataclass
class PermissionBackend:
    expected: dict[str, str] = field(default_factory=dict)
    auth_status: int = 200
    check_status: int = 200
    listing_status: int = 200
    evaluated: bool = True
    malformed: bool = False
    grants: list[dict[str, str]] = field(default_factory=list)
    calls: list[str] = field(default_factory=list)

    async def authenticate(self, request: web.Request) -> web.Response:
        self.calls.append("authenticate")
        assert request.headers["Authorization"] == CALLER_HEADERS["Authorization"]
        return web.json_response({"name": "alice"}, status=self.auth_status)

    async def check(self, request: web.Request) -> web.Response:
        self.calls.append(request.path)
        assert request.headers["Authorization"] == SERVICE_AUTHORIZATION
        assert await request.json() == [self.expected]
        missing = [self.expected] if self.check_status == 403 else []
        headers = {"X-Apolo-Permissions-Evaluated": "true"} if self.evaluated else {}
        payload = {"missing": missing} if not self.malformed else {"invalid": []}
        return web.json_response(payload, headers=headers, status=self.check_status)

    async def list_admin(self, request: web.Request) -> web.Response:
        self.calls.append("admin listing")
        assert request.headers["Authorization"] == SERVICE_AUTHORIZATION
        return web.json_response(
            {"permissions": self.grants}, status=self.listing_status
        )

    async def list_auth(self, request: web.Request) -> web.Response:
        self.calls.append("auth listing")
        assert request.headers["Authorization"] == SERVICE_AUTHORIZATION
        assert request.query["uri"] == "disk://default"
        tree: dict[str, object] = {"action": "read", "children": {}}
        for segment in (DISK.id, "alice", "org"):
            tree = {"action": "deny", "children": {segment: tree}}
        return web.json_response({"path": "/default", **tree})


@pytest.fixture
def backend() -> PermissionBackend:
    return PermissionBackend()


@pytest.fixture
def disk_service(monkeypatch: pytest.MonkeyPatch) -> Mock:
    service = create_autospec(Service, instance=True)
    service.resolve_disk.return_value = DISK
    service.get_project_disks.return_value = [
        DISK,
        replace(DISK, id="disk-10"),
        replace(DISK, id="shared-disk", owner="bob"),
        LEGACY_DISK,
    ]
    service.create_disk.return_value = DISK
    monkeypatch.setattr("platform_disk_api.api.Service", Mock(return_value=service))
    return service


@pytest.fixture
async def config(aiohttp_server: AiohttpServer, backend: PermissionBackend) -> Config:
    upstream = web.Application()
    upstream.router.add_get("/api/v1/users/alice", backend.authenticate)
    upstream.router.add_post("/api/v1/users/alice/permissions/check", backend.check)
    upstream.router.add_get("/api/v1/users/alice/permissions/tree", backend.list_auth)
    upstream.router.add_post(
        "/apis/admin/v1/users/alice/permissions/check", backend.check
    )
    upstream.router.add_get(
        "/apis/admin/v1/users/alice/permissions", backend.list_admin
    )
    server = await aiohttp_server(upstream)
    return Config(
        server=ServerConfig(),
        platform_auth=AuthConfig(url=server.make_url("/"), token="service-token"),
        kube=KubeConfig(endpoint_url="http://localhost:1"),
        cors=CORSConfig(),
        disk=DiskConfig(storage_limit_per_project=100),
        cluster_name="default",
        platform_admin_url=server.make_url("/apis/admin/v1"),
    )


@pytest.mark.parametrize(
    ("method", "action", "suffix", "success"),
    [
        ("POST", "write", "", 201),
        ("GET", "read", "/disk-1", 200),
        ("DELETE", "write", "/disk-1", 204),
    ],
)
@pytest.mark.parametrize("admin_enabled", [False, True])
@pytest.mark.parametrize("allowed", [False, True])
async def test_disk_checks(
    aiohttp_client: AiohttpClient,
    config: Config,
    backend: PermissionBackend,
    disk_service: Mock,
    method: str,
    action: str,
    suffix: str,
    success: int,
    admin_enabled: bool,
    allowed: bool,
) -> None:
    if not admin_enabled:
        config = replace(config, platform_admin_url=None)
    client = await aiohttp_client(await create_app(config))
    backend.expected = {"uri": f"disk://default/org/alice{suffix}", "action": action}
    backend.check_status = 200 if allowed else 403
    payload = {"org_name": "org", "project_name": "alice", "storage": 1}
    async with client.request(
        method,
        f"{DISK_PATH}{suffix}",
        headers=CALLER_HEADERS,
        params={"org_name": "org", "project_name": "alice"},
        json=payload if method == "POST" else None,
    ) as response:
        assert response.status == (success if allowed else 403)
        if not allowed:
            assert await response.json() == {"missing": [backend.expected]}
            disk_service.create_disk.assert_not_awaited()
            disk_service.remove_disk.assert_not_awaited()

    prefix = "/apis/admin/v1" if admin_enabled else "/api/v1"
    assert backend.calls == ["authenticate", f"{prefix}/users/alice/permissions/check"]


async def test_admin_denial_preserves_canonical_uri(
    aiohttp_client: AiohttpClient,
    config: Config,
    backend: PermissionBackend,
    disk_service: Mock,
) -> None:
    disk_service.resolve_disk.return_value = LEGACY_DISK
    backend.expected = {"uri": "disk://default/alice/disk-legacy", "action": "read"}
    backend.check_status = 403
    client = await aiohttp_client(await create_app(config))
    async with client.get(
        f"{DISK_PATH}/disk-legacy",
        headers=CALLER_HEADERS,
        params={"org_name": "org", "project_name": "alice"},
    ) as response:
        assert response.status == 403
        assert await response.json() == {"missing": [backend.expected]}


@pytest.mark.parametrize(
    ("grants", "expected_disks"),
    [
        ([("disk://default/org/alice/disk-1", "read")], ["disk-1"]),
        ([("disk://default/alice", "read")], []),
        ([("disk://default/org", "write")], ["disk-1", "disk-10", "shared-disk"]),
        (
            [("disk://default", "read")],
            ["disk-1", "disk-10", "shared-disk", "disk-legacy"],
        ),
        ([("disk:", "manage")], ["disk-1", "disk-10", "shared-disk", "disk-legacy"]),
        (
            [
                ("disk://default/org", "list"),
                ("disk://other/org", "manage"),
                ("job://default/org", "manage"),
                ("disk://default/org/alice-other", "read"),
            ],
            [],
        ),
    ],
)
async def test_admin_lists_only_readable_disks(
    aiohttp_client: AiohttpClient,
    config: Config,
    backend: PermissionBackend,
    disk_service: Mock,
    grants: list[tuple[str, str]],
    expected_disks: list[str],
) -> None:
    backend.grants = [{"uri": uri, "action": action} for uri, action in grants]
    client = await aiohttp_client(await create_app(config))
    async with client.get(
        DISK_PATH,
        headers=CALLER_HEADERS,
        params={"org_name": "org", "project_name": "alice"},
    ) as response:
        assert response.status == 200
        assert [disk["id"] for disk in await response.json()] == expected_disks
    assert backend.calls == ["authenticate", "admin listing"]


async def test_auth_lists_only_readable_disks(
    aiohttp_client: AiohttpClient,
    config: Config,
    backend: PermissionBackend,
    disk_service: Mock,
) -> None:
    client = await aiohttp_client(
        await create_app(replace(config, platform_admin_url=None))
    )
    async with client.get(
        DISK_PATH,
        headers=CALLER_HEADERS,
        params={"org_name": "org", "project_name": "alice"},
    ) as response:
        assert response.status == 200
        assert [disk["id"] for disk in await response.json()] == ["disk-1"]
    assert backend.calls == ["authenticate", "auth listing"]


@pytest.mark.parametrize("suffix", ["", "/disk-1"])
async def test_auth_rejects_token_before_admin(
    aiohttp_client: AiohttpClient,
    config: Config,
    backend: PermissionBackend,
    disk_service: Mock,
    suffix: str,
) -> None:
    backend.auth_status = 401
    client = await aiohttp_client(await create_app(config))
    async with client.get(
        f"{DISK_PATH}{suffix}",
        headers=CALLER_HEADERS,
        params={"org_name": "org", "project_name": "alice"},
    ) as response:
        assert response.status == 401
    assert backend.calls == ["authenticate"]


@pytest.mark.parametrize(
    ("status", "malformed"), [(403, False), (200, True), (503, False)]
)
async def test_admin_check_error_returns_bad_gateway(
    aiohttp_client: AiohttpClient,
    config: Config,
    backend: PermissionBackend,
    disk_service: Mock,
    status: int,
    malformed: bool,
) -> None:
    backend.expected = {"uri": "disk://default/org/alice/disk-1", "action": "write"}
    backend.check_status = status
    backend.malformed = malformed
    backend.evaluated = False
    client = await aiohttp_client(await create_app(config))
    async with client.delete(
        f"{DISK_PATH}/disk-1",
        headers=CALLER_HEADERS,
        params={"org_name": "org", "project_name": "alice"},
    ) as response:
        assert response.status == 502
    disk_service.remove_disk.assert_not_awaited()
    assert backend.calls == [
        "authenticate",
        "/apis/admin/v1/users/alice/permissions/check",
    ]


@pytest.mark.parametrize(
    ("status", "grant_uri"),
    [(403, "disk:"), (200, "disk:?query"), (200, "disk:#fragment")],
)
async def test_admin_listing_error_returns_bad_gateway(
    aiohttp_client: AiohttpClient,
    config: Config,
    backend: PermissionBackend,
    disk_service: Mock,
    status: int,
    grant_uri: str,
) -> None:
    backend.listing_status = status
    backend.grants = [{"uri": grant_uri, "action": "read"}]
    client = await aiohttp_client(await create_app(config))
    async with client.get(
        DISK_PATH,
        headers=CALLER_HEADERS,
        params={"org_name": "org", "project_name": "alice"},
    ) as response:
        assert response.status == 502
    disk_service.get_project_disks.assert_not_awaited()
    assert backend.calls == ["authenticate", "admin listing"]
