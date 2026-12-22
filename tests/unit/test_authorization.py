import base64
import json
from dataclasses import replace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock, create_autospec

import pytest
from aiohttp import web
from aiohttp.test_utils import make_mocked_request
from apolo_kube_client import KubeClient, KubeConfig
from neuro_admin_client import AdminClient, Permission as AdminPermission
from neuro_auth_client import (
    AuthClient,
    ClientAccessSubTreeView,
    ClientSubTreeViewRoot,
    Permission,
    User,
)
from neuro_auth_client.security import setup_security
from yarl import URL

from platform_disk_api import api
from platform_disk_api.admission_controller import api as admission
from platform_disk_api.config import (
    AuthConfig,
    Config,
    CORSConfig,
    DiskConfig,
    ServerConfig,
)
from platform_disk_api.service import (
    APOLO_ORG_LABEL,
    APOLO_PROJECT_LABEL,
    Service,
)

from .test_api_permissions import CALLER_HEADERS, DISK, DISK_PATH


QUERY = "?org_name=org&project_name=alpha"
BODY = {"org_name": "org", "project_name": "alpha", "storage": 1}
PROJECT = "disk://default/org/alpha"
LABELS = {APOLO_ORG_LABEL: "org", APOLO_PROJECT_LABEL: "alpha"}


@pytest.fixture
def config() -> Config:
    return Config(
        server=ServerConfig(),
        platform_auth=AuthConfig(url=URL("http://auth.invalid"), token="service-token"),
        kube=KubeConfig(endpoint_url="http://kube.invalid"),
        cors=CORSConfig(),
        disk=DiskConfig(storage_limit_per_project=100, k8s_storage_class="test"),
        cluster_name="default",
    )


@pytest.fixture
def service() -> Mock:
    mock = create_autospec(Service, instance=True)
    mock.resolve_disk.return_value = replace(DISK, project_name="alpha")
    mock.get_project_disks.return_value = []
    mock.create_disk.return_value = mock.resolve_disk.return_value
    mock.resolve_disk_from_vcluster.return_value = DISK.id
    return mock


async def request(
    app: web.Application,
    method: str,
    path: str,
    *,
    signed: bool = False,
    body: object = None,
) -> web.Response:
    payload = Mock()
    payload.readany = AsyncMock(side_effect=[json.dumps(body).encode(), b""])
    req = make_mocked_request(
        method,
        path,
        headers={
            "Content-Type": "application/json",
            **(CALLER_HEADERS if signed else {}),
        },
        app=app,
        payload=payload,
    )
    try:
        response = await app._handle(req)
    except web.HTTPException as exc:
        return exc
    assert isinstance(response, web.Response)
    return response


@pytest.fixture(params=["auth", "admin"])
async def app(
    config: Config, service: Mock, request: pytest.FixtureRequest
) -> web.Application:
    application = await api.create_app(config)
    auth = Mock(spec=AuthClient, is_anonymous_access_allowed=False)
    auth.get_user.return_value = User(name="alice")
    auth.get_missing_permissions.side_effect = lambda user, permissions: permissions
    await setup_security(application, auth)
    disks = application["disk_app"]
    disks["service"] = service
    disks["auth_client"] = auth
    if request.param == "admin":
        admin = Mock(spec=AdminClient)
        admin.get_missing_user_permissions.side_effect = lambda user, permissions: (
            permissions
        )
        disks[api.ADMIN_CLIENT_KEY] = admin
    application.freeze()
    return application


@pytest.mark.parametrize(
    ("method", "path", "status"),
    [
        ("GET", "/ping", 200),
        ("GET", "/api/v1/ping", 200),
        ("GET", "/api/v1/secured-ping", 401),
        ("HEAD", "/api/v1/secured-ping", 401),
        ("HEAD", DISK_PATH + QUERY, 401),
        ("HEAD", DISK_PATH + "/disk-1" + QUERY, 401),
        ("GET", DISK_PATH + QUERY, 401),
        ("POST", DISK_PATH, 401),
        ("GET", DISK_PATH + "/disk-1" + QUERY, 401),
        ("DELETE", DISK_PATH + "/disk-1" + QUERY, 401),
    ],
)
async def test_anonymous(
    app: web.Application, service: Mock, method: str, path: str, status: int
) -> None:
    response = await request(app, method, path, body=BODY)
    assert response.status == status
    service.get_project_disks.assert_not_awaited()
    service.create_disk.assert_not_awaited()
    service.remove_disk.assert_not_awaited()


def grant_project(app: web.Application, uri: str, action: str) -> None:
    grant = AdminPermission(uri, action)

    def missing(
        user: str, permissions: list[Permission | AdminPermission]
    ) -> list[Permission | AdminPermission]:
        assert user == "alice"
        return [
            item
            for item in permissions
            if str(item.uri) != uri or not grant.check_action_allowed(item.action)
        ]

    disks = app["disk_app"]
    if api.ADMIN_CLIENT_KEY in disks:
        disks[api.ADMIN_CLIENT_KEY].get_missing_user_permissions.side_effect = missing
    else:
        disks["auth_client"].get_missing_permissions.side_effect = missing


@pytest.mark.parametrize(
    ("uri", "action"),
    [
        (PROJECT, "read"),
        ("disk://other/org/alpha", "write"),
        ("disk://default/org/beta", "write"),
        ("disk://default/other/alpha", "write"),
    ],
)
async def test_project_grant(
    app: web.Application, service: Mock, uri: str, action: str
) -> None:
    grant_project(app, uri, action)
    path = DISK_PATH + "/disk-1" + QUERY
    response = await request(app, "GET", path, signed=True)
    assert response.status == (200 if uri == PROJECT else 403)
    response = await request(app, "DELETE", path, signed=True)
    assert response.status == 403
    response = await request(app, "POST", DISK_PATH, signed=True, body=BODY)
    assert response.status == 403
    service.create_disk.assert_not_awaited()
    service.remove_disk.assert_not_awaited()


async def test_create_body_scope(app: web.Application, service: Mock) -> None:
    grant_project(app, PROJECT, "write")
    response = await request(
        app,
        "POST",
        DISK_PATH + "?org_name=other&project_name=beta",
        signed=True,
        body=BODY,
    )
    assert response.status == 201
    service.create_disk.assert_awaited_once()
    disk_request, user = service.create_disk.await_args.args
    assert (disk_request.org_name, disk_request.project_name, user) == (
        "org",
        "alpha",
        "alice",
    )


@pytest.mark.parametrize(
    ("method", "suffix", "action"),
    [
        ("POST", "", "write"),
        ("GET", "/disk-1", "read"),
        ("GET", "/alias", "read"),
        ("DELETE", "/disk-1", "write"),
        ("DELETE", "/alias", "write"),
    ],
)
@pytest.mark.parametrize(
    ("org", "project"), [("org", "alpha"), ("org", "beta"), ("other", "alpha")]
)
async def test_denied_scope(
    app: web.Application,
    service: Mock,
    method: str,
    suffix: str,
    action: str,
    org: str,
    project: str,
) -> None:
    target = replace(DISK, org_name=org, project_name=project, name="alias")
    service.resolve_disk.return_value = target
    body = {"org_name": org, "project_name": project, "storage": 1}
    response = await request(
        app,
        method,
        DISK_PATH + suffix + QUERY,
        signed=True,
        body=body if method == "POST" else {"id": "other"},
    )
    assert response.status == 403
    assert json.loads(response.text or "") == {
        "missing": [{"uri": f"disk://default/{org}/{project}", "action": action}]
    }
    if suffix:
        service.resolve_disk.assert_awaited_once_with(
            disk_id_or_name=suffix[1:], org_name="org", project_name="alpha"
        )
    service.get_project_disks.assert_not_awaited()
    service.create_disk.assert_not_awaited()
    service.remove_disk.assert_not_awaited()


@pytest.mark.parametrize("method", ["GET", "DELETE"])
async def test_resolved_object(
    app: web.Application, service: Mock, method: str
) -> None:
    disks = app["disk_app"]
    action = "read" if method == "GET" else "write"
    uri = f"disk://default/org/alice/{DISK.id}"
    service.resolve_disk.return_value = DISK
    if api.ADMIN_CLIENT_KEY in disks:
        check = disks[api.ADMIN_CLIENT_KEY].get_missing_user_permissions
        expected: AdminPermission | Permission = AdminPermission(uri, action)
    else:
        check = disks["auth_client"].get_missing_permissions
        expected = Permission(uri, action)
    check.side_effect = None
    check.return_value = []
    response = await request(
        app,
        method,
        DISK_PATH + "/alias" + QUERY + "&id=other",
        signed=True,
        body={"id": "other"},
    )
    check.assert_awaited_once_with("alice", [expected])
    if method == "DELETE":
        assert response.status == 204
        service.remove_disk.assert_awaited_once_with(DISK)
    else:
        assert response.status == 200
        assert json.loads(response.text or "")["id"] == DISK.id


@pytest.mark.parametrize(
    "grant",
    [
        None,
        PROJECT,
        "disk://other/org/alpha",
        "disk://default/other/alpha",
        "disk://default/org/beta",
    ],
)
async def test_list_scope(
    app: web.Application, service: Mock, grant: str | None
) -> None:
    disks = app["disk_app"]
    if api.ADMIN_CLIENT_KEY in disks:
        disks[api.ADMIN_CLIENT_KEY].get_user_permissions.return_value = (
            [AdminPermission(grant, "read")] if grant else []
        )
    else:
        tree = ClientAccessSubTreeView("deny", {})
        if grant and URL(grant).host == "default":
            tree = ClientAccessSubTreeView("read", {})
            for part in reversed(URL(grant).path.strip("/").split("/")):
                tree = ClientAccessSubTreeView("deny", {part: tree})
        disks["auth_client"].get_permissions_tree.return_value = ClientSubTreeViewRoot(
            "disk", "/default", tree
        )
    local = service.resolve_disk.return_value
    service.get_project_disks.return_value = [
        local,
        replace(local, id="disk-2", project_name="alpha2"),
        replace(local, id="disk-3", org_name="org2"),
    ]
    response = await request(app, "GET", DISK_PATH + QUERY, signed=True)
    assert response.status == 200
    assert [item["id"] for item in json.loads(response.text or "")] == (
        [local.id] if grant == PROJECT else []
    )
    service.get_project_disks.assert_awaited_once_with(
        org_name="org", project_name="alpha"
    )
    if api.ADMIN_CLIENT_KEY in disks:
        disks[api.ADMIN_CLIENT_KEY].get_user_permissions.assert_awaited_once_with(
            "alice"
        )
    else:
        disks["auth_client"].get_permissions_tree.assert_awaited_once_with(
            "alice", "disk://default"
        )


@pytest.mark.parametrize("method", ["GET", "DELETE"])
@pytest.mark.parametrize("name", ["%2E%2E", "a%2Fb", "%2Fabsolute"])
async def test_disk_path_scope(
    app: web.Application, service: Mock, method: str, name: str
) -> None:
    grant_project(app, PROJECT, "write")
    service.resolve_disk.return_value = replace(DISK, project_name="beta")
    response = await request(app, method, f"{DISK_PATH}/{name}{QUERY}", signed=True)
    assert response.status in {400, 403, 404}
    if response.status == 403:
        assert (
            json.loads(response.text or "")["missing"][0]["uri"]
            == "disk://default/org/beta"
        )
    service.remove_disk.assert_not_awaited()


@pytest.fixture
def webhook(config: Config, service: Mock) -> web.Application:
    application = web.Application(middlewares=[admission.handle_exceptions])
    application[admission.CONFIG_KEY] = config
    kube = Mock()
    kube.core_v1.namespace.get = AsyncMock()
    kube.core_v1.namespace.get.return_value.metadata.labels = LABELS
    kube.neuromation_io_v1.disk_naming.create = AsyncMock()
    application[admission.KUBE_CLIENT_KEY] = cast(KubeClient, kube)
    handler = admission.AdmissionControllerHandler(application)
    handler._disk_service = service
    handler.register()
    application.freeze()
    return application


async def review(
    webhook: web.Application, kind: str, metadata: dict[str, Any]
) -> dict[str, Any]:
    obj = {
        "kind": kind,
        "metadata": metadata,
        "spec": {"containers": [{"name": "main"}]} if kind == "Pod" else {},
    }
    response = await request(
        webhook,
        "POST",
        "/mutate",
        body={"request": {"uid": "review", "namespace": "ns-alpha", "object": obj}},
    )
    assert response.status == 200
    result = json.loads(response.text or "")["response"]
    assert result["uid"] == "review"
    return result


async def test_webhook_ping(webhook: web.Application) -> None:
    response = await request(webhook, "GET", "/ping")
    assert response.status == 200
    assert response.text == "ok"


async def pod(
    webhook: web.Application, uris: list[str], labels: dict[str, str]
) -> dict[str, Any]:
    mounts = [
        {"mount_path": f"/data/{index}", "disk_uri": uri, "mount_mode": "r"}
        for index, uri in enumerate(uris)
    ]
    return await review(
        webhook,
        "Pod",
        {
            "labels": labels,
            "annotations": {admission.ANNOTATION_APOLO_INJECT_DISK: json.dumps(mounts)},
        },
    )


@pytest.mark.parametrize(
    ("uri", "labels"),
    [
        ("disk://default/org/beta/data", {**LABELS, APOLO_PROJECT_LABEL: "beta"}),
        ("disk://default/other/alpha/data", {**LABELS, APOLO_ORG_LABEL: "other"}),
        ("disk://default/org/beta/data", LABELS),
        ("disk://default/other/alpha/data", LABELS),
        (PROJECT + "/data", {**LABELS, APOLO_PROJECT_LABEL: "beta"}),
        (PROJECT + "/data", {**LABELS, APOLO_ORG_LABEL: "other"}),
    ],
)
async def test_pod_scope(
    webhook: web.Application, service: Mock, uri: str, labels: dict[str, str]
) -> None:
    uris = [PROJECT + "/local", uri] if labels == LABELS else [uri]
    result = await pod(webhook, uris, labels)
    assert result["allowed"] is False
    assert result["status"]["code"] == 403
    assert "patch" not in result
    service.resolve_disk.assert_not_awaited()


@pytest.mark.parametrize("name", ["data", "../data", "a%2Fb", "a//data", "/data"])
async def test_pod_mount_scope(
    webhook: web.Application, service: Mock, name: str
) -> None:
    result = await pod(webhook, [f"{PROJECT}/{name}"], LABELS)
    if not result["allowed"]:
        assert name != "data"
        assert result["status"]["code"] in {403, 422}
        return
    service.resolve_disk.assert_awaited_once_with(
        disk_id_or_name=name.split("/")[-1], org_name="org", project_name="alpha"
    )
    service.resolve_disk_from_vcluster.assert_awaited_once_with(DISK.id, "org", "alpha")
    patch = json.loads(base64.b64decode(result["patch"]))
    volume = next(op["value"] for op in patch if op["path"] == "/spec/volumes/-")
    assert volume["persistentVolumeClaim"]["claimName"] == DISK.id
    mount = next(op["value"] for op in patch if op["path"].endswith("/volumeMounts/-"))
    assert mount["readOnly"] is True
    assert mount["name"] == volume["name"]


async def test_pvc_naming(webhook: web.Application) -> None:
    result = await review(
        webhook,
        "PersistentVolumeClaim",
        {
            "name": "claim",
            "annotations": {admission.APOLO_DISK_API_NAME_ANNOTATION: "data"},
        },
    )
    assert result["allowed"] is True
    kube = cast(Mock, webhook[admission.KUBE_CLIENT_KEY])
    create = kube.neuromation_io_v1.disk_naming.create
    create.assert_awaited_once()
    kwargs = create.await_args.kwargs
    assert kwargs["namespace"] == kwargs["model"].metadata.namespace == "ns-alpha"
    assert kwargs["model"].metadata.name == "data--org--alpha"
    assert kwargs["model"].spec.disk_id == "claim"


@pytest.mark.parametrize("kind", ["Pod", "PersistentVolumeClaim"])
@pytest.mark.parametrize("missing", [APOLO_ORG_LABEL, APOLO_PROJECT_LABEL])
async def test_namespace_required(
    webhook: web.Application, service: Mock, kind: str, missing: str
) -> None:
    kube = cast(Mock, webhook[admission.KUBE_CLIENT_KEY])
    lookup = kube.core_v1.namespace.get
    lookup.return_value.metadata.labels = {
        key: value for key, value in LABELS.items() if key != missing
    }
    if kind == "Pod":
        result = await pod(webhook, [PROJECT + "/data"], LABELS)
    else:
        result = await review(
            webhook,
            kind,
            {
                "name": "claim",
                "labels": LABELS,
                "annotations": {admission.APOLO_DISK_API_NAME_ANNOTATION: "data"},
            },
        )
    lookup.assert_awaited_once_with(name="ns-alpha")
    assert result["allowed"] is False
    assert result["status"]["code"] == 400
    assert "patch" not in result
    service.resolve_disk.assert_not_awaited()
    kube.neuromation_io_v1.disk_naming.create.assert_not_awaited()


@pytest.mark.parametrize("kind", ["Pod", "ConfigMap"])
async def test_no_injection_without_labels(
    webhook: web.Application, service: Mock, kind: str
) -> None:
    if kind == "Pod":
        result = await pod(webhook, ["disk://default/other/beta/data"], {})
    else:
        result = await review(webhook, kind, {"name": "unrelated"})
    assert result == {"uid": "review", "allowed": True}
    service.resolve_disk.assert_not_awaited()
    kube = cast(Mock, webhook[admission.KUBE_CLIENT_KEY])
    kube.neuromation_io_v1.disk_naming.create.assert_not_awaited()
