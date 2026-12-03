import json
import logging
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager

from aiohttp import ClientError, ClientResponseError
from aiohttp.web import HTTPBadGateway, HTTPBadRequest, HTTPForbidden
from neuro_admin_client import AdminClient, Permission as AdminPermission
from neuro_auth_client import Permission
from yarl import URL


logger = logging.getLogger(__name__)


@contextmanager
def _evaluate_admin_permissions() -> Iterator[None]:
    try:
        yield
    except (ClientError, TimeoutError, ValueError) as exc:
        status = exc.status if isinstance(exc, ClientResponseError) else None
        logger.warning(
            "Admin could not evaluate permissions (%s, HTTP status %s).",
            type(exc).__name__,
            status,
        )
        raise HTTPBadGateway() from None


def _disk_scope(uri: URL) -> tuple[str, ...]:
    if uri.query_string or uri.fragment:
        raise ValueError("A disk grant cannot contain a query or fragment.")
    if uri.host is None:
        if uri.path:
            raise ValueError("A disk permission with a path must specify a cluster.")
        return ()
    return (uri.host, *(part for part in uri.path.split("/") if part))


async def check_admin_permission(
    client: AdminClient, username: str, permission: Permission
) -> None:
    with _evaluate_admin_permissions():
        try:
            requested = AdminPermission.from_raw_uri(permission.uri, permission.action)
        except ValueError:
            if "?" in permission.uri or "#" in permission.uri:
                raise HTTPBadRequest(
                    text="A permission URI cannot contain a query or fragment."
                ) from None
            raise
        uri = requested.uri
        path = re.sub(r"/{2,}", "/", uri.path)
        if path != "/":
            path = path.rstrip("/")
        if path != uri.path:
            requested = AdminPermission(uri.with_path(path), requested.action)
        missing = await client.get_missing_user_permissions(username, [requested])
    if missing:
        raise HTTPForbidden(
            text=json.dumps({"missing": [item.to_payload() for item in missing]}),
            content_type="application/json",
        )


async def get_admin_disk_read_filter(
    client: AdminClient, username: str
) -> Callable[[Permission], bool]:
    with _evaluate_admin_permissions():
        grants = await client.get_user_permissions(username)
        readable_scopes = {
            _disk_scope(grant.uri)
            for grant in grants
            if grant.uri.scheme == "disk" and grant.can_read()
        }

    def allows(permission: Permission) -> bool:
        if "?" in permission.uri or "#" in permission.uri:
            return False
        uri = URL(permission.uri)
        if uri.host is None:
            return False
        # Preserve empty segments in legacy disk URIs, as the Auth tree does.
        scope = (uri.host, *uri.path.removeprefix("/").split("/"))
        return any(
            scope[:length] in readable_scopes for length in range(len(scope) + 1)
        )

    return allows
