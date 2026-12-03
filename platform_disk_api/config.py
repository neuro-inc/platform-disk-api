from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field

from apolo_events_client import EventsClientConfig
from apolo_kube_client import KubeConfig
from yarl import URL


@dataclass(frozen=True)
class ServerConfig:
    host: str = "0.0.0.0"
    port: int = 8080
    tls_cert_path: str | None = None
    tls_key_path: str | None = None


@dataclass(frozen=True)
class AuthConfig:
    url: URL | None
    token: str = field(repr=False)


@dataclass(frozen=True)
class CORSConfig:
    allowed_origins: Sequence[str] = ()


@dataclass(frozen=True)
class DiskConfig:
    storage_limit_per_project: int
    k8s_storage_class: str = ""  # default k8s storage class


@dataclass(frozen=True)
class Config:
    server: ServerConfig
    platform_auth: AuthConfig
    kube: KubeConfig
    cors: CORSConfig
    disk: DiskConfig
    cluster_name: str
    enable_docs: bool = False
    events: EventsClientConfig | None = None
    platform_admin_url: URL | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        url = self.platform_admin_url
        if url is None:
            return
        if url.scheme not in ("http", "https") or not url.raw_host:
            raise ValueError(
                "Platform Admin URL must use HTTP or HTTPS and have a host."
            )
        if url.raw_user is not None or url.raw_password is not None:
            raise ValueError("Platform Admin URL must not contain credentials.")
        if url.query or url.fragment:
            raise ValueError("Platform Admin URL must not contain a query or fragment.")
        if not self.platform_auth.url:
            raise ValueError("Platform Admin requires a Platform Auth URL.")


@dataclass(frozen=True)
class DiskUsageWatcherConfig:
    server: ServerConfig
    kube: KubeConfig


@dataclass(frozen=True)
class JobMigrateProjectNamespaceConfig:
    kube: KubeConfig
