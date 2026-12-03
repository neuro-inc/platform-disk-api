from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field

from apolo_events_client import EventsClientConfig
from apolo_kube_client import KubeConfig
from neuro_admin_client import parse_admin_base_url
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
        parse_admin_base_url(url)
        if not self.platform_auth.url:
            raise ValueError("Platform Admin requires a Platform Auth URL.")


@dataclass(frozen=True)
class DiskUsageWatcherConfig:
    server: ServerConfig
    kube: KubeConfig


@dataclass(frozen=True)
class JobMigrateProjectNamespaceConfig:
    kube: KubeConfig
