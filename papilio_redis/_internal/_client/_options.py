from collections.abc import Callable, Mapping
from ssl import TLSVersion
from typing import Literal, TypedDict

from redis.asyncio.cluster import ClusterNode
from redis.asyncio.retry import Retry
from redis.cluster import LoadBalancingStrategy
from redis.credentials import CredentialProvider


class ConnectionOptions(TypedDict, total=False):
    username: str
    password: str
    credential_provider: CredentialProvider
    client_name: str
    max_connections: int
    socket_timeout: float | None
    socket_connect_timeout: float | None
    socket_keepalive: bool
    socket_keepalive_options: Mapping[int, int | bytes]
    socket_read_size: int
    health_check_interval: int
    retry: Retry
    protocol: Literal[2, 3]
    encoding: str
    encoding_errors: str
    ssl_ca_certs: str
    ssl_ca_data: str
    ssl_ca_path: str
    ssl_certfile: str
    ssl_keyfile: str
    ssl_cert_reqs: Literal["required", "optional", "none"]
    ssl_check_hostname: bool
    ssl_ciphers: str
    ssl_min_version: TLSVersion


class ClientOptions(ConnectionOptions, total=False):
    db: int
    pool_timeout: float


class SentinelOptions(ConnectionOptions, total=False):
    db: int
    ssl: bool


class ClusterOptions(ConnectionOptions, total=False):
    startup_nodes: list[ClusterNode]
    require_full_coverage: bool
    load_balancing_strategy: LoadBalancingStrategy
    address_remap: Callable[[tuple[str, int]], tuple[str, int]]
    dynamic_startup_nodes: bool
    reinitialize_steps: int
    topology_refresh_min_interval: float
