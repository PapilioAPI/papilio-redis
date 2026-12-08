from typing import TypeAlias

from ._cluster import ClusterClient
from ._script import Script
from ._standalone import Client
from ._wire import Value

AnyClient: TypeAlias = Client[Value] | ClusterClient[Value]

__all__ = ["AnyClient", "Client", "ClusterClient", "Script", "Value"]
