from collections.abc import AsyncGenerator

from dishka import Provider, Scope

from ._client import Client, ClusterClient

BoundClient = Client[bytes] | Client[str] | ClusterClient[bytes] | ClusterClient[str]


class ClientProvider(Provider):
    """Provide one client in APP scope and close resources it owns."""

    def __init__(
        self,
        client: BoundClient,
        /,
        *,
        check: bool = False,
        component: str | None = None,
    ) -> None:
        super().__init__(scope=Scope.APP, component=component)
        if isinstance(client, ClusterClient):
            provided = (
                ClusterClient[str] if client.decode_responses else ClusterClient[bytes]
            )
        else:
            provided = Client[str] if client.decode_responses else Client[bytes]

        async def open_client() -> AsyncGenerator[BoundClient, None]:
            async with client:
                if check and not await client.ping():
                    raise RuntimeError("The Redis client failed its readiness check.")
                yield client

        self.provide(open_client, provides=provided)
