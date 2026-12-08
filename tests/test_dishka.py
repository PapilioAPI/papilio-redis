from asyncio import run

import pytest

from papilio_redis import Client

pytest.importorskip("dishka")


def test_provider_uses_the_concrete_client_type() -> None:
    run(_check_provider())


async def _check_provider() -> None:
    from dishka import make_async_container

    from papilio_redis.dishka import ClientProvider

    bytes_client = Client.from_url("redis://localhost")
    text_client = Client.from_url("redis://localhost", decode_responses=True)
    async with make_async_container(
        ClientProvider(bytes_client), ClientProvider(text_client)
    ) as container:
        assert await container.get(Client[bytes]) is bytes_client
        assert await container.get(Client[str]) is text_client
        async with container() as request:
            assert await request.get(Client[bytes]) is bytes_client
