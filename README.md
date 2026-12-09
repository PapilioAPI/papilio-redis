<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.webp">
    <img src="assets/logo-light.webp" width="540" alt="Papilio Redis">
  </picture>
  <h1>Papilio Redis</h1>
  <p>Typed async Redis and Valkey primitives for modular Python applications.</p>
  <p>Built on the shared command set of <a href="https://redis.io/">Redis</a> and <a href="https://valkey.io/">Valkey</a>.</p>
  <p>
    <a href="CHANGELOG.md"><img alt="Repository version 0.1.0" src="https://img.shields.io/badge/version-0.1.0-DA3442"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="Published version on PyPI" src="https://img.shields.io/pypi/v/papilio-redis?color=DA3442"></a>
    <a href="https://t.me/papilio_framework"><img alt="Papilio Telegram channel" src="https://img.shields.io/badge/Telegram-Papilio-26A5E4?logo=telegram&amp;logoColor=white"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="Python 3.11–3.14" src="https://img.shields.io/badge/Python-3.11%E2%80%933.14-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="docs/README.md">Documentation</a> ·
    <a href="https://github.com/amupouya/papilio-redis/releases">Releases</a> ·
    <a href="CHANGELOG.md">Changelog</a> ·
    <a href="CONTRIBUTING.md">Contributing</a> ·
    <a href="https://github.com/amupouya/papilio-redis/actions/workflows/ci.yml">CI</a> ·
    <a href="README.fa.md">فارسی</a>
  </p>
</div>

Papilio Redis provides a typed async client for Redis and Valkey. Use
native pools and cluster routing, raw commands, Lua scripts, and optional
Dishka integration. [Client guide](docs/client.md)

Use [typed stores](docs/store.md) for native data structures, with slotted
models for flat records, stream payloads, and JSON documents.

```bash
pip install papilio-redis
```

```python
from papilio_redis import Client


async def read_name(url: str) -> str | None:
    async with Client.from_url(url, decode_responses=True) as db:
        await db.set("catalog:name", "Keyboard", px=30_000)
        return await db.get("catalog:name")
```

## Run the compatibility check

Install the contributor test dependencies, then run the test against a
disposable Redis or Valkey instance.

```bash
python -m pip install --group live '.[dishka,models]'
PAPILIO_TEST_REDIS_URL=redis://127.0.0.1:6379/0 python -m pytest
```

The test checks binary values, conditional writes with expiry, and atomic
scripting using the server clock. See the [contributor guide](CONTRIBUTING.md).

## Papilio ecosystem

Papilio Redis will supply shared datastore operations to
[Papilio Tools](https://github.com/amupouya/papilio-tools) for caching and to
[Papilio API](https://github.com/amupouya/papilio-api) for rate limiting.
Follow the [Papilio Framework channel](https://t.me/papilio_framework).

## License

[MIT](LICENSE)
