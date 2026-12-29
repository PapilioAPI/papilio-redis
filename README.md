<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg">
    <img src="assets/banner-light.svg" width="540" alt="Papilio Redis">
  </picture>
  <h1>Papilio Redis</h1>
  <p dir="ltr">
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/CHANGELOG.md"><img alt="Repository version 0.0.1" src="https://img.shields.io/badge/version-0.0.1-2458B8"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="PyPI" src="https://img.shields.io/pypi/v/papilio-redis?color=2458B8"></a>
    <a href="https://t.me/papilio_framework"><img alt="Papilio Telegram channel" src="https://img.shields.io/badge/Telegram-Papilio-26A5E4?logo=telegram&amp;logoColor=white"></a>
    <a href="https://pypi.org/project/papilio-redis/"><img alt="Python 3.11+" src="https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="https://github.com/PapilioAPI/papilio-redis/tree/main/docs">Documentation</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/releases">Releases</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/CHANGELOG.md">Changelog</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/CONTRIBUTING.md">Contributing</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/issues">Issues</a> ·
    <a href="https://github.com/PapilioAPI/papilio-redis/blob/main/README.fa.md">فارسی</a>
  </p>
</div>

Use Redis and Valkey clients, typed stores and atomic server-side algorithms.

Keep a client open for the lifetime of the workload. Select byte or text responses at connection time and close the pool on shutdown.

## Installation

```sh
python -m pip install papilio-redis
```

## Quickstart

Pass a Redis or Valkey URL to read_name. The key expires after 30 seconds. Text decoding makes get return a string.

```python
from papilio_redis import Client


async def read_name(url: str) -> str | None:
    async with Client.from_url(url, decode_responses=True) as db:
        await db.set("catalog:name", "Keyboard", px=30_000)
        return await db.get("catalog:name")
```

## Optional features

`dishka`, `models`

```sh
python -m pip install "papilio-redis[dishka]"
```

## Related packages

[`papilio-cache`](https://github.com/PapilioAPI/papilio-cache) · [`papilio-taskiq`](https://github.com/PapilioAPI/papilio-taskiq) · [All Papilio packages](https://github.com/PapilioAPI/papilio#explore-the-ecosystem)

## License

This project is distributed under the [MIT License](https://github.com/PapilioAPI/papilio-redis/blob/main/LICENSE).

---

[Architecture](https://github.com/PapilioAPI/papilio-redis/blob/main/ARCHITECTURE.md) · [Contributing](https://github.com/PapilioAPI/papilio-redis/blob/main/CONTRIBUTING.md) · [Security](https://github.com/PapilioAPI/papilio-redis/blob/main/SECURITY.md)
