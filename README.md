<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg">
    <img src="assets/banner-light.svg" width="540" alt="Papilio Redis">
  </picture>
  <h1>Papilio Redis</h1>
</div>

[فارسی](README.fa.md) · [Guides](docs/README.md) · [Architecture](ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT](LICENSE)

Use Redis and Valkey clients, typed stores and atomic server-side algorithms.

Keep a client open for the lifetime of the workload. Select byte or text responses at connection time and close the pool on shutdown.

## Install from source

Development build • Python >=3.11. Run in a virtual environment from the repository root.

```sh
python -m pip install .
```

## Example

```python
from papilio_redis import Client

async def read_title(url: str, key: str):
    async with Client.from_url(url, decode_responses=True) as db:
        return await db.get(key)
```

## Optional features

`dishka`, `models`

Example installation

```sh
python -m pip install ".[dishka]"
```

[Usage and configuration](docs/README.md) · [GitHub Issues](https://github.com/PapilioAPI/papilio-redis/issues)
