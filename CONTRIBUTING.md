# Contributing to Papilio Redis

Use Python 3.11 through 3.14 and pip 25.1 or later.

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade 'pip>=25.1'
python -m pip install --group dev -e .
python -m ruff check .
python -m ruff format --check .
python -m pyright --pythonpath "$(command -v python)"
python -m pytest
python -m build
python -m twine check --strict dist/*
```

Set `PAPILIO_TEST_REDIS_URL` to a disposable server and run
`python -m pytest`. Use a `redis://` URL with either
Redis or Valkey. The tests only create and delete their own keys. CI defines
live jobs for baseline servers, separate Redis and Valkey module cases,
and three-node Cluster jobs. The installed-wheel matrix tests the base
package, `models`, and `dishka` in separate environments on Python 3.11–3.14.

Set `PAPILIO_TEST_STORE_CAPABILITIES` to a comma-separated list when the test
server supports optional commands. CI runs `hash_ttl` on Redis 8.0,
checks the Redis extensions on its current server image, and runs `hash_ttl,json,json_mset,bloom,path_hashes,
conditional` on Valkey Bundle 9.2. Enable `large_object` separately on
a Valkey instance with that module. Set `PAPILIO_TEST_REDIS_CLUSTER_URL`
to a disposable Cluster for the same-slot and explicit cross-slot test.

Prefer commands supported by both servers. Keep atomic scripts bounded,
declare every accessed key as a script key, and test the behavior on both
servers. Test clustered behavior separately before documenting it.


## Release

Check the target commit on GitHub Actions. Match the package version and
changelog heading to the Git tag, then run CI on that tag with
`publish=true`. The tag is verified against the package version and the
changelog in the built source archive. PyPI Trusted Publishing uses the
`pypi` environment and `ci.yml`. The workflow installs the exact version
from PyPI and exercises a store and a rate algorithm before publishing the
GitHub release with the verified wheel and source archive.
