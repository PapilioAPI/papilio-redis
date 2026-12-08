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
one live job per server and an installed-wheel matrix for Python 3.11–3.14.

Prefer commands supported by both servers. Keep atomic scripts bounded,
declare every accessed key as a script key, and test the behavior on both
servers. Test clustered behavior separately before documenting it.
