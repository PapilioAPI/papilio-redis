# Papilio Redis examples

## Run the compatibility check

Install the contributor test dependencies, then run the test against a
disposable Redis or Valkey instance.

```bash
python -m pip install --group live '.[dishka,models]'
PAPILIO_TEST_REDIS_URL=redis://127.0.0.1:6379/0 python -m pytest
```

The test checks binary values, conditional writes with expiry, and atomic
scripting using the server clock. See the [contributor guide](../CONTRIBUTING.md).
