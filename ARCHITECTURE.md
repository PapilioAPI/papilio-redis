# Papilio Redis architecture

Use Redis and Valkey clients, typed stores and atomic server-side algorithms.

## Usage boundary

Keep a client open for the lifetime of the workload. Select byte or text responses at connection time and close the pool on shutdown.

## Package boundary

The repository builds `papilio_redis` from the directory of the same name at the repository root. Start at [the public API](papilio_redis/__init__.py).

The package groups its public code under `algo`, `dishka.py`, `exceptions.py`, `options.py`, `store`.

This package has no runtime dependency on another Papilio project.
