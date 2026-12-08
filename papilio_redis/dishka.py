"""Optional application-scoped Redis and Valkey provider."""

from ._internal._dishka import ClientProvider

__all__ = ["ClientProvider"]
