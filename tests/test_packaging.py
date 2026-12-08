from dataclasses import is_dataclass
from importlib.metadata import distribution
from importlib.resources import files


def test_installed_package_includes_typing_marker() -> None:
    assert files("papilio_redis").joinpath("py.typed").is_file()
    requires = distribution("papilio-redis").requires or []
    assert any(requirement.startswith("redis") for requirement in requires)
    assert all(
        "extra" in requirement for requirement in requires if "dishka" in requirement
    )


def test_installed_package_includes_algorithm_scripts() -> None:
    resources = files("papilio_redis._internal._lua")
    assert all(
        resources.joinpath(name).is_file()
        for name in (
            "token.lua",
            "fixed.lua",
            "sliding.lua",
            "log.lua",
            "multi.lua",
            "semaphore.lua",
            "idempotency_begin.lua",
            "idempotency_finish.lua",
            "pacer.lua",
        )
    )


def test_installed_store_imports_without_models_extra() -> None:
    from papilio_redis import store

    @store.model
    class Profile(store.Model):
        value: str

    value = Profile("Sara")
    assert is_dataclass(value)
    assert not hasattr(value, "__dict__")
    assert value.value == "Sara"
    requires = distribution("papilio-redis").requires or []
    assert any(
        "pydantic" in requirement and "models" in requirement
        for requirement in requires
    )


def test_installed_models_extra_round_trips() -> None:
    import pytest

    pytest.importorskip("pydantic")
    from papilio_redis import store

    @store.model
    class Profile(store.Model):
        name: str
        active: bool

    profile = Profile("سارا", False)
    codec = store.JsonCodec(Profile)
    assert codec.decode(codec.encode(profile)) == profile
