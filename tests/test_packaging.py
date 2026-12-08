from importlib.metadata import distribution
from importlib.resources import files


def test_installed_package_includes_typing_marker() -> None:
    assert files("papilio_redis").joinpath("py.typed").is_file()
    requires = distribution("papilio-redis").requires or []
    assert any(requirement.startswith("redis") for requirement in requires)
    assert all(
        "extra" in requirement for requirement in requires if "dishka" in requirement
    )
