from .._internal._algo._rate import WindowPolicy
from .._internal._algo._script import Script


class FixedWindow(WindowPolicy):
    """Bound the cost from a subject's first request until the key expires."""

    _name = "fixed"
    _script = Script("fixed.lua")
