from .._internal._algo._rate import WindowPolicy
from .._internal._algo._script import Script


class SlidingCounter(WindowPolicy):
    """Approximate a rolling quota with the current and previous counters."""

    _name = "sliding"
    _script = Script("sliding.lua")
