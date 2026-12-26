from octavius.strategies.base import Strategy
from octavius.strategies.signal import Signal

__all__ = [
    "Signal",
    "SniperStrategy",
    "Strategy",
]


def __getattr__(name):
    if name == "SniperStrategy":
        from .sniper import SniperStrategy
        return SniperStrategy
    raise AttributeError(name)
