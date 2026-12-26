from octavius.data.models import Bar, normalize_symbol

__all__ = [
    "AsOfPriceSource",
    "Bar",
    "DataModule",
    "DataProvider",
    "SimulatedProvider",
    "normalize_symbol",
]


def __getattr__(name):
    if name == "AsOfPriceSource":
        from .prices import AsOfPriceSource
        return AsOfPriceSource
    if name == "DataModule":
        from .module import DataModule
        return DataModule
    if name in ("DataProvider", "SimulatedProvider"):
        from . import providers
        return getattr(providers, name)
    raise AttributeError(name)
