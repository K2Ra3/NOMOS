"""PAPER authority is optional for general-purpose computation."""

__all__ = ["paper_core", "WriterConflict"]


def __getattr__(name):
    if name == "paper_core":
        from .runtime import paper_core
        return paper_core
    if name == "WriterConflict":
        from octavius.core._fill_index import WriterConflict
        return WriterConflict
    raise AttributeError(name)
