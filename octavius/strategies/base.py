"""Strategy interface.

A Strategy is a rule object, not a lifecycle module: it has no
initialize() or health_check(). It answers one question per bar —
"given this bar, what should we do?" — and keeps whatever state its
rules need between bars. Lifecycle concerns (startup, health, halt)
stay with the Orchestrator and its registered modules; strategies are
pure decision rules that the PaperTradingRunner drives.
"""

from abc import ABC, abstractmethod

from octavius.data.models import Bar
from octavius.strategies.signal import Signal


class Strategy(ABC):
    """Interface every trading strategy implements."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Stable strategy name, used in logs and summaries."""

    @abstractmethod
    def on_bar(self, bar: Bar) -> list[Signal]:
        """Decide what to do given one new bar.

        Returns the signals to act on for this bar (usually zero or
        one). The runner calls this once per bar, in time order.
        """
