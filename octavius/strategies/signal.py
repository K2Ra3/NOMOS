"""Signal: a strategy's trade intent.

A Signal is what a strategy emits when its rules say to trade. It is
deliberately a plain intent, not an order: it carries no price and no
timing. The execution module turns a Signal into a Fill at the current
price, after the per-order risk gate has approved it.

Quantity is a plain float or int here; strategies never import the
portfolio package, so they cannot use its Decimal helper. The Fill
constructor normalizes quantity through to_decimal() when the signal
is executed, so fractional quantities still behave exactly.
"""

from dataclasses import dataclass
from math import isfinite

from octavius.data.models import normalize_symbol


@dataclass(frozen=True)
class Signal:
    """One trade intent: symbol, side, quantity, optional note."""

    symbol: str
    side: str
    quantity: float
    note: str = ""

    def __post_init__(self):
        object.__setattr__(self, "symbol", normalize_symbol(self.symbol))

        if not isinstance(self.side, str):
            raise ValueError("Signal side must be a string")

        side = self.side.strip().lower()

        if side not in ("buy", "sell"):
            raise ValueError("Signal side must be 'buy' or 'sell'")

        object.__setattr__(self, "side", side)

        if (
            isinstance(self.quantity, bool)
            or not isinstance(self.quantity, (int, float))
            or not isfinite(self.quantity)
        ):
            raise ValueError("Signal quantity must be a finite number")

        if self.quantity <= 0:
            raise ValueError("Signal quantity must be positive")

        if not isinstance(self.note, str):
            raise ValueError("Signal note must be a string")
