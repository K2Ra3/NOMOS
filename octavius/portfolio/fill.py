"""Fill: a single executed trade event.

The Fill is the only way execution results enter the Portfolio. The
future execution module constructs Fill events from simulated fills and
passes them to Portfolio.apply_fill(); the Portfolio never imports
execution code or any exchange interface, so the dependency stays
one-directional: execution -> portfolio, never the reverse.

Quantity and price are Decimal, converted through to_decimal() so that
fractional quantities (0.1, 0.2, 0.3) behave exactly.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal

from octavius.portfolio.money import to_decimal
from octavius.portfolio.position import normalize_symbol


@dataclass(frozen=True)
class Fill:
    """One executed trade: symbol, side, quantity, price, timestamp."""

    symbol: str
    side: str
    quantity: Decimal
    price: Decimal
    timestamp: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )

    expense: Decimal = Decimal(0)

    def __post_init__(self):
        expense = to_decimal(self.expense, "Fill expense")
        if expense < 0:
            raise ValueError("negative expense")
        object.__setattr__(self, "expense", expense)
        object.__setattr__(
            self, "symbol", normalize_symbol(self.symbol)
        )

        if not isinstance(self.side, str):
            raise ValueError("Fill side must be a string")

        side = self.side.strip().lower()

        if side not in ("buy", "sell"):
            raise ValueError("Fill side must be 'buy' or 'sell'")

        object.__setattr__(self, "side", side)

        quantity = to_decimal(self.quantity, "Fill quantity")

        if quantity <= 0:
            raise ValueError("Fill quantity must be finite and positive")

        object.__setattr__(self, "quantity", quantity)

        price = to_decimal(self.price, "Fill price")

        if price <= 0:
            raise ValueError("Fill price must be finite and positive")

        object.__setattr__(self, "price", price)

        if (
            not isinstance(self.timestamp, datetime)
            or self.timestamp.tzinfo is None
        ):
            raise ValueError(
                "Fill timestamp must be a timezone-aware datetime"
            )
