"""A single long position in one symbol.

M2 is long-only: a position always holds a positive quantity bought at
a positive average price. Short positions are rejected by the Portfolio
before they can be created, so Position never has to represent them.

Position is immutable (frozen): the Portfolio updates a holding by
creating a new Position and replacing the old one in its book, never by
mutating fields in place. Callers that receive a Position (through
Portfolio.positions or Portfolio.get_position) therefore cannot change
the portfolio's books.

Quantities and prices are Decimal, converted through to_decimal() so
that fractional quantities (0.1, 0.2, 0.3) behave exactly.
"""

from dataclasses import dataclass
from decimal import Decimal

from octavius.portfolio.money import to_decimal


def normalize_symbol(symbol: str) -> str:
    """Validate and normalize a trading symbol (portfolio-local copy).

    Kept inside the portfolio package on purpose: the portfolio must
    not import the data module, so it carries its own tiny validation
    instead of sharing one.
    """
    if not isinstance(symbol, str):
        raise ValueError("Symbol must be a string")

    normalized = symbol.strip().upper()

    if not normalized:
        raise ValueError("Symbol cannot be empty")

    return normalized


@dataclass(frozen=True)
class Position:
    """Long position: quantity held and volume-weighted average price."""

    symbol: str
    quantity: Decimal
    average_price: Decimal

    def __post_init__(self):
        object.__setattr__(self, "symbol", normalize_symbol(self.symbol))

        quantity = to_decimal(self.quantity, "Position quantity")

        if quantity <= 0:
            raise ValueError("Position quantity must be finite and positive")

        object.__setattr__(self, "quantity", quantity)

        average_price = to_decimal(self.average_price, "Average price")

        if average_price <= 0:
            raise ValueError("Average price must be finite and positive")

        object.__setattr__(self, "average_price", average_price)

    def market_value(self, price) -> Decimal:
        """Current value of the position at the given price."""
        price = to_decimal(price, "Price")

        if price <= 0:
            raise ValueError("Price must be finite and positive")

        return self.quantity * price

    def unrealized_pnl(self, price) -> Decimal:
        """Unrealized profit or loss at the given price."""
        price = to_decimal(price, "Price")

        if price <= 0:
            raise ValueError("Price must be finite and positive")

        return (price - self.average_price) * self.quantity
