"""Portfolio: cash, positions and realized profit/loss.

The portfolio is deliberately independent of the data module: prices
for valuation are supplied by the caller, either as an explicit mapping
or through a price-lookup callback injected at construction. That keeps
the module boundary clean and makes the portfolio trivially testable
without any market data source.

The ledger is Decimal throughout (cash, quantities, prices, realized
P&L), so fractional quantities behave exactly and a full close leaves
no float dust behind: 0.3 - 0.1 - 0.2 == 0, and the close test stays a
plain `quantity == 0` with no epsilon. All numeric input converts
through to_decimal() (see money.py), the single conversion rule.

Boundary note: equity() and total_exposure() compute in Decimal but
return float. RiskManager.evaluate multiplies thresholds against
floats, and Decimal input would raise TypeError there; the risk module
is out of scope for this fix, so the portfolio converts its totals to
float at the boundary while keeping its own books in Decimal.

M2 rules:
- Long-only. Selling more than the held quantity is rejected.
- A buy that costs more than available cash is rejected.
- Quantity and price must be finite and positive on every fill.
- Realized P&L is tracked per fill and accumulated.
- Position is immutable: the book is updated only by replacing Position
  objects, never by mutating them, so apply_fill() stays the single
  entry point for every ledger change.
"""

from collections.abc import Callable
from decimal import Decimal

from octavius.portfolio.fill import Fill
from octavius.portfolio.money import to_decimal
from octavius.portfolio.position import Position, normalize_symbol

DEFAULT_INITIAL_CASH = 100000.0


class Portfolio:
    """Cash plus long positions, valued through injected prices."""

    def __init__(
        self,
        initial_cash=DEFAULT_INITIAL_CASH,
        price_lookup: Callable[[str], float | None] | None = None,
    ):
        cash = to_decimal(initial_cash, "Initial cash")

        if cash < 0:
            raise ValueError("Initial cash must be finite and non-negative")

        if price_lookup is not None and not callable(price_lookup):
            raise ValueError("Price lookup must be callable")

        self._cash = cash
        self._price_lookup = price_lookup
        self._positions: dict[str, Position] = {}
        self._realized_pnl = Decimal(0)

    @classmethod
    def from_genesis(cls, cash, positions):
        """Build a new isolated book from declared opening balances, not fills."""
        book = cls(cash)
        for name, quantity, average in positions:
            position = Position(name, quantity, average)
            if position.symbol in book._positions:
                raise ValueError("duplicate initial position")
            book._positions[position.symbol] = position
        return book

    @property
    def cash(self) -> Decimal:
        return self._cash

    @property
    def realized_pnl(self) -> Decimal:
        return self._realized_pnl

    @property
    def open_positions(self) -> int:
        return len(self._positions)

    @property
    def price_lookup(self) -> Callable[[str], float | None] | None:
        """The current valuation price callback (None if unset)."""
        return self._price_lookup

    def set_price_lookup(
        self, price_lookup: Callable[[str], float | None] | None
    ) -> None:
        """Replace the valuation price callback.

        The PaperTradingRunner uses this to bind valuation to the
        same as-of price source as execution, so the risk gate never
        values the portfolio at a future price. Pass None to clear
        the callback.
        """
        if price_lookup is not None and not callable(price_lookup):
            raise ValueError("Price lookup must be callable")

        self._price_lookup = price_lookup

    @property
    def positions(self) -> dict[str, Position]:
        # A copy of the dict, and every Position inside is frozen, so
        # callers can inspect the book but cannot mutate it.
        return dict(self._positions)

    def get_position(self, symbol: str) -> Position | None:
        # The returned Position is frozen: safe to hand out directly.
        return self._positions.get(normalize_symbol(symbol))

    def _price_for(self, symbol: str, prices) -> Decimal:
        if prices is not None and symbol in prices:
            price = prices[symbol]
        elif self._price_lookup is not None:
            price = self._price_lookup(symbol)
        else:
            price = None

        if price is None:
            raise ValueError(f"No valid price available for {symbol}")

        price = to_decimal(price, f"Price for {symbol}")

        if price <= 0:
            raise ValueError(f"No valid price available for {symbol}")

        return price

    def _market_values(self, prices) -> dict[str, Decimal]:
        return {
            symbol: position.market_value(
                self._price_for(symbol, prices)
            )
            for symbol, position in self._positions.items()
        }

    def equity(self, prices=None) -> float:
        """Cash plus the market value of all positions.

        Computed in Decimal, converted to float at the boundary for
        RiskManager.evaluate (see the module docstring).
        """
        return float(self._cash + sum(self._market_values(prices).values()))

    def total_exposure(self, prices=None) -> float:
        """Total market value of all positions (long-only).

        Computed in Decimal, converted to float at the boundary for
        RiskManager.evaluate (see the module docstring).
        """
        return float(sum(self._market_values(prices).values()))

    def apply_fill(self, fill: Fill) -> Decimal:
        """Apply a Fill event: the single entry point for updating the
        portfolio from executed trades. The caller (today's tests, the
        future execution module) constructs the Fill; the Portfolio
        never knows where the fill came from. Returns the fill's
        realized P&L after expenses (negative expense for buys). Raises ValueError for fills
        that break portfolio rules (insufficient cash, overselling, no
        open position); a rejected fill never changes the portfolio.

        Atomicity: each fill computes the complete next ledger state
        before committing it. If validation, arithmetic, or Position
        construction fails, cash, positions, and realized P&L remain
        exactly as they were, so replaying only successful fills
        reconstructs the final ledger.
        """
        if not isinstance(fill, Fill):
            raise TypeError("apply_fill expects a Fill event")

        if fill.side == "buy":
            return self._apply_buy(fill)

        return self._apply_sell(fill)

    def _apply_buy(self, fill: Fill) -> Decimal:
        cost = fill.quantity * fill.price + fill.expense

        if cost > self._cash:
            raise ValueError("Insufficient cash for buy fill")

        existing = self._positions.get(fill.symbol)

        if existing is None:
            new_position = Position(
                symbol=fill.symbol,
                quantity=fill.quantity,
                average_price=fill.price,
            )
        else:
            total_quantity = existing.quantity + fill.quantity
            average_price = (
                existing.average_price * existing.quantity
                + fill.price * fill.quantity
            ) / total_quantity
            # Copy-on-write: Position is frozen, so replace the object
            # instead of mutating its fields.
            new_position = Position(
                symbol=fill.symbol,
                quantity=total_quantity,
                average_price=average_price,
            )

        new_positions = dict(self._positions)
        new_positions[fill.symbol] = new_position
        new_cash = self._cash - cost
        new_realized_pnl = self._realized_pnl - fill.expense

        # Commit point: all validation and construction succeeded.
        self._positions = new_positions
        self._cash = new_cash
        self._realized_pnl = new_realized_pnl
        return -fill.expense

    def _apply_sell(self, fill: Fill) -> Decimal:
        existing = self._positions.get(fill.symbol)

        if existing is None:
            raise ValueError(f"No open position for {fill.symbol}")

        if fill.quantity > existing.quantity:
            raise ValueError(
                "Cannot sell more than the held quantity "
                "(short selling is not supported)"
            )

        realized = (fill.price - existing.average_price) * fill.quantity - fill.expense
        proceeds = fill.quantity * fill.price - fill.expense
        if proceeds < 0:
            raise ValueError("Expense exceeds proceeds")
        remaining = existing.quantity - fill.quantity

        new_positions = dict(self._positions)
        if remaining == 0:
            # Exact in Decimal: 0.3 - 0.1 - 0.2 == 0, no epsilon needed.
            del new_positions[fill.symbol]
        else:
            # Copy-on-write: replace with a new frozen Position.
            new_positions[fill.symbol] = Position(
                symbol=fill.symbol,
                quantity=remaining,
                average_price=existing.average_price,
            )

        new_realized_pnl = self._realized_pnl + realized
        new_cash = self._cash + proceeds

        # Commit point: no ledger field changes before this line.
        self._positions = new_positions
        self._realized_pnl = new_realized_pnl
        self._cash = new_cash
        return realized
