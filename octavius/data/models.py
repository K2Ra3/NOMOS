"""Market data models: symbols and OHLCV bars.

These are plain value types with strict validation. A Bar that fails
validation is rejected at construction, so downstream code (strategies,
risk, portfolio valuation) never sees malformed market data.
"""

from dataclasses import dataclass
from datetime import datetime
from math import isfinite


def normalize_symbol(symbol: str) -> str:
    """Validate and normalize a trading symbol.

    Returns the symbol stripped of surrounding whitespace and uppercased.
    Raises ValueError for anything that is not a non-empty string.
    """
    if not isinstance(symbol, str):
        raise ValueError("Symbol must be a string")

    normalized = symbol.strip().upper()

    if not normalized:
        raise ValueError("Symbol cannot be empty")

    return normalized


@dataclass(frozen=True)
class Bar:
    """One OHLCV bar for a symbol at a point in time.

    timestamp must be timezone-aware so bars from different sources are
    always comparable. Prices must be finite and positive; volume must
    be finite and non-negative. high must be at least max(open, close)
    and low at most min(open, close).
    """

    symbol: str
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float

    def __post_init__(self):
        normalized = normalize_symbol(self.symbol)
        object.__setattr__(self, "symbol", normalized)

        if not isinstance(self.timestamp, datetime):
            raise ValueError("Bar timestamp must be a datetime")

        if self.timestamp.tzinfo is None:
            raise ValueError("Bar timestamp must be timezone-aware")

        for name in ("open", "high", "low", "close"):
            value = getattr(self, name)

            if not isinstance(value, (int, float)) or not isfinite(value):
                raise ValueError(f"Bar {name} must be a finite number")

            if value <= 0:
                raise ValueError(f"Bar {name} must be positive")

        if not isinstance(self.volume, (int, float)):
            raise ValueError("Bar volume must be a number")

        if not isfinite(self.volume) or self.volume < 0:
            raise ValueError("Bar volume must be finite and non-negative")

        if self.high < max(self.open, self.close):
            raise ValueError("Bar high must be >= open and close")

        if self.low > min(self.open, self.close):
            raise ValueError("Bar low must be <= open and close")
