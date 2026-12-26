"""Money helpers: the single conversion rule from input to Decimal.

All financial arithmetic in the portfolio package uses Decimal so that
quantities such as 0.1 and 0.2 behave exactly (0.3 - 0.1 - 0.2 == 0).
Every numeric entry point (Fill, Position, Portfolio construction,
valuation prices) converts through to_decimal(), which is the one place
that knows how each input type is handled.

In particular, floats convert through str(), so 0.1 stays 0.1.
Constructing Decimal directly from a binary float is forbidden: it
exposes the float's binary expansion (0.1 becomes
0.1000000000000000055511151231257827...), which would defeat the whole
point of the Decimal ledger.
"""

import math
from decimal import Decimal, InvalidOperation


def to_decimal(value, name: str) -> Decimal:
    """Convert ``value`` to Decimal under one explicit rule.

    - bool is always rejected (bool is an int subclass, so it must be
      checked before int);
    - int converts exactly with Decimal(value);
    - float must be finite, then converts through Decimal(str(value));
    - Decimal is returned as-is after a finiteness check;
    - str is stripped and parsed; InvalidOperation becomes ValueError;
    - anything else is rejected with ValueError.
    """
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a number, not a bool")

    if isinstance(value, int):
        return Decimal(value)

    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{name} must be finite")
        return Decimal(str(value))

    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"{name} must be finite")
        return value

    if isinstance(value, str):
        try:
            parsed = Decimal(value.strip())
        except InvalidOperation:
            raise ValueError(
                f"{name} must be a valid decimal number"
            ) from None
        if not parsed.is_finite():
            raise ValueError(f"{name} must be finite")
        return parsed

    raise ValueError(f"{name} must be a number")
