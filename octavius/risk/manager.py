from dataclasses import dataclass, field
from math import isfinite

from octavius.core.config import settings


@dataclass(frozen=True)
class RiskDecision:
    allowed: bool
    reason: str
    violations: list = field(default_factory=list)

    @property
    def approved(self) -> bool:
        # Backwards-compatible alias for the pre-M1 field name.
        return self.allowed


class RiskManager:
    def __init__(self):
        self.max_daily_loss_pct = settings.max_daily_loss_pct
        self.max_position_pct = settings.max_position_pct
        self.max_total_exposure_pct = settings.max_total_exposure_pct
        self.max_drawdown_pct = settings.max_drawdown_pct

        if not isfinite(self.max_daily_loss_pct):
            raise ValueError("Invalid max_daily_loss_pct")

        if not 0 < self.max_daily_loss_pct < 1:
            raise ValueError("max_daily_loss_pct must be between 0 and 1")

        if not isfinite(self.max_position_pct):
            raise ValueError("Invalid max_position_pct")

        if not 0 < self.max_position_pct <= 1:
            raise ValueError("max_position_pct must be between 0 and 1")

        if not isfinite(self.max_total_exposure_pct):
            raise ValueError("Invalid max_total_exposure_pct")

        if not 0 < self.max_total_exposure_pct <= 1:
            raise ValueError("max_total_exposure_pct must be between 0 and 1")

        if not isfinite(self.max_drawdown_pct):
            raise ValueError("Invalid max_drawdown_pct")

        if not 0 < self.max_drawdown_pct < 1:
            raise ValueError("max_drawdown_pct must be between 0 and 1")

    def health_check(self) -> bool:
        # Startup health check only: verifies the risk thresholds are
        # configured with finite, in-range values. It never evaluates
        # a trade and never raises.
        try:
            return (
                isfinite(self.max_daily_loss_pct)
                and 0 < self.max_daily_loss_pct < 1
                and isfinite(self.max_position_pct)
                and 0 < self.max_position_pct <= 1
                and isfinite(self.max_total_exposure_pct)
                and 0 < self.max_total_exposure_pct <= 1
                and isfinite(self.max_drawdown_pct)
                and 0 < self.max_drawdown_pct < 1
            )
        except (TypeError, ValueError):
            return False

    def evaluate(
        self,
        account_equity: float,
        daily_pnl: float,
        current_drawdown: float,
        order_value: float,
        current_exposure: float = 0.0,
        open_positions: int = 0,
    ) -> RiskDecision:
        values = (
            account_equity,
            daily_pnl,
            current_drawdown,
            order_value,
            current_exposure,
            open_positions,
        )

        # Non-finite inputs make every further check undefined, so they
        # are reported on their own.
        if not all(isfinite(v) for v in values):
            return RiskDecision(False, "Invalid numeric input",
                                ["Invalid numeric input"])

        input_violations = []

        if account_equity <= 0:
            input_violations.append("Invalid account equity")

        if order_value <= 0:
            input_violations.append("Invalid order size")

        if current_exposure < 0:
            input_violations.append("Invalid current exposure")

        if open_positions < 0:
            input_violations.append("Invalid open positions")

        if current_drawdown < 0 or current_drawdown > 1:
            input_violations.append("Invalid current drawdown")

        if input_violations:
            return RiskDecision(
                False, "; ".join(input_violations), input_violations
            )

        violations = []

        daily_loss_limit = (
            account_equity * self.max_daily_loss_pct
        )

        if daily_pnl <= -daily_loss_limit:
            violations.append("Daily loss limit reached")

        if current_drawdown >= self.max_drawdown_pct:
            violations.append("Maximum drawdown limit reached")

        max_position = account_equity * self.max_position_pct

        if order_value > max_position:
            violations.append("Position limit exceeded")

        max_total_exposure = account_equity * self.max_total_exposure_pct

        if current_exposure + order_value > max_total_exposure:
            violations.append("Total exposure limit exceeded")

        if violations:
            return RiskDecision(False, "; ".join(violations), violations)

        return RiskDecision(True, "Risk checks passed", [])
