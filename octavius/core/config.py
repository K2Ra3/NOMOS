from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    app_name: str = "OCTAVIUS"
    mode: str = "paper"
    live_trading: bool = False
    max_daily_loss_pct: float = 0.02
    max_position_pct: float = 0.10
    max_total_exposure_pct: float = 0.50
    max_drawdown_pct: float = 0.10

settings = Settings()
