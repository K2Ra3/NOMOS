"""Simulated execution with a mandatory per-order risk gate.

SimulatedExecutor turns strategy Signals into Fills against a
Portfolio. It is the ONLY module that calls Portfolio.apply_fill, and
it does so from exactly one call site, so every ledger change flows
through this file.

Risk gate (D5): every BUY signal must pass RiskManager.evaluate before
a Fill is constructed. The gate uses the live portfolio state
(equity, exposure, open positions) plus the calendar-day P&L and the
session drawdown (see below). A rejected buy never constructs a Fill
and never touches the Portfolio. If the portfolio cannot be valued
when the gate runs (missing or invalid prices), the gate fails
closed: the buy is rejected with a "Risk evaluation failed" reason
instead of trading on an unknown equity.

SELL signals deliberately skip the size/exposure gate: selling reduces
exposure, and blocking an exit is the greater risk. Sells still travel
the same unified path (price lookup, Fill construction, apply_fill),
and the Portfolio itself rejects oversells and sells without a
position; the executor converts those rejections into failed results.
A broken valuation does not block sells either: the exit path stays
open when the gate cannot run.

Calendar-day P&L vs session P&L (M4): these are different numbers
and must never be mixed up.
- The UTC calendar date of an observation timestamp selects the
  accounting day. The first-observation baseline is the equity at
  the first observation on that UTC date. In a runner, the first
  bar of the UTC date is that observation because every bar calls
  advance_time before strategy evaluation.
- daily_pnl is current equity minus the first-observation baseline
  for the current UTC date. This is the value RiskManager.evaluate
  receives as daily_pnl, so the 2% daily loss limit is a real
  per-day limit after the baseline is observed.
- Overnight gap attribution: price movement between the last
  observation of the prior UTC date and the first observation of
  the new UTC date is included in session_pnl and drawdown, but
  not in the new day's daily_pnl, because the new day baseline is
  set at that first observation. Movement after the baseline is
  new-day daily_pnl. The executor cannot know equity at a midnight
  it never observed; callers that move prices or apply fills
  without going through execute() must drive at least one
  observation per day for the day boundary to be exact.
- session_pnl is the whole-session P&L: current equity minus the
  session-start equity. In a runner, rebase_session sets that
  start at the first bar's as-of equity. It never resets at a day
  boundary.
- session_drawdown is measured against the session peak: the highest
  equity observed at any execute() call or risk evaluation so far.
  The peak ratchets on every observation, not only on buys, so a
  peak reached between buys is still recorded. The peak never
  resets at a day boundary: drawdown is a session-level concept.

Fill log: every Fill the executor successfully applies is recorded
in order (see the fills property). The log is the audit trail for
the ledger: replaying it from the initial cash must reproduce the
portfolio exactly, which proves no fill was applied twice or
dropped. The executor constructs each Fill once and applies it
once; duplicate application cannot happen through this module.

Halt: Portfolio.apply_fill is atomic, so an unexpected
(non-ValueError) exception leaves cash, positions, and realized P&L
unchanged. The executor still halts as a fail-stop defense: it
records the reason, refuses all further executions (each signal
returns a failed result), and stays halted. Expected rejections
(ValueError from portfolio rules) never halt. The runner checks the
halted flag after each bar and stops the run, preserving the state.

Pricing: fills execute at the injected price_lookup callback, with no
fees and no slippage in M4. The caller supplies the timestamp
(typically the current bar's time, for as-of semantics); without one,
the Fill defaults to the wall-clock UTC time.

execute() never lets an execution failure escape: every signal yields
one ExecutionResult, and signal-level failures (risk rejection,
oversell, no position, missing price, callback errors) become
filled=False results with a reason. Programmer errors are the
exception: passing a non-Signal, or a non-timezone-aware timestamp,
raises immediately instead of producing a result.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timezone

from octavius.portfolio import Fill, Portfolio
from octavius.risk.manager import RiskDecision, RiskManager
from octavius.strategies.signal import Signal


@dataclass(frozen=True)
class ExecutionResult:
    """Outcome of executing one signal."""

    signal: Signal
    filled: bool
    fill: Fill | None
    reason: str


class SimulatedExecutor:
    """Turn signals into fills, gated by the RiskManager on buys."""

    def __init__(
        self,
        portfolio: Portfolio,
        risk_manager: RiskManager,
        price_lookup: Callable[[str], float | None],
    ):
        if not isinstance(portfolio, Portfolio):
            raise TypeError("portfolio must be a Portfolio")

        if not isinstance(risk_manager, RiskManager):
            raise TypeError("risk_manager must be a RiskManager")

        if not callable(price_lookup):
            raise ValueError("Price lookup must be callable")

        self._portfolio = portfolio
        self._risk_manager = risk_manager
        self._price_lookup = price_lookup
        self._session_start_equity = portfolio.equity()
        self._peak_equity = self._session_start_equity
        # The construction day starts at the session equity: the
        # executor's first observation of its own day.
        self._current_day = datetime.now(timezone.utc).date()
        self._day_start_equity = self._session_start_equity
        self._last_observation_timestamp: datetime | None = None
        self._session_initialized = True
        self._observations_started = False
        self._initialization_pending = False
        self._fills: list[Fill] = []
        self._halted = False
        self._halt_reason = ""

    @property
    def portfolio(self) -> Portfolio:
        """The portfolio this executor trades (read-only access)."""
        return self._portfolio

    @property
    def price_lookup(self) -> Callable[[str], float | None]:
        """The current price callback."""
        return self._price_lookup

    @property
    def session_start_equity(self) -> float:
        """Equity when the session started (executor construction)."""
        return self._session_start_equity

    @property
    def peak_equity(self) -> float:
        """Highest equity observed so far (the session peak)."""
        return self._peak_equity

    @property
    def current_day(self) -> date:
        """UTC date of the current trading day being tracked."""
        return self._current_day

    @property
    def day_start_equity(self) -> float:
        """Equity at the first observation of the current UTC day."""
        return self._day_start_equity

    @property
    def last_observation_timestamp(self) -> datetime | None:
        """Latest successfully accepted observation time (UTC)."""
        return self._last_observation_timestamp

    @property
    def session_initialized(self) -> bool:
        """True when a complete risk baseline is established."""
        return self._session_initialized

    @property
    def daily_pnl(self) -> float:
        """Calendar-day P&L: equity minus the day-start equity.

        Raises if the portfolio cannot be valued right now, like
        equity() itself.
        """
        return self._portfolio.equity() - self._day_start_equity

    @property
    def session_pnl(self) -> float:
        """Whole-session P&L: equity minus the session-start equity.

        Raises if the portfolio cannot be valued right now, like
        equity() itself.
        """
        return self._portfolio.equity() - self._session_start_equity

    @property
    def session_drawdown(self) -> float:
        """Drawdown against the session peak: (peak - equity) / peak.

        Raises if the portfolio cannot be valued right now, like
        equity() itself.
        """
        equity = self._portfolio.equity()

        if self._peak_equity > 0:
            return (self._peak_equity - equity) / self._peak_equity

        return 0.0

    @property
    def fills(self) -> tuple[Fill, ...]:
        """Every Fill applied so far, in application order."""
        return tuple(self._fills)

    @property
    def halted(self) -> bool:
        """True once an unexpected ledger failure halted trading."""
        return self._halted

    @property
    def halt_reason(self) -> str:
        """Why the executor halted ("" when not halted)."""
        return self._halt_reason

    def set_price_lookup(
        self, price_lookup: Callable[[str], float | None]
    ) -> None:
        """Replace the price callback.

        The PaperTradingRunner uses this to bind the callback to the
        run's as-of price source, so fills are priced at the current
        bar instead of at the latest known price (which would be
        look-ahead bias).
        """
        if not callable(price_lookup):
            raise ValueError("Price lookup must be callable")

        self._price_lookup = price_lookup

    def _normalize_observation_timestamp(
        self, timestamp: datetime
    ) -> datetime:
        if (
            not isinstance(timestamp, datetime)
            or timestamp.tzinfo is None
        ):
            raise ValueError(
                "timestamp must be a timezone-aware datetime"
            )

        normalized = timestamp.astimezone(timezone.utc)
        last = self._last_observation_timestamp
        if last is not None and normalized < last:
            raise ValueError(
                "observation timestamp must be monotonic: "
                f"{normalized.isoformat()} is before "
                f"{last.isoformat()}"
            )
        return normalized

    def _establish_initial_baseline(
        self, normalized: datetime, equity: float
    ) -> None:
        self._session_start_equity = equity
        self._peak_equity = equity
        self._current_day = normalized.date()
        self._day_start_equity = equity
        self._last_observation_timestamp = normalized
        self._session_initialized = True
        self._observations_started = True
        self._initialization_pending = False

    def rebase_session(self, timestamp: datetime) -> bool:
        """Initialize session risk state at the first observation.

        The runner calls this after binding the as-of price source
        and setting it to the first bar. Session start, peak, and
        day-start equity therefore use the first observed bar's
        equity, not construction-time valuation under a caller's
        latest-price callback.

        State transition: UNINITIALIZED -> INITIALIZED. This is
        initialization only. Once any observation has succeeded,
        rebase_session is rejected before any state change,
        including a repeat at the same timestamp. Runtime session
        restart is not supported in M4; a restart cannot clear the
        current UTC day's loss record or session drawdown. Daily
        baselines change only when advance_time crosses into a new
        UTC calendar day. Returns True when initialization is
        established and False when valuation fails; on False the
        executor remains uninitialized and all prior baselines are
        left unchanged.
        """
        if self._observations_started:
            raise ValueError(
                "rebase_session is initialization-only and cannot "
                "reset risk baselines after observations begin"
            )

        normalized = self._normalize_observation_timestamp(timestamp)

        try:
            equity = self._portfolio.equity()
        except Exception:  # noqa: BLE001 - observation only, never fatal
            self._initialization_pending = True
            self._session_initialized = False
            return False

        self._establish_initial_baseline(normalized, equity)
        return True

    def advance_time(self, timestamp: datetime) -> bool:
        """Advance the executor's time state to ``timestamp``.

        Observation timestamps are monotonic in UTC: a timestamp
        earlier than the latest successfully accepted observation
        is rejected before any state changes. Repeating the same
        timestamp is allowed and does not reset the day baseline.
        The first successful observation is the only complete
        initialization point: it establishes session start, peak,
        UTC day, daily baseline, and last observation timestamp
        from the same observed equity. Later observations update
        the calendar-day boundary on a UTC day switch and ratchet
        the session peak. Called by execute() on every call, so
        the day P&L and the drawdown always reflect the latest
        observed time.

        Returns True when the observation is accepted and False
        when valuation fails. On False, the time state is left
        unchanged, including the last accepted timestamp and the
        initialized flag; execute() refuses normal operation until
        initialization succeeds.
        """
        normalized = self._normalize_observation_timestamp(timestamp)
        day = normalized.date()

        try:
            equity = self._portfolio.equity()
        except Exception:  # noqa: BLE001 - observation only, never fatal
            return False

        if self._initialization_pending:
            self._establish_initial_baseline(normalized, equity)
            return True

        new_current_day = self._current_day
        new_day_start_equity = self._day_start_equity
        if day != self._current_day:
            new_current_day = day
            new_day_start_equity = equity

        new_peak_equity = max(self._peak_equity, equity)

        self._current_day = new_current_day
        self._day_start_equity = new_day_start_equity
        self._peak_equity = new_peak_equity
        self._last_observation_timestamp = normalized
        self._observations_started = True
        return True

    def execute(
        self,
        signals: list[Signal],
        timestamp: datetime | None = None,
    ) -> list[ExecutionResult]:
        """Execute each signal, returning one result per signal."""
        if timestamp is not None and (
            not isinstance(timestamp, datetime)
            or timestamp.tzinfo is None
        ):
            raise ValueError("timestamp must be a timezone-aware datetime")

        for signal in signals:
            if not isinstance(signal, Signal):
                raise TypeError("execute expects a list of Signals")

        if self._halted:
            return [
                ExecutionResult(
                    signal,
                    False,
                    None,
                    f"Executor halted: {self._halt_reason}",
                )
                for signal in signals
            ]

        self.advance_time(
            timestamp if timestamp is not None
            else datetime.now(timezone.utc)
        )

        if self._initialization_pending:
            return [
                ExecutionResult(
                    signal,
                    False,
                    None,
                    "Executor initialization pending: "
                    "valuation unavailable",
                )
                for signal in signals
            ]

        return [
            self._execute_one(signal, timestamp) for signal in signals
        ]

    @staticmethod
    def _post(portfolio: Portfolio, fill: Fill):
        """One posting site for the M4 executor and DC's isolated working copy."""
        return portfolio.apply_fill(fill)

    def _risk_check(self, signal: Signal, price: float) -> RiskDecision:
        equity = self._portfolio.equity()
        self._peak_equity = max(self._peak_equity, equity)
        daily_pnl = equity - self._day_start_equity

        if self._peak_equity > 0:
            drawdown = (self._peak_equity - equity) / self._peak_equity
        else:
            drawdown = 0.0

        return self._risk_manager.evaluate(
            account_equity=equity,
            daily_pnl=daily_pnl,
            current_drawdown=drawdown,
            order_value=signal.quantity * price,
            current_exposure=self._portfolio.total_exposure(),
            open_positions=self._portfolio.open_positions,
        )

    def _execute_one(
        self, signal: Signal, timestamp: datetime | None
    ) -> ExecutionResult:
        if self._halted:
            return ExecutionResult(
                signal,
                False,
                None,
                f"Executor halted: {self._halt_reason}",
            )

        try:
            price = self._price_lookup(signal.symbol)

            if price is None:
                return ExecutionResult(
                    signal,
                    False,
                    None,
                    f"No valid price available for {signal.symbol}",
                )

            if signal.side == "buy":
                try:
                    decision = self._risk_check(signal, price)
                except Exception as exc:  # noqa: BLE001 - fail closed
                    # The gate cannot run without a valuation: reject
                    # instead of trading on an unknown equity.
                    return ExecutionResult(
                        signal,
                        False,
                        None,
                        f"Risk evaluation failed: {exc}",
                    )

                if not decision.allowed:
                    return ExecutionResult(
                        signal,
                        False,
                        None,
                        f"Risk rejected: {decision.reason}",
                    )

            if timestamp is None:
                fill = Fill(signal.symbol, signal.side,
                            signal.quantity, price)
            else:
                fill = Fill(signal.symbol, signal.side,
                            signal.quantity, price,
                            timestamp=timestamp)

            try:
                self._post(self._portfolio, fill)
            except ValueError as exc:
                # Expected portfolio rule rejections (insufficient
                # cash, oversell, no open position): failed result,
                # no halt, the ledger is untouched.
                return ExecutionResult(signal, False, None, str(exc))
            except Exception as exc:  # noqa: BLE001 - fail stop
                # apply_fill is atomic, so the ledger is unchanged;
                # halt anyway instead of continuing after an
                # unexpected ledger-path failure.
                self._halted = True
                self._halt_reason = (
                    f"apply_fill failed unexpectedly: {exc}"
                )
                return ExecutionResult(
                    signal,
                    False,
                    None,
                    f"Executor halted: {exc}",
                )

            self._fills.append(fill)
            return ExecutionResult(signal, True, fill, "Filled")
        except ValueError as exc:
            # Invalid fill inputs (Fill construction) land here.
            return ExecutionResult(signal, False, None, str(exc))
        except Exception as exc:  # noqa: BLE001 - contract: never escape
            # Price-callback failures and anything unexpected become a
            # failed result for this signal only; other signals still
            # execute.
            return ExecutionResult(
                signal, False, None, f"Execution failed: {exc}"
            )
