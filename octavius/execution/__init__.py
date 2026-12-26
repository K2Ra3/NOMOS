from octavius.execution.executor import ExecutionResult, SimulatedExecutor

__all__ = [
    "EquityPoint",
    "ExecutionResult",
    "PaperTradingRunner",
    "RunEvent",
    "RunSummary",
    "SimulatedExecutor",
]


def __getattr__(name):
    if name in ("EquityPoint", "PaperTradingRunner", "RunEvent", "RunSummary"):
        from . import runner
        return getattr(runner, name)
    raise AttributeError(name)
