from functools import wraps


from octavius.core.config import settings
from octavius.core.state import SystemState, SystemStatus


def _serialized(method):
    """Keep validation, state transition and failure handling under one lock."""
    @wraps(method)
    def run(self, *args, **kwargs):
        controller = self._execution_control
        if controller is None:
            return method(self, *args, **kwargs)
        with controller.lifecycle_lock():
            return method(self, *args, **kwargs)
    return run


class Orchestrator:
    REQUIRED_MODULES = (
        "data",
        "risk",
        "strategies",
        "execution",
    )

    def __init__(self):
        self.modules = {}
        self._execution_control = None
        self.state = SystemState(
            live_trading=settings.live_trading
        )

    def register(self, name, module):
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Invalid module name")

        name = name.strip()

        if module is None:
            raise ValueError("Module cannot be None")

        if name in self.modules:
            raise ValueError(
                f"Module already registered: {name}"
            )

        self.state.register_module(name)
        self.modules[name] = module

    def bind_execution(self, controller):
        """Opt-in durable execution. Other M4 modules keep the original API."""
        self.register("execution", controller)
        self._execution_control = controller

    def _move(self, target, transition):
        if self._execution_control is None:
            transition()
        else:
            self._execution_control.lifecycle(target, transition)

    def _validate_modules(self):
        missing = [
            name for name in self.REQUIRED_MODULES
            if name not in self.modules
        ]

        if missing:
            raise RuntimeError(
                f"Missing required modules: {missing}"
            )

    def _initialize_modules(self):
        for name in self.REQUIRED_MODULES:
            module = self.modules[name]
            initialize = getattr(module, "initialize", None)

            if callable(initialize):
                result = initialize()

                if result is False:
                    raise RuntimeError(
                        f"Module initialization failed: {name}"
                    )

    def _health_check(self):
        for name in self.REQUIRED_MODULES:
            module = self.modules[name]
            check = getattr(module, "health_check", None)

            if callable(check):
                result = check()

                if result is not True:
                    raise RuntimeError(
                        f"Module health check failed: {name}"
                    )

    @_serialized
    def prepare(self):
        self._validate_modules()

        if self.state.status == SystemStatus.READY:
            return

        if self.state.status in (
            SystemStatus.INITIALIZED,
            SystemStatus.STOPPED,
        ):
            try:
                self._initialize_modules()
                self._health_check()
                self._move(SystemStatus.READY, lambda: self.state.transition(SystemStatus.READY))

            except Exception as exc:
                self.fail(
                    f"Preparation failed: {exc}"
                )
                raise

            return

        if self.state.status == SystemStatus.HALTED:
            try:
                self._health_check()
                self._move(SystemStatus.READY, self.state.recover)

            except Exception as exc:
                raise RuntimeError(
                    f"Recovery checks failed; system remains "
                    f"{self.state.status.value}: {exc}"
                ) from exc

            return

        raise RuntimeError(
            f"Cannot prepare system in {self.state.status.value}"
        )

    @_serialized
    def start(self):
        if settings.mode != "paper":
            raise RuntimeError(
                "Only PAPER mode is supported"
            )

        if settings.live_trading or self.state.live_trading:
            raise RuntimeError(
                "Live trading is disabled"
            )

        if self.state.status != SystemStatus.READY:
            raise RuntimeError(
                "System is not READY"
            )

        try:
            self._validate_modules()
            self._health_check()

            risk_module = self.modules["risk"]
            risk_check = getattr(
                risk_module,
                "health_check",
                None
            )

            if not callable(risk_check):
                raise RuntimeError(
                    "Risk module missing health_check"
                )

            if risk_check() is not True:
                raise RuntimeError(
                    "Risk health check failed"
                )

            self._move(SystemStatus.RUNNING, lambda: self.state.transition(SystemStatus.RUNNING))

        except Exception as exc:
            self.fail(
                f"Startup failed: {exc}"
            )
            raise

    @_serialized
    def halt(self, reason):
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("Halt reason cannot be empty")
        module = self._execution_control
        if module is not None:
            if not module.request_halt(reason):
                raise RuntimeError("DC halt unconfirmed")
            return
        self.state.halt(reason)

    @_serialized
    def fail(self, reason):
        self.state.fail(reason)
        if self._execution_control is not None:
            if not self._execution_control.request_halt("ORCHESTRATOR_ERROR"):
                raise RuntimeError("DC error stop unconfirmed")

    @_serialized
    def recover(self):
        # Explicit, controlled recovery only. HALTED systems return to
        # READY after a health check. Systems in ERROR recover to
        # STOPPED and must be prepared again; they never go directly
        # to RUNNING. A failed recovery leaves the state unchanged,
        # and no trading happens during recovery.
        if self.state.status == SystemStatus.HALTED:
            self._health_check()
            self._move(SystemStatus.READY, self.state.recover)
            return

        if self.state.status == SystemStatus.ERROR:
            try:
                self._health_check()
            except Exception as exc:
                raise RuntimeError(
                    "Recovery health check failed; "
                    "system remains ERROR: "
                    f"{exc}"
                ) from exc

            self._move(SystemStatus.STOPPED, self.state.recover_from_error)
            return

        raise RuntimeError(
            f"Cannot recover system in {self.state.status.value}"
        )

    def report(self):
        print("OCTAVIUS ORCHESTRATOR")
        print(f"Mode: {settings.mode.upper()}")
        print(f"Live Trading: {self.state.live_trading}")
        print(f"System Status: {self.state.status.value}")
        print(f"Registered Modules: {len(self.modules)}")

        for name in self.modules:
            print(f"- {name}: REGISTERED")


if __name__ == "__main__":
    Orchestrator().report()
