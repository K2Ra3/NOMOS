
from dataclasses import dataclass, field
from enum import Enum
from datetime import datetime, timezone


class SystemStatus(str, Enum):
    INITIALIZED = "INITIALIZED"
    READY = "READY"
    RUNNING = "RUNNING"
    HALTED = "HALTED"
    ERROR = "ERROR"
    STOPPED = "STOPPED"


@dataclass
class SystemState:
    status: SystemStatus = SystemStatus.INITIALIZED
    live_trading: bool = False
    registered_modules: list[str] = field(default_factory=list)
    last_error: str | None = None
    halt_reason: str | None = None
    updated_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )

    def _update(self):
        self.updated_at = datetime.now(timezone.utc)

    def _set_status(self, new_status: SystemStatus):
        self.status = new_status
        self._update()

    def transition(self, new_status: SystemStatus):
        allowed = {
            SystemStatus.INITIALIZED: {
                SystemStatus.READY,
            },
            SystemStatus.READY: {
                SystemStatus.RUNNING,
            },
            SystemStatus.RUNNING: set(),
            SystemStatus.HALTED: set(),
            SystemStatus.ERROR: set(),
            SystemStatus.STOPPED: {
                SystemStatus.READY,
            },
        }

        if new_status not in allowed[self.status]:
            raise ValueError(
                f"Invalid transition: {self.status} -> {new_status}"
            )

        self._set_status(new_status)

    def register_module(self, name: str):
        if self.status != SystemStatus.INITIALIZED:
            raise RuntimeError(
                "Modules can only be registered during INITIALIZED"
            )

        if not isinstance(name, str) or not name.strip():
            raise ValueError("Invalid module name")

        name = name.strip()

        if name in self.registered_modules:
            raise ValueError(f"Module already registered: {name}")

        self.registered_modules.append(name)
        self._update()

    def halt(self, reason: str):
        if self.status == SystemStatus.ERROR:
            raise RuntimeError("Cannot halt a system in ERROR")

        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("Halt reason cannot be empty")

        self.halt_reason = reason.strip()

        if self.status != SystemStatus.HALTED:
            self._set_status(SystemStatus.HALTED)
        else:
            self._update()

    def fail(self, reason: str):
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("Error reason cannot be empty")

        if self.status == SystemStatus.ERROR:
            self.last_error = reason.strip()
            self._update()
            return

        self.last_error = reason.strip()
        self._set_status(SystemStatus.ERROR)

    def recover(self):
        if self.status != SystemStatus.HALTED:
            raise RuntimeError(
                "Only a HALTED system can be recovered"
            )

        self.halt_reason = None
        self._set_status(SystemStatus.READY)

    def recover_from_error(self):
        # Controlled recovery from ERROR. Only an explicit call may
        # recover the system, and it lands in STOPPED: the system must
        # be prepared again before it can run. ERROR can never go
        # directly to RUNNING. A failed recovery leaves ERROR intact.
        if self.status != SystemStatus.ERROR:
            raise RuntimeError(
                "Only a system in ERROR can be recovered from error"
            )

        self.last_error = None
        self._set_status(SystemStatus.STOPPED)
