"""Single-symbol Bar adapter. Intent allocation remains upstream."""

from dataclasses import dataclass
from decimal import Decimal

from octavius.data.models import Bar
from octavius.strategies.signal import Signal

from .contracts import checked_text, counter
from .runtime import execute_signal


@dataclass(frozen=True, slots=True)
class DurableIntent:
    intent_id: str
    requests: tuple[str, str, str]
    expires_at: int
    signal: Signal

    def __post_init__(self):
        checked_text(self.intent_id)
        counter(self.expires_at)
        if type(self.requests) is not tuple or len(self.requests) != 3:
            raise ValueError("reserve, freeze and submit request IDs required")
        if len({checked_text(k) for k in self.requests}) != 3:
            raise ValueError("request IDs must be distinct")
        if type(self.signal) is not Signal:
            raise TypeError("expected Signal")


def process_bar(core, part, observation_id, bar, intents=()):
    """The trusted host supplies a recorded Bar and its already durable intents.

    No signal still means an observation. Do not re-price, synthesize IDs from
    array offsets, or recover strategy state. Retry pending steps by their
    original request keys. No external callbacks inside the writer transaction.
    """
    if type(bar) is not Bar:
        raise TypeError("expected Bar")
    batch = tuple(intents)
    if any(type(i) is not DurableIntent or i.signal.symbol != bar.symbol for i in batch):
        raise ValueError("durable same-symbol intents required")
    request_keys = [key for item in batch for key in item.requests]
    if (len(set(request_keys)) != len(request_keys)
            or len({item.intent_id for item in batch}) != len(batch)):
        raise ValueError("duplicate request or intent within Bar")
    price = Decimal(str(bar.close))
    observation = core.observe(observation_id, bar.timestamp, {bar.symbol: price})
    results = []
    if observation["status"] not in ("OBSERVED", "OBS_DUPLICATE"):
        return observation, results
    for item in batch:
        if not core.health_check():
            break
        result = execute_signal(part, item.requests, item.intent_id, item.signal,
                                item.expires_at, bar.timestamp, price,
                                observed_at=observation["obs_seq"])
        results.append(result)
        if result["status"] in ("DENIED", "UNKNOWN_RESULT", "HALTED", "CONFLICT",
                                "NOT_RUNNING", "REQUEST_ID_REUSE"):
            break
    return observation, results
