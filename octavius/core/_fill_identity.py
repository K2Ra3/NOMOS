"""Paper Fill v1.3, sections 3.1-3.2. No clock, random IDs or trading API."""

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256


def checked_text(value: str) -> str:
    if type(value) is not str or not 1 <= len(value) <= 256:
        raise ValueError("expected nonempty text up to 256 UTF-8 bytes")
    if len(value.encode("utf-8")) > 256:
        raise ValueError("text exceeds 256 UTF-8 bytes")
    return value


def derived_id(ledger_id: str, source_id: str, source_event_id: str) -> str:
    digest = sha256(b"fill-id/v2")
    for field in (ledger_id, source_id, source_event_id):
        raw = checked_text(field).encode("utf-8")
        digest.update(len(raw).to_bytes(4, "big"))
        digest.update(raw)
    return digest.hexdigest()


def _positive(value: Decimal) -> str:
    # Inputs here are already parsed. Bound expansion before fixed-point format.
    if type(value) is not Decimal or not value.is_finite() or value <= 0:
        raise ValueError("expected positive finite Decimal")
    if not -18 <= value.adjusted() <= 18 or len(str(value)) > 256:
        raise ValueError("decimal outside v1 bounds")
    digits = value.as_tuple().digits
    significant = len(digits)
    while significant > 1 and digits[significant - 1] == 0:
        significant -= 1
    if significant > 28:
        raise ValueError("more than 28 significant digits")
    fixed = format(value, "f")
    return fixed.rstrip("0").rstrip(".") if "." in fixed else fixed


@dataclass(frozen=True, slots=True, kw_only=True)
class EconomicFill:
    ledger_id: str
    source_id: str
    symbol: str
    side: str
    quantity: Decimal
    price: Decimal
    timestamp: datetime
    source_event_id: str | None = None
    intent_id: str | None = None
    order_id: str | None = None
    source_sequence: int | None = None

    def canonical(self, *, digest_version: int = 2) -> bytes:
        """Version 1 is for historical fixtures only. Never write it as v2."""
        if type(digest_version) is not int or digest_version not in (1, 2):
            raise ValueError("unsupported digest version")
        checked_text(self.ledger_id)
        checked_text(self.source_id)
        if self.source_event_id is None and self.intent_id is None:
            raise ValueError("missing durable event or intent key")
        for field in (self.source_event_id, self.intent_id, self.order_id):
            if field is not None:
                checked_text(field)
        seq = self.source_sequence
        if seq is not None and (type(seq) is not int or not 0 <= seq < 2**63):
            raise ValueError("invalid source_sequence")
        symbol = checked_text(checked_text(self.symbol).strip().upper())
        side = checked_text(self.side).strip().lower()
        if side not in ("buy", "sell"):
            raise ValueError("invalid side")
        ts = self.timestamp
        if type(ts) is not datetime or ts.utcoffset() is None:
            raise ValueError("explicit timezone required")
        try:
            utc = ts.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
        except OverflowError as exc:
            raise ValueError("timestamp outside UTC range") from exc
        values = [
            str(digest_version), "1", self.source_id, self.source_event_id,
            self.intent_id, self.order_id, None if seq is None else str(seq),
            symbol, side, _positive(self.quantity), _positive(self.price), utc,
        ]
        if digest_version == 2:
            values.insert(2, self.ledger_id)
            values.append("ABSENT")
        return json.dumps(values, ensure_ascii=False, allow_nan=False,
                          separators=(",", ":")).encode("utf-8")
