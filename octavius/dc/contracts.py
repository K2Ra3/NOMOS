"""Canonical paper inputs. The process hosting the core is the trust boundary."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256

from octavius.core._fill_identity import EconomicFill, _positive, checked_text
from octavius.core.config import settings
from octavius.risk.manager import RiskManager

_ABSENT = object()
COST_POLICY = "paper-v1:fee10-halfspread2-slippage3-bps"
OPERATOR = "@control"
LIMITS = (0.02, 0.10, 0.50, 0.10)
VERSION = ["1", "2", "1", "1", "1"]
ZERO = "0" * 64


def policy():
    risk = RiskManager()
    limits = (risk.max_daily_loss_pct, risk.max_position_pct,
              risk.max_total_exposure_pct, risk.max_drawdown_pct)
    if (settings.mode != "paper" or settings.live_trading is not False
            or not risk.health_check() or limits != LIMITS):
        raise RuntimeError("DC requires the frozen PAPER risk policy")
    return risk


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


def digest(value):
    return sha256(encode(value)).hexdigest()


def utc(ts):
    if type(ts) is not datetime or ts.utcoffset() is None:
        raise ValueError("explicit timezone required")
    return ts.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def counter(n):
    if type(n) is not int or not 0 <= n < 2**63:
        raise ValueError("expected a nonnegative integer")
    return n


def symbol(value):
    return checked_text(checked_text(value).strip().upper())


def economic(value):
    raw = _positive(value)
    if Decimal(str(float(value))) != value:
        raise ValueError("not representable on the paper risk boundary")
    return raw


def prices(values):
    if type(values) is not dict or len(values) > 1024:
        raise ValueError("expected a bounded price mapping")
    result = {}
    for key, value in values.items():
        k = symbol(key)
        if k in result:
            raise ValueError("duplicate normalized symbol")
        result[k] = None if value is None else economic(value)
    return [[k, v] for k, v in sorted(result.items())]


def observation(source, timestamp, values):
    return ["obs/v1", utc(timestamp), source, "1", *VERSION[-2:], prices(values)]


def trade(ledger, source, op, *, quantity, symbol_name, side, expires_at,
          intent=None, event=None, price=None, timestamp=None,
          order_id=None, source_sequence=None, version=1, freeze_ref=None, observed_at=None,
          fee=_ABSENT, digest_version=2, fill_id=None, intent_version=1):
    if fill_id is not None:
        checked_text(fill_id)
        if intent is None or op == "reserve":
            raise ValueError("fill_id requires a reserved target")
    future = (positive(version), positive(digest_version)) != (1, 2)
    raw = None
    if intent is None and positive(intent_version) != 1:
        raise ValueError("derived trades do not have an intent version")
    if future:
        for value in (quantity, price):
            if value is not None and type(value) not in (Decimal, int, bool, float, str, bytes):
                raise ValueError("unsupported future scalar")
            if type(value) in (str, bytes) and len(value) > 256:
                raise ValueError("unsupported scalar too long")
            if type(value) is str and len(value.encode()) > 256:
                raise ValueError("unsupported text too long")
        if timestamp is not None:
            utc(timestamp)
        raw = fields(dict(symbol=checked_text(symbol_name), side=checked_text(side),
                          quantity=quantity, price=price, order_id=order_id,
                          timestamp=timestamp.isoformat() if timestamp else None,
                          obs_seq=observed_at, sequence=source_sequence))
        if len(encode(raw)) > 4096:
            raise ValueError("unsupported input too large")
        if source_sequence is not None:
            counter(source_sequence)
    for key in (intent, event, order_id):
        if key is not None:
            checked_text(key)
    if intent is None and event is None:
        raise ValueError("stable event or intent required")
    if op != "submit" and intent is None:
        raise ValueError("intent required")
    side = checked_text(side).strip().lower()
    if side not in ("buy", "sell"):
        raise ValueError("invalid side")
    name = symbol(symbol_name)
    qty = None if future else economic(quantity)
    deadline = counter(expires_at)
    reserve = ["reserve/v1", ledger, source, intent, event, name, side, qty, str(positive(intent_version)), str(deadline)]
    candidate = None
    if not future and op in ("freeze", "submit"):
        economic(price)
        candidate = json.loads(EconomicFill(
            ledger_id=ledger, source_id=source, symbol=name, side=side,
            quantity=quantity, price=price, timestamp=timestamp,
            intent_id=intent, source_event_id=event, order_id=order_id,
            source_sequence=source_sequence,
        ).canonical())
    elif not future and any(v is not None for v in (price, timestamp, order_id, source_sequence)):
        raise ValueError("unexpected quote")
    if freeze_ref is not None:
        counter(freeze_ref)
        if op != "submit" or intent is None:
            raise ValueError("invalid frozen reference")
    if observed_at is not None:
        counter(observed_at)
        if op != "freeze":
            raise ValueError("observation version only applies to freeze")
    extension = []
    if fee is not _ABSENT:
        if fee is None:
            extension = [["fee", ["null", None]]]
        elif type(fee) is Decimal and fee.is_finite() and fee >= 0 and len(str(fee)) <= 256:
            extension = [["fee", ["dec", decimal_text(fee)]]]
        else:
            raise ValueError("expected a bounded Decimal fee field")
    return dict(fill_id=fill_id, raw=raw, reserve=reserve, candidate=candidate, version=positive(version),
                extensions=extension, digest_version=positive(digest_version),
                freeze_ref=freeze_ref, observed_at=observed_at)


def positive(value):
    if not counter(value):
        raise ValueError("positive version required")
    return value


def decimal_text(value):
    if not value.is_finite() or (value and abs(value.adjusted()) > 256):
        raise ValueError("unbounded decimal")
    if not value:
        return "0"
    if len(str(value)) > 256:
        raise ValueError("decimal too long")
    raw = format(value, "f")
    if len(raw) > 256:
        raise ValueError("expanded decimal too long")
    return raw.rstrip("0").rstrip(".") if "." in raw else raw


def typed(value):
    if value is None:
        return ["null", None]
    kind = type(value)
    if kind is bool:
        return ["bool", value]
    if kind is int:
        return ["int", str(value)]
    if kind is str:
        value.encode()
        return ["str", value]
    if kind is bytes:
        return ["bytes", value.hex()]
    if kind is Decimal:
        return ["dec", decimal_text(value)]
    if kind is float:
        encode(value)  # reject NaN and infinity
        return ["f64", value.hex()]
    if kind is datetime:
        return ["utc", utc(value)]
    if kind is list:
        return ["list", [typed(x) for x in value]]
    if kind is dict:
        return ["map", fields(value)]
    raise ValueError("unsupported field")


def fields(mapping):
    return [[k, typed(mapping[k])] for k in sorted(mapping, key=str.encode)]


def number(n):
    return None if n is None else str(counter(n))


def same(a, b):
    return digest(a) == digest(b) and encode(a) == encode(b)
