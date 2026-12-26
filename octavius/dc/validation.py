"""Reconstruct canonical inputs from domain values, before accepting or replaying."""
from datetime import datetime
from decimal import Decimal
import re

from octavius.core._fill_identity import _positive
from .contracts import (COST_POLICY, OPERATOR, checked_text, counter, observation, positive,
                        prices, same, symbol, trade, utc)
from .model import require


def _prices(rows):
    return {k: None if v is None else Decimal(v) for k, v in rows}


def _scalar(tag, value):
    if tag == "null":
        return None
    if tag == "str":
        require(type(value) is str and len(value.encode()) <= 256)
        return value
    if tag == "bytes":
        require(type(value) is str and len(value) <= 512)
        return bytes.fromhex(value)
    if tag == "dec":
        return Decimal(value)
    if tag == "int":
        return int(value)
    if tag == "f64":
        return float.fromhex(value)
    if tag == "bool" and type(value) is bool:
        return value
    raise ValueError("unrecognized trade scalar")


def _trade(ledger, source, op, a):
    r, c = a["reserve"], a["candidate"]
    kw = dict(intent=r[3], event=r[4], expires_at=int(r[9]), intent_version=int(r[8]),
              version=a["version"], digest_version=a["digest_version"],
              freeze_ref=a["freeze_ref"], observed_at=a["observed_at"], fill_id=a["fill_id"])
    if a["extensions"]:
        kw["fee"] = _scalar(*a["extensions"][0][1])
    if a["raw"] is not None:
        raw = {k: _scalar(*v) for k, v in a["raw"]}
        kw.update(symbol_name=raw["symbol"], side=raw["side"], quantity=raw["quantity"],
                  price=raw["price"], order_id=raw["order_id"], source_sequence=raw["sequence"],
                  timestamp=datetime.fromisoformat(raw["timestamp"]) if raw["timestamp"] else None)
    else:
        kw.update(symbol_name=r[5], side=r[6], quantity=Decimal(r[7]))
        if c is not None:
            kw.update(price=Decimal(c[11]), timestamp=datetime.fromisoformat(c[12]),
                      order_id=c[6], source_sequence=int(c[7]) if c[7] is not None else None)
    return trade(ledger, source, op, **kw)


def validate(accepted, ledger):
    env, n, epoch, generation, fixed, prior, received, nonce, op, a, proof = accepted
    source = checked_text(env[2])
    checked_text(env[3])
    require(env[:2] == ["envelope/v1", checked_text(ledger)])
    positive(n)
    positive(epoch)
    counter(generation)
    require((source == OPERATOR) == (generation == 0))
    require(utc(datetime.fromisoformat(received)) == received)
    require(re.fullmatch("[0-9a-f]{64}", nonce) if op == "reserve" else nonce is None)
    if op in ("submit", "freeze", "reserve", "retire"):
        expected = _trade(ledger, source, op, a)
    elif op == "observe":
        q = a["quote"]
        expected = dict(quote=observation(source, datetime.fromisoformat(q[1]), _prices(q[-1])))
    elif op == "genesis":
        cash = a["cash"]
        expected = dict(cash="0" if cash == "0" else _positive(Decimal(cash)),
                        positions=[[symbol(k), _positive(Decimal(q)), _positive(Decimal(p))]
                                   for k, q, p in a["positions"]])
        if "cost_policy" in a:
            expected["cost_policy"] = COST_POLICY
    elif op in ("register", "rollback", "close"):
        expected = dict(name=checked_text(a["name"]), generation=positive(a["generation"]))
        require(a["name"] != OPERATOR)
        if op == "register":
            require(type(a["observe"]) is bool and a["symbols"] and bool(a["sides"]) != a["observe"]
                    and set(a["sides"]) <= {"buy", "sell"})
            expected.update(revision=checked_text(a["revision"]), observe=a["observe"],
                            symbols=sorted({symbol(k) for k in a["symbols"]}),
                            sides=sorted(set(a["sides"])))
    elif op == "halt":
        expected = dict(reason=checked_text(a["reason"]))
    elif op == "clear":
        expected = dict(cause=counter(a["cause"]), evidence=checked_text(a["evidence"]),
                        remedy=checked_text(a["remedy"]), epoch=epoch)
    elif op == "restore":
        fixes = a["fixes"]
        require(len(dict(fixes)) == len(fixes))
        expected = dict(evidence=checked_text(a["evidence"]),
                        fixes=sorted([[counter(i), prices(_prices(p))] for i, p in fixes]))
    elif op == "checkpoint":
        require(type(a["closing"]) is bool)
        expected = dict(closing=a["closing"])
    else:
        require(op == "session")
        damage = a["damage"]
        require(damage is None or re.fullmatch("[0-9a-f]{64}", damage))
        expected = dict(epoch=epoch, damage=damage)
        if "recovery" in a:
            anchor, previous, approval, reconciliation = a["recovery"]
            require(anchor == prior and positive(previous) + 1 == epoch and damage is None)
            require(checked_text(approval).strip() and checked_text(reconciliation).strip())
            expected["recovery"] = a["recovery"]
    require(same(expected, a))
