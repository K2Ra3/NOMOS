"""Fill v1.3 §3.3. Arrays here, never database column names, define hashes."""

import json

from octavius.core._fill_identity import derived_id

from .contracts import (LIMITS, VERSION, checked_text, digest, encode, fields,
                        number, positive)

CONFIG = fields(dict(zip(("max_daily_loss_pct", "max_position_pct",
                          "max_total_exposure_pct", "max_drawdown_pct"), LIMITS)))
NAMES = "ILRHWPCQX"


def ordered(rows, width=1):
    return sorted(rows, key=lambda row: encode(row[:width]))


def permissions(a):
    return fields({k: a[k] for k in ("revision", "symbols", "sides", "observe")})


def risk(s):
    r = s["risk"]
    return [s["session_id"], r["start"] is not None, r["start"], r["day"], r["opening"],
            r["peak"], r.get("last"), number(s["risk_version"]),
            [number(x) for x in sorted(s["gaps"] + ([s["quarantine"]] if s["quarantine"] else []))], *VERSION[-2:]]


def identity(rec):
    r, c = rec["reserve"], rec["payload"]
    return [rec["id"], r[2], r[4], r[3], rec["state"],
            encode(r).hex() if r[3] else None,
            encode(c).hex() if c else None, number(rec.get("frozen_obs")),
            digest(c) if rec["state"] in ("APPLIED", "REJECTED_BOUND") else None,
            rec.get("reason"), number(rec.get("seq")), rec.get("pnl"),
            *([rec["charges"], number(rec["receipt"])] if "charges" in rec else [])]


def projection(ledger, areas):
    if set(areas) != set(NAMES):
        raise ValueError("incomplete state")
    return ["state/v1", ledger, *(areas[k] for k in NAMES)]


def _queue(receipts):
    # Receipt numbers are canonical ASCII decimal strings. Lexicographic
    # order equals encode([number]) order, including "10" before "2".
    if all(type(row[0]) is str and row[0].isascii() and row[0].isdecimal()
           for row in receipts):
        rows = sorted(receipts, key=lambda row: row[0])
    else:
        rows = ordered(receipts)
    return [number(len(receipts)), rows]


def with_receipts(state_rows, receipts):
    """Only Q changes. Never mutate the source projection or its subarrays."""
    updated = state_rows.copy()
    updated[2 + NAMES.index("Q")] = _queue(receipts)
    return updated


def state(s, epoch, receipts):
    ids = ordered([identity(rec) for rec in s["identities"].values()])
    positions = ordered([[k, q, p, number(i)] for k, q, p, i in s["positions"]])
    ledger = [number(s["ledger_seq"]), s["cash"], s["realized"], positions]
    h = s["halt"] or {}
    halt = [bool(h), h.get("reason"), number(h.get("receipt"))]
    publish = [ledger[0], number(s["risk_version"]), number(s["obs_seq"])]
    grants = ordered([[k, number(g["generation"]), g["active"], permissions(g)]
                      for k, g in s["grants"].items()])
    config = [*VERSION, CONFIG, grants]
    if "cost_policy" in s:
        config.append(s["cost_policy"])
    queue = _queue(receipts)
    deadlines = ordered([[*json.loads(k), v] for k, v in s["deadlines"].items()], 3)
    quote = [publish[2], digest(s["quote"]) if s["quote"] else None, deadlines]
    return projection(s["ledger"], dict(I=ids, L=ledger, R=risk(s), H=halt,
                                        W=[number(epoch)], P=publish, C=config,
                                        Q=queue, X=quote))


def sections(projection):
    return {k: digest(["section/v1", k, rows])
            for k, rows in zip(NAMES, projection[2:], strict=True)}


def evidence(op, a):
    if op == "clear":
        return fields(dict(evidence=a["evidence"], remedy=a["remedy"]))
    if op == "restore":
        return fields(a)
    return None


def envelope(model, source, rid, op, a):
    ledger = model.ledger
    name = {"halt": "request_halt", "clear": "clear_halt", "close": "revoke"}.get(op, op)
    path = fid = event = intent = iv = expiry = fv = dv = ref = seq = None
    ext = []
    if op in ("reserve", "freeze", "submit", "retire"):
        r, c = a["reserve"], a["candidate"]
        intent, event, expiry = r[3], r[4], r[9]
        path = "reserved" if intent else "derived"
        iv = r[8] if intent else None
        fid = a["fill_id"] if intent else derived_id(ledger, source, event)
        fv, dv = (number(positive(a[k])) for k in ("version", "digest_version"))
        seq = c[7] if c else None
        ext = a["extensions"]
        ref = number(a["freeze_ref"])
        observed = number(a["observed_at"])
        if (fv, dv) != ("1", "2"):
            body = a["raw"]
            seq = dict(body)["sequence"][1]
        elif op == "reserve":
            body = r
        elif op == "freeze":
            body = [c, observed]
        elif op == "submit":
            body = c
        else:
            body = ["RETIRED"]
            # Legacy Part.retire also declares the original reservation terms.
            ext = fields(dict(symbol=r[5], side=r[6], quantity=r[7])) + ext
            ext.sort(key=lambda row: row[0].encode())
    elif op == "observe":
        body = a["quote"]
        if body[2] != source:
            raise ValueError("inconsistent observation source")
    elif op == "genesis":
        initial = state(model.snapshot(), 1, [])
        body = [initial[3], initial[4], initial[8]]
    elif op == "register":
        body = [a["name"], number(a["generation"]), permissions(a)]
    elif op in ("close", "rollback"):
        body = [a["name"], number(a["generation"])]
    elif op == "halt":
        body = [a["reason"]]
    elif op == "clear":
        body = [number(a["cause"]), digest(evidence(op, a))]
    elif op == "checkpoint":
        body = []
        if a["closing"]:
            ext = fields({"closing": True})
    elif op in ("session", "restore"):
        body = fields({k: v for k, v in a.items() if k != "epoch"})
    else:
        raise ValueError("unknown control")
    return ["envelope/v1", ledger, source, checked_text(rid), name, path, fid,
            event, intent, iv, expiry, fv, dv, ref, seq, body, ext]


def inputs(m, received, generation, epoch, env, proof):
    ref = env[13]
    if ref is None and env[4] == "submit" and env[8]:
        fid = m.alias.get(encode([env[2], "intent", env[8]]).decode())
        ref = number(m.identities.get(fid, {}).get("freeze_ref"))
    return ["accepted/v1", received, number(m.seq), number(m.rv), number(m.control),
            number(generation) if generation else None, number(epoch), number(m.obs),
            digest(m.quote) if m.quote else None, *VERSION[-2:], ref,
            digest(proof) if proof is not None else None]


def outcome(r):
    return [r["status"], r["reason"], r["fill_id"], number(r["ledger_seq"]),
            r["realized"], number(r["obs_seq"]), number(r["risk_version"])]


def receipt(accepted, result=None):
    env, n = accepted[:2]
    return [number(n), env[2], env[3], digest(env), digest(accepted[4]),
            "pending" if result is None else "terminal",
            None if result is None else outcome(result)]


def payload(event, s, accepted, result, prior_audit):
    env, n, epoch, _, fixed, _, _, _, op, a, proof = accepted
    rec = s["identities"].get(result["fill_id"], {})
    rv = number(s["risk_version"])
    if event == "RECEIPT_TERMINAL":
        return [digest(env), outcome(result)]
    if event == "LEDGER_GENESIS":
        return [digest(env)]
    if event == "SOURCE_CHANGED":
        return [a["name"], number(a["generation"]), s["grants"][a["name"]]["active"]]
    if event == "SESSION_STATE":
        return [number(epoch), not a.get("closing", False)]
    if event == "IDENTITY_RESERVED":
        return [digest(rec["reserve"])]
    if event == "CANDIDATE_FROZEN":
        return [digest(rec["payload"]), number(rec["frozen_obs"]), fixed[8]]
    if event == "IDENTITY_TOMBSTONED":
        return [rec["reason"], rv]
    if event == "FILL_APPLIED":
        return [digest(rec["payload"]), number(rec["seq"]), rec["pnl"], rv, *rec.get("charges", [])]
    if event == "FILL_REJECTED_BOUND":
        return [digest(rec["payload"]), rec["reason"], rv]
    if event == "FILL_REJECTED_UNBOUND":
        return [result["status"], result["reason"]]
    if event == "FILL_DUPLICATE_OBSERVED":
        return [digest(rec["payload"]), rec["state"]]
    if event == "FILL_CONFLICT_DETECTED":
        return [digest(rec["payload"]), digest(a["candidate"])]
    if event == "RISK_OBSERVED":
        return [number(s["obs_seq"]), digest(s["quote"]), rv]
    if event == "RISK_GAP":
        return [number(n), result["status"], rv]
    if event == "RISK_RESTORED":
        return [digest(proof), risk(s)]
    if event == "SUBMISSION_HALTED":
        return [s["halt"]["reason"]]
    if event == "HALT_CLEARED":
        return env[15]
    if event == "CHECKPOINT":
        return [number(n - 1), number(prior_audit), number(s["ledger_seq"])]
    raise ValueError("unregistered event")


def audit(ledger, i, head, event, n, fid, epoch, versions, data, before, after):
    return ["audit/v1", ledger, number(i), head, event, number(n), fid,
            number(epoch), versions, data, before, after]
