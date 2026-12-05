"""Mark a Card's option position from the quotes ingestion stored.

The grader needs this for Cards whose stop is a loss on the option itself
("<signal event> or -50% premium"): the underlying's price can't say when such
a Card was stopped out, but its option can. The Card's legs are fitted onto
contracts the chain actually listed when the position opened
(:func:`src.tradeworkz.chain.fit_legs_to_chain`: the nearest listed strike, on
the Card's expiration or the first listed within a week after it), then each
contract's 1-minute quotes are read from ``option_chains``, falling back to
``option_chains_archive`` past the hot table's retention.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Optional, Sequence

from src.tradeworkz.flow_context import _release, _rollback, _savepoint

logger = logging.getLogger(__name__)

# (timestamp, premium): one leg's quote, or the whole position's net premium.
Mark = tuple[datetime, float]

# A leg's last quote stands in for this long; an older one is stale and the
# position isn't marked until every leg quotes again.
STALE_MINUTES = 15

_QUOTE_TABLES = ("option_chains", "option_chains_archive")
_archive_exists: Optional[bool] = None


def chain_legs(card_legs: Sequence[Any]) -> Optional[list[dict[str, Any]]]:
    """The Card's legs in the shape ``fit_legs`` reads, or None if any is
    malformed (a position missing a leg would be a different trade)."""
    out = []
    for leg in card_legs:
        if not isinstance(leg, dict):
            return None
        side = str(leg.get("side") or "").upper()
        right = str(leg.get("right") or "").upper()[:1]
        expiry = str(leg.get("expiry") or "")[:10]
        try:
            strike = float(leg.get("strike"))
            qty = int(leg.get("qty") or 1)
        except (TypeError, ValueError):
            return None
        if side not in ("BUY", "SELL") or right not in ("C", "P") or len(expiry) != 10 or qty <= 0:
            return None
        out.append(
            {
                "expiration": expiry,
                "strike": strike,
                "option_type": right,
                "side": "long" if side == "BUY" else "short",
                "qty": qty,
            }
        )
    return out or None


def quote_mark(bid: Any, ask: Any, mid: Any, last: Any) -> Optional[float]:
    """A quote's mark: the stored mid, else the bid/ask midpoint, else the last
    trade. None when nothing in the row is a usable price."""

    def positive(value: Any) -> Optional[float]:
        try:
            value = float(value)
        except (TypeError, ValueError):
            return None
        return value if value > 0 else None

    if (m := positive(mid)) is not None:
        return m
    b, a = positive(bid), positive(ask)
    if b is not None and a is not None:
        return (b + a) / 2.0
    return positive(last)


def net_marks(legs: Sequence[tuple[dict[str, Any], Sequence[Mark]]]) -> list[Mark]:
    """The position's net premium (what it would cost to open, per share) at
    every instant some leg quoted and no leg's last quote was stale."""
    stamps = sorted({ts for _, marks in legs for ts, _ in marks})
    cursors = [0] * len(legs)
    latest: list[Optional[Mark]] = [None] * len(legs)
    stale = timedelta(minutes=STALE_MINUTES)
    out: list[Mark] = []
    for ts in stamps:
        net = 0.0
        for i, (leg, marks) in enumerate(legs):
            while cursors[i] < len(marks) and marks[cursors[i]][0] <= ts:
                latest[i] = marks[cursors[i]]
                cursors[i] += 1
            last = latest[i]
            if last is None or ts - last[0] > stale:
                break
            sign = 1.0 if leg.get("side") == "long" else -1.0
            net += sign * int(leg.get("qty") or 1) * last[1]
        else:
            out.append((ts, net))
    return out


def _archive_available(conn: Any) -> bool:
    global _archive_exists
    if _archive_exists is None:
        try:
            cur = conn.cursor()
            cur.execute("SELECT to_regclass('public.option_chains_archive') IS NOT NULL")
            row = cur.fetchone()
            _archive_exists = bool(row and row[0])
        except Exception:  # noqa: BLE001 - read the hot table alone
            _archive_exists = False
    return _archive_exists


def contract_marks(conn: Any, option_symbol: str, start: datetime, end: datetime) -> list[Mark]:
    """One contract's 1-minute marks in ``[start, end]``.

    The hot table first; the archive too when the hot table doesn't reach back
    to ``start`` (rows older than its retention live only in the archive).
    Each read runs under a savepoint, so a failure leaves the grader's
    transaction usable and returns what was read.
    """
    found: dict[datetime, float] = {}
    for table in _QUOTE_TABLES:
        if table == "option_chains_archive" and not _archive_available(conn):
            break
        name = f"pb_marks_{table}"
        cur = conn.cursor()
        armed = _savepoint(cur, name)
        try:
            cur.execute(
                f"""
                SELECT timestamp, bid, ask, mid, last
                FROM {table}
                WHERE option_symbol = %s AND timestamp >= %s AND timestamp <= %s
                ORDER BY timestamp
                """,
                (option_symbol, start, end),
            )
            rows = cur.fetchall() or []
            _release(cur, name, armed)
        except Exception:  # noqa: BLE001
            _rollback(cur, name, armed)
            logger.debug("contract_marks(%s) failed on %s", option_symbol, table, exc_info=True)
            rows = []
        for ts, bid, ask, mid, last in rows:
            mark = quote_mark(bid, ask, mid, last)
            if mark is not None:
                found.setdefault(ts, mark)
        if found and min(found) <= start + timedelta(minutes=STALE_MINUTES):
            break
    return sorted(found.items())


def position_marks(
    conn: Any,
    underlying: str,
    card_legs: Sequence[Any],
    *,
    start: datetime,
    end: datetime,
) -> Optional[list[Mark]]:
    """The net premium of the position the Card's legs describe, minute by
    minute from ``start`` (when it opened) to ``end``.

    None when it can't be priced: a malformed leg, no chain on file when it
    opened, a contract the chain didn't list (``fit_legs`` refuses a strike
    more than one listed step away, or an expiration more than a week out),
    or a leg with no quotes at all.
    """
    legs = chain_legs(card_legs)
    if legs is None:
        return None
    from src.tradeworkz.chain import fit_legs_to_chain

    # The chain as quoted in the minute the position opened.
    fit = fit_legs_to_chain(conn, underlying, legs, as_of=start + timedelta(minutes=1))
    if fit.legs is None or any(not leg.get("option_symbol") for leg in fit.legs):
        return None
    lookback = start - timedelta(minutes=STALE_MINUTES)
    priced = []
    for leg in fit.legs:
        marks = contract_marks(conn, leg["option_symbol"], lookback, end)
        if not marks:
            return None
        priced.append((leg, marks))
    return net_marks(priced)
