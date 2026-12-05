"""Grade every Playbook idea against what the underlying did after it.

This is the check-back the engine never had. Each published Action Card, and
each idea the adaptive gate held back, becomes a row in
``playbook_card_outcomes``. Once the underlying reaches the Card's target or
stop, or its hold window runs out, the row is graded:

* ``outcome``: ``target_hit`` / ``stop_hit`` / ``time_exit`` (graded), or
  ``no_fill`` (a touch/break entry never triggered), ``no_data``,
  ``unresolved`` (no price-level exits, or a non-directional Card),
  ``off_session`` (a Card issued outside the regular session by the engine
  before it had a session gate), and ``mispriced`` (an at-market Card whose
  quoted price was nowhere near the market that minute, as every Card built by
  the API before 2026-09-24 was: it quoted VWAP). None of these count.
* ``r_multiple``: the result in units of the Card's own risk, entry to stop.
  A target hit scores its reward-to-risk (capped at 5), a stop hit -1, a time
  exit wherever price ended, clipped to [-1, reward-to-risk]. A Card with no
  price stop is scored against its target distance instead.
* A Card whose stop is a loss on its option ("<signal event> or -50% premium")
  is graded on that option instead (:func:`grade_premium_idea`): stopped out
  when the position's premium falls that far, R in units of the premium at
  risk. Scored against the target alone, those Cards could never lose. When
  the option can't be priced they are ``no_data``, which doesn't count.
* ``prior_move_pct``: how far price had already moved the Card's way in the
  30 minutes before it, the lateness read.
* ``is_repeat``: a published Card issued while an earlier Card from the same
  pattern, same direction, was still inside its hold window. That was the
  engine re-issuing one idea every few minutes; the record counts the idea
  once.

Resolution reuses the backtest harness's ``compute_outcome`` (intrabar
high/low, entry-trigger fills, stop wins a same-bar tie), so live grades and
the nightly stats read a Card the same way. A 0DTE Card's hold is capped at
that day's close, when its options expire.

The adaptive gate (``adaptive_gate.py``) reads these grades. The signals
service grades its own symbol every ``PLAYBOOK_GRADING_INTERVAL_SECONDS`` via
:func:`maybe_grade`; ``make playbook-grade`` backfills the lookback, and the
nightly calibration job re-runs it as a backstop.

CLI:
    python -m src.signals.playbook.grading                    # all symbols, lookback
    python -m src.signals.playbook.grading --days 30 --underlyings SPY QQQ
    python -m src.signals.playbook.grading --rebuild          # regrade from scratch
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
import time
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional, Sequence

import pytz

from src import config
from src.market_calendar import in_regular_session, regular_session_close
from src.signals.playbook import ideas, option_marks
from src.signals.playbook.backtest import (
    _IMMEDIATE_TRIGGERS,
    CardRow,
    _hit_target,
    _signed_excursion,
    compute_outcome,
    fetch_quotes,
)

logger = logging.getLogger(__name__)

_ET = pytz.timezone("America/New_York")

PENDING = "pending"
GRADED = ("target_hit", "stop_hit", "time_exit")

# The lateness read looks this far back from the Card.
PRIOR_MOVE_MINUTES = 30
# A time exit is final this long after the hold ends, so the last bars are in.
_SETTLE_MINUTES = 5
# Cap on reward-to-risk, so a stop a hair from entry can't post a 40R win.
_MAX_REWARD_R = 5.0
# How much history the signals service re-syncs on each pass. Backfills and
# the nightly backstop use the full lookback.
_IN_PROCESS_DAYS = 5
# An at-market Card's quoted price must sit inside the range traded within two
# minutes of it, give or take this fraction of price.
_QUOTE_WINDOW_MINUTES = 2
_QUOTE_TOLERANCE = 0.0005
# A premium stop, as the patterns name it: "vcf_sign_flip_or_-50pct_premium".
_PREMIUM_STOP_RE = re.compile(r"-(\d+(?:\.\d+)?)pct_premium")
# The position's cost is its mark within this many minutes of opening.
_ENTRY_MARK_MINUTES = 5


@dataclass
class Idea:
    """A ``playbook_card_outcomes`` row, as the grader needs it."""

    id: int
    underlying: str
    pattern: str
    action: str
    tier: str
    direction: str
    issued_at: datetime
    entry_price: Optional[float]
    entry_trigger: str
    target_price: Optional[float]
    stop_price: Optional[float]
    max_hold_minutes: Optional[int]
    # The Card as printed (its legs and stop); None for a held-back idea
    # recorded before playbook_card_outcomes kept one.
    payload: Optional[dict] = None


@dataclass(frozen=True)
class PremiumStop:
    """A stop on the option, not the underlying: the position is out when its
    premium has lost ``loss_frac`` of what it cost."""

    legs: tuple
    loss_frac: float


@dataclass
class Grade:
    outcome: str
    resolved_at: Optional[datetime] = None
    exit_price: Optional[float] = None
    mfe_pct: Optional[float] = None
    mae_pct: Optional[float] = None
    r_multiple: Optional[float] = None
    prior_move_pct: Optional[float] = None


# ---------------------------------------------------------------------------
# Pure grading
# ---------------------------------------------------------------------------


def effective_hold_minutes(tier: str, issued_at: datetime, max_hold: Optional[int]) -> int:
    """The Card's hold, capped at the session close for a 0DTE Card."""
    if not max_hold or max_hold <= 0:
        return 0
    if tier != "0DTE":
        return int(max_hold)
    et = issued_at.astimezone(_ET)
    close = _ET.localize(datetime.combine(et.date(), regular_session_close(et.date())))
    to_close = int((close - et).total_seconds() // 60)
    if to_close <= 0:
        return 0
    return min(int(max_hold), to_close)


def _level_payload(price: Optional[float]) -> dict:
    """A price level in the Card payload shape ``compute_outcome`` reads."""
    return {"kind": "level", "ref_price": price} if price is not None else {}


def valid_geometry(
    direction: str, entry: float, target: Optional[float], stop: Optional[float]
) -> bool:
    """Target beyond the entry and stop behind it, in the Card's direction."""
    sign = 1.0 if direction == "bullish" else -1.0
    if target is not None and sign * (target - entry) <= 0:
        return False
    if stop is not None and sign * (entry - stop) <= 0:
        return False
    return True


def r_multiple(
    direction: str,
    entry: float,
    target: Optional[float],
    stop: Optional[float],
    outcome: str,
    exit_price: Optional[float],
) -> Optional[float]:
    """The result in units of the Card's risk (see the module docstring)."""
    sign = 1.0 if direction == "bullish" else -1.0
    reward = abs(target - entry) if target is not None else None
    risk = abs(entry - stop) if stop is not None else None
    if not risk:
        risk = reward  # no price stop: score against the target distance
    if not risk:
        return None
    reward_r = min(reward / risk, _MAX_REWARD_R) if reward else 1.0
    if outcome == "target_hit":
        return reward_r
    if outcome == "stop_hit":
        return -1.0
    if outcome == "time_exit" and exit_price is not None:
        return max(-1.0, min(reward_r, sign * (exit_price - entry) / risk))
    return None


def prior_move_pct(
    bars: Sequence[tuple],
    times: Sequence[datetime],
    issued_at: datetime,
    direction: str,
    minutes: int = PRIOR_MOVE_MINUTES,
) -> Optional[float]:
    """Move in the Card's direction over the ``minutes`` before it, as a
    fraction of price. None when the bars around either end are missing."""
    i_now = bisect_right(times, issued_at) - 1
    if i_now < 0 or issued_at - times[i_now] > timedelta(minutes=5):
        return None
    cutoff = issued_at - timedelta(minutes=minutes)
    i_ref = bisect_right(times, cutoff) - 1
    if i_ref < 0 or cutoff - times[i_ref] > timedelta(minutes=15):
        return None
    ref = float(bars[i_ref][4])
    if ref <= 0:
        return None
    move = (float(bars[i_now][4]) - ref) / ref
    return move if direction == "bullish" else -move


def quoted_off_market(idea: Idea, bars: Sequence[tuple], times: Sequence[datetime]) -> bool:
    """True when an at-market Card quoted a price the market wasn't trading.

    Such a Card can't be graded from its own levels: whoever followed it got
    the real price, not the quoted one. Touch/break entries are exempt, since
    their entry is a level price has yet to reach. With no bars near the Card
    this can't tell, and says False.
    """
    trigger = (idea.entry_trigger or "").strip().lower()
    if trigger not in _IMMEDIATE_TRIGGERS or not idea.entry_price:
        return False
    window = timedelta(minutes=_QUOTE_WINDOW_MINUTES)
    near = bars[
        bisect_left(times, idea.issued_at - window) : bisect_right(times, idea.issued_at + window)
    ]
    if not near:
        return False
    tolerance = idea.entry_price * _QUOTE_TOLERANCE
    low = min(float(b[3]) for b in near) - tolerance
    high = max(float(b[2]) for b in near) + tolerance
    return not (low <= idea.entry_price <= high)


def grade_idea(
    idea: Idea,
    bars: Sequence[tuple],
    times: Sequence[datetime],
    now: datetime,
) -> Optional[Grade]:
    """A final grade, or None while the idea can still resolve.

    ``bars`` are ``(ts, open, high, low, close)`` oldest first, ``times``
    their timestamps, together covering the idea's hold window and the
    lateness lookback before it.
    """
    if idea.direction not in ("bullish", "bearish"):
        return Grade(outcome="unresolved")
    entry = idea.entry_price
    hold = effective_hold_minutes(idea.tier, idea.issued_at, idea.max_hold_minutes)
    if entry is None or entry <= 0 or hold <= 0:
        return Grade(outcome="no_data")
    # Mispriced first: a Card priced at VWAP often also has its levels on the
    # wrong side of that price, and the price is the cause.
    if quoted_off_market(idea, bars, times):
        return Grade(outcome="mispriced")
    if idea.target_price is None and idea.stop_price is None:
        return Grade(outcome="unresolved")
    if not valid_geometry(idea.direction, entry, idea.target_price, idea.stop_price):
        return Grade(outcome="unresolved")

    deadline = idea.issued_at + timedelta(minutes=hold)
    window = bars[bisect_left(times, idea.issued_at) : bisect_right(times, min(deadline, now))]
    card = CardRow(
        underlying=idea.underlying,
        timestamp=idea.issued_at,
        pattern=idea.pattern,
        action=idea.action,
        tier=idea.tier,
        direction=idea.direction,
        confidence=0.0,
        payload={
            "entry": {"ref_price": entry, "trigger": idea.entry_trigger or "at_market"},
            "target": _level_payload(idea.target_price),
            "stop": _level_payload(idea.stop_price),
            "max_hold_minutes": hold,
            "direction": idea.direction,
        },
    )
    oc = compute_outcome(card, window)
    prior = prior_move_pct(bars, times, idea.issued_at, idea.direction)

    if oc.outcome in ("target_hit", "stop_hit"):
        exit_price = idea.target_price if oc.outcome == "target_hit" else idea.stop_price
        return Grade(
            outcome=oc.outcome,
            resolved_at=oc.target_hit_at or oc.stop_hit_at,
            exit_price=exit_price,
            mfe_pct=oc.mfe_pct,
            mae_pct=oc.mae_pct,
            r_multiple=r_multiple(
                idea.direction, entry, idea.target_price, idea.stop_price, oc.outcome, exit_price
            ),
            prior_move_pct=prior,
        )
    if now < deadline + timedelta(minutes=_SETTLE_MINUTES):
        return None  # still live
    if oc.outcome == "time_exit":
        exit_price = float(window[-1][4]) if window else None
        return Grade(
            outcome="time_exit",
            resolved_at=deadline,
            exit_price=exit_price,
            mfe_pct=oc.mfe_pct,
            mae_pct=oc.mae_pct,
            r_multiple=r_multiple(
                idea.direction, entry, idea.target_price, idea.stop_price, "time_exit", exit_price
            ),
            prior_move_pct=prior,
        )
    return Grade(outcome=oc.outcome, prior_move_pct=prior)


# ---------------------------------------------------------------------------
# Premium stops: graded on the option
# ---------------------------------------------------------------------------


def premium_stop(payload: Optional[dict]) -> Optional[PremiumStop]:
    """The premium stop a Card prints, or None.

    overnight_trap_continuation, positioning_trap_squeeze,
    skew_inversion_reversal, vanna_charm_glide and gex_gradient_trend stop out
    on "<signal event> or -40..60% premium" and print no stop price. Only the
    premium half is graded: the signal-event half isn't modeled (it can only
    close a trade sooner).
    """
    if not isinstance(payload, dict):
        return None
    stop, legs = payload.get("stop"), payload.get("legs")
    if not isinstance(stop, dict) or not isinstance(legs, list) or not legs:
        return None
    match = _PREMIUM_STOP_RE.search(str(stop.get("level_name") or ""))
    if match is None:
        return None
    loss = float(match.group(1)) / 100.0
    if not 0.0 < loss < 1.0:
        return None
    return PremiumStop(legs=tuple(legs), loss_frac=loss)


def premium_fill_at(
    idea: Idea, bars: Sequence[tuple], times: Sequence[datetime], until: datetime
) -> Optional[datetime]:
    """When the Card's option position opens, or None if not by ``until``.

    At once for an at-market or at-close entry; at the next session's first
    bar for ``at_open_next``; for a touch or break, the first regular-session
    bar that trades through the entry.
    """
    trigger = (idea.entry_trigger or "").strip().lower()
    if trigger in _IMMEDIATE_TRIGGERS:
        return idea.issued_at
    if trigger == "at_open_next":
        issued_day = idea.issued_at.astimezone(_ET).date()
        issued_in_session = in_regular_session(idea.issued_at)
        for bar in bars[bisect_right(times, idea.issued_at) : bisect_right(times, until)]:
            ts = bar[0]
            if not in_regular_session(ts):
                continue
            if issued_in_session and ts.astimezone(_ET).date() == issued_day:
                continue
            return ts
        return None
    entry = idea.entry_price or 0.0
    for bar in bars[bisect_left(times, idea.issued_at) : bisect_right(times, until)]:
        if in_regular_session(bar[0]) and float(bar[3]) <= entry <= float(bar[2]):
            return bar[0]
    return None


def _entry_mark(
    marks: Sequence[tuple], mark_times: Sequence[datetime], at: datetime
) -> Optional[tuple]:
    """The first mark at or after ``at``, else the last one before it, within
    ``_ENTRY_MARK_MINUTES``."""
    window = timedelta(minutes=_ENTRY_MARK_MINUTES)
    i = bisect_left(mark_times, at)
    if i < len(marks) and marks[i][0] - at <= window:
        return marks[i]
    if i > 0 and at - marks[i - 1][0] <= window:
        return marks[i - 1]
    return None


def grade_premium_idea(
    idea: Idea,
    stop: PremiumStop,
    bars: Sequence[tuple],
    times: Sequence[datetime],
    now: datetime,
    load_marks: Callable[[datetime, datetime], Optional[Sequence[tuple]]],
) -> Optional[Grade]:
    """Grade a Card whose stop is a loss on its option, on that option.

    The target is still a price on the underlying, where the Card takes
    profit; the stop is the position's premium falling ``stop.loss_frac``
    below what it cost. ``load_marks(opened, until)`` gives the position's net
    premium minute by minute (:func:`option_marks.position_marks`), or None
    when the option can't be priced: the idea is then ``no_data`` once its
    hold is over, not scored against its target alone. R is in units of the
    premium at risk: -1 at the stop; a target or time exit scores what the
    option made or lost by then, so a target reached too slowly to beat time
    decay scores below zero. Only regular-session bars count: the option
    can't be traded outside them.
    """
    if idea.direction not in ("bullish", "bearish"):
        return Grade(outcome="unresolved")
    entry = idea.entry_price
    hold = effective_hold_minutes(idea.tier, idea.issued_at, idea.max_hold_minutes)
    if entry is None or entry <= 0 or hold <= 0:
        return Grade(outcome="no_data")
    if quoted_off_market(idea, bars, times):
        return Grade(outcome="mispriced")
    target = idea.target_price
    if target is None or not valid_geometry(idea.direction, entry, target, None):
        return Grade(outcome="unresolved")

    deadline = idea.issued_at + timedelta(minutes=hold)
    until = min(deadline, now)
    settled = now >= deadline + timedelta(minutes=_SETTLE_MINUTES)
    prior = prior_move_pct(bars, times, idea.issued_at, idea.direction)
    opened = premium_fill_at(idea, bars, times, until)
    if opened is None:
        return Grade(outcome="no_fill", prior_move_pct=prior) if settled else None
    marks = [m for m in load_marks(opened, until) or [] if m[0] <= until]
    mark_times = [m[0] for m in marks]
    first = _entry_mark(marks, mark_times, opened)
    if first is None or first[1] <= 0:
        return Grade(outcome="no_data", prior_move_pct=prior) if settled else None
    cost = first[1]
    risk = stop.loss_frac * cost
    floor = cost - risk

    outcome: Optional[str] = None
    resolved_at: Optional[datetime] = None
    exit_mark = cost
    exit_price: Optional[float] = None
    mfe = mae = 0.0
    j = bisect_right(mark_times, first[0])
    minute = timedelta(minutes=1)
    held = bars[bisect_left(times, opened) : bisect_right(times, until)]
    for ts, _open, high, low, close in held:
        if not in_regular_session(ts):
            continue
        favorable, adverse = (high, low) if idea.direction == "bullish" else (low, high)
        mfe = max(mfe, _signed_excursion(idea.direction, entry, float(favorable)))
        mae = min(mae, _signed_excursion(idea.direction, entry, float(adverse)))
        exit_price = float(close)
        # This minute's marks come before its bar, so a stop and a target in
        # the same minute resolve to the stop, as compute_outcome does.
        while j < len(marks) and marks[j][0] < ts + minute:
            exit_mark = marks[j][1]
            if exit_mark <= floor:
                outcome, resolved_at = "stop_hit", marks[j][0]
                break
            j += 1
        if outcome is not None:
            break
        if _hit_target(idea.direction, target, float(high), float(low)):
            outcome, resolved_at, exit_price = "target_hit", ts, target
            break
    if outcome is None:
        if not settled:
            return None
        outcome, resolved_at = "time_exit", deadline
        k = bisect_right(mark_times, deadline) - 1
        if k >= 0 and marks[k][0] >= first[0]:
            exit_mark = marks[k][1]
    r = -1.0 if outcome == "stop_hit" else (exit_mark - cost) / risk
    return Grade(
        outcome=outcome,
        resolved_at=resolved_at,
        exit_price=exit_price,
        mfe_pct=round(mfe, 6),
        mae_pct=round(mae, 6),
        r_multiple=max(-1.0, min(_MAX_REWARD_R, r)),
        prior_move_pct=prior,
    )


def grade_one(
    conn, idea: Idea, bars: Sequence[tuple], times: Sequence[datetime], now: datetime
) -> Optional[Grade]:
    """Grade ``idea`` the way its stop calls for: on the option for a premium
    stop, on the underlying otherwise."""
    if idea.stop_price is None:
        stop = premium_stop(idea.payload)
        if stop is not None:
            return grade_premium_idea(
                idea,
                stop,
                bars,
                times,
                now,
                lambda opened, until: option_marks.position_marks(
                    conn, idea.underlying, stop.legs, start=opened, end=until
                ),
            )
        if idea.payload is None and idea.target_price is not None:
            # A held-back idea recorded before its Card was kept, with no price
            # stop: only the premium-stop patterns print none, and without the
            # Card's legs its option can't be priced.
            return Grade(outcome="no_data")
    return grade_idea(idea, bars, times, now)


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------


_INSERT_PUBLISHED_SQL = """
    INSERT INTO playbook_card_outcomes
        (card_id, underlying, pattern, action, tier, direction, confidence,
         issued_at, is_repeat, entry_price, entry_trigger, target_price,
         stop_price, max_hold_minutes, outcome)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (card_id) DO NOTHING
"""


def _payload_dict(raw: Any) -> dict:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            return {}
    return dict(raw) if isinstance(raw, dict) else {}


def sync_published_cards(conn, underlying: str, since: datetime) -> int:
    """Add published Cards since ``since`` that aren't graded rows yet.

    Marks repeats as it goes: a Card from the same pattern and direction as
    the pattern's last non-repeat Card, issued inside that Card's hold
    window. Returns the number of rows added.
    """
    cur = conn.cursor()
    cur.execute(
        """
        SELECT c.id, c.timestamp, c.pattern, c.action, c.tier, c.direction,
               c.confidence, c.payload
        FROM signal_action_cards c
        LEFT JOIN playbook_card_outcomes o ON o.card_id = c.id
        WHERE c.underlying = %s
          AND c.timestamp >= %s
          AND c.action <> 'STAND_DOWN'
          AND o.id IS NULL
        ORDER BY c.timestamp ASC, c.id ASC
        """,
        (underlying, since),
    )
    rows = cur.fetchall()
    if not rows:
        return 0

    # Each pattern's last first-of-its-idea Card before this batch.
    first_ts = rows[0][1]
    cur.execute(
        """
        SELECT DISTINCT ON (pattern) pattern, direction, issued_at, max_hold_minutes
        FROM playbook_card_outcomes
        WHERE underlying = %s
          AND card_id IS NOT NULL
          AND NOT is_repeat
          AND outcome <> 'off_session'
          AND issued_at < %s
          AND issued_at > %s
        ORDER BY pattern, issued_at DESC
        """,
        (underlying, first_ts, first_ts - timedelta(days=ideas.LOOKBACK_DAYS)),
    )
    last_idea: dict[str, tuple[str, datetime, Optional[int]]] = {
        r[0]: (r[1], r[2], r[3]) for r in cur.fetchall()
    }

    added = 0
    for card_id, ts, pattern, action, tier, direction, confidence, raw in rows:
        payload = _payload_dict(raw)
        levels = ideas.idea_levels(payload)
        in_session = in_regular_session(ts)
        repeat = False
        prev = last_idea.get(pattern)
        if in_session and prev is not None:
            prev_direction, prev_ts, prev_hold = prev
            if (
                prev_direction == direction
                and prev_hold
                and ts < prev_ts + timedelta(minutes=prev_hold)
            ):
                repeat = True
        if in_session and not repeat:
            last_idea[pattern] = (direction, ts, levels["max_hold_minutes"])
        cur.execute(
            _INSERT_PUBLISHED_SQL,
            (
                card_id,
                underlying,
                pattern,
                action,
                tier or "n/a",
                direction or "non_directional",
                float(confidence or 0.0),
                ts,
                repeat,
                levels["entry_price"],
                levels["entry_trigger"],
                levels["target_price"],
                levels["stop_price"],
                levels["max_hold_minutes"],
                PENDING if in_session else "off_session",
            ),
        )
        added += 1
    conn.commit()
    return added


def _load_pending(conn, underlying: str) -> list[Idea]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT o.id, o.pattern, o.action, o.tier, o.direction, o.issued_at,
               o.entry_price, o.entry_trigger, o.target_price, o.stop_price,
               o.max_hold_minutes, COALESCE(o.payload, c.payload)
        FROM playbook_card_outcomes o
        LEFT JOIN signal_action_cards c ON c.id = o.card_id
        WHERE o.underlying = %s AND o.outcome = 'pending'
        ORDER BY o.issued_at ASC
        """,
        (underlying,),
    )
    return [
        Idea(
            id=r[0],
            underlying=underlying,
            pattern=r[1],
            action=r[2],
            tier=r[3],
            direction=r[4],
            issued_at=r[5],
            entry_price=float(r[6]) if r[6] is not None else None,
            entry_trigger=r[7] or "",
            target_price=float(r[8]) if r[8] is not None else None,
            stop_price=float(r[9]) if r[9] is not None else None,
            max_hold_minutes=int(r[10]) if r[10] is not None else None,
            payload=_payload_dict(r[11]) if r[11] is not None else None,
        )
        for r in cur.fetchall()
    ]


def grade_pending(conn, underlying: str, now: Optional[datetime] = None) -> dict[str, int]:
    """Grade every pending idea on ``underlying`` that can be graded now.

    Returns counts per outcome written, plus ``still_live``.
    """
    now = now or datetime.now(timezone.utc)
    pending = _load_pending(conn, underlying)
    counts: dict[str, int] = {}
    if not pending:
        return counts
    start = pending[0].issued_at - timedelta(minutes=PRIOR_MOVE_MINUTES + 20)
    bars = fetch_quotes(conn, underlying, start, now)
    times = [b[0] for b in bars]
    cur = conn.cursor()
    for idea in pending:
        grade = grade_one(conn, idea, bars, times, now)
        if grade is None:
            counts["still_live"] = counts.get("still_live", 0) + 1
            continue
        cur.execute(
            """
            UPDATE playbook_card_outcomes
            SET outcome = %s, resolved_at = %s, exit_price = %s, mfe_pct = %s,
                mae_pct = %s, r_multiple = %s, prior_move_pct = %s,
                graded_at = NOW()
            WHERE id = %s AND outcome = 'pending'
            """,
            (
                grade.outcome,
                grade.resolved_at,
                grade.exit_price,
                grade.mfe_pct,
                grade.mae_pct,
                grade.r_multiple,
                grade.prior_move_pct,
                idea.id,
            ),
        )
        counts[grade.outcome] = counts.get(grade.outcome, 0) + 1
    conn.commit()
    return counts


def clear_published_grades(conn, underlying: str, since: datetime) -> int:
    """Delete the graded rows of published Cards since ``since``, so the next
    sync rebuilds them with the current grading rules.

    Only published Cards: they are rebuilt from ``signal_action_cards``. Ideas
    the gate held back exist only in this table and are kept.
    """
    cur = conn.cursor()
    cur.execute(
        """
        DELETE FROM playbook_card_outcomes
        WHERE underlying = %s AND card_id IS NOT NULL AND issued_at >= %s
        """,
        (underlying, since),
    )
    removed = cur.rowcount or 0
    conn.commit()
    return removed


def reset_held_back_grades(conn, underlying: str, since: datetime) -> int:
    """Set the held-back ideas since ``since`` back to pending, so the next
    pass regrades them with the current rules. They exist only in this table,
    so unlike published Cards they are reset, not deleted."""
    cur = conn.cursor()
    cur.execute(
        """
        UPDATE playbook_card_outcomes
        SET outcome = 'pending', resolved_at = NULL, exit_price = NULL,
            mfe_pct = NULL, mae_pct = NULL, r_multiple = NULL,
            prior_move_pct = NULL, graded_at = NULL
        WHERE underlying = %s AND card_id IS NULL AND issued_at >= %s
          AND outcome <> 'pending'
        """,
        (underlying, since),
    )
    reset = cur.rowcount or 0
    conn.commit()
    return reset


def run(
    conn,
    underlying: str,
    *,
    days: int,
    now: Optional[datetime] = None,
    rebuild: bool = False,
) -> dict[str, int]:
    """Sync the last ``days`` of published Cards, then grade what's pending.

    ``rebuild`` first clears those Cards' existing grades and sets the
    held-back ideas back to pending, for when the grading rules themselves
    have changed.
    """
    now = now or datetime.now(timezone.utc)
    since = now - timedelta(days=days)
    out: dict[str, int] = {}
    if rebuild:
        out["cleared"] = clear_published_grades(conn, underlying, since)
        out["reset"] = reset_held_back_grades(conn, underlying, since)
    out["added"] = sync_published_cards(conn, underlying, since)
    out.update(grade_pending(conn, underlying, now))
    return out


_last_pass: dict[str, float] = {}


def maybe_grade(underlying: str) -> None:
    """The signals service's in-process pass: at most once per
    ``PLAYBOOK_GRADING_INTERVAL_SECONDS`` per symbol. Never raises."""
    if not config.PLAYBOOK_GRADING_ENABLED or not underlying:
        return
    key = underlying.upper()
    now = time.time()
    if now - _last_pass.get(key, 0.0) < config.PLAYBOOK_GRADING_INTERVAL_SECONDS:
        return
    _last_pass[key] = now
    if not ideas.outcomes_table_available():
        return
    try:
        from src.database.connection import db_connection

        with db_connection() as conn:
            result = run(conn, key, days=_IN_PROCESS_DAYS)
        graded = sum(v for k, v in result.items() if k not in ("added", "still_live"))
        if graded:
            logger.info("playbook grading [%s]: %s", key, result)
    except Exception as exc:  # noqa: BLE001 - grading must never break a signal cycle
        if ideas.is_missing_table_error(exc):
            ideas.note_table_missing()
            logger.warning(
                "playbook grading [%s]: playbook_card_outcomes is missing; "
                "run `make schema-apply`",
                key,
            )
        else:
            logger.warning("playbook grading [%s] failed: %s", key, exc)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def graded_underlyings(conn, days: int) -> list[str]:
    """Every symbol with a Card in the window, plus the configured ones."""
    configured = [
        s.strip().upper() for s in (config.SIGNALS_UNDERLYINGS or "").split(",") if s.strip()
    ]
    cur = conn.cursor()
    cur.execute(
        """
        SELECT DISTINCT underlying FROM signal_action_cards
        WHERE timestamp > NOW() - (%s || ' days')::interval
        """,
        (str(int(days)),),
    )
    found = [r[0] for r in cur.fetchall() if r[0]]
    return sorted(set(configured) | set(found))


def main(argv: Optional[list[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Grade Playbook Cards and held-back ideas")
    parser.add_argument("--underlyings", nargs="*", default=None)
    parser.add_argument("--days", type=int, default=config.PLAYBOOK_ADAPTIVE_LOOKBACK_DAYS)
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="regrade every Card and held-back idea from scratch (after a grading rule change)",
    )
    args = parser.parse_args(argv)

    from src.database.connection import db_connection

    with db_connection() as conn:
        symbols = args.underlyings or graded_underlyings(conn, args.days)
        for symbol in symbols:
            symbol = symbol.upper()
            try:
                result = run(conn, symbol, days=args.days, rebuild=args.rebuild)
            except Exception:  # noqa: BLE001 - one symbol must not stop the rest
                logger.exception("grading failed for %s; continuing", symbol)
                conn.rollback()
                continue
            print(f"{symbol}: {result}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
