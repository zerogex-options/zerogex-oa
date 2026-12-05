"""Cards whose stop is a loss on their option, graded on that option.

overnight_trap_continuation, positioning_trap_squeeze, skew_inversion_reversal,
vanna_charm_glide and gex_gradient_trend stop out on "<signal event> or -40..60%
premium" and print no stop price. Scored against their target alone they could
not lose: 145 graded ideas, 0 losses, from 2026-09-28 to 2026-12-04.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
import pytz

from src.signals.playbook import grading, ideas, option_marks
from src.signals.playbook.grading import Idea, PremiumStop
from src.tradeworkz.chain import FitResult

_ET = pytz.timezone("America/New_York")


def _et(h, m, day=22):  # 2026-09-22 is a Tuesday
    return _ET.localize(datetime(2026, 9, day, h, m)).astimezone(timezone.utc)


def _bars(path, start=None):
    """1-minute bars from a list of closes, each with a 0.05 wick either side."""
    start = start or _et(10, 0)
    return [(start + timedelta(minutes=i), p, p + 0.05, p - 0.05, p) for i, p in enumerate(path)]


def _marks(premiums, start=None):
    """One mark per minute, stamped 10 seconds into it, as the ingest writes."""
    start = start or _et(10, 0)
    return [(start + timedelta(minutes=i, seconds=10), p) for i, p in enumerate(premiums)]


LEGS = ({"expiry": "2026-09-25", "strike": 100.0, "right": "C", "side": "BUY", "qty": 1},)
STOP = PremiumStop(legs=LEGS, loss_frac=0.5)


def _idea(**kw):
    base = dict(
        id=1,
        underlying="SPY",
        pattern="vanna_charm_glide",
        action="BUY_CALL_DEBIT",
        tier="swing",
        direction="bullish",
        issued_at=_et(10, 0),
        entry_price=100.0,
        entry_trigger="at_close",
        target_price=101.0,
        stop_price=None,
        max_hold_minutes=120,
        payload={
            "legs": list(LEGS),
            "stop": {
                "ref_price": None,
                "kind": "signal_event",
                "level_name": "vcf_sign_flip_or_-50pct_premium",
            },
        },
    )
    base.update(kw)
    return Idea(**base)


def _grade(idea, bars, marks, now, stop=STOP):
    calls = []

    def load(opened, until):
        calls.append((opened, until))
        return marks

    grade = grading.grade_premium_idea(idea, stop, bars, [b[0] for b in bars], now, load)
    return grade, calls


# ----------------------------------------------------------------------
# Reading the stop off the Card
# ----------------------------------------------------------------------


def _pattern_cards():
    from src.signals.playbook.patterns.gex_gradient_trend import PATTERN as GGT
    from src.signals.playbook.patterns.overnight_trap_continuation import PATTERN as OTC
    from src.signals.playbook.patterns.positioning_trap_squeeze import PATTERN as PTS
    from src.signals.playbook.patterns.skew_inversion_reversal import PATTERN as SIR
    from src.signals.playbook.patterns.vanna_charm_glide import PATTERN as VCG
    from tests.test_playbook_gex_gradient_trend import _ctx as ggt_ctx
    from tests.test_playbook_overnight_trap_continuation import _ctx as otc_ctx
    from tests.test_playbook_positioning_trap_squeeze import _ctx as pts_ctx
    from tests.test_playbook_skew_inversion_reversal import _ctx as sir_ctx
    from tests.test_playbook_vanna_charm_glide import _ctx as vcg_ctx

    return {
        "overnight_trap_continuation": (OTC.match(otc_ctx(trap_signal="bearish_fade")), 0.60),
        "positioning_trap_squeeze": (
            PTS.match(pts_ctx(ptrap_score=60.0, tape_score=25.0, skew_score=25.0, ddp_score=20.0)),
            0.50,
        ),
        "skew_inversion_reversal": (SIR.match(sir_ctx()), 0.40),
        "vanna_charm_glide": (VCG.match(vcg_ctx(vcf_score=55.0)), 0.50),
        "gex_gradient_trend": (GGT.match(ggt_ctx(gradient_score=50.0, net_gex=0.5e9)), 0.50),
    }


@pytest.mark.parametrize(
    "pattern",
    [
        "overnight_trap_continuation",
        "positioning_trap_squeeze",
        "skew_inversion_reversal",
        "vanna_charm_glide",
        "gex_gradient_trend",
    ],
)
def test_each_option_stop_pattern_is_graded_on_its_option(pattern):
    card, loss = _pattern_cards()[pattern]
    payload = json.loads(json.dumps(card.to_dict(), default=str))  # as stored
    assert ideas.idea_levels(payload)["stop_price"] is None  # no price to stop at
    stop = grading.premium_stop(payload)
    assert stop is not None
    assert stop.loss_frac == pytest.approx(loss)
    assert list(stop.legs) == payload["legs"]


def test_a_price_stop_is_not_a_premium_stop():
    payload = {
        "legs": list(LEGS),
        "stop": {"ref_price": 99.5, "kind": "level", "level_name": "vwap"},
    }
    assert grading.premium_stop(payload) is None
    assert grading.premium_stop({"stop": {"level_name": "x_or_-50pct_premium"}}) is None  # no legs
    assert grading.premium_stop(None) is None


# ----------------------------------------------------------------------
# grade_premium_idea
# ----------------------------------------------------------------------


def test_option_down_half_is_stopped_out_even_if_price_reaches_the_target_later():
    """The case that made these patterns look perfect: price dips, the call
    loses half its premium (the customer is out), then price rallies to the
    target. Scored on the target alone, that was a win."""
    path = [100.0, 99.8, 99.6, 99.4, 99.3, 99.5, 100.0, 100.5, 101.2]
    prem = [2.00, 1.80, 1.50, 1.20, 0.95, 1.10, 1.50, 1.90, 2.60]
    bars = _bars(path)
    grade, calls = _grade(_idea(), bars, _marks(prem), now=_et(13, 0))
    assert grade.outcome == "stop_hit"
    assert grade.r_multiple == -1.0
    assert grade.resolved_at == _et(10, 4) + timedelta(seconds=10)
    assert calls == [(_et(10, 0), _et(12, 0))]

    old = grading.grade_idea(_idea(), bars, [b[0] for b in bars], _et(13, 0))
    assert (old.outcome, old.r_multiple) == ("target_hit", 1.0)


def test_target_scores_what_the_option_made():
    path = [100.0, 100.3, 100.6, 101.1]
    prem = [2.00, 2.30, 2.60, 3.00]
    grade, _ = _grade(_idea(), _bars(path), _marks(prem), now=_et(13, 0))
    assert grade.outcome == "target_hit"
    assert grade.exit_price == 101.0
    assert grade.r_multiple == pytest.approx(1.0)  # made $1.00 risking $1.00
    assert grade.resolved_at == _et(10, 3)


def test_a_target_reached_too_slowly_still_loses_to_time_decay():
    path = [100.0] * 60 + [101.1]
    prem = [2.00 - 0.01 * i for i in range(61)]  # bleeds to 1.40
    grade, _ = _grade(_idea(), _bars(path), _marks(prem), now=_et(13, 0))
    assert grade.outcome == "target_hit"
    assert grade.r_multiple == pytest.approx(-0.6)


def test_stop_and_target_in_the_same_minute_resolve_to_the_stop():
    path = [100.0, 100.2, 101.1]
    prem = [2.00, 1.40, 0.90]
    grade, _ = _grade(_idea(), _bars(path), _marks(prem), now=_et(13, 0))
    assert grade.outcome == "stop_hit"


def test_time_exit_scores_the_option_at_the_deadline():
    path = [100.0] * 125
    prem = [2.00 - 0.004 * i for i in range(125)]
    grade, _ = _grade(_idea(), _bars(path), _marks(prem), now=_et(13, 0))
    assert grade.outcome == "time_exit"
    assert grade.resolved_at == _et(12, 0)
    # The last mark at or before 12:00 is minute 119's (12:00:10 is after it).
    assert grade.r_multiple == pytest.approx((2.00 - 0.004 * 119 - 2.00) / 1.00)


def test_an_open_position_stays_pending():
    path = [100.0] * 30
    grade, _ = _grade(_idea(), _bars(path), _marks([2.0] * 30), now=_et(10, 30))
    assert grade is None


def test_an_option_that_cant_be_priced_is_set_aside_once_its_hold_is_over():
    bars = _bars([100.0] * 125)
    grade, _ = _grade(_idea(), bars, None, now=_et(11, 0))
    assert grade is None  # still inside its hold: the quotes may land yet
    grade, _ = _grade(_idea(), bars, None, now=_et(13, 0))
    assert grade.outcome == "no_data"


def test_open_next_entry_opens_at_the_next_session():
    """skew_inversion_reversal enters "at_open_next"."""
    idea = _idea(
        issued_at=_et(15, 30),
        entry_trigger="at_open_next",
        target_price=101.0,
        max_hold_minutes=3 * 24 * 60,
    )
    day_one = _bars([100.0] * 30, start=_et(15, 30))
    day_two = _bars([100.0, 100.4, 101.1], start=_et(9, 30, day=23))
    marks = _marks([2.0, 2.4, 2.9], start=_et(9, 30, day=23))
    grade, calls = _grade(idea, day_one + day_two, marks, now=_et(12, 0, day=23))
    assert calls[0][0] == _et(9, 30, day=23)
    assert grade.outcome == "target_hit"
    assert grade.r_multiple == pytest.approx(0.9)


def test_extended_hours_bars_dont_count():
    """The option can't be sold after the close, whatever the stock does."""
    idea = _idea(issued_at=_et(15, 50), max_hold_minutes=60)
    regular = _bars([100.0] * 10, start=_et(15, 50))
    after_hours = _bars([101.5] * 50, start=_et(16, 0))
    marks = _marks([2.0] * 10, start=_et(15, 50))
    grade, _ = _grade(idea, regular + after_hours, marks, now=_et(17, 0))
    assert grade.outcome == "time_exit"
    assert grade.r_multiple == pytest.approx(0.0)


def test_a_card_quoting_a_price_nobody_traded_is_still_mispriced():
    grade, calls = _grade(
        _idea(entry_price=101.0, target_price=102.0), _bars([100.0] * 30), [], _et(13, 0)
    )
    assert grade.outcome == "mispriced"
    assert calls == []


# ----------------------------------------------------------------------
# grade_one: which rules a pending idea gets
# ----------------------------------------------------------------------


def test_a_premium_stop_card_is_priced_from_its_own_legs(monkeypatch):
    seen = {}

    def fake_marks(conn, underlying, legs, *, start, end):
        seen.update(underlying=underlying, legs=legs, start=start, end=end)
        return _marks([2.00, 0.90])

    monkeypatch.setattr(option_marks, "position_marks", fake_marks)
    bars = _bars([100.0, 99.5])
    grade = grading.grade_one(object(), _idea(), bars, [b[0] for b in bars], _et(13, 0))
    assert grade.outcome == "stop_hit"
    assert seen["underlying"] == "SPY"
    assert seen["legs"] == LEGS
    assert seen["start"] == _et(10, 0)


def test_an_old_held_back_idea_without_its_card_is_set_aside():
    """Held-back rows from before playbook_card_outcomes kept the Card have no
    legs to price; scoring them on the target alone is the bias being fixed."""
    bars = _bars([100.0, 101.2])
    idea = _idea(payload=None)
    grade = grading.grade_one(object(), idea, bars, [b[0] for b in bars], _et(13, 0))
    assert grade.outcome == "no_data"


def test_a_price_stop_card_is_graded_as_before():
    bars = _bars([100.0, 99.4, 101.2])
    idea = _idea(stop_price=99.5, payload={"stop": {"ref_price": 99.5, "kind": "level"}})
    times = [b[0] for b in bars]
    assert grading.grade_one(object(), idea, bars, times, _et(13, 0)) == grading.grade_idea(
        idea, bars, times, _et(13, 0)
    )


# ----------------------------------------------------------------------
# grade_pending end to end, on a fake connection
# ----------------------------------------------------------------------


class _Cursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []
        self.rowcount = 0

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        if "FROM playbook_card_outcomes o" in sql:
            self._rows = self.conn.pending
        elif "FROM underlying_quotes" in sql:
            self._rows = self.conn.bars
        else:
            self._rows = []

    def fetchall(self):
        return self._rows


class _Conn:
    def __init__(self, pending, bars):
        self.pending = pending
        self.bars = bars
        self.executed = []

    def cursor(self):
        return _Cursor(self)

    def commit(self):
        pass

    def updates(self):
        return [p for s, p in self.executed if s.lstrip().startswith("UPDATE")]


def test_grade_pending_reads_the_card_and_grades_its_option(monkeypatch):
    payload = _idea().payload
    pending = [
        (
            7,
            "vanna_charm_glide",
            "BUY_CALL_DEBIT",
            "swing",
            "bullish",
            _et(10, 0),
            100.0,
            "at_close",
            101.0,
            None,
            120,
            payload,
        ),
    ]
    bars = _bars([100.0, 99.6, 99.3, 101.2])
    conn = _Conn(pending, bars)
    monkeypatch.setattr(
        option_marks, "position_marks", lambda *a, **k: _marks([2.0, 1.4, 0.9, 1.8])
    )
    counts = grading.grade_pending(conn, "SPY", now=_et(13, 0))
    assert counts == {"stop_hit": 1}
    (update,) = conn.updates()
    assert update[0] == "stop_hit" and update[5] == -1.0 and update[-1] == 7
    select = next(s for s, _ in conn.executed if "FROM playbook_card_outcomes o" in s)
    assert "COALESCE(o.payload, c.payload)" in select


# ----------------------------------------------------------------------
# option_marks
# ----------------------------------------------------------------------


def test_chain_legs_reads_the_card_legs_and_refuses_a_broken_one():
    legs = [
        {"expiry": "2026-09-25", "strike": 678.0, "right": "C", "side": "BUY", "qty": 1},
        {"expiry": "2026-09-25", "strike": 688.0, "right": "C", "side": "SELL", "qty": 1},
    ]
    assert option_marks.chain_legs(legs) == [
        {"expiration": "2026-09-25", "strike": 678.0, "option_type": "C", "side": "long", "qty": 1},
        {
            "expiration": "2026-09-25",
            "strike": 688.0,
            "option_type": "C",
            "side": "short",
            "qty": 1,
        },
    ]
    assert option_marks.chain_legs([{**legs[0], "right": "X"}]) is None
    assert option_marks.chain_legs([{**legs[0], "strike": None}]) is None
    assert option_marks.chain_legs([]) is None


def test_quote_mark_prefers_the_stored_mid():
    assert option_marks.quote_mark(1.0, 1.2, 1.15, 1.3) == 1.15
    assert option_marks.quote_mark(1.0, 1.2, None, 1.3) == pytest.approx(1.1)
    assert option_marks.quote_mark(0, 1.2, None, 1.3) == 1.3
    assert option_marks.quote_mark(None, None, None, None) is None


def test_a_spread_is_marked_net_and_only_while_both_legs_quote():
    t0 = _et(10, 0)
    long_leg = ({"side": "long", "qty": 1}, [(t0, 3.0), (t0 + timedelta(minutes=1), 3.5)])
    short_leg = ({"side": "short", "qty": 1}, [(t0 + timedelta(minutes=1), 1.0)])
    marks = option_marks.net_marks([long_leg, short_leg])
    # 10:00 has no short quote yet; 10:01 nets 3.5 - 1.0.
    assert marks == [(t0 + timedelta(minutes=1), 2.5)]
    stale = (
        {"side": "short", "qty": 1},
        [(t0 - timedelta(minutes=option_marks.STALE_MINUTES + 1), 1.0)],
    )
    assert option_marks.net_marks([long_leg, stale]) == []


def test_position_marks_fits_the_legs_and_nets_their_quotes(monkeypatch):
    import src.tradeworkz.chain as chain

    fitted = []

    def fake_fit(conn, underlying, legs, *, as_of=None):
        fitted.append((underlying, as_of))
        return FitResult(
            [{**leg, "option_symbol": f"SPY {leg['strike']:g}"} for leg in legs], "listed"
        )

    monkeypatch.setattr(chain, "fit_legs_to_chain", fake_fit)
    t0 = _et(10, 0)
    quotes = {"SPY 678": [(t0, 3.0)], "SPY 688": [(t0, 1.0)]}
    monkeypatch.setattr(option_marks, "contract_marks", lambda conn, sym, start, end: quotes[sym])
    legs = [
        {"expiry": "2026-09-25", "strike": 678.0, "right": "C", "side": "BUY"},
        {"expiry": "2026-09-25", "strike": 688.0, "right": "C", "side": "SELL"},
    ]
    marks = option_marks.position_marks(None, "SPY", legs, start=t0, end=t0 + timedelta(hours=1))
    assert marks == [(t0, 2.0)]
    assert fitted == [("SPY", t0 + timedelta(minutes=1))]

    quotes["SPY 688"] = []
    assert option_marks.position_marks(None, "SPY", legs, start=t0, end=t0) is None
    monkeypatch.setattr(
        chain, "fit_legs_to_chain", lambda *a, **k: FitResult(None, "strike_off_band")
    )
    assert option_marks.position_marks(None, "SPY", legs, start=t0, end=t0) is None


class _QuoteCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def execute(self, sql, params=None):
        self.conn.executed.append(sql)
        if "to_regclass" in sql:
            self._rows = [(True,)]
        elif "FROM option_chains_archive" in sql:
            self._rows = self.conn.archive
        elif "FROM option_chains" in sql:
            self._rows = self.conn.hot
        else:
            self._rows = []

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _QuoteConn:
    def __init__(self, hot, archive):
        self.hot, self.archive, self.executed = hot, archive, []

    def cursor(self):
        return _QuoteCursor(self)


def test_contract_marks_reach_into_the_archive_past_the_hot_tables_retention(monkeypatch):
    monkeypatch.setattr(option_marks, "_archive_exists", None)
    t0 = _et(10, 0)
    hot = [(t0 + timedelta(minutes=60), None, None, 1.5, None)]
    archive = [(t0, 1.0, 1.2, None, None), (t0 + timedelta(minutes=60), 9.0, 9.0, 9.0, 9.0)]
    marks = option_marks.contract_marks(
        _QuoteConn(hot, archive), "SPY X", t0, t0 + timedelta(hours=2)
    )
    # The hot row wins where both have one.
    assert marks == [(t0, pytest.approx(1.1)), (t0 + timedelta(minutes=60), 1.5)]


def test_contract_marks_skip_the_archive_when_the_hot_table_covers_the_window(monkeypatch):
    monkeypatch.setattr(option_marks, "_archive_exists", None)
    t0 = _et(10, 0)
    conn = _QuoteConn([(t0, None, None, 2.0, None)], [(t0, None, None, 9.0, None)])
    assert option_marks.contract_marks(conn, "SPY X", t0, t0 + timedelta(hours=1)) == [(t0, 2.0)]
    assert not any("option_chains_archive" in s and "SELECT timestamp" in s for s in conn.executed)


# ----------------------------------------------------------------------
# Held-back ideas keep their Card; a rebuild regrades them
# ----------------------------------------------------------------------


def test_a_held_back_idea_keeps_its_card(monkeypatch):
    monkeypatch.setattr(ideas, "outcomes_table_available", lambda: True)
    executed = []

    class Cur:
        def execute(self, sql, params=None):
            executed.append((sql, params))

    class Conn:
        def cursor(self):
            return Cur()

        def commit(self):
            pass

    card = {
        "underlying": "SPY",
        "timestamp": _et(10, 0).isoformat(),
        "pattern": "vanna_charm_glide",
        "action": "BUY_CALL_DEBIT",
        "tier": "swing",
        "direction": "bullish",
        "confidence": 0.4,
        "max_hold_minutes": 120,
        "legs": list(LEGS),
        "entry": {"ref_price": 100.0, "trigger": "at_close"},
        "target": {"ref_price": 101.0, "kind": "level"},
        "stop": {"ref_price": None, "kind": "signal_event", "level_name": "x_or_-50pct_premium"},
    }
    ideas.insert_held_back_idea_sync(Conn(), card, "paused: record")
    ((sql, params),) = executed
    assert "payload" in sql and "%s::jsonb" in sql
    assert json.loads(params[-1]) == card
    assert grading.premium_stop(json.loads(params[-1])) == PremiumStop(LEGS, 0.5)


class _RebuildCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rowcount = 0

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        if sql.lstrip().startswith(("DELETE", "UPDATE")):
            self.rowcount = 3

    def fetchall(self):
        return []


class _RebuildConn:
    def __init__(self):
        self.executed = []

    def cursor(self):
        return _RebuildCursor(self)

    def commit(self):
        pass


def test_a_rebuild_sends_held_back_ideas_back_to_pending():
    conn = _RebuildConn()
    out = grading.run(conn, "SPY", days=90, now=_et(16, 30), rebuild=True)
    assert out["reset"] == 3
    (update,) = [s for s, _ in conn.executed if s.lstrip().startswith("UPDATE")]
    assert "card_id IS NULL" in update
    assert "outcome = 'pending'" in update
    assert not [
        s for s, _ in conn.executed if s.lstrip().startswith("DELETE") and "card_id IS NULL" in s
    ]


def test_a_plain_run_regrades_nothing():
    conn = _RebuildConn()
    out = grading.run(conn, "SPY", days=90, now=_et(16, 30))
    assert "reset" not in out
    assert not [s for s, _ in conn.executed if s.lstrip().startswith("UPDATE")]
