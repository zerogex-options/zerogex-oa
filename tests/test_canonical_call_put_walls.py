"""Tests for the canonical Call/Put Wall helper.

The helper lives at :mod:`src.analytics.walls` and is the single source of
truth for every consumer (``/api/gex/summary``, ``/api/gex/history``,
:class:`src.signals.unified_signal_engine.UnifiedSignalEngine`, every
playbook pattern that reads ``ctx.level("call_wall" | "put_wall")``).
"""

from __future__ import annotations

from datetime import datetime, timezone

from src.analytics.walls import compute_call_put_walls


def _row(strike: float, call_gamma: float = 0.0, put_gamma: float = 0.0) -> dict:
    return {
        "strike": strike,
        "call_gamma": call_gamma,
        "put_gamma": put_gamma,
        # Extra keys are accepted and ignored — callers commonly pass full
        # gex_by_strike rows straight in.
        "net_gex": 0.0,
        "call_oi": 0,
        "put_oi": 0,
    }


def test_picks_max_call_gamma_above_spot_and_max_put_gamma_below_spot():
    spot = 100.0
    rows = [
        _row(90.0, call_gamma=10.0, put_gamma=5.0),
        _row(95.0, call_gamma=20.0, put_gamma=25.0),  # below spot, big put
        _row(105.0, call_gamma=30.0, put_gamma=10.0),  # above spot, biggest call
        _row(110.0, call_gamma=15.0, put_gamma=8.0),
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall == 105.0
    assert put_wall == 95.0


def test_excludes_call_strikes_below_spot_and_put_strikes_above_spot():
    """A huge call_gamma far below spot must not be picked as call_wall.

    This is the exact bug that caused ``/api/gex/summary`` to disagree with
    the signals layer — the endpoint was ranking across all strikes with no
    above/below-spot filter.
    """
    spot = 100.0
    rows = [
        # Big call_gamma below spot — must be ignored by call_wall.
        _row(80.0, call_gamma=999.0, put_gamma=1.0),
        # Big put_gamma above spot — must be ignored by put_wall.
        _row(120.0, call_gamma=5.0, put_gamma=999.0),
        # Legitimate walls (eligible side).
        _row(105.0, call_gamma=5.0, put_gamma=1.0),
        _row(95.0, call_gamma=1.0, put_gamma=5.0),
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    # call_wall must come from strikes >= 100 (only 105 and 120 qualify, and
    # 120 has lower call_gamma).  put_wall must come from strikes <= 100 (only
    # 80 and 95 qualify, and 80 has lower put_gamma).
    assert call_wall == 105.0
    assert put_wall == 95.0


def test_at_spot_strike_is_eligible_on_both_sides():
    """An at-the-money strike participates in both the call and put scan."""
    spot = 100.0
    rows = [
        _row(100.0, call_gamma=50.0, put_gamma=40.0),
        _row(105.0, call_gamma=10.0, put_gamma=5.0),
        _row(95.0, call_gamma=8.0, put_gamma=20.0),
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    # ATM dominates both sides because filters are inclusive (>= and <=).
    assert call_wall == 100.0
    assert put_wall == 100.0


def test_tiebreaker_prefers_nearest_to_spot():
    """When two strikes tie on gamma magnitude, the strike closer to spot wins."""
    spot = 100.0
    rows = [
        _row(110.0, call_gamma=10.0),
        _row(105.0, call_gamma=10.0),  # same call_gamma but closer above spot
        _row(90.0, put_gamma=10.0),
        _row(95.0, put_gamma=10.0),  # same put_gamma but closer below spot
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall == 105.0  # lowest strike above spot wins
    assert put_wall == 95.0  # highest strike below spot wins


def test_returns_none_when_side_is_empty():
    """No strikes on one side of spot ⇒ that wall is None."""
    spot = 100.0
    # All strikes below spot — call_wall must be None.
    rows = [_row(80.0, call_gamma=5.0, put_gamma=10.0)]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall is None
    assert put_wall == 80.0


def test_returns_none_when_gamma_is_zero():
    """Zero/negative gamma rows are not eligible."""
    spot = 100.0
    rows = [
        _row(110.0, call_gamma=0.0, put_gamma=0.0),
        _row(90.0, call_gamma=0.0, put_gamma=0.0),
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall is None
    assert put_wall is None


def test_handles_missing_or_none_fields():
    spot = 100.0
    rows = [
        {"strike": 105.0, "call_gamma": None, "put_gamma": 0.0},
        {"strike": 110.0, "call_gamma": 5.0},  # put_gamma missing entirely
        {"strike": 95.0, "put_gamma": 5.0},  # call_gamma missing
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall == 110.0
    assert put_wall == 95.0


def test_handles_invalid_spot():
    """Non-positive spot returns (None, None) without crashing."""
    rows = [_row(100.0, call_gamma=5.0, put_gamma=5.0)]
    assert compute_call_put_walls(rows, 0) == (None, None)
    assert compute_call_put_walls(rows, -1.0) == (None, None)
    assert compute_call_put_walls(rows, None) == (None, None)  # type: ignore[arg-type]


def test_handles_empty_input():
    assert compute_call_put_walls([], 100.0) == (None, None)


def test_endpoint_and_signal_engine_now_agree():
    """End-to-end sanity: same inputs produce the same walls regardless of
    which caller (REST endpoint, analytics engine, signal engine) computed
    them.  This was the regression the canonical helper was introduced to
    fix.
    """
    spot = 678.0
    rows = [
        _row(670.0, call_gamma=0.0, put_gamma=120.0),  # max put below spot
        _row(675.0, call_gamma=0.0, put_gamma=80.0),
        _row(680.0, call_gamma=150.0, put_gamma=0.0),  # max call above spot
        _row(685.0, call_gamma=100.0, put_gamma=0.0),
    ]

    # The REST endpoint, the analytics engine, and the unified signal engine
    # all go through this function — there is no second implementation to
    # diverge.
    assert compute_call_put_walls(rows, spot) == (680.0, 670.0)


def test_pre_sorted_input_does_not_change_result():
    """Result is order-invariant within tiebreaker rules."""
    spot = 100.0
    rows_a = [
        _row(110.0, call_gamma=10.0),
        _row(105.0, call_gamma=10.0),
        _row(90.0, put_gamma=10.0),
        _row(95.0, put_gamma=10.0),
    ]
    rows_b = list(reversed(rows_a))
    assert compute_call_put_walls(rows_a, spot) == compute_call_put_walls(rows_b, spot)


def test_aggregates_per_strike_across_expirations():
    """When ``gex_by_strike`` rows arrive per-(strike, expiration), the
    helper must sum ``call_gamma`` / ``put_gamma`` by strike before
    ranking.  This is the basis the strike-profile chart, ``/api/gex/by-strike``
    aggregate view, and ``max_gamma_strike`` already use; ranking
    per-row picks a single-expiration outlier and disagrees with what
    dealers actually hedge.
    """
    spot = 100.0
    # Strike 105 has three expirations summing to 90 of call gamma.
    # Strike 110 has one expiration carrying 80 — bigger than any single
    # 105 row but smaller than the 105 aggregate.  Walls must pick 105.
    rows = [
        _row(105.0, call_gamma=30.0),  # exp A
        _row(105.0, call_gamma=30.0),  # exp B
        _row(105.0, call_gamma=30.0),  # exp C
        _row(110.0, call_gamma=80.0),  # single-expiration outlier
        # Symmetric setup on the put side.
        _row(95.0, put_gamma=30.0),
        _row(95.0, put_gamma=30.0),
        _row(95.0, put_gamma=30.0),
        _row(90.0, put_gamma=80.0),
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall == 105.0
    assert put_wall == 95.0


def test_aggregation_tiebreaker_uses_summed_basis():
    """The nearest-to-spot tiebreaker applies to the post-aggregation
    totals, not the per-row values.  Two strikes whose summed gamma
    matches should resolve to the strike nearest spot regardless of
    how many expirations contributed.
    """
    spot = 100.0
    rows = [
        # Strike 105 aggregates to 50 across two expirations.
        _row(105.0, call_gamma=20.0),
        _row(105.0, call_gamma=30.0),
        # Strike 110 aggregates to 50 in a single expiration.
        _row(110.0, call_gamma=50.0),
        # Strike 95 aggregates to 50 across two expirations.
        _row(95.0, put_gamma=25.0),
        _row(95.0, put_gamma=25.0),
        # Strike 90 aggregates to 50 in a single expiration.
        _row(90.0, put_gamma=50.0),
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall == 105.0  # nearest above spot wins the tie
    assert put_wall == 95.0  # nearest below spot wins the tie


def test_aggregation_handles_split_call_and_put_at_same_strike():
    """A row stream can carry mixed-side gamma at the same strike across
    expirations (calls from one, puts from another).  Aggregation must
    keep the call and put accumulators independent.
    """
    spot = 100.0
    rows = [
        # Strike 105: 40 call gamma in one expiration, 0 in another.
        _row(105.0, call_gamma=40.0, put_gamma=0.0),
        _row(105.0, call_gamma=0.0, put_gamma=0.0),
        # Strike 95: 0 then 60 of put gamma across two expirations.
        _row(95.0, call_gamma=0.0, put_gamma=0.0),
        _row(95.0, call_gamma=0.0, put_gamma=60.0),
    ]
    call_wall, put_wall = compute_call_put_walls(rows, spot)
    assert call_wall == 105.0
    assert put_wall == 95.0


def test_main_engine_summary_includes_call_put_walls():
    """The Analytics Engine ``_calculate_gex_summary`` must surface canonical
    walls in the summary dict so ``_store_gex_summary`` can persist them.
    """
    from src.analytics.main_engine import AnalyticsEngine

    engine = AnalyticsEngine(underlying="SPY")
    ts = datetime(2026, 3, 27, 15, 55, tzinfo=timezone.utc)
    spot = 500.0

    gex_by_strike = [
        {
            "strike": 495.0,
            "call_gamma": 0.0,
            "put_gamma": 80.0,
            "net_gex": -400000.0,
            "call_oi": 0,
            "put_oi": 1000,
        },
        {
            "strike": 500.0,
            "call_gamma": 50.0,
            "put_gamma": 50.0,
            "net_gex": 0.0,
            "call_oi": 500,
            "put_oi": 500,
        },
        {
            "strike": 505.0,
            "call_gamma": 120.0,
            "put_gamma": 0.0,
            "net_gex": 600000.0,
            "call_oi": 1500,
            "put_oi": 0,
        },
    ]

    # _calculate_max_pain and _calculate_gamma_flip_point both consume options
    # rows, not strike rows — pass an empty list to bypass them (they
    # tolerate that and return None).
    summary = engine._calculate_gex_summary(
        gex_by_strike=gex_by_strike,
        options=[],
        underlying_price=spot,
        timestamp=ts,
    )

    assert summary is not None
    assert summary["call_wall"] == 505.0
    assert summary["put_wall"] == 495.0


# ---------------------------------------------------------------------------
# compute_gamma_flip_from_strikes — cumulative net-GEX zero crossing
# ---------------------------------------------------------------------------

from src.analytics.walls import compute_gamma_flip_from_strikes  # noqa: E402


def _flip_row(strike: float, call_gamma: float, put_gamma: float) -> dict:
    return {"strike": strike, "call_gamma": call_gamma, "put_gamma": put_gamma}


def test_flip_interpolates_single_zero_crossing():
    """Cumulative net gamma (call_gamma - put_gamma) ascending:
        95  -> -40, cum -40
        100 -> -10, cum -50
        105 -> +80, cum +30   (crosses between 100 and 105)
    Crossing = 100 + 5 * 50 / 80 = 103.125.
    """
    rows = [
        _flip_row(95.0, 10.0, 50.0),
        _flip_row(100.0, 30.0, 40.0),
        _flip_row(105.0, 90.0, 10.0),
    ]
    flip = compute_gamma_flip_from_strikes(rows, spot_price=100.0)
    assert flip is not None
    assert abs(flip - 103.125) < 1e-9


def test_flip_none_when_curve_one_signed():
    """An all-positive net-gamma book never crosses zero — no flip."""
    rows = [
        _flip_row(95.0, 50.0, 0.0),
        _flip_row(100.0, 60.0, 0.0),
        _flip_row(105.0, 90.0, 0.0),
    ]
    assert compute_gamma_flip_from_strikes(rows, spot_price=100.0) is None


def test_flip_exact_zero_at_strike():
    """When the running total lands exactly on zero at a strike, that
    strike is the flip."""
    rows = [
        _flip_row(95.0, 0.0, 40.0),   # cum -40
        _flip_row(100.0, 40.0, 0.0),  # cum 0  -> flip at 100
        _flip_row(105.0, 20.0, 0.0),  # cum +20
    ]
    flip = compute_gamma_flip_from_strikes(rows, spot_price=101.0)
    assert flip == 100.0


def test_flip_picks_crossing_nearest_spot():
    """A lumpy book with two crossings keeps the one nearest spot, matching
    the canonical resolver's tie-break."""
    # cum: 90->+10, 95->-5 (cross ~93.3), 100->+5 (cross ~97.5),
    #      105->+15.  Spot 98 -> nearest crossing is the ~97.5 one.
    rows = [
        _flip_row(90.0, 10.0, 0.0),
        _flip_row(95.0, 0.0, 15.0),
        _flip_row(100.0, 10.0, 0.0),
        _flip_row(105.0, 10.0, 0.0),
    ]
    flip = compute_gamma_flip_from_strikes(rows, spot_price=98.0)
    assert flip is not None
    # Second crossing sits between 95 (cum -5) and 100 (cum +5): 97.5.
    assert abs(flip - 97.5) < 1e-9


def test_flip_none_for_degenerate_inputs():
    """No spot, non-positive spot, or fewer than two strikes -> None."""
    rows = [_flip_row(100.0, 10.0, 5.0), _flip_row(105.0, 8.0, 20.0)]
    assert compute_gamma_flip_from_strikes(rows, spot_price=0.0) is None
    assert compute_gamma_flip_from_strikes([], spot_price=100.0) is None
    assert compute_gamma_flip_from_strikes([_flip_row(100.0, 1.0, 2.0)], 100.0) is None


# ---------------------------------------------------------------------------
# compute_gamma_flip_from_strikes — the canonical gates
#
# The cumulative curve starts at ~0 on the lowest strike and ends at the book's
# TOTAL net gamma.  When that total is negative — the ordinary afternoon 0DTE
# state — the curve leaves zero through the put mass and never returns, so the
# only sign changes left are in the deep-OTM tail where γ × OI has decayed to
# denormal-small values.  Ungated, the nearest-crossing scan reported the top
# edge of that noise band as the flip: a line drawn tens of dollars below the
# whole gamma cluster (SPY, 2026-09-16, 0DTE filter — flip 739 against a
# cluster at 750-758 and spot 753.87).
# ---------------------------------------------------------------------------

import math  # noqa: E402

from src.config import (  # noqa: E402
    GAMMA_PROFILE_MAX_FLIP_DISTANCE_PCT,
    GAMMA_PROFILE_STRUCTURAL_MIN_FRAC,
    GAMMA_PROFILE_STRUCTURAL_WINDOW_PCT,
)


def _tail_noise_book(
    spot: float = 753.87,
    put_centre: float = 750.0,
    put_peak: float = 42000.0,
    call_centre: float = 757.5,
    call_peak: float = 26000.0,
    lo: float = 600.0,
    hi: float = 900.0,
    step: float = 1.0,
    width: float = 7.0,
    hours_left: float = 2.0,
) -> list:
    """A 0DTE-shaped book: real gamma in a tight band around spot, and a long
    deep-OTM tail whose γ × OI underflows towards zero.

    ``put_peak > call_peak`` makes the whole book net SHORT, which is what
    strands the cumulative curve below zero and leaves only tail crossings.

    The tail's open interest is deliberately LUMPY (deterministic, no RNG —
    round strikes carry more, and the call/put skew varies strike to strike).
    A smooth tail pushes its crossings far enough down that the
    actionable-distance gate would catch them on its own; real chains are
    uneven, which walks a crossing back up to within a few percent of spot
    where only the structural gate can reject it.  That is the case this
    fixture has to reproduce.
    """
    ttm = hours_left / (24 * 365)  # default ~2h to expiry, the 2:45 PM bucket

    def gamma(strike: float) -> float:
        # Wing IV rises steeply, so tail gamma decays smoothly towards zero
        # instead of hitting a clean 0 — exactly how a real chain looks.
        iv = 0.13 + 2.2 * (abs(math.log(strike / spot)) ** 1.6)
        d1 = (math.log(spot / strike) + (0.04 + 0.5 * iv * iv) * ttm) / (iv * math.sqrt(ttm))
        return math.exp(-0.5 * d1 * d1) / math.sqrt(2 * math.pi) / (spot * iv * math.sqrt(ttm))

    def bell(strike: float, centre: float, peak: float) -> float:
        return peak * math.exp(-((strike - centre) ** 2) / (2 * width**2))

    def floors(strike: float) -> tuple:
        n = int(strike)
        call_floor = 200.0 + 900.0 * ((n * 7919) % 17) / 16.0
        put_floor = 200.0 + 900.0 * ((n * 6271) % 19) / 18.0
        if n % 10 == 0:  # round strikes carry outsized OI
            call_floor *= 3.0
            put_floor *= 3.0
        return call_floor, put_floor

    rows = []
    strike = lo
    while strike <= hi:
        g = gamma(strike)
        call_floor, put_floor = floors(strike)
        rows.append(
            _flip_row(
                strike,
                g * (bell(strike, call_centre, call_peak) + call_floor),
                g * (bell(strike, put_centre, put_peak) + put_floor),
            )
        )
        strike += step
    return rows


def test_flip_rejects_deep_otm_noise_crossing_on_a_net_short_book():
    """The reported regression: a net-short 0DTE book must resolve to NULL,
    not to the top of its noise tail."""
    rows = _tail_noise_book()
    spot = 753.87

    total = sum(r["call_gamma"] - r["put_gamma"] for r in rows)
    assert total < 0, "fixture must be net short for this to be the stranded case"

    assert compute_gamma_flip_from_strikes(rows, spot_price=spot) is None


def test_flip_noise_crossing_would_otherwise_pass_the_distance_gate():
    """Guards the gate that actually does the work here.

    The tail crossing sits ~4% below spot — comfortably inside
    ``GAMMA_PROFILE_MAX_FLIP_DISTANCE_PCT``.  Distance alone never catches it;
    it is the structural (noise-floor) gate that must.
    """
    rows = _tail_noise_book()
    spot = 753.87

    agg: dict = {}
    for row in rows:
        agg[row["strike"]] = agg.get(row["strike"], 0.0) + row["call_gamma"] - row["put_gamma"]
    running = 0.0
    curve = []
    for strike in sorted(agg):
        running += agg[strike]
        curve.append((strike, running))

    ungated = []
    for i in range(len(curve) - 1):
        (s1, c1), (s2, c2) = curve[i], curve[i + 1]
        if c1 == 0.0:
            ungated.append(s1)
        elif c1 * c2 < 0.0:
            ungated.append(s1 + (s2 - s1) * (-c1) / (c2 - c1))
    assert ungated, "fixture must still contain raw tail crossings"

    nearest = min(ungated, key=lambda c: abs(c - spot))
    assert abs(nearest - spot) / spot <= GAMMA_PROFILE_MAX_FLIP_DISTANCE_PCT
    # ...and the gamma at that level is indistinguishable from zero.
    peak = max(abs(v) for v in agg.values())
    local = max(abs(v) for k, v in agg.items() if abs(k - nearest) <= 0.01 * nearest)
    assert local < 1e-20 * peak


def test_flip_keeps_a_genuine_crossing_amid_real_gamma():
    """The gates must not blank a real flip: put mass below, call mass above,
    both heavy, so the cumulative genuinely dives and climbs back through
    zero in the middle of the book."""
    rows = _tail_noise_book(
        put_centre=748.0, put_peak=46000.0, call_centre=760.0, call_peak=50000.0
    )
    spot = 753.87

    flip = compute_gamma_flip_from_strikes(rows, spot_price=spot)
    assert flip is not None, "a crossing sitting in real gamma must survive the gates"
    assert 748.0 <= flip <= 760.0, f"flip {flip} should land between the two masses"

    # And it sits ON the gamma cluster, not beside it.
    agg: dict = {}
    for row in rows:
        agg[row["strike"]] = agg.get(row["strike"], 0.0) + row["call_gamma"] - row["put_gamma"]
    peak = max(abs(v) for v in agg.values())
    local = max(abs(v) for k, v in agg.items() if abs(k - flip) <= 2.0)
    assert local > 0.1 * peak


def test_flip_gates_survive_a_much_wider_chain():
    """Widening the strike range must not dilute the reference into accepting
    the tail — the dilution pathology the canonical resolver's anchored
    reference exists to prevent."""
    wide = _tail_noise_book(lo=400.0, hi=1100.0)
    assert compute_gamma_flip_from_strikes(wide, spot_price=753.87) is None

    genuine_wide = _tail_noise_book(
        put_centre=748.0, put_peak=46000.0, call_centre=760.0, call_peak=50000.0,
        lo=400.0, hi=1100.0,
    )
    assert compute_gamma_flip_from_strikes(genuine_wide, spot_price=753.87) is not None


# ---------------------------------------------------------------------------
# SPX 0DTE, 2026-12-03: the structural gate's window borrowed the put dive.
#
# On SPY the tail's crossings sat ~4% below spot, out of reach of the ±1%
# structural window, so that gate rejected them.  On SPX in the last hour the
# put mass sat within 1% of the tail's top edge: the window around a noise
# crossing reached the dive, borrowed its magnitude and passed.  The heatmap's
# 0DTE flip jumped ~290 points to the tail edge when the book turned net
# short, then climbed with it as out-of-the-money gamma decayed.  The
# local-gamma gate rejects it: the strikes bracketing that crossing carry
# ~1e-9 of the book's largest strike.
# ---------------------------------------------------------------------------

_SPX_SPOT = 7405.0


def _spx_book(hours_left: float, call_centre: float) -> list:
    return _tail_noise_book(
        spot=_SPX_SPOT,
        put_centre=7365.0,
        call_centre=call_centre,
        lo=5800.0,
        hi=8800.0,
        step=5.0,
        hours_left=hours_left,
    )


def _ungated_crossings(rows: list) -> list:
    agg: dict = {}
    for row in rows:
        agg[row["strike"]] = agg.get(row["strike"], 0.0) + row["call_gamma"] - row["put_gamma"]
    running = 0.0
    curve = []
    for strike in sorted(agg):
        running += agg[strike]
        curve.append((strike, running))
    out = []
    for i in range(len(curve) - 1):
        (s1, c1), (s2, c2) = curve[i], curve[i + 1]
        if c1 == 0.0:
            out.append(s1)
        elif c1 * c2 < 0.0:
            out.append(s1 + (s2 - s1) * (-c1) / (c2 - c1))
    return out, agg, curve


def test_flip_rejects_spx_tail_edge_that_the_structural_window_reaches():
    """The reported regression: the last hour of a net-short SPX 0DTE book
    must resolve to NULL, not to the top edge of its tail."""
    rows = _spx_book(hours_left=1.0, call_centre=7450.0)
    total = sum(r["call_gamma"] - r["put_gamma"] for r in rows)
    assert total < 0, "fixture must be net short for this to be the stranded case"

    crossings, agg, curve = _ungated_crossings(rows)
    nearest = min(crossings, key=lambda c: abs(c - _SPX_SPOT))
    # The case the structural gate alone let through: the crossing itself is
    # noise, but its ±window reaches the put dive.
    peak_step = max(abs(v) for v in agg.values())
    local = max(abs(v) for k, v in agg.items() if abs(k - nearest) <= 5.0)
    assert local < 1e-6 * peak_step, "the crossing must sit in the noise tail"
    reference = sorted(abs(c) for _, c in curve)[int(0.9 * (len(curve) - 1))]
    half = max(GAMMA_PROFILE_STRUCTURAL_WINDOW_PCT * nearest, 5.0)
    window_peak = max(abs(c) for k, c in curve if abs(k - nearest) <= half)
    assert (
        window_peak >= GAMMA_PROFILE_STRUCTURAL_MIN_FRAC * reference
    ), "fixture must reproduce the window borrowing the dive"

    assert compute_gamma_flip_from_strikes(rows, spot_price=_SPX_SPOT) is None


def test_flip_keeps_the_genuine_spx_crossing_before_the_book_turns_short():
    """Earlier in the afternoon the same book is net long and its flip is a
    real crossing above spot: the local-gamma gate must leave it alone."""
    rows = _spx_book(hours_left=2.0, call_centre=7440.0)
    assert sum(r["call_gamma"] - r["put_gamma"] for r in rows) > 0

    flip = compute_gamma_flip_from_strikes(rows, spot_price=_SPX_SPOT)
    assert flip is not None
    assert 7420.0 <= flip <= 7460.0, f"flip {flip} should sit in the call mass above spot"
