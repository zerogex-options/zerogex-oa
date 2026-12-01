"""Execution sweep — screen ONE signal across many EXECUTIONS at once.

A single 45-day screen tests one *execution* of a strategy, not the strategy.
A signal that has no edge as a 0DTE debit vertical may have edge as a credit
spread, at a different DTE, hold, or target. Running those one at a time is a
~1-hour round-trip each; this runs a whole grid in ONE pass, because the
backtest builds each snapshot once and shares it across all bots (30 configs
≈ the wall-clock of 1).

**Overfitting guard (the point).** Picking the best PF from a grid on a single
sample finds a "winner" by chance. So every config is scored on a TRAIN half
(first 50% of the window) AND a TEST half (second 50%). A config is only
``robust`` when the FULL-window PF clears the gate AND both halves have positive
expectancy (the edge holds out-of-sample, not just in aggregate). Treat a config
that shines in one half and dies in the other as noise.

Usage (same DB the backtest uses):

    python -m src.tools.tw_execution_sweep --bot call_wall_rejector --days 45
    python -m src.tools.tw_execution_sweep --bot put_wall_bouncer --interval-min 5
    python -m src.tools.tw_execution_sweep --bot long_gamma_iron_fly --days 90
    python -m src.tools.tw_execution_sweep --bot hedging_demand_close_momentum --days 90
    python -m src.tools.tw_execution_sweep --grid debit_exits --bot climax_flow_fade --days 30

The grid is chosen from the bot's class (``--grid`` overrides): the wall
grid for the wall-reversion bots, the short-premium grid (gated default vs
the tail-only / clock-only / negative-gamma twins, the band and uniform-gates
arms, plus geometry) for any ``ShortPremiumBot``, and the gamma-sign x
structure grid for the close momentum bot. ``debit_exits`` varies only the
exit of a directional debit bot (the forward-test fleet's premium stop).
Several comma-separated bots share one replay.

It runs two passes (train, test); at interval 5 that is ~2× a normal screen.
Nothing here writes to any tw_* table.
"""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from src.tradeworkz.backtest import _chain_window, run_fleet_backtest
from src.tradeworkz.models import BotSpec
from src.tradeworkz.registry import known_specs

# Minimum trades in a HALF before its sign counts (a soft floor — the filtered
# wall signal is low-frequency, so halves are small; we lean on the combined
# figure for ranking and use the halves as a sign-consistency check).
_MIN_HALF_TRADES = 6


def wall_execution_grid() -> List[Tuple[str, Dict[str, Any]]]:
    """(label, param-overrides) execution variants for a wall-reversion bot.

    Spans the structure axis (debit vertical / single debit / credit spread),
    the debit target, spread geometry, hold, and the credit take. Kept modest
    (fewer configs => less multiple-comparisons risk) but broad enough to tell a
    structure story.
    """
    grid: List[Tuple[str, Dict[str, Any]]] = []
    # Debit verticals: target mode × hold.
    for tmode in ("max_pain", "flip", "vwap"):
        for hold in (45, 90):
            grid.append(
                (
                    f"debit_vert/{tmode}/{hold}m",
                    {"structure": "debit_vertical", "target_mode": tmode, "max_hold_minutes": hold},
                )
            )
    # Single long debit (the retired bot's structure), two holds.
    for hold in (45, 90):
        grid.append(
            (
                f"single_debit/max_pain/{hold}m",
                {"structure": "single_debit", "max_hold_minutes": hold},
            )
        )
    # Credit spreads (the boundary-matching structure): wing × take × hold.
    for wing in (2, 5):
        for take in (0.5, 0.35):
            for hold in (120, 240):
                grid.append(
                    (
                        f"credit/wing{wing}/take{int(take * 100)}/{hold}m",
                        {
                            "structure": "credit_spread",
                            "wing_width": wing,
                            "profit_take_frac": take,
                            "max_hold_minutes": hold,
                        },
                    )
                )
    return grid


def short_premium_grid() -> List[Tuple[str, Dict[str, Any]]]:
    """(label, param-overrides) for a v6 short-premium bot (``ShortPremiumBot``).

    Two axes, kept small so a winner is not found by arithmetic. Gates are
    disabled with falsy values (``0`` / ``""`` / ``[]``), never ``None``, which
    the engine reads as "use the default".

    * the GATE axis is the experiment — the gated default against the twins
      that drop one conditioning at a time: ``tail_only`` (regime gate off;
      the PRIMARY comparison per the adversarial review), ``clock_only``
      (regime and tail gates off: pure 0DTE variance premium),
      ``negative_gamma`` (the complement the mechanism says should NOT
      work), ``band`` (the magnitude band switched on), and
      ``uniform_gates`` (the stand-downs whose inputs do not cover the whole
      window switched off, so both halves of the split run the same gate
      set). A twin within ~0.1 PF of the gated default means that gate is
      not earning its place;
    * the GEOMETRY axis on the gated default — wing width, credit take, the
      two earlier exit clocks against the hold-to-cap default (flat at 15:05
      before the close hump, flat at 15:40), the condor form, and no credit
      stop (the wing is the stop);
    * the WINDOW axis — the morning (10:30-13:30 ET) and afternoon
      (13:00-14:30) entry windows, each gated and tape-only, so the two flies
      are compared on both windows in one pass;
    * the STAND-DOWN axis — any positive gamma, and the tape-only twin that
      skips short-gamma down days (the third pre-screen's reading of where
      the gate's information lives).
    """
    grid: List[Tuple[str, Dict[str, Any]]] = [
        ("gated/default", {}),
        ("twin/tail_only", {"required_regimes": "any"}),
        ("twin/clock_only", {"required_regimes": "any", "max_realized_over_straddle": 0}),
        ("twin/negative_gamma", {"required_regimes": ["negative_weak", "negative_strong"]}),
        (
            "gated/band",
            {"allowed_magnitude_bands": ["chop_range", "high_risk_reversal"]},
        ),
        (
            "gated/uniform_gates",
            {
                "max_vix_change_frac": 0,
                "exit_on_vol_shock": False,
                "forbid_forecast_vol_state": "",
                "max_cash_range_over_implied": 0,
            },
        ),
    ]
    for wing in (1.0, 1.5):
        grid.append((f"gated/wing{wing:g}", {"wing_sigma_mult": wing}))
    grid.append(("gated/take35", {"credit_take_frac": 0.35}))
    grid.append(("gated/exit15:05", {"eod_exit_buffer_minutes": 55}))
    grid.append(("gated/flat15:40", {"eod_exit_buffer_minutes": 20}))
    grid.append(("gated/condor1.0", {"short_offset_sigma": 1.0, "wing_sigma_mult": 0.75}))
    grid.append(("gated/no_stop", {"credit_stop_mult": 0}))
    # Both entry windows, gated and tape-only, so whichever fly runs the
    # sweep covers the other window. The gated fly's catalog default is the
    # pre-registered morning (10:30-13:30 ET); afternoon_iron_fly's is the
    # afternoon (13:00-14:30) the pre-screen's straddle table pointed at.
    morning = {"min_minutes_since_open": 60, "min_minutes_to_close": 150}
    afternoon = {"min_minutes_since_open": 210, "min_minutes_to_close": 90}
    grid.append(("gated/morning", dict(morning)))
    grid.append(("twin/tail_only_morning", {**morning, "required_regimes": "any"}))
    grid.append(("gated/afternoon", dict(afternoon)))
    grid.append(("twin/tail_only_afternoon", {**afternoon, "required_regimes": "any"}))
    # 13:30 start: the 13:00 slot passed the pooled rule by 0.02 but SPX
    # alone failed both halves (third pre-screen), and SPX is the instrument.
    grid.append(
        (
            "twin/tail_only_afternoon/start13:30",
            {**afternoon, "required_regimes": "any", "min_minutes_since_open": 240},
        )
    )
    # The stand-down form of the gate (third pre-screen, G2): the seller's
    # losing afternoon cells were all short gamma on down days, and the
    # long-gamma advantage lived only inside down days. Two arms: any
    # positive gamma (not just the top quartile), and the tape-only twin
    # that merely skips short-gamma down days.
    grid.append(("gated/any_positive", {"required_regimes": ["positive_weak", "positive_strong"]}))
    grid.append(
        (
            "twin/tail_only/no_short_down",
            {"required_regimes": "any", "stand_down_short_gamma_down_days": True},
        )
    )
    # The one pre-screen cell where a richer straddle still underpriced the
    # move was SPX short gamma at 12:00 (second run: 1.056 paid/charged,
    # 5 of 18 beyond the wing). The mechanism says this arm loses there.
    grid.append(
        (
            "twin/negative_gamma_morning",
            {**morning, "required_regimes": ["negative_weak", "negative_strong"]},
        )
    )
    return grid


def close_momentum_grid() -> List[Tuple[str, Dict[str, Any]]]:
    """(label, param-overrides) for ``hedging_demand_close_momentum``.

    The gamma-sign axis IS the Baltussen hypothesis: negative (the paper's
    condition) against ``any`` (the unconditional Gao et al. trade) and
    ``positive`` (the complement the mechanism says should not work), each as
    the debit and the credit form; plus Gao's first-half-hour agreement and a
    higher day-move floor on the default arm.
    """
    grid: List[Tuple[str, Dict[str, Any]]] = []
    for sign in ("negative", "any", "positive"):
        for structure in ("debit_vertical", "credit_vertical"):
            grid.append(
                (
                    f"{sign}/{'debit' if structure == 'debit_vertical' else 'credit'}",
                    {"required_gamma_sign": sign, "structure": structure},
                )
            )
    grid.append(("negative/debit/fhh", {"require_first_half_hour_agreement": True}))
    grid.append(("negative/debit/move0.75", {"min_day_move_sigma": 0.75}))
    # The fade. Pre-screen section E (2026-10-12) showed the last hour
    # reversing the day on this tape, 29% continuation under long gamma, so
    # the mechanism-consistent trade on this data is the opposite of the
    # papers' object: sell the day's move into the close when dealers are
    # long gamma. The unconditional fade is its control.
    grid.append(("positive/fade", {"required_gamma_sign": "positive", "trade_direction": "fade"}))
    grid.append(("any/fade", {"required_gamma_sign": "any", "trade_direction": "fade"}))
    # The gamma-blind, same-direction control: the structural gamma label at
    # 15:00 largely says the day is up, so the fade under long gamma has to
    # beat "fade up days" before it is read as dealer hedging.
    grid.append(
        (
            "any/fade/up_days",
            {
                "required_gamma_sign": "any",
                "trade_direction": "fade",
                "required_day_direction": "up",
            },
        )
    )
    return grid


def debit_exits_grid(base: Optional[BotSpec] = None) -> List[Tuple[str, Dict[str, Any]]]:
    """(label, param-overrides) exit variants for a directional debit bot.

    The forward test's first week on the corrected analytics (2026-11-25 to
    2026-12-01) lost $12.6K of its $13.4K to the premium stop: 13 of 40
    trades, the 0DTE ones each cut near -42%, while the average win was half
    the average loss. At a ~40% hit rate that payoff loses whatever the
    signal. So the grid moves only the exit: the bot's live
    settings, a 60% premium stop, and none (a debit's loss is already capped
    at what it paid, and sizing assumes all of it). ClimaxFlowFade also gets
    its optional minimum room to the mean (``min_target_pct``), alone and
    with the wider stop.
    """
    grid: List[Tuple[str, Dict[str, Any]]] = [
        ("live", {}),
        ("stop60", {"max_premium_loss_pct": 0.60}),
        ("no_premium_stop", {"max_premium_loss_pct": 0.0}),
    ]
    if base is not None and base.strategy_class == "ClimaxFlowFade":
        grid.append(("room0.2", {"min_target_pct": 0.002}))
        grid.append(("room0.2/stop60", {"min_target_pct": 0.002, "max_premium_loss_pct": 0.60}))
    return grid


GRIDS: Dict[str, Any] = {
    "wall": wall_execution_grid,
    "short_premium": short_premium_grid,
    "close_momentum": close_momentum_grid,
    "debit_exits": debit_exits_grid,
}


def grid_for(base: BotSpec, name: str = "auto") -> List[Tuple[str, Dict[str, Any]]]:
    """Resolve the grid for ``base``: an explicit name, or by its bot class."""
    if name == "debit_exits":
        return debit_exits_grid(base)
    if name != "auto":
        return GRIDS[name]()
    from src.tradeworkz.bots.short_premium import ShortPremiumBot
    from src.tradeworkz.registry import get_bot_class

    cls = get_bot_class(base.strategy_class)
    if issubclass(cls, ShortPremiumBot):
        return short_premium_grid()
    if base.strategy_class == "HedgingDemandCloseMomentum":
        return close_momentum_grid()
    return wall_execution_grid()


def build_specs(
    base: BotSpec, grid: List[Tuple[str, Dict[str, Any]]], *, label_prefix: bool = False
) -> List[BotSpec]:
    """One synthetic spec per grid config. ``label_prefix`` names the base bot
    in each label, for a sweep over several bots at once."""
    specs: List[BotSpec] = []
    for i, (label, over) in enumerate(grid):
        params = dict(base.params or {})
        params.update(over)
        if label_prefix:
            label = f"{base.id}:{label}"
        specs.append(
            BotSpec(
                id=f"{base.id}__cfg{i:02d}",
                display_name=label,
                strategy_class=base.strategy_class,
                tier=base.tier,
                direction_mode=base.direction_mode,
                universe="*",
                tagline="",
                description=label,
                params=params,
            )
        )
    return specs


def _by_id(result: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    return {b["bot_id"]: b for b in result.get("bots", [])}


def _combined(train: Dict[str, Any], test: Dict[str, Any]) -> Tuple[int, Optional[float], float]:
    """Combined (n, PF, expectancy) reconstructed from the two half-summaries.

    n and total P&L are additive; gross win / loss recombine from
    ``avg_win*wins`` / ``avg_loss*losses`` so the combined PF is exact.
    """
    n = int(train["n_trades"]) + int(test["n_trades"])
    gross_win = train["avg_win"] * train["wins"] + test["avg_win"] * test["wins"]
    gross_loss = train["avg_loss"] * train["losses"] + test["avg_loss"] * test["losses"]
    total = train["total_pnl"] + test["total_pnl"]
    pf = (gross_win / gross_loss) if gross_loss > 0 else None
    expectancy = (total / n) if n else 0.0
    return n, pf, expectancy


def _pf_str(pf: Optional[float]) -> str:
    return "  inf" if pf is None else f"{pf:5.2f}"


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--bot",
        required=True,
        help="base bot id (e.g. call_wall_rejector), or several comma-separated: one replay "
        "serves them all, since snapshots are shared",
    )
    ap.add_argument("--days", type=int, default=45)
    ap.add_argument("--interval-min", type=int, default=5)
    ap.add_argument("--tolerance-min", type=int, default=10)
    ap.add_argument(
        "--grid",
        choices=["auto", *GRIDS],
        default="auto",
        help="which execution grid to sweep (default: chosen from the bot's class)",
    )
    args = ap.parse_args(argv)
    # Progress lines from the replay ("... 200/1638 steps"): a sweep can run
    # an hour, so show it is moving. A no-op if logging is already set up.
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    catalog = known_specs()
    bot_ids = [b.strip() for b in args.bot.split(",") if b.strip()]
    unknown = [b for b in bot_ids if b not in catalog]
    if unknown or not bot_ids:
        print(f"unknown bot id: {', '.join(unknown) or args.bot}")
        return 2

    specs: List[BotSpec] = []
    for bot_id in bot_ids:
        base = catalog[bot_id]
        specs += build_specs(base, grid_for(base, args.grid), label_prefix=len(bot_ids) > 1)

    from src.database import db_connection

    with db_connection() as conn:
        chain_lo, chain_hi = _chain_window(conn)
        now = datetime.now(timezone.utc)
        end = min(now, chain_hi) if chain_hi else now
        start = end - _days_delta(args.days)
        if chain_lo:
            start = max(start, chain_lo)
        mid = start + (end - start) / 2

        common = dict(interval_min=args.interval_min, tolerance_min=args.tolerance_min, specs=specs)
        print(f"=== execution sweep: {args.bot} — {len(specs)} configs ===")
        print(f"train {start.isoformat()} -> {mid.isoformat()}")
        print(f"test  {mid.isoformat()} -> {end.isoformat()}\n")
        train = run_fleet_backtest(conn, start=start, end=mid, **common)
        test = run_fleet_backtest(conn, start=mid, end=end, **common)

    tr, te = _by_id(train), _by_id(test)
    rows = []
    for spec in specs:
        t, e = tr.get(spec.id), te.get(spec.id)
        if not t or not e:
            continue
        n, pf, exp = _combined(t, e)
        robust = (
            pf is not None
            and pf >= 1.1
            and exp > 0
            and t["expectancy"] > 0
            and e["expectancy"] > 0
            and t["n_trades"] >= _MIN_HALF_TRADES
            and e["n_trades"] >= _MIN_HALF_TRADES
        )
        base_id = spec.id.split("__cfg", 1)[0]
        rows.append(
            (robust, pf if pf is not None else 1e9, spec.description, n, pf, exp, t, e, base_id)
        )

    rows.sort(key=lambda r: (r[0], r[1]), reverse=True)
    # Several bots: keep each bot's configs together (the sort is stable, so
    # robust-then-PF order holds within a bot).
    rows.sort(key=lambda r: r[8])
    width = max([28] + [len(r[2]) for r in rows])
    hdr = (
        f"{'config':{width}s} {'nAll':>4} {'PFall':>6} {'expAll':>8} "
        f"{'nTr':>4} {'expTr':>8} {'nTe':>4} {'expTe':>8}  robust"
    )
    print(hdr)
    print("-" * len(hdr))
    for robust, _key, label, n, pf, exp, t, e, _base in rows:
        print(
            f"{label:{width}s} {n:>4} {_pf_str(pf):>6} {exp:>8.2f} "
            f"{t['n_trades']:>4} {t['expectancy']:>8.2f} "
            f"{e['n_trades']:>4} {e['expectancy']:>8.2f}  {'YES' if robust else ''}"
        )
    print(
        "\nRead: 'robust' = full-window PF >= 1.1 AND positive expectancy in BOTH halves "
        f"(each >= {_MIN_HALF_TRADES} trades). Anything else is a candidate at best — a "
        "config strong in one half and weak in the other is noise, not edge."
    )
    return 0


def _days_delta(days: int):
    from datetime import timedelta

    return timedelta(days=days)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
