"""The execution sweep's exit grid for the forward-test debit bots.

The forward test's first week on the corrected analytics (2026-11-25 to
2026-12-01) lost $12.6K of its $13.4K to the premium stop. Before a looser stop
goes live it is screened over history: ``debit_exits`` moves only the exit
(the live settings, a 60% premium stop, none), climax also gets its optional
room-to-the-mean filter, and several bots share one replay.
"""

from __future__ import annotations

from contextlib import contextmanager

from src.tools import tw_execution_sweep as sweep
from src.tradeworkz.registry import known_specs


def test_the_exit_grid_moves_only_the_premium_stop():
    grid = dict(sweep.debit_exits_grid())
    assert grid == {
        "live": {},
        "stop60": {"max_premium_loss_pct": 0.60},
        "no_premium_stop": {"max_premium_loss_pct": 0.0},
    }


def test_climax_also_gets_its_room_to_the_mean_arms():
    base = known_specs()["climax_flow_fade"]
    labels = [label for label, _ in sweep.grid_for(base, "debit_exits")]
    assert labels == ["live", "stop60", "no_premium_stop", "room0.2", "room0.2/stop60"]
    # Other bots get the plain exit grid, whatever their class.
    vanna = known_specs()["vanna_vol_crush_rider"]
    assert [label for label, _ in sweep.grid_for(vanna, "debit_exits")] == labels[:3]


def test_a_config_keeps_the_bots_live_params_and_overrides_only_the_exit():
    base = known_specs()["vanna_vol_crush_rider"]
    specs = sweep.build_specs(base, sweep.grid_for(base, "debit_exits"))
    by = {s.display_name: s for s in specs}
    assert by["live"].params == dict(base.params)
    assert by["no_premium_stop"].params["max_premium_loss_pct"] == 0.0
    assert by["stop60"].params["stop_pct"] == base.params["stop_pct"]


def _summary(bot_id: str, n: int, wins: int, total: float) -> dict:
    losses = n - wins
    return {
        "bot_id": bot_id,
        "n_trades": n,
        "wins": wins,
        "losses": losses,
        "avg_win": 100.0,
        "avg_loss": (wins * 100.0 - total) / losses if losses else 0.0,
        "total_pnl": total,
        "expectancy": total / n,
    }


def test_several_bots_share_one_replay_and_report_grouped_by_bot(monkeypatch, capsys):
    calls = []

    def fake_run(conn, *, start, end, specs, **_kw):
        calls.append([s.id for s in specs])
        return {"bots": [_summary(s.id, 8, 4, 50.0) for s in specs]}

    @contextmanager
    def fake_db():
        yield None

    import src.database

    monkeypatch.setattr(src.database, "db_connection", fake_db)
    monkeypatch.setattr(sweep, "_chain_window", lambda conn: (None, None))
    monkeypatch.setattr(sweep, "run_fleet_backtest", fake_run)

    rc = sweep.main(
        ["--bot", "vanna_vol_crush_rider,climax_flow_fade", "--grid", "debit_exits", "--days", "4"]
    )
    assert rc == 0
    # Train and test: two replays, each carrying every config of both bots.
    assert len(calls) == 2 and len(calls[0]) == 3 + 5
    swept = {"climax_flow_fade", "vanna_vol_crush_rider"}
    out = capsys.readouterr().out.splitlines()
    bots = [ln.split(":", 1)[0] for ln in out if ln.split(":", 1)[0] in swept]
    # Each bot's configs print together.
    assert bots == ["climax_flow_fade"] * 5 + ["vanna_vol_crush_rider"] * 3


def test_an_unknown_bot_is_refused_before_any_replay(monkeypatch, capsys):
    monkeypatch.setattr(sweep, "run_fleet_backtest", lambda *a, **k: 1 / 0)
    assert sweep.main(["--bot", "climax_flow_fade,nope", "--grid", "debit_exits"]) == 2
    assert "nope" in capsys.readouterr().out
