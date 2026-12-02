# TradeWorkz forward tests — run the bots, tweak, find the edge

**Status:** shipped 2026-11-12 · **Modules:** `src/strategies/` (the switch),
`src/tradeworkz/chain.py`, `src/tradeworkz/structures.py`,
`src/tradeworkz/forward_test.py` · **Scorecard:** `make tradeworkz-forward-test`

## Why

The fleet has been parked since the 2026-08-09 shelving. A bot could only get a
paper sleeve with a validated, bot-screened edge, and the history to screen on
is 60–90 days of chain archive: most candidates produced 0–14 trades, too few
to call anything (see each catalog entry's research log). Waiting for deeper
history means waiting indefinitely. A forward test settles it the other way:
the bot trades live on paper and its own trades become the record.

## What runs

Ten bots, set by `forward_test=True` on their catalog entries — the nine
CANDIDATE bots whose screens looked good on too few trades, plus the bot for
`gex_gradient_trend`, the strategy with the platform's one measured edge:

`charm_close_magnet`, `climax_flow_fade`, `dual_flip_dislocation`,
`gamma_regime_shift_rider`, `profile_shelf_breaker`,
`put_capitulation_credit_fade`, `settlement_flow_snap`,
`vanna_vol_crush_rider`, `weekly_charm_grind`, `gex_gradient_trend`.

`gex_gradient_trend` trades options 5 weekdays out, its pattern's tenor.
From 2026-11-13 to 2026-11-24 a `bot_params` override made it 2, on the
mistaken belief that production keeps only each symbol's nearest 3
expirations. Production ingests the nearest 10 (`INGEST_EXPIRATIONS=10`, plus
the next 2 monthlies on SPX and NDX), and the bot only fires on the
daily-listing signal symbols (SPY/SPX/QQQ/NDX), so the 5-weekday contract is
listed. Its first 8 trades are the 2-day tuning.

They are visible to members, marked as tests: each card's tagline starts
"Forward test:", and the API returns `forward_test: true` on `/bots`,
`/bots/{id}` and `/leaderboard` for the website to badge. Followers get trade
alerts as with any bot.

Each gets an even slice of `TRADEWORKZ_FLEET_CAPITAL` ($100K of the default
$1M). Every risk control still applies — the daily loss kill, the 0.5× size
throttle on a losing profit factor, the adaptive entry bar, the bias veto, the
RTH gate — except the auto-disable circuit breaker: switching a test off after
twenty trades ends it before it says anything (a long-premium bot can be
profitable at a 30% hit rate).

**The flag is the switch.** On every API start, provisioning funds and enables
every flagged bot and disables and zeroes everything that shipped and is no
longer live. To stop a test, clear its flag. To start one, set
`forward_test=True` and `provisioned_history=True` (the catalog check refuses
the first without the second, so clearing the flag later always disables the
row).

## Any symbol

`TRADEWORKZ_UNIVERSE=*` (now the default) is every symbol in
`ANALYTICS_UNDERLYINGS`, minus futures. Stocks used to be kept out because a
bot names its contract by arithmetic — today's date, a $1 grid — and a stock
lists neither. Now:

* **The snapshot reads the listed strike grid** near the money from
  `option_chains_latest` (an operator's `TRADEWORKZ_STRIKE_INCREMENTS` entry
  still wins), so widths come out right ($2.50 on most MAG 7 names).
* **Every open fits its legs onto listed contracts** (`chain.fit_legs`): the
  earliest listed expiration on or after the one asked for (up to 7 days out,
  never earlier) and the nearest listed strike (at most one step away).
  A fit that would merge two strikes or two expirations, or land off the
  ingested band, is refused rather than turned into a different trade.
  Already-listed legs come back unchanged, so SPY/QQQ/SPX behave as before.
* **A rolled trade still closes the day the bot asked for.** The time stop is
  capped at 15:55 ET on the expiration the bot requested, not the one it got,
  so a same-day bot on NVDA trades Friday's contract but is flat by today's
  close.

Each symbol adds one snapshot (~30 reads) per 5-second tick, inside the API
process. Run `make capacity-check` during a session after widening the
universe; narrow it with an explicit list if the database feels it.

**Early-close days** (`NYSE_HALF_DAYS`, e.g. 2026-11-27 and 2026-12-24): the
bots stop opening and time-stop same-day positions at 12:55 ET, 5 minutes
before the 13:00 close, and same-day options settle against the 13:00
close. Before 2026-11-19 every cutoff was a fixed 15:55.

## Any (capped-risk) structure

`structure_override` in a bot's params re-expresses its signal without
touching the bot (`structures.reexpress`), in the live engine, the research
harness and product bot replay alike:

| Signal | Structures |
|---|---|
| bullish / bearish | `long_single`, `debit_vertical`, `credit_vertical`, `butterfly` (body on the bot's target) |
| neutral, native trade sells premium | `iron_condor`, `iron_fly`, `long_butterfly` |
| neutral, native trade buys premium | `long_straddle`, `long_strangle` |

Geometry is in listed strike steps around the money:
`structure_width_increments` (default 2) and `structure_offset_increments`
(default 0; a condor's short strikes and a strangle's legs default to one
width out). The bot's own expiration, spot target and stop, time stop and
conviction carry over. A structure from the wrong family is refused (the
signal is dropped and counted in the bot's miss reasons).

Capped risk only: every open — re-expressed or native — must have each short
option covered by a long of the same right (`sizing.is_capped_risk`), or it is
refused. No naked shorts, short straddles or strangles: sizing divides the
heat budget by the structure's max loss, and theirs is unbounded.

## Paper-fill pricing (changed 2026-11-18)

The first three sessions (20 trades, -$22,357) lost $15,992 to premium stops,
six of them within a minute of opening at -42% to -76%. The paper fill bought
every leg at the ask and sold at the bid, then charged 2% slippage on **each
leg's full price**. That is mild for one option, but an SPX vertical with $20
and $14 legs paid about $0.70 a side on a ~$6.50 debit, so with both bid/asks
crossed it opened ~34% under water, and the 40% premium stop fired as soon as
its 45-second grace ended. The four SPX premium stops all landed at -43% to
-46%. The stop was measuring the fill model, not the market. Cheap,
tight-quoted SPY single options were unaffected.

Two changes, live and in the research harness alike:

* **Slippage on the net price** (`pricing.charge_net_slippage`): every leg
  fills at its natural side, and `TRADEWORKZ_EXECUTION_SLIPPAGE_PCT` is
  charged once on the structure's net. A single option prices exactly as
  before; that SPX vertical now opens ~17% under water.
* **Entry-cost gate** (`TRADEWORKZ_MAX_ENTRY_COST_PCT`, default 0.25): at
  entry the engine also prices what the position could be sold back for at
  once, and refuses a trade that would open more than 25% of its premium
  under water (an NDX spread at 13.76 was worth 3.32 a minute later). Each
  trade records its `entry_cost_pct`.

The engine's `EXECUTION_VERSION` went from 1 to 2 and is part of every
trade's `params_version`, so the scorecard shows post-change trades as a new
tuning instead of averaging them with trades priced the old way.

The 2026-08-09 fleet screens used the old per-leg slippage too, so spread
bots shelved then were measured with the same bias.

## The tweak loop

1. **Change a bot's tuning** in its catalog `bot_params` (thresholds,
   `dte_target`, `structure_override`, widths, stops). Merge and restart the
   API; provisioning re-syncs params from the catalog.
2. **Every entry records its tuning** as `params_version` in the trade's
   `components_at_entry`: a fingerprint of the bot's params plus the engine's
   `EXECUTION_VERSION` (how fills are priced) and `INPUTS_VERSION` (bumped
   when a fix changes what the analytics the bots read mean).
3. **Read the scorecard:** `make tradeworkz-forward-test` scores each bot
   overall and split by symbol, structure and tuning against the catalog's
   promotion bar: at least 20 trades, profit factor at least 1.10, positive
   expectancy. A tuning is judged only on its own trades.
4. **When the current tuning clears the bar**, the scorecard says so. Record a
   `ResearchRun(harness="tradeworkz-live", verdict=Verdict.EDGE, ...)` on the
   catalog entry and set its stage to VALIDATED: the bot is then funded on
   evidence, and its card drops the "Forward test:" label at the next start.

Optional, before a tweak goes live: `make tradeworkz-backtest ARGS="--bots
<id>"` screens the same bot and structure over history. The harness applies the
same contract fit and structure override. To compare several settings of one
bot at once, `make tradeworkz-sweep ARGS="--bot <id> --grid <grid>"` replays
them together and trusts only a setting that makes money in both halves of
the window. Mind what the history was recorded on: analytics rows written
before a fix keep the old values (see the run log).

## Run log

**2026-11-24: stocks out of production.** After the first week (106 trades,
-$56.0K), NVDA and MSFT were 60 trades and -$37.4K, with 0-11% win rates for
most bots. The bots' spot stops are fixed percentages sized for index moves
(0.15-0.4%), and a stock moves two to three times as much. Production's
`.env` now reads `TRADEWORKZ_UNIVERSE=SPY,SPX,QQQ,NDX` (the code default is
still `*`). Charm close and dual flip only ever traded the stocks, so expect
them to be quiet.

**2026-11-24: exit review.** Of the 79 trades under the 2026-11-18 pricing,
the bots' own spot stops closed 40 (1 winner, -$24.6K), most within 1.5-3
minutes and mostly on the stocks. The premium stop closed only 3, so the
entry-cost changes did their job. Settlement flow snap closed 12 of 16 on
`flow_flip` at a median 85 seconds: its residual shrinks toward zero as the
flow executes, and a bare sign check read that as a reversal. A flip now has
to clear the entry's own size gate (`flow_flip_min_local_gex_frac`, default
the entry's `min_residual_local_gex_frac`; 0 restores the sign check).

**2026-11-24: a fresh record from the 2026-11-22 analytics fixes.** Those
fixes changed what the bots read: dealer vanna and charm had inverted every
put (`f75817d`), so on put-heavy SPX `vanna_vol_crush_rider` (21 trades, 14%
won) often traded against the flow it meant to ride. Its record before the
fix is not a fair test of its thesis, and it keeps running. Weekly charm
grind, which has never traded, reads the same dealer charm. Net GEX and the walls
near spot (no made-up gamma for contracts without a solved IV), order-flow
imbalance and the MSI changed too, touching most bots. `INPUTS_VERSION` 2
gives every bot a new tuning from that deploy on, so the scorecard's
"(current)" lines count only trades made on the corrected inputs. The fix
reaches the bots when the analytics service restarts on the new code; the
fingerprint changes when the API does, so restart both together
(`make services-restart`).

**2026-11-24: gex gradient back to 5-day options.** Its 2-day override is
gone (see "What runs"): the bot now trades the tenor its pattern's edge was
measured on. It last traded 2026-11-18. 7 of its 8 entries scored above the
0.60 adaptive bar, so that bar is not what has kept it out.

**2026-12-01: the premium stop is now the loss.** The first 3.5 sessions on
the corrected inputs and index symbols (2026-11-25 to 2026-12-01): 40 trades,
15 winners, -$13.4K. The premium stop closed 13 of them, all losers, for
-$12.6K. On the 0DTE bots each was cut near -42%, a median 6-23 minutes in
(by bot), so not the entry spread. Winners mostly left through the scale-out
ladder (vanna's averaged +16%, charm's +44%). The average win ($373) was half
the average loss ($760), which loses even at a 50% hit rate. Charm close
magnet began trading the index symbols after the 2026-11-25 deploy, most
likely because its charm inputs were fixed.

Climax flow fade (16 trades, PF 0.28) has a second problem: its target is
VWAP whenever VWAP sits on the profit side, however close. 8 of its 16 trades
had VWAP within 0.2% at entry: seven returned -9% to +3% and one hit the 40%
stop. The other 8 lost too (4 premium stops). `min_target_pct` (default 0, off) now
lets it skip a fade with no room to the mean.

Neither change goes live untested. The execution sweep's `debit_exits` grid
replays a bot with its live settings, a 60% premium stop and none (a debit's
loss is already capped at what it paid, and sizing assumes all of it), plus
climax's room filter. Screen climax first: its inputs (flow, the GEX sign)
were barely touched by the 2026-11-22 fixes, whereas vanna's and charm's
history before 2026-11-25 carries the inverted dealer vanna and charm, so a
replay of them tests exits on trades the live bots would not now take.
Caveat: the harness trades 1 contract with the scale-out ladder off, so it
compares exits on a plainer payoff than live.

**2026-12-02: the stop is not the problem; charm moves to a butterfly.** The
30-day climax replay found only 9 trades (1 in its first half): it checks
every 5 minutes and climax's flow bursts are shorter, so it cannot judge
this bot. The live trades answered instead. Of the 19 the premium stop closed
from 2026-11-25 to 2026-12-02, price later reached the bot's target before its
price stop once (a climax trade), went on to hit the bot's own price stop 6
times, and ended within 0.3% of entry at the time stop the other 12, where
decay would have taken the spread anyway. The stop fired a median 0.13%
against the trade, short of the price stops (0.3-0.4%); 6 of charm's 7 fired
with spot within 0.07% of entry, on time decay alone. A looser stop would not
help: the entries show no follow-through at these holds.

Changes: charm close magnet trades a butterfly with its body on the magnet
(`structure_override: butterfly`), which gains if price settles there into the
close, where its vertical bled either way. Climax flow fade skips a fade with
less than 0.2% to its target (`min_target_pct`). Both start new tunings.
Vanna and the rest are unchanged.
