"""The X post on a day when no gamma flip sits near spot.

On 2026-11-25 NDX was down 3.52% with net GEX at spot of -$1.03B and no flip.
The Live Bulletin card now reads the regime off the sign of net GEX at spot in
that case and sends "negative" (or "positive") with a null flip, instead of
"unresolved".  These checks pin the writer's and the fact-check's definition
of a regime with no flip, that the card's regime, flip and net GEX reach both
models together, and that such a day posts: a missing flip holds the post only
when the regime is unresolved too.
"""

from __future__ import annotations

import json
from datetime import date

import pytest

from tests.test_bulletin_review_gate import _claude

DAY = date(2026, 11, 25)

# The NDX card that morning: no flip, dealers short gamma at spot.
NDX_CARD = {
    "symbol": "NDX",
    "spot": 20750.0,
    "gamma_flip": None,
    "call_wall": 21500,
    "put_wall": 20500,
    "max_pain": 21000,
    "net_gex": -1.03e9,
    "regime": "negative",
    "as_of": "Nov 25, 2026 · 9:14 AM EST",
}


def _ndx_input():
    """The writer's view of the NDX card, built the way the post job builds it."""
    from src.jobs import bulletin_tweet as bt

    b = bt.SymbolBulletin(symbol="NDX", prior_close=21507.0)
    bt._apply_card_levels(b, NDX_CARD)
    (symbol,) = bt._llm_symbol_inputs([b])
    return symbol


def test_a_card_with_no_flip_reaches_the_writer_with_its_regime_and_net_gex():
    levels = _ndx_input().to_prompt_dict()
    assert levels["gamma_flip"] is None
    assert levels["regime"] == "negative"
    assert levels["net_gex"] == -1.03e9
    assert levels["display"]["net_gex"] == "-$1B"
    assert levels["display"]["gamma_flip"] is None


def test_the_writer_is_told_what_a_regime_without_a_flip_means():
    from src.jobs import bulletin_llm

    prompt = " ".join(bulletin_llm.SYSTEM_PROMPT.split())
    # The definition: with no flip, the regime is the sign of net GEX at spot.
    assert (
        "When gamma_flip is null, no flip sits near spot, and the regime is the "
        "sign of net_gex, which is dealer gamma at spot" in prompt
    )
    assert '"unresolved" means the image had neither a flip nor net_gex' in prompt
    # How to write it: say there's no flip nearby, which explains the levels
    # list, and never put price against a flip that isn't there.
    assert "the key levels list has no flip in it, so say there's no flip nearby" in prompt
    assert "Don't say price is above or below the gamma flip." in prompt
    assert '"regime" is "unresolved", don\'t call the regime either way' in prompt
    # Every field the definition names is in what the writer is handed.
    levels = _ndx_input().to_prompt_dict()
    for name in ("gamma_flip", "net_gex", "regime"):
        assert name in levels


def test_the_fact_check_judges_a_regime_without_a_flip_by_net_gex():
    from src.jobs import bulletin_llm

    prompt = " ".join(bulletin_llm.REVIEW_SYSTEM_PROMPT.split())
    rule = prompt.split("4. A regime claim the data contradicts:")[1].split(" 5. ")[0]
    assert "When gamma_flip is null, no flip sits near spot" in rule
    assert "the regime is the sign of net_gex (dealer gamma at spot)" in rule
    assert "saying price is above or below the gamma flip is a problem" in rule
    # A Morning Read can still name the 0DTE flip: it's its own level.
    assert 'a 0DTE flip from "zero_dte" is a separate level' in rule
    assert 'With "unresolved", no regime claim is supported' in rule
    # The card has no flip to draw that day.  That isn't a broken image, which
    # would hold the post.
    assert "When gamma_flip is null, the card draws no flip" in prompt
    assert "that's expected too, not a missing level" in prompt


def test_a_draft_that_names_no_flip_needs_no_correction(monkeypatch):
    from src.jobs import bulletin_llm

    calls = []

    def _fake_call(system, messages, *args):
        calls.append({"system": system, "messages": messages})
        return _claude(
            {
                "opening": (
                    "NDX is down 3.5% at 20,750, and there's no gamma flip anywhere near "
                    "price.  Dealers are short gamma here, so their hedging adds to the "
                    "move instead of leaning on it."
                ),
                "bottom_line": "The 20,500 put wall is the line that matters.",
                "reply": "A break of 20,500 leaves nothing under it to slow the slide.",
            }
        )

    monkeypatch.setattr(bulletin_llm, "_call_claude", _fake_call)
    post = bulletin_llm.generate_post(
        mode="premarket",
        day=DAY,
        symbols=[_ndx_input()],
        api_key="k",
        featured_symbol="NDX",
    )
    assert post is not None
    assert len(calls) == 1  # no correction round
    assert calls[0]["system"] == bulletin_llm.SYSTEM_PROMPT
    (featured,) = json.loads(calls[0]["messages"][0]["content"])["levels"]
    assert featured["featured"] is True
    assert (featured["gamma_flip"], featured["regime"]) == (None, "negative")
    assert featured["net_gex"] < 0


def test_a_draft_that_invents_a_flip_is_sent_back(monkeypatch):
    from src.jobs import bulletin_llm

    drafts = iter(
        [
            # Max pain passed off as the flip: there is no flip to name.
            {
                "opening": "NDX slid under the 21,000 gamma flip, so dealers are short gamma.",
                "bottom_line": "Watch the put wall.",
                "reply": "20,500 is the next stop.",
            },
            {
                "opening": "NDX is down 3.5%, and dealers are short gamma at spot.",
                "bottom_line": "Watch the put wall.",
                "reply": "20,500 is the next stop.",
            },
        ]
    )
    calls = []

    def _fake_call(system, messages, *args):
        calls.append(messages)
        return _claude(next(drafts))

    monkeypatch.setattr(bulletin_llm, "_call_claude", _fake_call)
    post = bulletin_llm.generate_post(
        mode="premarket",
        day=DAY,
        symbols=[_ndx_input()],
        api_key="k",
        featured_symbol="NDX",
    )
    assert post is not None and "short gamma at spot" in post.opening
    assert len(calls) == 2
    correction = calls[1][-1]["content"]
    assert '"21000 gamma flip": the input has no gamma flip' in correction


def test_the_fact_check_sees_the_same_regime_flip_and_net_gex(monkeypatch):
    from src.jobs import bulletin_llm

    seen = {}

    def _fake_call(system, messages, *args):
        seen["system"] = system
        seen["payload"] = json.loads(messages[0]["content"][-1]["text"])
        return _claude({"problems": [], "image_problems": []})

    monkeypatch.setattr(bulletin_llm, "_call_claude", _fake_call)
    review = bulletin_llm.review_post(
        mode="premarket",
        day=DAY,
        post_text="Morning Read - $NDX\n\nNDX is down 3.5%, and dealers are short gamma at spot.",
        reply_text="20,500 is the next stop.\n\nhttps://zerogex.io",
        symbol=_ndx_input(),
        api_key="k",
    )
    assert review.approved
    assert seen["system"] == bulletin_llm.REVIEW_SYSTEM_PROMPT
    levels = seen["payload"]["levels"]
    assert (levels["gamma_flip"], levels["regime"]) == (None, "negative")
    assert levels["net_gex"] < 0


# ---------------------------------------------------------------------------
# Posting on a no-flip day
# ---------------------------------------------------------------------------


def _no_flip_featured(**card_overrides):
    from src.jobs import bulletin_tweet as bt

    b = bt.SymbolBulletin(symbol="NDX", prior_close=21507.0)
    bt._apply_card_levels(b, {**NDX_CARD, **card_overrides})
    return b


def test_a_signed_regime_with_no_flip_is_not_held_for_the_flip():
    from src.jobs import bulletin_tweet as bt

    card = bt.CardRender(levels=NDX_CARD)
    assert bt._data_problems(_no_flip_featured(), card, None) == []
    positive = _no_flip_featured(net_gex=1.32e9, regime="positive")
    assert bt._data_problems(positive, card, None) == []


def test_with_the_regime_unresolved_too_the_post_is_still_held():
    from src.jobs import bulletin_tweet as bt

    held = [
        "The live bulletin shows no gamma flip for NDX and its regime is unresolved, "
        "so the post would have no dealer-gamma read."
    ]
    b = _no_flip_featured(net_gex=None, regime="unresolved")
    assert bt._data_problems(b, bt.CardRender(levels=NDX_CARD), None) == held
    # The admin page's Regenerate reads the database, not the card.  With no
    # flip and no net GEX at spot there, the regime comes back None.
    b.regime = None
    assert bt._data_problems(b, None, None, image_required=False) == held


def test_a_missing_wall_still_holds_a_no_flip_post():
    from src.jobs import bulletin_tweet as bt

    b = _no_flip_featured(put_wall=None)
    assert bt._data_problems(b, bt.CardRender(levels=NDX_CARD), None) == [
        "The live bulletin shows no put wall for NDX, so the key levels would be incomplete."
    ]


def _render_card(monkeypatch, mod, **overrides):
    """The card screenshot, drawing the given levels."""
    from tests.test_bulletin_tweet_job import _card_levels, _png_bytes

    def _fake_card(symbol, mode, site_url, out_path, **kwargs):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(_png_bytes())
        return mod.CardRender(png_path=out_path, levels=_card_levels(symbol, **overrides))

    monkeypatch.setattr(mod, "render_bulletin_card", _fake_card)


async def _fire(mod, tmp_path):
    args = mod._parse_args(
        [
            "--mode",
            "close",
            "--date",
            "2026-07-06",  # Monday
            "--artifact-dir",
            str(tmp_path),
            "--allow-non-trading-day",
        ]
    )
    rc = await mod._run(args)
    day_dir = tmp_path / "close" / "2026-07-06"
    return rc, json.loads((day_dir / "manifest.json").read_text()), day_dir


@pytest.mark.asyncio
async def test_a_no_flip_day_goes_out_without_a_flip_line(tmp_path, monkeypatch):
    from tests.test_bulletin_tweet_job import _passing_run, _reload_module

    mod = _reload_module()
    stubs = _passing_run(monkeypatch, mod)
    _render_card(monkeypatch, mod, gamma_flip=None, net_gex=-1.25e9, regime="negative")
    rc, manifest, day_dir = await _fire(mod, tmp_path)
    assert rc == 0
    assert manifest["state"] == "dry_run"
    assert manifest["problems"] == []
    lines = (day_dir / "tweet_text.md").read_text().splitlines()
    assert "• 740 put wall" in lines and "• 745 call wall" in lines
    assert not [line for line in lines if line.endswith("gamma flip")]
    # The writer and the fact-check both saw the regime with the flip missing.
    (present,) = [s for s in stubs["writer"][0]["present"] if s.symbol == "SPY"]
    assert (present.gamma_flip, present.regime) == (None, "negative")
    assert stubs["review"][0]["symbol"].regime == "negative"


@pytest.mark.asyncio
async def test_a_no_flip_day_with_an_unresolved_regime_is_held(tmp_path, monkeypatch):
    from tests.test_bulletin_tweet_job import _passing_run, _reload_module

    mod = _reload_module()
    _passing_run(monkeypatch, mod)
    _render_card(monkeypatch, mod, gamma_flip=None, net_gex=None, regime="unresolved")
    rc, manifest, _ = await _fire(mod, tmp_path)
    assert rc == 1
    assert manifest["state"] == "blocked"
    unresolved = (
        "The live bulletin shows no gamma flip for SPY and its regime is unresolved, "
        "so the post would have no dealer-gamma read."
    )
    assert manifest["problems"] == [unresolved]
