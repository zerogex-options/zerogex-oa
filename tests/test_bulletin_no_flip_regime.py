"""The X-post writer and fact-check when no gamma flip sits near spot.

On 2026-11-25 NDX was down 3.52% with net GEX at spot of -$1.03B and no flip.
The Live Bulletin card now reads the regime off the sign of net GEX at spot in
that case and sends "negative" (or "positive") with a null flip, instead of
"unresolved".  The writer and the fact-check used to be told that the regime
is only ever spot against the flip.  These checks pin the definition that
covers a missing flip, and that the card's regime, flip and net GEX reach both
models together, so the definition always has the fields it names.
"""

from __future__ import annotations

import json
from datetime import date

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
    # How to write it: name the side dealers are on, never a flip that isn't there.
    assert "don't say price is above or below the gamma flip: there isn't one near it" in prompt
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
