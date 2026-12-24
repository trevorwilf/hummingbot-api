"""A trading pair is base-quote, and a base symbol may contain a hyphen.

Gateway reads a token's symbol off the chain the first time it is used, so symbols are
whatever the mint says rather than what a curated list allows. The first pool that
exercised that recorded its base as `DOGE-1`, and every bare `split("-")` in this service
either raised `too many values to unpack` at the caller — as a 400 naming neither the pair
nor the problem — or silently produced nothing.
"""
import pytest

from utils.trading_pair import InvalidTradingPair, split_trading_pair


@pytest.mark.parametrize(
    "pair,expected",
    [
        ("SOL-USDC", ("SOL", "USDC")),
        # The case found live. `DOGE-1` over `SOL`, not three assets.
        ("DOGE-1-SOL", ("DOGE-1", "SOL")),
        ("ETH-USDT", ("ETH", "USDT")),
        # Splitting from the right is what makes extra hyphens belong to the base.
        ("a-b-c-USDC", ("a-b-c", "USDC")),
    ],
)
def test_the_quote_asset_is_the_last_segment(pair, expected):
    assert split_trading_pair(pair) == expected


@pytest.mark.parametrize("pair", ["SOL", "", "-SOL", "SOL-", "-"])
def test_a_pair_that_is_not_base_quote_is_rejected_by_name(pair):
    with pytest.raises(InvalidTradingPair) as raised:
        split_trading_pair(pair)

    # The message a caller sees has to name the pair; `too many values to unpack` did not,
    # which is what made the live failure unreadable.
    assert repr(pair) in str(raised.value)


def test_the_error_is_a_value_error():
    """The routers map ValueError to a 400, so this keeps that mapping without new code."""
    assert issubclass(InvalidTradingPair, ValueError)


def _outcome(split, pair):
    """The two assets, or None when the pair is refused."""
    try:
        return tuple(split(pair))
    except ValueError:
        return None


@pytest.mark.parametrize(
    "pair", ["XMR-USDT", "SOL-USDC", "DOGE-1-SOL", "A-B-C", "XMRUSDT", "", "-SOL", "SOL-", "-", "--"]
)
def test_the_ledger_mirror_splits_like_the_engine(pair):
    """The copied line is right only as long as the engine still splits this way."""
    from hummingbot.connector.utils import split_hb_trading_pair

    from services.ledger_envelope_contract import _split_hb_trading_pair

    assert _outcome(_split_hb_trading_pair, pair) == _outcome(split_hb_trading_pair, pair)


def test_the_helper_cannot_replace_the_ledger_mirror():
    """The reason for the one exception below: the helper and the engine disagree."""
    from hummingbot.connector.utils import split_hb_trading_pair

    # The engine refuses this pair and sets the ledger aside; the helper reads it.
    assert _outcome(split_hb_trading_pair, "DOGE-1-SOL") is None
    assert _outcome(split_trading_pair, "DOGE-1-SOL") == ("DOGE-1", "SOL")
    # The engine accepts this pair; the helper refuses it.
    assert _outcome(split_hb_trading_pair, "SOL-") == ("SOL", "")
    assert _outcome(split_trading_pair, "SOL-") is None


# The one bare split that is allowed. This function answers whether the engine will accept a
# ledger, so it has to split as the engine does, also where the engine refuses a pair that the
# helper can read. With the helper the API would accept a ledger that the engine then sets
# aside, and the bot would start again from the wallet balances.
ENGINE_MIRROR = ("services/ledger_envelope_contract.py", 'base, quote = trading_pair.split("-")')


def test_no_bare_two_way_unpack_survives_in_the_service():
    """The defect was one line repeated; this is what stops it being reintroduced.

    Only the service's own code is checked. `bots/controllers/` holds strategy templates
    that are edited and shipped separately.
    """
    import pathlib
    import re

    root = pathlib.Path(__file__).resolve().parent.parent
    offenders = []
    mirrors = 0
    for directory in ("routers", "services", "utils", "models"):
        for path in (root / directory).rglob("*.py"):
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if re.search(r"=\s*[\w.]*(trading_pair|pair)\.split\(\"-\"\)", line):
                    if (path.relative_to(root).as_posix(), line.strip()) == ENGINE_MIRROR:
                        mirrors += 1
                    else:
                        offenders.append(f"{path.relative_to(root)}:{number}")

    assert offenders == [], "bare split('-') on a trading pair: use split_trading_pair"
    assert mirrors == 1, "the exception is for one line; remove it when that line is gone"
