from datetime import datetime as dt, timedelta

import pytest

from binance_listing.alpha import (
    AlphaApiError,
    id_order_listing,
    Member,
    alpha_history,
    match_perp,
    members,
    plan_alpha_changes,
    settled_perps,
)
from binance_listing.alpha_jobs import AlphaJobs
from binance_listing.config import parse_market
from binance_listing.events import Event, LastState, boundary_anchors, to_ms

S1 = dt(2026, 1, 1, 10, 2, 30)
S2 = S1 + timedelta(minutes=5)
S3 = S2 + timedelta(minutes=5)


def token(symbol, listing=dt(2025, 6, 1, 12, 0), chain="BSC", alpha_id=None, address="0xabc", **extra):
    return {"symbol": symbol, "chainName": chain, "contractAddress": address,
            "alphaId": alpha_id or f"ALPHA_{symbol}", "listingTime": to_ms(listing) if listing else 0,
            "stockState": False, **extra}


class FakeAlpha:
    def __init__(self, tokens):
        self.rows = tokens
        self.fail = False

    def tokens(self, timeout=None):
        if self.fail:
            raise AlphaApiError("boom")
        return list(self.rows)


def make(db, api, now):
    jobs = AlphaJobs(db, api=api, start=False)
    jobs.offset = 150
    clock = {"now": now}
    jobs._now = lambda: clock["now"]
    jobs._stop.wait = lambda seconds: True
    return jobs, clock


# ---- matching: the rule of the aeglos updater ---------------------------------------------------

def test_match_perp_tries_name_prefix_then_contract_suffix():
    perps = {"MUBARAKUSDT", "1000CHEEMSUSDT", "BROCCOLI714USDT", "BROCCOLIF3BUSDT", "XUSDT", "1000XUSDT"}
    assert match_perp({"symbol": "mubarak"}, perps) == "MUBARAKUSDT"
    assert match_perp({"symbol": "Cheems"}, perps) == "1000CHEEMSUSDT"
    assert match_perp({"symbol": "Broccoli", "contractAddress": "0x12714"}, perps) == "BROCCOLI714USDT"
    assert match_perp({"symbol": "Broccoli", "contractAddress": "0x9f3b"}, perps) == "BROCCOLIF3BUSDT"
    assert match_perp({"symbol": "X"}, perps) == "XUSDT"           # plain name before a prefix
    assert match_perp({"symbol": "NONE"}, perps) is None
    assert match_perp({"symbol": " "}, perps) is None


def test_members_filters_like_the_updater_and_keeps_the_first_listed_token():
    perps = {"AUSDT", "BUSDT", "CUSDT", "DUSDT", "EUSDT"}
    tokens = [
        token("A", dt(2025, 3, 1), alpha_id="ALPHA_2"),
        token("A", dt(2025, 1, 1), alpha_id="ALPHA_9"),     # the same perpetual, listed earlier: kept
        token("B", chain="ETH"),                            # other chain
        token("C", stockState=True),                        # stock token
        token("D", listing=None),                           # no listing time
        token("E", offline=True, fullyDelisted=True),       # still in the API: still counts
        token("F"),                                         # no perpetual
        "garbage",
    ]
    got = members(tokens, perps)
    assert sorted(got) == ["AUSDT", "EUSDT"]
    assert got["AUSDT"] == Member("AUSDT", "ALPHA_9", to_ms(dt(2025, 1, 1)))


def test_read_alpha_perps_leaves_out_tradfi_and_premarket(alpha_db):
    alpha_db.set_exginfo([
        ("AUSDT", "PERPETUAL", "COIN"), ("IDXUSDT", "PERPETUAL", "INDEX"), ("NOUNDUSDT", "PERPETUAL", None),
        ("PREDICTUSDT", "PERPETUAL", "PREMARKET"), ("KOUSDT", "TRADIFI_PERPETUAL", "EQUITY"),
    ])
    assert alpha_db.read_alpha_perps() == {"AUSDT", "IDXUSDT", "NOUNDUSDT"}


def test_market_config():
    assert parse_market("") == "spot" and parse_market("bsc_alpha") == "bsc_alpha"
    with pytest.raises(ValueError):
        parse_market("eth_alpha")


# ---- live sampler --------------------------------------------------------------------------------

def test_listing_is_written_to_its_own_table_with_its_own_watermark(alpha_db):
    alpha_db.set_exginfo([("AUSDT", "PERPETUAL", "COIN"), ("BUSDT", "PERPETUAL", "COIN")])
    jobs, clock = make(alpha_db, FakeAlpha([token("A", dt(2025, 6, 1, 12, 0)), token("Z")]), S1)
    assert jobs.sample(S1) is True
    assert alpha_db.rows() == [{
        "known_at": S1, "event_time": dt(2025, 6, 1, 12, 0), "market": "bsc_alpha", "symbol": "AUSDT",
        "venue_symbol": "ALPHA_A", "state": 1, "source": "live",
    }]
    assert alpha_db.duck_time() == S1 and alpha_db.read_live_since() == S1
    # the spot table, its watermark and live_since are untouched
    tables = {r["table_name"] for r in alpha_db.query("SELECT table_name FROM information_schema.tables")}
    assert "binance_alpha" in tables and "binance_listing" not in tables
    assert [r["table_name"] for r in alpha_db.query("SELECT table_name FROM data.watermark")] == ["binance_alpha"]
    assert alpha_db.query("SELECT key FROM data.config_dict WHERE key LIKE '%live_since'") == [
        {"key": "binance_alpha:live_since"}]

    clock["now"] = S2
    assert jobs.sample(S2) is True
    assert len(alpha_db.rows()) == 1 and alpha_db.duck_time() == S2


def test_leaving_needs_two_misses_and_a_gap_of_one_writes_nothing(alpha_db):
    alpha_db.set_exginfo([("AUSDT", "PERPETUAL", "COIN"), ("BUSDT", "PERPETUAL", "COIN")])
    api = FakeAlpha([token("A"), token("B")])
    jobs, clock = make(alpha_db, api, S1)
    assert jobs.sample(S1) is True and len(alpha_db.rows()) == 2

    api.rows = [token("A")]                      # B missing once ...
    clock["now"] = S2
    assert jobs.sample(S2) is True and len(alpha_db.rows()) == 2
    api.rows = [token("A"), token("B")]          # ... and back: nothing written
    clock["now"] = S3
    assert jobs.sample(S3) is True and len(alpha_db.rows()) == 2 and jobs._missing == {}

    api.rows = [token("A")]
    S4, S5 = S3 + timedelta(minutes=5), S3 + timedelta(minutes=10)
    clock["now"] = S4
    assert jobs.sample(S4) is True and len(alpha_db.rows()) == 2
    clock["now"] = S5
    assert jobs.sample(S5) is True
    gone = alpha_db.rows()[-1]
    assert (gone["symbol"], gone["state"], gone["known_at"], gone["event_time"], gone["venue_symbol"]) == (
        "BUSDT", 2, S5, S4, "ALPHA_B")
    assert alpha_db.read_last_states()["BUSDT"].state == 2

    # the perpetual stops trading: the same as leaving
    alpha_db.set_exginfo([("BUSDT", "PERPETUAL", "COIN")])
    api.rows = [token("A"), token("B")]
    S6 = S5 + timedelta(minutes=5)
    clock["now"] = S6
    assert jobs.sample(S6) is True
    assert {r["symbol"]: r["state"] for r in alpha_db.rows() if r["known_at"] == S6} == {"BUSDT": 1}


def test_bad_samples_write_nothing_and_keep_the_watermark(alpha_db):
    names = [f"C{i}" for i in range(30)]
    alpha_db.set_exginfo([(f"{n}USDT", "PERPETUAL", "COIN") for n in names])
    full = [token(n) for n in names]
    api = FakeAlpha(full)
    jobs, clock = make(alpha_db, api, S1)
    assert jobs.sample(S1) is True and len(alpha_db.rows()) == 30

    clock["now"] = S2
    api.fail = True                              # fetch failed
    assert jobs.sample(S2) is False
    api.fail, api.rows = False, full[:10]        # most of the list gone at once
    assert jobs.sample(S2) is False
    api.rows = []                                # empty answer
    assert jobs.sample(S2) is False
    api.rows = full
    clock["now"] = S2 + timedelta(seconds=120)   # too late to claim "known at S2"
    assert jobs.sample(S2) is False
    assert alpha_db.duck_time() == S1 and len(alpha_db.rows()) == 30 and jobs._missing == {}

    alpha_db.set_exginfo([])                     # K-line ingestor's exginfo is empty
    clock["now"] = S3
    assert jobs.sample(S3) is False


def test_plan_relists_after_leaving():
    last = {"AUSDT": LastState(2, "ALPHA_A", S1, "live", S1)}
    events, missing = plan_alpha_changes({"AUSDT": Member("AUSDT", "ALPHA_A2", to_ms(dt(2026, 2, 1)))}, last, {}, S2)
    assert [(e.symbol, e.state, e.venue_symbol, e.event_time) for e in events] == [
        ("AUSDT", 1, "ALPHA_A2", dt(2026, 2, 1))]
    assert missing == {}


# ---- history -------------------------------------------------------------------------------------

def test_history_lists_at_the_first_sample_after_listing_time_and_clamps_future_listings():
    now_slot = dt(2026, 12, 3, 10, 2, 30)
    tokens = [token("A", dt(2025, 6, 1, 12, 0)), token("B", dt(2026, 12, 20)), token("C", dt(2024, 1, 1))]
    events = alpha_history(tokens, {"AUSDT", "BUSDT"}, {}, 150, now_slot + timedelta(minutes=5), now_slot)
    assert [(e.symbol, e.known_at, e.event_time, e.state, e.source) for e in events] == [
        ("AUSDT", dt(2025, 6, 1, 12, 2, 30), dt(2025, 6, 1, 12, 0), 1, "backfill"),
        ("BUSDT", now_slot, dt(2026, 12, 20), 1, "backfill"),   # in today's API, listing still ahead
    ]
    # after live started, the history stops before live_since and does not clamp
    events = alpha_history(tokens, {"AUSDT", "BUSDT"}, {}, 150, now_slot, None)
    assert [e.symbol for e in events] == ["AUSDT"]


def test_history_keeps_delisted_perpetuals_until_their_delivery():
    exchange_info = {"symbols": [
        {"symbol": "OLDUSDT", "status": "SETTLING", "contractType": "PERPETUAL", "underlyingType": "COIN",
         "deliveryDate": to_ms(dt(2025, 9, 1, 8, 0))},
        {"symbol": "EARLYUSDT", "status": "SETTLING", "contractType": "PERPETUAL", "underlyingType": "COIN",
         "deliveryDate": to_ms(dt(2024, 1, 1))},
        {"symbol": "STOCKUSDT", "status": "SETTLING", "contractType": "TRADIFI_PERPETUAL",
         "underlyingType": "EQUITY", "deliveryDate": to_ms(dt(2025, 9, 1))},
        {"symbol": "NEWUSDT", "status": "PENDING_TRADING", "contractType": "PERPETUAL",
         "underlyingType": "COIN", "deliveryDate": to_ms(dt(2100, 1, 1))},
        {"symbol": "AUSDT", "status": "TRADING", "contractType": "PERPETUAL", "underlyingType": "COIN",
         "deliveryDate": to_ms(dt(2100, 1, 1))},
    ]}
    settled = settled_perps(exchange_info, dt(2026, 12, 3))
    assert sorted(settled) == ["EARLYUSDT", "OLDUSDT"]
    tokens = [token("OLD", dt(2025, 6, 1, 12, 0)), token("EARLY", dt(2025, 6, 1)), token("STOCK")]
    events = alpha_history(tokens, {"AUSDT"}, settled, 150, dt(2026, 12, 3, 10, 7, 30), dt(2026, 12, 3, 10, 2, 30))
    assert [(e.symbol, e.known_at, e.event_time, e.state) for e in events] == [
        ("OLDUSDT", dt(2025, 6, 1, 12, 2, 30), dt(2025, 6, 1, 12, 0), 1),
        # delivered 08:00 -> first miss 08:02:30 -> confirmed 08:07:30
        ("OLDUSDT", dt(2025, 9, 1, 8, 7, 30), dt(2025, 9, 1, 8, 0), 2),
    ]


def test_history_today_equals_live_members():
    perps = {"AUSDT", "1000BUSDT", "C123USDT"}
    tokens = [token("A"), token("B", dt(2024, 5, 1)), token("C", address="0x0123"), token("D")]
    now_slot = dt(2026, 12, 3, 10, 2, 30)
    events = alpha_history(tokens, perps, {}, 150, now_slot + timedelta(minutes=5), now_slot)
    final = {}
    for event in events:
        final[event.symbol] = event.state
    assert {s for s, state in final.items() if state == 1} == set(members(tokens, perps)) == perps


def test_id_order_listing_moves_a_reset_listing_time_back_to_its_id_neighbours():
    tokens = [token("A", dt(2025, 5, 1), alpha_id="ALPHA_10"),
              token("B", dt(2025, 10, 19), alpha_id="ALPHA_11"),    # reset later
              token("C", dt(2025, 5, 8), alpha_id="ALPHA_12"),
              token("D", dt(2025, 5, 3), alpha_id="ALPHA_9"),       # a larger id listed before it: 05-01
              token("E", dt(2025, 1, 1), alpha_id="NOT_NUMBERED")]
    got = {t["symbol"]: t["listingTime"] for t in id_order_listing(tokens)}
    assert got == {"A": to_ms(dt(2025, 5, 1)), "B": to_ms(dt(2025, 5, 8)), "C": to_ms(dt(2025, 5, 8)),
                   "D": to_ms(dt(2025, 5, 1)), "E": to_ms(dt(2025, 1, 1))}
    assert tokens[1]["listingTime"] == to_ms(dt(2025, 10, 19))      # input not changed


def test_rebuild_after_live_keeps_the_live_timeline(alpha_db):
    alpha_db.set_exginfo([("AUSDT", "PERPETUAL", "COIN")])
    alpha_db.replace_backfill([Event(dt(2025, 1, 1, 0, 2, 30), dt(2025, 1, 1), "bsc_alpha", "AUSDT", "ALPHA_A", 1,
                                     "backfill")], None)
    jobs, _ = make(alpha_db, FakeAlpha([token("A")]), S1)
    assert jobs.sample(S1) is True and len(alpha_db.rows()) == 1     # agreed with the table: no live row
    live_since = alpha_db.read_live_since()
    observed = alpha_db.read_last_states(live_since)
    rebuilt = [Event(dt(2025, 1, 1, 0, 2, 30), dt(2025, 1, 1), "bsc_alpha", "AUSDT", "ALPHA_A", 1, "backfill"),
               Event(dt(2025, 6, 1, 0, 7, 30), dt(2025, 6, 1), "bsc_alpha", "AUSDT", "ALPHA_A", 2, "backfill")]
    anchors = boundary_anchors(rebuilt, observed, live_since, market="bsc_alpha")
    assert [(a.market, a.state, a.known_at) for a in anchors] == [("bsc_alpha", 1, S1)]
    alpha_db.replace_backfill(rebuilt + anchors, None)
    assert alpha_db.read_last_states()["AUSDT"].state == 1
    assert alpha_db.read_last_states(dt(2025, 7, 1))["AUSDT"].state == 2
