"""Binance Alpha BSC list (market `bsc_alpha`, table data.binance_alpha): which USDT perpetuals are on it.

A perpetual is on the list when a Binance Alpha token stands for it, with the rule of the aeglos updater
(scripts/n_bscalpha_alphadata_updater.py, factor bscalpha_alphadata) that this replaces:

- the token's chainName is exactly "BSC", stockState is not set, listingTime is set (non-zero);
- its perpetual is found by name among the crypto USDT perpetuals trading now (match_perp);
- offline / offsell / fullyDelisted tokens still count while the API lists them.

state 1 = on the list, 2 = left it (no token stands for the perpetual any more: the token left the API,
or the perpetual stopped trading), no row = never on it. venue_symbol is the token's alphaId
(ALPHA_123; the contract address when alphaId is empty), event_time its Alpha listingTime.
"""

from __future__ import annotations

import gzip
import json
import re
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Iterable, Mapping, Optional

from binance_listing.events import (
    SOURCE_BACKFILL,
    SOURCE_LIVE,
    STATE_DELISTED,
    STATE_NEVER,
    STATE_TRADING,
    Event,
    LastState,
    from_ms,
    next_sample_after,
)

MARKET_BSC_ALPHA = "bsc_alpha"
STATE_LISTED = STATE_TRADING    # 1: on the Alpha list
STATE_LEFT = STATE_DELISTED     # 2: was on it, is not any more

# Futures names of Alpha tokens with a quantity prefix (Cheems -> 1000CHEEMSUSDT)
MULTIPLIER_PREFIXES = ("1000", "1000000", "1M")
# fapi underlyingType that counts as crypto; any other value that is set is TradFi
CRYPTO_UNDERLYING = frozenset({"COIN", "INDEX"})
_PERIOD = timedelta(minutes=5)


class AlphaApiError(Exception):
    pass


@dataclass(frozen=True)
class Member:
    """A perpetual on the list and the token that put it there (the earliest listed one)."""
    symbol: str
    alpha_id: str
    listing_ms: int


def match_perp(token: Mapping, perps) -> Optional[str]:
    """The USDT perpetual an Alpha token stands for, or None. Tried in order:

    1. upper-cased name: mubarak -> MUBARAKUSDT
    2. a quantity prefix: Cheems -> 1000CHEEMSUSDT
    3. the name plus the last 3 characters of the contract: Broccoli 0x...714 -> BROCCOLI714USDT
    """
    base = str(token.get("symbol") or "").strip().upper()
    if not base:
        return None
    candidates = [base + "USDT"] + [prefix + base + "USDT" for prefix in MULTIPLIER_PREFIXES]
    address = str(token.get("contractAddress") or "").strip()
    if len(address) > 3:
        candidates.append(base + address[-3:].upper() + "USDT")
    return next((symbol for symbol in candidates if symbol in perps), None)


def eligible(token) -> bool:
    """A BSC Alpha token that is not a stock token and has a listing time."""
    return (
        isinstance(token, Mapping)
        and token.get("chainName") == "BSC"
        and not token.get("stockState")
        and bool(token.get("listingTime"))
    )


def _token_id(token: Mapping) -> str:
    return str(token.get("alphaId") or token.get("contractAddress") or token.get("symbol") or "")


def members(tokens: Iterable, perps) -> dict[str, Member]:
    """perpetual symbol -> Member for every perpetual on the list. Several tokens can stand for one
    perpetual (two Broccoli contracts, a token listed twice); the one listed first is kept."""
    out: dict[str, Member] = {}
    for token in tokens:
        if not eligible(token):
            continue
        symbol = match_perp(token, perps)
        if symbol is None:
            continue
        member = Member(symbol, _token_id(token), int(token["listingTime"]))
        kept = out.get(symbol)
        if kept is None or (member.listing_ms, member.alpha_id) < (kept.listing_ms, kept.alpha_id):
            out[symbol] = member
    return out


def plan_alpha_changes(
    now: Mapping[str, Member],
    last: Mapping[str, LastState],
    missing: Mapping[str, datetime],
    slot: datetime,
) -> tuple[list[Event], dict[str, datetime]]:
    """Compare one live sample with the table.

    now:     the list at this sample (members())
    last:    perpetual symbol -> last row in the table
    missing: perpetual symbol -> the sample that first found it off the list
    A perpetual joins at the first sample that has it; it leaves at the second sample in a row that
    does not (a one-off gap in the API answer writes nothing), with event_time = the first miss.
    Returns the rows to write and the new `missing` map (to keep only if the write succeeds).
    """
    events: list[Event] = []
    still_missing: dict[str, datetime] = {}
    listed = {symbol for symbol, row in last.items() if row.state == STATE_LISTED}
    for symbol in sorted(set(now) | listed):
        previous = last.get(symbol)
        state = previous.state if previous is not None else STATE_NEVER
        member = now.get(symbol)
        if member is not None:
            if state != STATE_LISTED:
                events.append(Event(slot, from_ms(member.listing_ms), MARKET_BSC_ALPHA, symbol,
                                    member.alpha_id, STATE_LISTED, SOURCE_LIVE))
            continue
        first_miss = missing.get(symbol)
        if first_miss is not None and first_miss < slot:
            events.append(Event(slot, first_miss, MARKET_BSC_ALPHA, symbol, previous.venue_symbol,
                                STATE_LEFT, SOURCE_LIVE))
        else:
            still_missing[symbol] = first_miss or slot
    return events, still_missing


_ALPHA_ID = re.compile(r"ALPHA_(\d+)$")


def id_order_listing(tokens: Iterable) -> list:
    """Copies of the tokens with listingTime = min(own listingTime, earliest listingTime of any token with a
    larger alphaId number); tokens without an ALPHA_<n> id keep theirs.

    alphaId numbers are handed out in order (688 tokens, 83 adjacent inversions), but the API's listingTime is
    later reset for some tokens: MYX (ALPHA_171) says 2025-10-19, while its neighbours list in May 2025 and
    Binance's MYXUSDT perpetual announcement of 2025-06-18 already calls it an Alpha token. A token with id k
    existed before every token with a larger id was listed, so the estimate never comes before the token's id
    was handed out, and is never later than the API's own listingTime.
    """
    tokens = list(tokens)
    numbered = []
    for index, token in enumerate(tokens):
        if not isinstance(token, Mapping) or not token.get("listingTime"):
            continue
        match = _ALPHA_ID.match(str(token.get("alphaId") or ""))
        if match:
            numbered.append((int(match.group(1)), index))
    out = [dict(token) if isinstance(token, Mapping) else token for token in tokens]
    earliest = None
    for _, index in sorted(numbered, reverse=True):
        own = int(tokens[index]["listingTime"])
        earliest = own if earliest is None else min(earliest, own)
        out[index]["listingTime"] = earliest
    return out


@dataclass(frozen=True)
class SettledPerp:
    """A USDT perpetual that no longer trades (fapi status SETTLING / CLOSE) and when it stopped."""
    symbol: str
    delivery: datetime


def settled_perps(exchange_info: Mapping, now: datetime) -> dict[str, SettledPerp]:
    """Crypto USDT perpetuals in fapi exchangeInfo that stopped trading before `now` (deliveryDate)."""
    out: dict[str, SettledPerp] = {}
    for row in exchange_info.get("symbols") or []:
        symbol = str(row.get("symbol") or "")
        if not symbol.endswith("USDT") or row.get("contractType") != "PERPETUAL":
            continue
        if row.get("status") in ("TRADING", "PENDING_TRADING"):
            continue
        underlying = row.get("underlyingType")
        if underlying and underlying not in CRYPTO_UNDERLYING:
            continue
        delivery_ms = int(row.get("deliveryDate") or 0)
        if delivery_ms <= 0:
            continue
        delivery = from_ms(delivery_ms)
        if delivery < now:
            out[symbol] = SettledPerp(symbol, delivery)
    return out


def alpha_history(
    tokens: Iterable,
    perps: set[str],
    settled: Mapping[str, SettledPerp],
    offset: int,
    before: datetime,
    clamp_to: Optional[datetime] = None,
) -> list[Event]:
    """Rows a live sampler would have written, as far as today's API answer can tell.

    perps:   perpetuals trading now (the live sampler's universe; today's list comes out exactly as live's)
    settled: perpetuals that stopped trading; a token matched to none of `perps` is tried against them, so a
             perpetual that was on the list and was delisted later is on it in the past too
    A listing is known at the first sample after the token's Alpha listingTime; leaving (a settled
    perpetual) at the second sample after its deliveryDate, as live confirms after two misses.
    Rows at or after `before` are dropped. clamp_to (the rebuild's watermark, when there is no live
    sample yet; `before` is then one sample later) keeps a listing whose listingTime is still ahead:
    today's API already has it, so it is known at clamp_to and the list at clamp_to is exactly today's.
    Not visible here: tokens that already left the API, and when a token first appeared in it.
    """
    tokens = [token for token in tokens if eligible(token)]
    events: list[Event] = []

    def listing(member: Member) -> Optional[Event]:
        known = next_sample_after(from_ms(member.listing_ms), offset)
        if clamp_to is not None and known > clamp_to:
            known = clamp_to
        if known >= before:
            return None
        return Event(known, from_ms(member.listing_ms), MARKET_BSC_ALPHA, member.symbol, member.alpha_id,
                     STATE_LISTED, SOURCE_BACKFILL)

    current = members(tokens, perps)
    for symbol in sorted(current):
        event = listing(current[symbol])
        if event is not None:
            events.append(event)

    unmatched = [token for token in tokens if match_perp(token, perps) is None]
    gone = {symbol: row for symbol, row in settled.items() if symbol not in perps}
    for symbol, member in sorted(members(unmatched, gone).items()):
        delivery = gone[symbol].delivery
        if from_ms(member.listing_ms) >= delivery:
            continue        # listed on Alpha after its perpetual was gone: never on the list
        start = listing(member)
        if start is None:
            continue
        left = next_sample_after(delivery, offset) + _PERIOD
        if left <= start.known_at:
            left = start.known_at + _PERIOD
        events.append(start)
        if left < before:
            events.append(Event(left, delivery, MARKET_BSC_ALPHA, symbol, member.alpha_id, STATE_LEFT,
                                SOURCE_BACKFILL))
    return sorted(events, key=lambda e: (e.known_at, e.symbol))


class AlphaApi:
    """Binance Alpha token list (public web API) and fapi exchangeInfo, through PROXY_URL if set."""

    def __init__(self, url: str, proxy: str = "", timeout: float = 20.0):
        handlers = [urllib.request.ProxyHandler({"http": proxy, "https": proxy})] if proxy else []
        self._opener = urllib.request.build_opener(*handlers)
        self._url = url
        self._timeout = timeout

    def _get_json(self, url: str, timeout: Optional[float]):
        request = urllib.request.Request(url, headers={
            "Accept": "application/json", "Accept-Encoding": "gzip", "User-Agent": "Mozilla/5.0"})
        try:
            with self._opener.open(request, timeout=timeout or self._timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            raise AlphaApiError(f"HTTP {exc.code} {url}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise AlphaApiError(f"{url}: {exc}") from exc
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        try:
            return json.loads(raw)
        except ValueError as exc:
            raise AlphaApiError(f"{url}: 返回的不是 JSON") from exc

    def tokens(self, timeout: Optional[float] = None) -> list[dict]:
        body = self._get_json(self._url, timeout)
        if not isinstance(body, dict) or body.get("code") != "000000":
            raise AlphaApiError(f"Alpha 接口返回异常: {str(body)[:200]}")
        data = body.get("data")
        if not isinstance(data, list):
            raise AlphaApiError("Alpha 接口没有 data 列表")
        return data

    def exchange_info(self, url: str, timeout: Optional[float] = None) -> dict:
        body = self._get_json(url, timeout)
        if not isinstance(body, dict) or not isinstance(body.get("symbols"), list):
            raise AlphaApiError("fapi exchangeInfo 没有 symbols 字段")
        return body
