"""The live Alpha sampler: every 5 minutes compare the Alpha BSC list with data.binance_alpha."""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta
from typing import Optional

from binance_listing.alpha import STATE_LISTED, AlphaApi, AlphaApiError, members, plan_alpha_changes
from binance_listing.config import ALPHA_API_URL, PROXY_URL, SAMPLE_OFFSET_SECONDS, WRITE_DEADLINE_SECONDS
from binance_listing.duckport_client import DuckportClient
from binance_listing.events import next_sample_after, utcnow

logger = logging.getLogger(__name__)

FETCH_BUDGET = timedelta(seconds=60)
WRITE_DEADLINE = timedelta(seconds=WRITE_DEADLINE_SECONDS)
FETCH_RETRY_SECONDS = 5
# If fewer than this share of the perpetuals on the list are still on it, the answer is taken as bad
# (maintenance, a truncated or partial list) and the sample is dropped. A real mass removal shows up
# again at the next samples and then needs someone to look; the sampler does not write it on its own.
MIN_STILL_LISTED = 0.8
MIN_STILL_LISTED_BASE = 20


class AlphaJobs:
    def __init__(self, client: DuckportClient, api: Optional[AlphaApi] = None, start: bool = True):
        self.client = client
        self.api = api or AlphaApi(ALPHA_API_URL, proxy=PROXY_URL)
        self.offset = SAMPLE_OFFSET_SECONDS
        self._missing: dict[str, datetime] = {}
        self._stop = threading.Event()
        self._now = utcnow
        if start:
            self.thread = threading.Thread(target=self._loop, name="binance-alpha", daemon=True)
            self.thread.start()

    def request_stop(self) -> None:
        self._stop.set()

    def _loop(self) -> None:
        while not self._stop.is_set():
            slot = next_sample_after(self._now(), self.offset)
            if self._stop.wait(max(0.0, (slot - self._now()).total_seconds())):
                return
            try:
                self.sample(slot)
            except Exception:
                logger.exception("Alpha 采样 %s 失败，本次不写、不推进水位", slot)

    def _fetch_tokens(self, slot: datetime) -> Optional[list]:
        while True:
            left = (slot + FETCH_BUDGET - self._now()).total_seconds()
            if left <= 1:
                return None
            try:
                return self.api.tokens(timeout=min(20.0, left))
            except AlphaApiError as exc:
                logger.warning("Alpha 名单拉取失败: %s", exc)
            if self._stop.wait(FETCH_RETRY_SECONDS):
                return None

    def sample(self, slot: datetime) -> bool:
        """Run one sample for `slot`. Returns True if it was written (watermark moved)."""
        tokens = self._fetch_tokens(slot)
        if tokens is None:
            logger.warning("Alpha 采样 %s 跳过：没拿到 Alpha 名单", slot)
            return False
        perps = self.client.read_alpha_perps()
        if not perps:
            logger.error("Alpha 采样 %s 跳过：exginfo 里没有 crypto usdt_perp 合约（K 线采集插件没在跑？）", slot)
            return False
        now = members(tokens, perps)
        if not now:
            logger.warning("Alpha 采样 %s 跳过：Alpha 名单 %s 个代币里一个永续都对不上，名单可疑", slot, len(tokens))
            return False
        last = self.client.read_last_states()
        listed = [symbol for symbol, row in last.items() if row.state == STATE_LISTED]
        still = sum(1 for symbol in listed if symbol in now)
        if len(listed) >= MIN_STILL_LISTED_BASE and still < MIN_STILL_LISTED * len(listed):
            logger.warning("Alpha 采样 %s 跳过：名单上的 %s 个合约里只剩 %s 个，名单可疑", slot, len(listed), still)
            return False

        events, missing = plan_alpha_changes(now, last, self._missing, slot)
        if self._now() > slot + WRITE_DEADLINE:
            logger.warning("Alpha 采样 %s 跳过：超过 %s 秒还没写完", slot, int(WRITE_DEADLINE.total_seconds()))
            return False
        self.client.write_sample(events, slot)
        self._missing = missing
        for event in events:
            logger.info("%s %s -> %s (%s, event_time=%s)", slot, event.symbol,
                        "on Alpha list" if event.state == STATE_LISTED else "left Alpha list",
                        event.venue_symbol, event.event_time)
        logger.info("Alpha 采样 %s 完成：Alpha 代币 %s，名单 %s 个合约，变化 %s，待确认移出 %s",
                    slot, len(tokens), len(now), len(events), len(missing))
        return True
