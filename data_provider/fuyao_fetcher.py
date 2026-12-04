"""富耀 A 股日线和实时行情。"""

import os
import re
import time
from datetime import date, datetime, time as day_time, timedelta
from math import isfinite
from threading import Lock
from typing import Optional

import pandas as pd
import requests

from .base import (
    STANDARD_COLUMNS,
    BaseFetcher,
    DataFetchError,
    DataSourceUnavailableError,
    RateLimitError,
    normalize_stock_code,
)
from .realtime_types import RealtimeSource, UnifiedRealtimeQuote, safe_float


class FuyaoFetcher(BaseFetcher):
    name = "FuyaoFetcher"

    _request_lock = Lock()
    _next_request_at = float("-inf")
    _snapshot_lock = Lock()
    _snapshot_expires_at = float("-inf")
    _snapshot_identity = None
    _snapshot_by_code = {}

    _HISTORICAL_COLUMNS = {
        "date_ms": "date",
        "open_price": "open",
        "close_price": "close",
        "high_price": "high",
        "low_price": "low",
        "volume": "volume",
        "turnover": "amount",
    }
    # 未确认的字段或单位不参与映射。close_price 不能用来代替最新价。
    _SNAPSHOT_FIELDS = {
        "price": ("latest_price", "last_price"),
        "open_price": ("open_price",),
        "high": ("high_price",),
        "low": ("low_price",),
        "pre_close": ("prev_price", "pre_close_price"),
        # 2026-12-04 经真实接口核对(000001.SZ)：prev_price=昨收，price_change=涨跌额，
        # price_change_ratio_pct=涨跌幅(%)，volume=股，turnover=元(价×量量级吻合)。
        "change_amount": ("price_change",),
        "change_pct": ("price_change_ratio_pct",),
        "volume": ("volume",),
        "amount": ("turnover",),
    }
    # 这些字段允许为 0 或负数(涨跌额/涨跌幅)；其余字段必须为正有限数。
    _SNAPSHOT_SIGNED = frozenset({"change_amount", "change_pct"})

    def __init__(self):
        self._api_key = self.configured_api_key()
        self._base_url = (os.getenv("FUYAO_BASE", "").strip() or "https://fuyao.aicubes.cn").rstrip("/")
        try:
            self.priority = int(os.getenv("FUYAO_PRIORITY", "1"))
        except ValueError:
            self.priority = 1

    @staticmethod
    def configured_api_key() -> str:
        return os.getenv("FUYAO_API_KEY", "").strip()

    @staticmethod
    def _convert_stock_code(stock_code: str) -> str:
        code = normalize_stock_code(stock_code)
        if re.fullmatch(r"[0-9]{6}", code):
            for prefixes, exchange in [(("4", "8", "92"), "BJ"), (("6",), "SH"), (("0", "3"), "SZ")]:
                if code.startswith(prefixes):
                    return f"{code}.{exchange}"
        raise DataSourceUnavailableError("富耀仅支持 A 股代码")

    def _require_key(self) -> None:
        if not self._api_key:
            raise DataSourceUnavailableError("富耀未配置 FUYAO_API_KEY")

    def _request_items(self, path: str, params: dict) -> list:
        self._require_key()
        rate_limit_delays = iter((3, 6, 12, 24))
        network_retries = 0
        while True:
            with FuyaoFetcher._request_lock:
                wait = FuyaoFetcher._next_request_at - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
                FuyaoFetcher._next_request_at = time.monotonic() + 0.5
                try:
                    response = requests.get(
                        f"{self._base_url}{path}",
                        params=params,
                        headers={"X-api-key": self._api_key},
                        timeout=30,
                        allow_redirects=False,
                    )
                except requests.RequestException:
                    response = None

            # 不传播 requests 异常或服务端消息，避免请求头、URL 或响应内容进入日志。
            if response is None:
                if network_retries == 2:
                    raise DataFetchError("富耀网络请求失败")
                network_retries += 1
                continue
            if response.status_code == 429:
                delay = next(rate_limit_delays, None)
                if delay is None:
                    raise RateLimitError("富耀请求达到限速重试上限 (HTTP 429)")
                time.sleep(delay)
                continue
            if not 200 <= response.status_code < 300:
                raise DataFetchError(f"富耀请求失败 (HTTP {response.status_code})")
            break

        try:
            payload = response.json()
        except ValueError:
            payload = None
        if not isinstance(payload, dict) or "code" not in payload:
            raise DataFetchError("富耀响应格式无效")
        if payload["code"] != 0:
            raise DataFetchError("富耀接口返回业务错误")
        data = payload.get("data")
        items = data.get("item") if isinstance(data, dict) else None
        if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
            raise DataFetchError("富耀响应缺少有效的 data.item")
        return items

    def get_daily_data(
        self,
        stock_code: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        days: int = 30,
    ) -> pd.DataFrame:
        # 基类会包装抓取异常，入口预检保留不可用异常类型。
        self._require_key()
        self._convert_stock_code(stock_code)
        return super().get_daily_data(stock_code, start_date, end_date, days)

    def _fetch_raw_data(self, stock_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        self._require_key()
        thscode = self._convert_stock_code(stock_code)
        start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
        if start > end:
            raise DataFetchError("富耀日线开始日期晚于结束日期")

        rows = []
        while start <= end:
            # 使用 9 * 365 天，确保含闰日的区间也不会超过约 9 年。
            chunk_days = min((end - start).days + 1, 9 * 365)
            chunk_end = start + timedelta(days=chunk_days - 1)
            rows.extend(self._request_items("/api/a-share/prices/historical", {
                "thscode": thscode,
                "interval": "1d",
                "adjust": "forward",
                "start": round(datetime.combine(start, day_time.min).timestamp() * 1000),
                "end": round(datetime.combine(chunk_end, day_time(23, 59, 59, 999000)).timestamp() * 1000),
            }))
            if chunk_end == end:
                break
            start = chunk_end + timedelta(days=1)
        return pd.DataFrame(rows)

    def _normalize_data(self, df: pd.DataFrame, stock_code: str) -> pd.DataFrame:
        df = df.reindex(columns=list(self._HISTORICAL_COLUMNS)).rename(columns=self._HISTORICAL_COLUMNS)
        dates = pd.to_datetime(pd.to_numeric(df["date"], errors="coerce"), unit="ms", errors="coerce")
        df["date"] = dates.map(
            lambda value: datetime.combine(datetime.fromtimestamp(value.timestamp()).date(), day_time.min)
            if pd.notna(value) else pd.NaT
        )
        df = df.dropna(subset=["date"]).sort_values("date").drop_duplicates("date", keep="last")
        for column in STANDARD_COLUMNS[1:-1]:
            df[column] = pd.to_numeric(df[column], errors="coerce")
        df["pct_chg"] = df["close"].pct_change(fill_method=None).mul(100)
        df["pct_chg"] = df["pct_chg"].where(df["pct_chg"].abs() != float("inf"))
        # 区间第一行没有前收盘可算涨跌幅，记 0：NaN 会让智能体工具结果无法做严格 JSON 序列化(2026-12-04 实测踩坑)。
        df["pct_chg"] = df["pct_chg"].fillna(0.0)
        df.insert(0, "code", stock_code)
        return df[["code", *STANDARD_COLUMNS]].reset_index(drop=True)

    def _load_snapshot(self) -> dict:
        limit = 1000
        offset = 0
        by_code = {}
        while True:
            items = self._request_items("/api/a-share/prices/snapshot", {"limit": limit, "offset": offset})
            previous_count = len(by_code)
            for item in items:
                thscode = item.get("thscode")
                if isinstance(thscode, str):
                    by_code[thscode.strip().upper()] = item
            if not items:
                return by_code
            if len(by_code) == previous_count:
                raise DataFetchError("富耀实时快照分页未返回新股票")
            offset += len(items)

    def get_realtime_quote(self, stock_code: str) -> Optional[UnifiedRealtimeQuote]:
        self._require_key()
        thscode = self._convert_stock_code(stock_code)
        identity = (self._base_url, self._api_key)
        with FuyaoFetcher._snapshot_lock:
            if time.monotonic() >= FuyaoFetcher._snapshot_expires_at:
                FuyaoFetcher._snapshot_identity = identity
                FuyaoFetcher._snapshot_by_code = {}
                try:
                    FuyaoFetcher._snapshot_by_code = self._load_snapshot()
                finally:
                    # 失败也进入冷却，避免每只自选股重新触发全量分页。
                    FuyaoFetcher._snapshot_expires_at = time.monotonic() + 60
            if FuyaoFetcher._snapshot_identity != identity:
                return None
            item = FuyaoFetcher._snapshot_by_code.get(thscode)

        if item is None:
            return None
        fields = {}
        for field, aliases in self._SNAPSHOT_FIELDS.items():
            for alias in aliases:
                raw_value = item.get(alias)
                if isinstance(raw_value, bool):
                    continue
                value = safe_float(raw_value)
                if value is not None and isfinite(value) and (value > 0 or field in self._SNAPSHOT_SIGNED):
                    fields[field] = int(value) if field == "volume" else value
                    break
        if "price" not in fields:
            return None
        return UnifiedRealtimeQuote(
            code=thscode.split(".")[0],
            source=RealtimeSource.FUYAO,
            **fields,
        )
