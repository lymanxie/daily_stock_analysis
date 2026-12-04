"""富耀接口、缓存和管理器路由的离线测试。"""

import unittest
import unittest.mock
import traceback
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import requests

from data_provider import fuyao_fetcher as fuyao
from data_provider.base import (
    STANDARD_COLUMNS,
    DataFetchError,
    DataFetcherManager,
    DataSourceUnavailableError,
    RateLimitError,
)
from data_provider.fuyao_fetcher import FuyaoFetcher
from data_provider.realtime_types import RealtimeSource, UnifiedRealtimeQuote

TEST_KEY = "mock-fuyao-secret"


def response(items=None, *, status=200, code=0):
    return Mock(status_code=status, json=Mock(return_value={
        "code": code, "data": {"item": items or []}, "message": TEST_KEY,
    }))


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("FUYAO_API_KEY", TEST_KEY)
    monkeypatch.delenv("FUYAO_BASE", raising=False)
    monkeypatch.delenv("FUYAO_PRIORITY", raising=False)
    for name, value in (
        ("_next_request_at", float("-inf")),
        ("_snapshot_expires_at", float("-inf")),
        ("_snapshot_identity", None),
        ("_snapshot_by_code", {}),
    ):
        monkeypatch.setattr(FuyaoFetcher, name, value)
    clock = SimpleNamespace(now=0.0)

    def sleep(seconds):
        clock.now += seconds

    clock.sleep = Mock(side_effect=sleep)
    http = Mock(return_value=response())
    monkeypatch.setattr(fuyao, "time", SimpleNamespace(monotonic=lambda: clock.now, sleep=clock.sleep))
    monkeypatch.setattr(fuyao.requests, "get", http)
    return http, clock


@pytest.mark.parametrize(("code", "expected"), [
    ("SH600519", "600519.SH"), ("300059", "300059.SZ"),
    ("000001.SZ", "000001.SZ"), ("920748.SZ", "920748.BJ"),
    ("430047", "430047.BJ"), ("830799", "830799.BJ"),
])
def test_thscode_conversion(code, expected):
    assert FuyaoFetcher._convert_stock_code(code) == expected


@pytest.mark.parametrize("code", ["AAPL", "HK00700", "00700", "0700.HK", "900901"])
def test_unsupported_stock(code, offline):
    http, _ = offline
    fetcher = FuyaoFetcher()
    with pytest.raises(DataSourceUnavailableError):
        fetcher.get_daily_data(code)
    with pytest.raises(DataSourceUnavailableError):
        fetcher.get_realtime_quote(code)
    http.assert_not_called()


def test_missing_key(monkeypatch, offline):
    http, _ = offline
    monkeypatch.setenv("FUYAO_API_KEY", " ")
    fetcher = FuyaoFetcher()
    with pytest.raises(DataSourceUnavailableError):
        fetcher.get_daily_data("600519")
    with pytest.raises(DataSourceUnavailableError):
        fetcher.get_realtime_quote("600519")
    http.assert_not_called()


def test_historical_segments(monkeypatch, offline):
    http, clock = offline
    monkeypatch.setenv("FUYAO_BASE", "https://fuyao.example/")
    http.side_effect = [response([{"date_ms": 1}]), response([{"date_ms": 2}])]
    df = FuyaoFetcher()._fetch_raw_data("600519", "2010-01-01", "2020-01-01")
    assert df["date_ms"].tolist() == [1, 2]
    first, second = http.call_args_list
    assert first.args == ("https://fuyao.example/api/a-share/prices/historical",)
    assert first.kwargs["headers"] == {"X-api-key": TEST_KEY}
    assert first.kwargs["timeout"] == 30
    assert first.kwargs["allow_redirects"] is False
    first_params = first.kwargs["params"]
    second_params = second.kwargs["params"]
    assert first_params == {
        "start": int(datetime(2010, 1, 1).timestamp() * 1000),
        "end": first_params["end"],
        "thscode": "600519.SH", "interval": "1d", "adjust": "forward",
    }
    assert first_params["end"] - first_params["start"] < 9 * 366 * 86400 * 1000
    assert datetime.fromtimestamp(first_params["end"] / 1000).time().isoformat() == "23:59:59.999000"
    assert first_params["end"] + 1 == second_params["start"]
    assert second_params["end"] == int(datetime(2020, 1, 1, 23, 59, 59, 999000).timestamp() * 1000)
    assert [call.args[0] for call in clock.sleep.call_args_list] == [0.5]


def test_429_backoff(offline):
    http, clock = offline
    http.return_value = response(status=429)
    with pytest.raises(RateLimitError):
        FuyaoFetcher()._fetch_raw_data("600519", "2025-01-01", "2025-01-02")
    assert http.call_count == 5
    assert [call.args[0] for call in clock.sleep.call_args_list] == [3, 6, 12, 24]


@pytest.mark.parametrize("network_error", [False, True])
def test_errors_do_not_expose_api_key(network_error, offline, caplog):
    http, _ = offline
    if network_error:
        http.side_effect = requests.ConnectionError(TEST_KEY)
    else:
        http.return_value = response(code=123)
    with pytest.raises(DataFetchError, match="网络请求失败" if network_error else "业务错误") as error:
        FuyaoFetcher().get_daily_data("600519", "2025-01-01", "2025-01-02")
    assert http.call_count == (3 if network_error else 1)
    assert TEST_KEY not in caplog.text
    assert TEST_KEY not in "".join(traceback.format_exception(error.value))


def test_normalize_data():
    rows = [
        {"date_ms": int(datetime(2025, 1, day).timestamp() * 1000), "close_price": close,
         "open_price": 18, "high_price": 22, "low_price": 17, "volume": 100, "turnover": 2000}
        for day, close in [(3, "22"), (2, "20")]
    ]
    df = FuyaoFetcher()._normalize_data(pd.DataFrame(rows), "600519")
    assert list(df.columns) == ["code", *STANDARD_COLUMNS]
    assert df["date"].tolist() == [datetime(2025, 1, 2), datetime(2025, 1, 3)]
    assert df["close"].tolist() == [20, 22]
    assert df["amount"].tolist() == [2000, 2000]
    assert df["pct_chg"].iloc[0] == 0.0
    assert df["pct_chg"].iloc[1] == pytest.approx(10)


def test_snapshot_paginates_and_shares_cache(offline):
    http, clock = offline
    first_page = [{"thscode": "000001.SZ", "latest_price": "12.5"}]
    http.side_effect = [
        response(first_page),
        response([{"thscode": "600519.SH", "latest_price": "-", "last_price": "100"},
                  {"thscode": "920748.BJ", "close_price": 30}]),
        response(),
        response(),
    ]
    quote = FuyaoFetcher().get_realtime_quote("600519")
    assert quote.price == 100
    assert quote.source is RealtimeSource.FUYAO
    assert quote.open_price is None
    assert FuyaoFetcher().get_realtime_quote("000001").price == 12.5
    assert FuyaoFetcher().get_realtime_quote("920748") is None
    assert [call.kwargs["params"] for call in http.call_args_list] == [
        {"limit": 1000, "offset": 0}, {"limit": 1000, "offset": 1}, {"limit": 1000, "offset": 3},
    ]
    clock.now += 60
    assert FuyaoFetcher().get_realtime_quote("600519") is None
    assert http.call_count == 4


def test_manager_registration_preserves_other_priorities(monkeypatch):
    monkeypatch.delenv("FUYAO_API_KEY")
    original = DataFetcherManager().available_fetchers
    monkeypatch.setenv("FUYAO_API_KEY", TEST_KEY)
    monkeypatch.setenv("FUYAO_PRIORITY", "-10")
    assert DataFetcherManager().available_fetchers == ["FuyaoFetcher", *original]


def test_manager_daily_data(offline):
    http, _ = offline
    http.return_value = response([{
        "date_ms": int(datetime(2025, 1, 2).timestamp() * 1000),
        "open_price": 98, "high_price": 105, "low_price": 95,
        "close_price": 100, "volume": 1000, "turnover": 100000,
    }])
    manager = DataFetcherManager([FuyaoFetcher()])
    df, provider = manager.get_daily_data("600519.SH", "2025-01-02", "2025-01-02")
    assert provider == "FuyaoFetcher"
    assert df.loc[0, ["code", "close", "ma5"]].tolist() == ["600519", 100, 100]


def test_manager_realtime_fallback(monkeypatch, offline):
    http, _ = offline
    monkeypatch.setattr("src.config.get_config", lambda: SimpleNamespace(
        enable_realtime_quote=True, realtime_source_priority="fuyao,efinance",
    ))
    fallback = Mock(name="fallback", spec=["name", "priority", "get_realtime_quote"])
    fallback.name = "EfinanceFetcher"
    fallback.priority = 2
    fallback.get_realtime_quote.return_value = UnifiedRealtimeQuote(
        code="600519", price=120, source=RealtimeSource.EFINANCE,
    )
    http.side_effect = [response([{"thscode": "600519.SH", "close_price": 119}]), response()]
    manager = DataFetcherManager([FuyaoFetcher(), fallback])
    quote = manager.get_realtime_quote("600519")
    assert quote.price == 120
    assert quote.fallback_from == "fuyao"
    fallback.get_realtime_quote.assert_called_once_with("600519")


def test_real_snapshot_item_maps_all_fields(offline):
    """用 2026-12-04 真实接口返回的字段名(000001.SZ，涨跌额/幅取负数)校验映射。"""
    http, _ = offline
    http.side_effect = [response([{
        "thscode": "000001.SZ", "ticker": "000001", "volume": 153325540, "turnover": 1849947000,
        "last_price": 12.19, "price_change": -0.09, "price_change_ratio_pct": -0.743802,
        "open_price": 12.09, "high_price": 12.2, "low_price": 11.92, "prev_price": 12.28}]),
        response(), response()]
    q = FuyaoFetcher().get_realtime_quote("000001")
    assert (q.price, q.pre_close, q.change_amount, q.volume, q.amount) == (12.19, 12.28, -0.09, 153325540, 1849947000.0)
    assert abs(q.change_pct + 0.743802) < 1e-9


def test_normalized_daily_data_is_strict_json_serializable():
    """智能体把工具结果交给大模型时用严格 JSON：任何 NaN/inf 都会让整次分析失败。"""
    import json
    rows = pd.DataFrame([
        {"date_ms": int(datetime(2026, 12, d).timestamp() * 1000), "open_price": 10 + d, "close_price": 10 + d,
         "high_price": 11 + d, "low_price": 9 + d, "volume": 1000 * d, "turnover": 10000.0 * d}
        for d in (1, 2, 3)
    ])
    df = FuyaoFetcher()._normalize_data(rows, "300059")
    assert not df["pct_chg"].isna().any()
    json.dumps(df.assign(date=df["date"].astype(str)).to_dict("records"), allow_nan=False)
