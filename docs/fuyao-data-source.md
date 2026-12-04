# 富耀 A 股数据源

参照 `.env.example` 配置 `FUYAO_API_KEY` 后，数据源管理器会将富耀纳入 A 股日线回退链。`FUYAO_PRIORITY` 默认为 `1`，数值越小越优先。同优先级保留现有数据源的相对顺序。`FUYAO_BASE` 留空时使用官方接口基址。日线使用前复权，涨跌幅按相邻交易日收盘价计算，区间首日留空。

将 `fuyao` 加入 `REALTIME_SOURCE_PRIORITY` 可启用 A 股实时快照，例如 `REALTIME_SOURCE_PRIORITY=fuyao,tencent,akshare_sina,efinance,akshare_em`。快照按 `limit` 和 `offset` 分页，约定空页表示结束。同一进程按股票代码复用全市场分页结果，刷新结束后缓存 60 秒。富耀缺少可用最新价时，管理器继续尝试后续来源。

当前快照映射暂采用 `latest_price` 或 `last_price` 作为最新价，并读取 `open_price`、`high_price`、`low_price`、`pre_close_price`。这些字段有待通过真实响应确认。
