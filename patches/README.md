# 富耀数据源接入补丁

`data_provider/fuyao_fetcher.py` 与测试是新增文件，可直接使用。
`fuyao-base.patch`、`fuyao-realtime-types.patch` 是对 `data_provider/base.py`、`realtime_types.py` 的注册改动，
基于 Dnets 本地工作区(HEAD 1826708d + 本地修改)生成，**与本 fork 的 main 不一定能直接 apply**，需按语义合入：
管理器在设置了 FUYAO_API_KEY 时注册 FuyaoFetcher；实时来源新增 `fuyao`。
密钥只放 `.env` 的 FUYAO_API_KEY，绝不入库。
