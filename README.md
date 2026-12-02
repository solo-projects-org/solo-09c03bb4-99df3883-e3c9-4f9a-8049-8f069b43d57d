# 门店日结取数 API（旧仓 → 湖仓迁仓）

按流水号升序分页读取**已关账**门店日结；迁仓途中游标续读不重不漏、金额不变。
FastAPI + SQLite，`docker compose up` 启动。

## 快速启动

```bash
docker compose up --build
# 服务: http://127.0.0.1:8000  (OpenAPI: /docs)
```

容器启动时用 `data/old_warehouse.csv` 灌入旧仓样例（幂等，已有数据则跳过）。
数据卷 `settlement-data` 持久化 `/data/settlement.db`。

本地无 Docker 时：

```bash
pip install -r requirements-dev.txt
SETTLEMENT_DB=/tmp/settlement.db python -m app.seed data/old_warehouse.csv
SETTLEMENT_DB=/tmp/settlement.db uvicorn app.main:app --port 8000
```

## 数据与口径

- 金额一律 **整数分**（`amount_cents`），全链路不经过浮点。
- 唯一键：`(biz_date, store_code, seq_no)`。
- 只有 `store_days.status = 'closed'` 的门店日可读、可迁；未关账日不出数。
- 分页顺序 `(seq_no, store_code)`：流水号升序，门店代码仅作确定性并列次序。
- 游标是 keyset 游标（不透明 base64），**不是 offset**；不含任何偏移量，因此迁仓、
  清理不会让后续页漂移。
- 样例：`2026-11-30` 的 S001/S002/S003（已关账）与 S004（未关账），
  `2026-12-01` 的 S001/S002。S001 在 11-30 故意缺流水 7、8、23，用于验证稀疏流水。

## API

### 1. 分页取数

```
GET /api/v1/settlements?biz_date=2026-11-30&store_code=S001&page_size=6
GET /api/v1/settlements?biz_date=2026-11-30&store_code=S001&page_size=6&cursor=<next_cursor>
```

```json
{
  "items": [
    {"biz_date": "2026-11-30", "store_code": "S001", "seq_no": 1,
     "amount_cents": 1405872, "source": "old", "batch_id": null}
  ],
  "page": {"count": 6, "has_more": true,
           "next_cursor": "eyJ2IjoxLCJkIjoi...", "sources": ["old"]}
}
```

`source` 为 `old`（旧仓）或 `lake`（湖仓），一页可以同时包含两者。
`page_size` 1..200，默认 20。

### 2. 湖仓交付一个流水号闭区间并逐笔核对

```
POST /api/v1/migration/batches
{"biz_date":"2026-11-30","store_code":"S001","seq_start":21,"seq_end":40,
 "rows":[{"seq_no":21,"amount_cents":4584637}, ...]}
```

返回 `state`: `verified`（可切换）或 `mismatch`（继续读旧仓），并给出
`old_rows/old_sum_cents`、`lake_rows/lake_sum_cents` 与 `first_mismatch`。
`rows` 省略时用当前旧仓快照作为交付副本（便于本地演示），核对逻辑不变。

### 3. 切换供数

```
POST /api/v1/migration/batches/1/publish        # 单区间
POST /api/v1/migration/publish                  # 批量，逐区间独立事务
{"biz_date":"2026-11-30",
 "batches":[{"store_code":"S001","start_seq":1,"end_seq":10},
            {"store_code":"S001","start_seq":11,"end_seq":20}]}
```

发布前会**再核对一次**；旧仓在此期间发生变化则状态转 `mismatch`、返回 409，
该区间继续读旧仓。只有 `verified` 可以发布。

### 4. 清理旧仓副本（无需等游标读完）

```
POST /api/v1/migration/cleanup
{"biz_date":"2026-11-30"}          # 或 {"biz_date":"...","batch_id":1}
```

只删除已发布区间在旧仓的行；湖仓副本继续供数。重复调用幂等。
未发布/未核对的批次不会被清理（409）。

### 5. 批次状态

```
GET /api/v1/migration/batches?biz_date=2026-11-30[&store_code=S001]
```

### 6. 重新核对

```
POST /api/v1/migration/batches/1/verify
```

## 切换与续读为什么安全

1. 湖仓副本按 `(biz_date, store_code, seq_no)` 与旧仓逐笔比对，流水号或金额分
   任一不同即 `mismatch`，不切换。
2. 分页在**一个读事务快照**里同时读两仓；未激活区间的旧仓行向内连接
   `batches.state IN ('published','cleaned')`，由 `NOT EXISTS` 排除；湖仓行只取
   激活批次。两条 SQL 在同一个 `BEGIN ... COMMIT` 中执行，发布/清理的提交不会
   被一页看到一半。
3. 切换前后同一 key 的金额相同（核对保证），所以游标续读既不会重复也不会漏行；
   两仓结果做归并后仍严格按 `(seq_no, store_code)` 有序，`next_cursor` 只记录最后
   一行的 key。
4. 清理只删被激活批次遮蔽的旧仓行，对“哪些行可见”没有影响，因此随时可做。

## 测试与演练

```bash
python -m pytest -q                 # 21 个用例：分页/迁仓/跨仓续读/清理/并发
python tools/demo_flow.py http://127.0.0.1:8000
bash examples/api_requests.sh http://127.0.0.1:8000   # curl 版请求样例
```

`tools/demo_flow.py` 复刻题目场景：取首页 → 交付并发布 21..40 → 清理旧副本 →
用**原游标**续读，逐笔与旧仓 CSV 参考比对（无重、无漏、金额一致）。

## 未完成项 / 边界

- **本环境没有 Docker**，`Dockerfile` / `docker-compose.yml` 已提供但未实际构建过；
  服务是用 `uvicorn` 本地起进程 + `tools/demo_flow.py` 实跑验证的。
  Compose 配置只做了 YAML 结构校验。
- 湖仓在本项目里以同一 SQLite 的 `ledger_lake` 表模拟，没有接真实对象存储。
- 服务为单进程 SQLite（WAL）；高并发或跨机部署需换 PostgreSQL/服务化存储。
- 游标无签名，只做业务参数绑定校验（改游标内容不会被识别为篡改），
  生产建议加 HMAC。
- 没有鉴权、限流、审计日志；没有迁仓进度的大盘/告警。
- `store_days` 状态变更（关账/取消关账）目前由种子数据决定，未做管理接口。
- 若某区间发布后旧仓又发生金额/行变更，服务不会自动回滚到旧仓（旧仓副本可能已被
  清理）；这依赖“已关账日不再变更”的业务前提，需要变更时走重新开账流程。
