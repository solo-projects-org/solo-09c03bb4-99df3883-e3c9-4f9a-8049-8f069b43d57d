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

### 3. 切换供数（发布时优先复用已通过的核对结论）

```
POST /api/v1/migration/batches/1/publish        # 单区间
POST /api/v1/migration/publish                  # 批量，逐区间独立事务
{"biz_date":"2026-11-30",
 "batches":[{"store_code":"S001","start_seq":1,"end_seq":10},
            {"store_code":"S001","start_seq":11,"end_seq":20}]}
```

发布时**不再无条件重读两仓明细**，而是先做一次廉价的变更确认：

- 每次逐笔核对通过（交付核对 `/batches`、重新核对 `/batches/{id}/verify`）时，
  服务把变更日志 `warehouse_change_log` 的当前高水位写入
  `batches.basis_log_seq`，作为“上次核对通过”的判断依据。
- 发布事务（`BEGIN IMMEDIATE`）内查询变更日志：若本区间
  `(biz_date, store_code, seq_no BETWEEN start AND end)` 在该水位之后
  **没有任何**两仓（`ledger_old` / `ledger_lake`）的已提交增删改，就直接
  沿用上次核对结论切换，**跳过两仓明细读取**；回执 `rows/sum_cents` 即本次
  采用的核对结论（核对通过时两仓笔数、金额必然一致）。
- 只要任一仓改了本段明细，或批次缺少判断依据（旧版本留在数据卷里的批次
  `basis_log_seq IS NULL`），就按原口径重新读取两仓逐笔重核：
  - 重核一致 → 落本次结论（刷新笔数/金额与水位）后发布；
  - 重核不符 → 记录 `first_mismatch`（首处差异）、状态转 `mismatch`、返回
    409 `verify_failed`，该段继续由旧仓供数（沿用既有语义）。
- 变更日志由 **SQLite 触发器**维护，对所有连接生效：运维直接用 `sqlite3`
  或脚本更正 `ledger_old` 的增删改同样会被记录并识别。触发器按区间键过滤，
  同店同日**别段**的交付、发布、清理（清理只删已发布区间的旧行）不会让
  未变区间失效。
- 变更确认与状态翻转在同一个写事务里，并发更正要么被探针看到（→重核），
  要么发生在切换提交之后；切换瞬间结论仍然有效。

响应体格式与旧版完全一致；另加仅用于观测的响应头（不影响回执格式）：

```
X-Migration-Publish-Check: cached | rechecked     # 单区间发布
X-Migration-Publish-Reason: unchanged_since_last_check
                           | basis_missing
                           | warehouse_changed:old:U:seq3
X-Migration-Publish-Checks: cached,rechecked      # 批量发布（逐区间顺序）
X-Migration-Publish-Cached: 1
X-Migration-Publish-Rechecked: 1
```

发布前若旧仓在核对后发生变化且重核不符，状态转 `mismatch`、返回 409，
该区间继续读旧仓（既有行为不变）。只有 `verified` 可以发布。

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
python -m pytest -q                 # 31 个用例：分页/迁仓/跨仓续读/清理/并发 + 发布快路径 10 个
python tools/demo_flow.py http://127.0.0.1:8000
bash examples/api_requests.sh http://127.0.0.1:8000   # curl 版请求样例（发布时打印 X-Migration-Publish-* 头）
```

`tools/demo_flow.py` 复刻题目场景：取首页 → 交付并发布 21..40 → 清理旧副本 →
用**原游标**续读，逐笔与旧仓 CSV 参考比对（无重、无漏、金额一致）。

### 发布优化专项演示

`tools/demo_publish_skip.py` 端到端演练本次优化的四个场景（仅用标准库）：

1. 新核对通过的区间发布 → 响应头 `cached`，证明跳过两仓明细读取、回执沿用原结论；
2. 同店同日 A/C 两段发布并清理后，未变的 B 段经**批量发布**仍 `cached`；
3. 运维直接写 SQLite 的更正与发布**并发**（持写锁交错）→ 409 `verify_failed`、
   记录首处差异 `seq_no=33`、该段继续由旧仓供数；修复并 `/verify` 后再发布走 `cached`；
4. 手工写入 `basis_log_seq IS NULL` 的旧批次 → `rechecked/basis_missing`，
   按原口径重核后发布，回执笔数金额以本次结论为准；
5. 收尾把 S001 全 37 笔与 CSV 参考逐笔比对。

本地 uvicorn 演练（无 Docker 时）：

```bash
pip install -r requirements.txt
rm -f /tmp/settlement-trial/settlement.db*
SETTLEMENT_DB=/tmp/settlement-trial/settlement.db python -m app.seed data/old_warehouse.csv
SETTLEMENT_DB=/tmp/settlement-trial/settlement.db uvicorn app.main:app --port 8000 &
python tools/demo_publish_skip.py http://127.0.0.1:8000 \
  --db /tmp/settlement-trial/settlement.db
```

Docker Compose 方式（镜像已把 `tools/` 拷入 `/srv/tools`）：

```bash
docker compose up --build -d
docker compose exec settlement-api \
  python tools/demo_publish_skip.py http://127.0.0.1:8000 --db /data/settlement.db
```

`--db` 用于直接 SQLite 更正/旧批次演练；不传时只跑 HTTP 层的 cached/邻段场景，
直接写库的两个场景会打印跳过说明（同等覆盖见 pytest）。

## 发布快路径为什么安全

1. **判断依据是数据库级变更日志**：`warehouse_change_log` 由
   `ledger_old`/`ledger_lake` 上的 6 个触发器写入（INSERT/UPDATE/DELETE，
   UPDATE 同时记旧键与新键），任何连接的已提交增删改都留痕，运维直接改
   SQLite 也不例外；日志 id 全局单调，批次以核对时刻的 `MAX(id)` 为水位。
2. **范围精确到区间键**：闸门只查
   `biz_date/store_code/seq_no BETWEEN` 且 `id > 水位` 的日志行。别段的
   湖仓交付（写 `ledger_lake`）、发布（只改 `batches`）、清理（删别段
   `ledger_old`）产生的日志都不命中本区间。
3. **原子切换**：闸门查询与 `batches.state='published'` 在同一个
   `BEGIN IMMEDIATE` 事务内；持有写锁期间其他连接无法提交写事务，因此
   “探针通过”与“切换提交”之间不存在可插入的变更窗口。
4. **依据不足或有疑就重核**：水位为空（旧版本批次/旧数据卷迁移后）或出现
   任何日志命中，都退回原来的两仓逐笔口径；重核不符照旧记录首处差异并留旧仓供数。
   旧库启动时 `init_db` 自动 `ALTER TABLE batches ADD COLUMN basis_log_seq`
   并创建日志表与触发器，沿用同一个 `settlement-data` 卷，无需手工迁移。
5. 缓存路径的回执取批次上一次核对记录的 `lake_rows/lake_sum_cents`（核对
   通过时与旧仓笔数、金额相等）；重核路径先把本次比对的笔数/金额落库再发布，
   所以“回执的笔数和金额以本次采用的结论为准”在两条路径都成立。

## 未完成项 / 边界

- **本交付环境仍没有 Docker / Compose 可执行程序与守护进程（无 root、无
  `docker` 二进制）**，因此 `docker compose up --build` 与镜像构建未能在本机
  实跑；已做的核对是：`docker-compose.yml` 通过 YAML 解析与字段检查（沿用
  `settlement-data:/data` 卷、`SETTLEMENT_DB=/data/settlement.db`、健康检查
  不变）、`Dockerfile` 语法与拷贝路径核对（新增 `COPY tools ./tools`）。
  本次改动的**实际运行验证**全部在本机用同一套代码 + uvicorn + 临时 SQLite
  完成：`pytest` 31 个用例连续两轮全绿（含 10 个新增发布快路径用例，并发
  交错用例重复 5 次稳定通过）；`tools/demo_publish_skip.py` 对真实 uvicorn
  进程跑通 cached 跳过、邻段隔离、持锁并发更正→409 首处差异→旧仓供数→
  修复重核→cached、空水位旧批次 `rechecked/basis_missing` 四条路径；
  原 `tools/demo_flow.py` 与 `examples/api_requests.sh` 在全新库上回归通过。
  有 Docker 的环境按上面的 Compose 命令即可复现同一演示。
- 变更日志 `warehouse_change_log` 为只增表，目前没有保留期/清理任务；样例
  规模与迁仓批次量级下无压力，长期运行建议按已发布批次水位做归档或定期清理
  （清理时需保留所有 `state IN ('pending','verified','mismatch')` 批次的
  `basis_log_seq` 之前/之后所需的记录）。
- 发布快路径的判定依赖触发器日志完整；若有人用 `PRAGMA writable_schema`
  之类手段删改触发器/日志则不在防护范围内（与“运维直接写 SQLite 的正常更正”
  不同，后者是本次明确要识别的场景）。
- 观测头 `X-Migration-Publish-*` 仅用于演示/排障，不属于回执契约；回执 JSON
  字段与单批/批量请求格式保持不变。
- 湖仓在本项目里以同一 SQLite 的 `ledger_lake` 表模拟，没有接真实对象存储。
- 服务为单进程 SQLite（WAL）；高并发或跨机部署需换 PostgreSQL/服务化存储
  （变更日志+水位的模式可直接平移为 CDC 表/触发器或逻辑复制位点）。
- 游标无签名，只做业务参数绑定校验（改游标内容不会被识别为篡改），
  生产建议加 HMAC。
- 没有鉴权、限流、审计日志；没有迁仓进度的大盘/告警。
- `store_days` 状态变更（关账/取消关账）目前由种子数据决定，未做管理接口。
- 闸门保证的是**切换瞬间**结论仍有效；区间发布（尤其清理）之后旧仓再发生
  金额/行变更，服务仍不会自动回滚到旧仓（旧仓副本可能已被清理），这依赖
  “已关账日不再变更”的业务前提，需要变更时走重新开账流程。
