# 系统规格契约 · marina_berth_index

## 1. 模块依赖有向无环图（DAG）

所有领域子包位于 `src/marina_berth_index/` 下，仅允许经 `__init__.py`、`contracts.py` 或 `service.py` 公开门面衔接：

- `berth_delta_stream` (M1) -> `core`
- `draft_inverted_seg` (M2) -> `berth_delta_stream.contracts`, `core`
- `shorepower_tombstone` (M3) -> `core`
- `harbor_atomic_switch` (M4) -> `core`
- `berth_query_planner` (M5) -> `draft_inverted_seg`, `shorepower_tombstone`, `harbor_atomic_switch`, `core`
- `dredge_recall_rollback` (M6) -> `draft_inverted_seg`, `shorepower_tombstone`, `harbor_atomic_switch`, `core`
- `marina_gen_journal` (M7) -> `harbor_atomic_switch.contracts`, `dredge_recall_rollback.contracts`, `berth_query_planner.contracts`, `core`
- `search_cursor` (M8) -> `berth_query_planner`, `draft_inverted_seg`, `shorepower_tombstone`, `harbor_atomic_switch`, `core`

## 2. 数据契约与物理量纲

- **尺度单位**：`loa_max_m`（总长，米）、`beam_max_m`（型宽，米）、`draft_limit_m`（水深吃水限制，米）。检索准入条件：
  - `berth.draft_limit_m >= vessel_draft_m + keel_clearance_margin_m`
  - `berth.loa_max_m >= vessel_loa_m + loa_clearance_margin_m`
  - `berth.beam_max_m >= vessel_beam_m + beam_clearance_margin_m`
- **岸电等级枚举**：`("30A", "50A", "3-phase")`，对应故障位掩码 `0b001`、`0b010`、`0b100`。
- **时间窗口约定**：所有空档期与疏浚封泊期均采用半开整数 Unix 秒区间 `[start_epoch, end_epoch)`。相交判定：`a.start < b.end and b.start < a.end`；相邻拼接判定：`a.end == b.start`。

## 3. 核心排序与数值稳定公式

1. **设施文本 BM25**：
   $$\text{IDF}(t) = \ln\left(1 + \frac{N - \text{df}(t) + 0.5}{\text{df}(t) + 0.5}\right), \quad \text{BM25}(d, q) = \sum_{t \in q} \text{IDF}(t) \cdot \frac{\text{tf}(t, d) \cdot (k_1 + 1)}{\text{tf}(t, d) + k_1 (1 - b + b \cdot \frac{|d|}{\text{avgdl}})}$$
2. **多路 RRF + Z-Score 融合**：
   $$\text{RRF}(b) = \sum_{s \in \{\text{draft}, \text{shorepower}, \text{bm25}\}} w_s \cdot \frac{1}{k_{\text{rrf}} + \text{rank}_s(b)}$$
3. **稳定 LogSumExp 概率校准**：
   $$\text{LSE}(x) = \max_i x_i + \ln \sum_i \exp(x_i - \max_i x_i)$$
   相对 80 位 `Decimal` 参考实现的误差上界：`atol < 1e-6`。

## 4. 状态迁移与乐观锁协议

- 世代状态：`STAGED -> ACTIVE -> SUPERSEDED / ROLLED_BACK`。
- SQLite WAL 表 `harbor_active_pointer` 维护唯一行 `lock_key='active'` 与单调 `lock_version`。每次发布或回滚执行条件更新 `WHERE lock_key='active' AND lock_version=?`，命中 0 行时返回 `STALE_GENERATION_CONFLICT`（HTTP 409）。

## 5. 原因码与退化处理表

| 原因码 | 触发场景 | 行为约定 |
|---|---|---|
| `PRIORITY_CONFLICT_RESOLVED` | 多条增量更新命中同一泊位 | 按源优先级总序保留最高优先记录并登记被取代事件 |
| `OVERLAP_CONFLICT` | 同泊位疏浚封泊窗口半开相交 | 保留全部有效窗口并合并停电掩码，同时写入冲突清单 |
| `STALE_GENERATION_CONFLICT` | 携带过期 `lock_version` 发布或回滚 | 事务回滚，拒绝覆盖当前活跃世代 |
| `EMPTY_RELEVANT_SET` | 离线评测查询未标注相关泊位 | 指标置 `0.0` 并计入 `empty_relevant_count`，不抛出除零异常 |
| `ALL_BERTHS_TOMBSTONED` | 候选泊位在查询时段全部封泊 | 返回空命中列表并附带被封泊泊位 ID |
| `CACHE_INVALIDATED_GEN_SWITCH` | 活跃世代号或 `config_hash` 发生变化 | 丢弃旧倒排读取器缓存并重新加载新世代快照 |
| `SEARCH_CURSOR_OPENED` | 续查首查冻结完整有序名单并签发检索回执 | 返回首页与签名游标，完整名单持久化到 `harbor_search_receipts` |
| `SEARCH_CURSOR_CONTINUED` | 凭有效游标续查且后续仍有名单 | 按冻结顺序与 offset 翻页，撤下当下不可用泊位 |
| `SEARCH_CURSOR_EXHAUSTED` | 续查已抵达冻结名单末尾 | `has_more=false`、`next_cursor=null` |
| `SEARCH_CURSOR_STALE` | 原名单世代快照/摘要无法重建或策略 `config_hash` 漂移（HTTP 409） | 拒绝按新排位静默翻页，要求调度员重新首查 |
| `SEARCH_CURSOR_INVALID` | 游标签名校验失败、回执缺失/被篡改或 offset 越界（HTTP 400） | 拒绝续查，不读取任何冻结名单 |
| `SEARCH_RECEIPT_REPLAYED` | 按原回执复查 | 不重新打分，原样复现撤泊前实际推荐过的泊位与顺序 |

## 6. 续查游标与检索回执协议（M8 `search_cursor`）

1. **冻结名单而非冻结页**：首查在当时活跃世代上对全部开放候选执行确定性排序，将完整 `ranked_berth_ids` 与全量 `BerthCandidateScore` 命中、查询参数、围栏摘要写入 SQLite WAL 表 `harbor_search_receipts`，并计算防篡改 `digest`。翻页只切分该冻结名单，永不重新排序，因此新测深发布不会引起重出或漏失。
2. **不透明签名游标**：游标 token 为 `base64url(json).hmac_sha256`，携带 `receipt_id`、围栏 `(generation_id, lock_version, config_hash, segment_digest, tombstone_digest)`、`query_fingerprint`、`offset`、`page_size` 与 HMAC 签名；篡改载荷或签名即返回 `SEARCH_CURSOR_INVALID`。
3. **续查活体复核**：每次续查对冻结名单中本页途经的泊位，按**当前活跃**世代重新校验物理准入（吃水/总长/型宽/岸电）与半开窗口墓碑。新撤泊、封泊或测深收紧导致不可用的泊位记入 `withdrawn_berths` 并从本次可用名单撤下（即使此前已推荐）；未受影响泊位保持原顺序，offset 仍按冻结位次推进。
4. **失效由系统判定**：仅当原世代段/墓碑快照仍可加载且摘要与回执一致、活跃 `config_hash` 未漂移时名单有效（`list_valid=true`），活跃世代号变化本身不使名单失效；任一重建条件破坏即返回 `SEARCH_CURSOR_STALE`。
5. **回执复查**：`replay` 直接从持久化回执按 `page_index/page_size` 复现，不做任何当前世代过滤或重算，撤泊前推荐顺序与分值可完整复现。
