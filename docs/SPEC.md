# 规格契约文档 · estate_tour_rank

## 1. 数据契约与边界约束

- **输入房源 `ListingCandidate`**：包含 `listing_id`, `compound_id`, `submarket`, `agent_id`, `floor_band`, `verified`, `drop_ts`, `drop_expiry_ts`, `price_drop_pct`, `click_pos` 及浮点特征 `historical_tour_ctr`, `school_district_score`, `price_per_sqm_edge`, `layout_fit`, `transit_access`, `commute_km`。所有浮点特征须满足 `math.isfinite`，否则抛出 `ListingPayloadError`。
- **策略快照 `TourStrategyBundle`**：含 `strategy_id`, `revision_no`, SHA-256 `config_hash`、线性权重、`ips_min_propensity`、`calibration_tau`、`ood_energy_limit`、`min_deal_prob_floor`、降价衰减参数、小区去重参数、板块配额参数及经纪人疲劳参数。
- **跨模块依赖规范**：七个业务子包仅通过彼此的 `__init__.py`、`contracts.py` 或 `service.py` 衔接，禁止穿透引用内部私有算法模块。

## 2. 数学模型与容限定义

- **IPS 点击位置纠偏**：`propensity = max(ips_min_propensity, 1 / (1 + 0.40 * log2(click_pos)))`，纠偏倍率 `w = min(5.5, 1 / propensity)`，纠偏点击率 `ctr_debias = historical_tour_ctr * (1 + 0.22 * ln(w))`。
- **LogSumExp 稳定 Softmax**：`lse = max(x/T) + ln(sum_j exp(x_j/T - max(x/T)))`，`p_i = exp(x_i/T - lse)`，与 50 位 `Decimal` Oracle 最大绝对误差 `< 1e-6`。
- **半开降价有效窗**：当 `drop_ts <= now_ts < drop_expiry_ts` 且 `price_drop_pct >= min_drop_pct` 时处于降价生效窗；降价年龄 `age_days = (now_ts - drop_ts) / 86400`，按 `[0, 1)`, `[1, 3)`, `[3, 7)`, `[7, +inf)` 半开天窗分桶。
- **板块最大余额配额**：使用 `Decimal` 计算 `exact_units = slate_size * share / sum(shares)`，向下取整后按余数降序分配差额，确保 `allocated_total == slate_size`。
- **策略哈希缓存失效**：`compound_dedup_win`、`district_mix_quota` 与 `agent_fatigue_guard` 维护受 `config_hash` 键控的本地缓存，收到 `tour_strategy_registry` 的版本发布/回滚广播后即刻清空重建。

## 3. 状态码与退化标记表

| 状态/标记 | 产生模块 | 说明 |
|---|---|---|
| `ood_listing_clamped` | `listing_value_scorer` | 特征幅值或自由能超限，成交概率被截断 |
| `low_prob_floor` | `listing_value_scorer` | 成交概率低于 `min_deal_prob_floor` |
| `drop_window_expired` | `price_drop_freshness` | `now_ts >= drop_expiry_ts` 降价已失效 |
| `drop_not_yet_effective` | `price_drop_freshness` | `now_ts < drop_ts` 降价尚未生效 |
| `unverified_listing` | `compound_dedup_win` | 未通过核验房源被剔除出排序单 |
| `EMPTY_TOUR_SLATE` | `estate_rank_trace` | 终排看房单为空 |
| `ZERO_BOOKED_LABELS` | `estate_rank_trace` | 成交/带看正样本标签集为空 |
| `ZERO_HITS_IN_SLATE` | `estate_rank_trace` | 终排前 K 位零命中正样本 |

## 4. 混批排单契约（`tour_batch_dispatch`，M8）

- **批文档**：`{"batch_id", "strategy_id"?, "now_ts"|"dispatch_now_ts"?, "quota_status"?, "orders": [...]}`。`orders` 槽位可以是完整池文档（含 `order_id`、`store_id`、`deadline_ts` 绝对秒或 `deadline_offset_s` 相对单内 `now_ts`、以及 M1 全部房源字段）、`null` 或 `{"empty": true}` 空位；重复 `order_id` 抛 `BatchDispatchError`。
- **逐单等价**：每个真实订单通过 `EstateTourOrchestrator.rank_pool_document(doc, bundle)` 执行与 `sort_listings_pool` 完全相同的 M1-M7 流水线；批内不共享任何跨单排序状态。输出 `OrderDispatchResult.ranking.ranked_slate` 与同策略下单独排单逐字段一致，与输入排列、批位置、空位无关。
- **决策状态机**：`dispatched`（入账成功）、`idempotent_replay`（同 `order_id` 重试命中首单台账）、`expired_deadline`（`decision_ts >= deadline_ts`）、`rejected_quota_disabled`（终榜消耗了停用配额行）、`held_strategy_changing`（修订栅栏重排 4 次仍遇并发变更，不落台账，可重投）、`invalid_order`（载荷非法，不影响同批其他单）、`empty_slot`。
- **配额停用判定**：停用集为并集——策略 `district_quota.disabled_quota_keys`、`quota_lines.<k>.enabled=false`、`submarket_shares` 零份额，加上 `tour_quota_status` 中 `enabled=0` 的运行开关与批/单 `quota_status` 覆盖中的 `false`。策略级停用不可被 `enabled=true` 清除。
- **并发栅栏**：每单在 `BEGIN IMMEDIATE` 事务内先查 `tour_dispatch_orders` 幂等行，再读 `tour_strategy_versions` 的 `is_current=1` 版本；与榜单所用 `config_hash` 不一致即提交空事务并按当前策略重排后重试；配额闸门与台账插入在同一事务完成。
- **台账表**：`tour_dispatch_orders`（`order_id` 主键，存状态/原因/策略版本/榜单 JSON/配额 JSON/轨迹 id）、`tour_dispatch_quota_ledger`（`UNIQUE(order_id, quota_scope, quota_key)`，仅 `booked` 行，停用配额零行）、`tour_quota_status`（运行配额开关）；兼容视图 `tour_dispatch_ledger`、`tour_batch_orders`。
- **预算**：100 单混排墙钟 ≤ 同 100 单逐单 `sort_listings_pool` 总耗时 × 0.70；批处理 `tracemalloc` 峰值 ≤ 16 MiB（`cli bench` 输出 `time_ratio` / `peak_tracemalloc_bytes` / `within_*`，`--strict` 超预算退出码 3）。
- **对抗验证**：`cli fuzz` / `cli fault-replay` 与 `tests/test_tour_batch_dispatch.py::TestFuzzSuite` 覆盖等价性、排列不变、重试幂等、停用配额、时限、并发回滚竞态与回滚后闸门，任何不变量破坏计入 `violations` 并以退出码 1 失败。
