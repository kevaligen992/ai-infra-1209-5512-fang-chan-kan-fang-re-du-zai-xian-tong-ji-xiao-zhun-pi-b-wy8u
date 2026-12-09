# 深度登记 · 二手房看房源精排与板块打散降价时效重排

- 领域：AI/ML - 搜索与推荐
- 规模：精简档（compact）
- 核心机制：串联 IPS 历史位置纠偏与能量 OOD 拒识、半开区间降价时效衰减、小区滑动窗去重与确定性约束仲裁、板块最大余额配额守恒、经纪人暴露疲劳控制及 `config_hash` 驱动的跨模块缓存失效。
- 使用者与场景：房产交易平台排序工程师在急售降价过期临界点、同小区扎堆挂牌、未核验房源混入、异常特征冲击与策略版本迭代时校验排序稳定性。

## 功能模块

| 模块 | 领域子系统 | 核心职责 | 核心源码 | 测试 |
|---|---|---|---|---|
| M1 | 房源价值与纠偏打分 | 计算成交价值分、IPS 点击位置纠偏、LogSumExp Softmax、ECE 校准与能量 OOD 拦截 | `src/estate_tour_rank/listing_value_scorer/contracts.py` `src/estate_tour_rank/listing_value_scorer/deal_prob_model.py` `src/estate_tour_rank/listing_value_scorer/service.py` | `tests/test_listing_value_scorer.py` |
| M2 | 降价时效半开衰减 | 按 `[drop_ts, drop_expiry_ts)` 半开区间判定降价生效性并执行天数半衰期加权 | `src/estate_tour_rank/price_drop_freshness/contracts.py` `src/estate_tour_rank/price_drop_freshness/drop_decay_engine.py` `src/estate_tour_rank/price_drop_freshness/service.py` | `tests/test_price_drop_freshness.py` |
| M3 | 小区滑动窗去重仲裁 | 限制滑动窗内同小区挂牌密度，并用显式优先级队列仲裁多约束冲突 | `src/estate_tour_rank/compound_dedup_win/contracts.py` `src/estate_tour_rank/compound_dedup_win/compound_window.py` `src/estate_tour_rank/compound_dedup_win/service.py` | `tests/test_compound_dedup_win.py` |
| M4 | 学区板块配额均衡 | 使用 `Decimal` Hamilton 最大余额法分配核心学区/轨交/滨江板块看房槽位 | `src/estate_tour_rank/district_mix_quota/contracts.py` `src/estate_tour_rank/district_mix_quota/submarket_quota.py` `src/estate_tour_rank/district_mix_quota/service.py` | `tests/test_district_mix_quota.py` |
| M5 | 经纪人暴露疲劳控制 | 统计经纪人累计出现次数并对超配额房源施加幂律疲劳衰减 | `src/estate_tour_rank/agent_fatigue_guard/contracts.py` `src/estate_tour_rank/agent_fatigue_guard/broker_exposure.py` `src/estate_tour_rank/agent_fatigue_guard/service.py` | `tests/test_agent_fatigue_guard.py` |
| M6 | 看房策略版本注册表 | SQLite WAL 乐观锁发布/回滚策略，生成 `config_hash` 并失效下游 M3/M4/M5 缓存 | `src/estate_tour_rank/tour_strategy_registry/contracts.py` `src/estate_tour_rank/tour_strategy_registry/strategy_vault.py` `src/estate_tour_rank/tour_strategy_registry/service.py` | `tests/test_tour_strategy_registry.py` |
| M7 | 看房重排追踪评估 | 计算 HitRate@K、NDCG@K、MRR 与小区多样性比，防护空/零命中并写入追踪账本 | `src/estate_tour_rank/estate_rank_trace/contracts.py` `src/estate_tour_rank/estate_rank_trace/tour_audit_metrics.py` `src/estate_tour_rank/estate_rank_trace/service.py` | `tests/test_estate_rank_trace.py` |

## 陷阱登记

| TRAP | 触发模块 | 现象 | 朴素实现错误 | 本项目处理 | 处理位置 | 测试 |
|---|---|---|---|---|---|---|
| TRAP-19 | M3 | 急售降价保留与同小区去重窗同时命中同一房源 | 依赖规则字典书写顺序或输入排列决定谁胜出 | 按 `(-priority, constraint_name)` 排序仲裁并记录 `CompoundConflictNote` | `src/estate_tour_rank/compound_dedup_win/compound_window.py:44` | `tests/test_compound_dedup_win.py::TestCompoundDedupWin::test_deterministic_constraint_priority_independent_of_order` |
| TRAP-23 | M2 | 当前时间恰好落在降价有效期端点 `drop_expiry_ts` 或天桶边界 | 闭区间两端都计入，导致已过期降价继续拿急售加分或天桶重计 | 采用半开区间 `[drop_ts, drop_expiry_ts)` 及 `[0,1)/[1,3)` 分桶 | `src/estate_tour_rank/price_drop_freshness/drop_decay_engine.py:18` | `tests/test_price_drop_freshness.py::TestPriceDropFreshness::test_half_open_drop_window_includes_start_and_excludes_expiry` |
| TRAP-24 | M4 | 7 个看房席位均分至 3 个板块时四舍五入总和不等 | 各自四舍五入得 2+2+2=6 丢失 1 席 | `Decimal` 精确计算余数并按最大余额补齐至 `allocated_total == slate_size` | `src/estate_tour_rank/district_mix_quota/submarket_quota.py:30` | `tests/test_district_mix_quota.py::TestDistrictMixQuota::test_hamilton_district_quota_conserves_exact_slate_size` |
| TRAP-31 | M1 | 极端 Logits 达 `±400` 时 Softmax 发生数值溢出或全零 | 直接计算 `exp(x)` 报错或 `0/0` | `logsumexp_stable` 极值平移归一化，相对 50 位 `Decimal` 误差 `<1e-6` | `src/estate_tour_rank/listing_value_scorer/deal_prob_model.py:21` | `tests/test_listing_value_scorer.py::TestListingValueScorer::test_logsumexp_softmax_matches_decimal_oracle_at_extreme_logits` |
| TRAP-43 | M7 | 无正样本预订标签或空看房单计算 NDCG/MRR | `idcg == 0` 触发除零错误或误报高分 | 显式短路返回 `ZERO_BOOKED_LABELS` / `EMPTY_TOUR_SLATE` 与空标签计数 | `src/estate_tour_rank/estate_rank_trace/tour_audit_metrics.py:24` | `tests/test_estate_rank_trace.py::TestEstateRankTrace::test_zero_booked_labels_guard_avoids_zero_division` |
| TRAP-44 | M1 | 未校准高自信输出与分布外极端特征高分穿透 | 异常超高 CTR/低价特征直接获 0.99 成交概率 | 温度缩放降低 ECE，且对特征超界或自由能异常样本置 `ood_flagged=True` | `src/estate_tour_rank/listing_value_scorer/deal_prob_model.py:68` | `tests/test_listing_value_scorer.py::TestListingValueScorer::test_energy_ood_rejection_clamps_extreme_feature_spike` |
| TRAP-50 | M1 | 首页曝光位垄断压制深位高转化急售房源 | 直接按原始历史点击率排序，忽略曝光位置偏差 | 计算对数受限倾向度并应用 IPS 逆倾向倍率纠偏 | `src/estate_tour_rank/listing_value_scorer/deal_prob_model.py:62` | `tests/test_listing_value_scorer.py::TestListingValueScorer::test_ips_click_position_debiasing_lifts_deep_position_listing` |
| TRAP-54 | M6 | 策略升版或回滚后下游去重/配额/疲劳模块仍用旧缓存 | 仅更新配置表而不失效下游内存查表缓存 | 发布与回滚产出新 SHA-256 `config_hash` 并触发 M3/M4/M5 缓存清零 | `src/estate_tour_rank/tour_strategy_registry/strategy_vault.py:91` | `tests/test_tour_strategy_registry.py::TestTourStrategyRegistry::test_bump_and_rollback_emit_config_hash_invalidations` |

## 对账与不变量规则

- 板块槽位守恒：`SubmarketCapPlan.allocated_total == slate_size` 对任意非负整数规模成立。
- 数值误差上界：极值 Softmax 相对 50 位 `Decimal` 参考值最大绝对误差 `< 1e-6`。
- 策略失效链路：`tour_strategy_registry` 升版或回滚后，`compound_dedup_win`、`district_mix_quota`、`agent_fatigue_guard` 的 `cache_resets` 同步递增并在 `estate_rank_trace` 落盘。
