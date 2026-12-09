> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# estate_tour_rank (5512)

二手房看房源精排、降价时效衰减、小区去重滑动窗、学区板块配额与经纪人疲劳度重排后端系统（纯 Python 3.11 标准库实现）。

## 模块组成

- **方向归属**：AI/ML - 搜索与推荐（精排重排与多样性-时效约束）
- **八大独立子包**：
  1. `listing_value_scorer`：基于历史看房点击率、学区评分、单价优势、户型与轨交计算房源成交价值分，执行 IPS 曝光位置纠偏、LogSumExp 稳定 Softmax、温度 ECE 校准与能量 OOD 拦截。
  2. `price_drop_freshness`：按半开区间 `[drop_ts, drop_expiry_ts)` 判定降价生效期与时效分桶，给予急售房源指数衰减加权。
  3. `compound_dedup_win`：对同小区房源实施滑动窗去重，并以显式约束优先级队列仲裁未核验房源剔除、急售保留与同楼层阻尼。
  4. `district_mix_quota`：采用 `Decimal` 最大余额法分配核心学区、轨交通勤与滨江新区板块看房槽位，确保总名额守恒；配额行支持 `enabled=false`/零份额停用标记。
  5. `agent_fatigue_guard`：追踪单经纪人在看房单中的连续与累计暴露次数，对超限暴露施加幂律疲劳衰减。
  6. `tour_strategy_registry`：基于 SQLite WAL、`expected_revision` 乐观锁与原子 JSON 快照管理看房策略修订与回滚，生成 SHA-256 `config_hash` 并广播失效通知。
  7. `estate_rank_trace`：统计 HitRate@K、NDCG@K、MRR 与小区多样性比，安全防护空列表与零预订标注，并将轨迹落入 SQLite WAL 台账。
  8. `tour_batch_dispatch`：看房高峰混批排单引擎。乱序混批夹空位时每张带看单复用 M1-M7 同一条流水线，分数与榜单与单独排单逐字段一致；`BEGIN IMMEDIATE` 台账事务内做策略修订栅栏与停用配额闸门（并发回滚时停用配额绝不随新发榜单入账）；按门店派单时限逐单决定 `dispatched` / `expired_deadline` / `rejected_quota_disabled` / `held_strategy_changing`，整批不阻塞；`order_id` 主键保证同一单超时重试幂等、不新增台账；百单混排共享策略快照与单连接 WAL 写入，耗时 ≤ 逐单七成、tracemalloc 峰值 ≤ 16MiB。

## 运行与验证

```bash
# 运行全部 unittest 测试（基线 48 条 + 混批排单 22 条）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行 CLI 演示与退化场景
PYTHONPATH=src python3 -m estate_tour_rank.cli demo
PYTHONPATH=src python3 -m estate_tour_rank.cli degraded

# 混批排单：运行内置乱序夹空位演示批 / 处理样例混批文件
PYTHONPATH=src python3 -m estate_tour_rank.cli run --orders 8
PYTHONPATH=src python3 -m estate_tour_rank.cli batch --batch-file sample_data/mixed_batch_orders.json

# 百单混排性能/内存预算（时间比 ≤ 0.70，tracemalloc 峰值 ≤ 16MiB；--strict 超预算退出码 3）
PYTHONPATH=src python3 -m estate_tour_rank.cli bench --orders 100 --listings-per-order 12

# 对抗验证：乱序/空位等价性、重试幂等、停用配额、时限裁决与并发回滚竞态
PYTHONPATH=src python3 -m estate_tour_rank.cli fuzz --seed 20261209
PYTHONPATH=src python3 -m estate_tour_rank.cli fault-replay --seed 5512

# 启动 HTTP 服务（Compose 映射 18512:8000）
PYTHONPATH=src python3 -m estate_tour_rank.server --listen-host 127.0.0.1 --listen-port 18512
```

混批文档契约：`{"batch_id", "strategy_id", "now_ts"|"dispatch_now_ts", "quota_status"?, "orders": [...]}`；
`orders` 槽位可为带 `order_id`/`store_id`/`deadline_ts`(或 `deadline_offset_s`) 的完整池文档、
`null` 或 `{"empty": true}` 空位；每个真实订单的池字段与 `POST /api/v1/tours/sort` 入参一致。

## HTTP API 路由

- `GET /healthz`：健康状态与 SQLite WAL 检查
- `GET /routes`：列出服务声明路由
- `POST /api/v1/tours/sort`：执行看房候选池端到端排序
- `POST /api/v1/tours/batch-dispatch`：乱序混批排单（逐单等价榜单 + 时限/配额/回滚裁决 + 幂等台账）
- `POST /api/v1/tours/calibrate`：拟合温度参数并返回 ECE 对比
- `GET /api/v1/strategy/active`：读取当前生效看房策略
- `POST /api/v1/strategy/bump`：带乐观锁升级策略版本并失效下游缓存
- `POST /api/v1/strategy/rollback`：回滚至历史策略修订
- `GET /api/v1/strategy/revisions`：查询策略版本历史
- `GET /api/v1/traces/recent`：查询近期重排轨迹记录
- `GET /api/v1/dispatch/orders`：查询混批派单台账决策（可按 `batch_id` 过滤）
