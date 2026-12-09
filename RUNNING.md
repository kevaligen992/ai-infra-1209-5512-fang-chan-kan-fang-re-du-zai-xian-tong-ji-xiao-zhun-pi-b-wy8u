# 本地运行

当前项目为 Python 3.11 纯标准库工程（零第三方依赖），当前执行环境不提供 Docker，无需创建 `.venv`，也不要运行 `pip` / `uv install` 或 `docker compose`。

直接运行测试（0 秒启动）：

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

若当前环境已预装 `pytest`，也可直接运行：

```sh
PYTHONPATH=src python3 -m pytest -q
```

请优先使用仓库自带的 CLI 子命令（如 `demo`/`run`、`bench`、`fuzz`/`fault-replay`）进行终端探测、压测与对抗验证；启动服务时直接沿用 README 里的本地命令，去掉 `docker compose exec -T app`。

## 混批排单（M8）探测命令

```sh
# 内置乱序夹空位演示批（8 张带看单 + 2 个空位）
PYTHONPATH=src python3 -m estate_tour_rank.cli run --orders 8

# 处理样例混批文件（含已过派单时限的单）
PYTHONPATH=src python3 -m estate_tour_rank.cli batch --batch-file sample_data/mixed_batch_orders.json

# 百单混排 vs 逐单耗时比与 16MiB 内存预算（--strict 超预算退出码 3）
PYTHONPATH=src python3 -m estate_tour_rank.cli bench --orders 100 --listings-per-order 12 --strict

# 对抗验证：等价性 / 排列 / 重试幂等 / 停用配额 / 时限 / 并发回滚竞态
PYTHONPATH=src python3 -m estate_tour_rank.cli fuzz --seed 20261209
PYTHONPATH=src python3 -m estate_tour_rank.cli fault-replay --seed 5512
```

混批 HTTP 入口：`POST /api/v1/tours/batch-dispatch`，台账查询：`GET /api/v1/dispatch/orders`。
