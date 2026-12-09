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

样本包整单替代榜（任务主入口）：

```sh
PYTHONPATH=src python3 -m grease_sub_rank.cli run \
  --package samples/extreme_temp_mixed_order \
  --output /tmp/order_board.json --db-path /tmp/grease_board.db
```

`run` 会读取 `samples/extreme_temp_mixed_order/`（1000 行确定性混包，可用
`make-sample-package` 重新生成），输出连续名次的整单替代榜 JSON/CSV，并在
`--db-path` 的 SQLite WAL 中按内容摘要幂等入账；可用多个终端并发重跑验证不重复入账。
