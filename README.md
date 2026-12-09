> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Grease Substitute Rank (`grease_sub_rank`)

工业润滑脂牌号替代查找重排等价与批不变服务，面向润滑脂滴点、基础油运动粘度、NLGI 稠度等级、四球烧结负荷及稠化剂体系的替代候选检索与确定性重排。

## 核心能力

- **零第三方依赖**：基于 Python 3.11 标准库实现（`sqlite3`、`http.server`、`decimal`、`math`、`dataclasses`、`tracemalloc`、`unittest`）。
- **批不变数值归约**：逐条流式、微批切分、整批一次、乱序重排与按 NLGI 牌号分片合并输出一致的排序权重与成对损失。
- **稠化剂混用禁令隔离**：在特征缩放与排序门控阶段强制识别不兼容稠化剂体系（如膨润土与皂基、聚脲与磺酸钙、全氟聚醚与烃类皂基、钠基与水敏体系），将禁混槽位归零并隔离输出。
- **规则版本化与回滚隔离**：通过 SQLite WAL 账本管理缩放规则版本、检查点快照、幂等提交键与迟到批次撤回，回滚后自动冻结陈旧版本批次与失效检查点。

## 快速运行

```bash
# 运行业务演示并输出诊断摘要
PYTHONPATH=src python3 -m grease_sub_rank.cli demo

# 【样本包整单替代榜】对随仓库提供的千条极温稀缺脂号混包执行
# 邻档借入裁定、复配/零方差隔离、健康脂号足量直算对齐，交付整单榜单
PYTHONPATH=src python3 -m grease_sub_rank.cli run \
  --package samples/extreme_temp_mixed_order \
  --output /tmp/order_board.json --db-path /tmp/grease_board.db

# 重新生成确定性的 1000 行样本包（manifest + batches/*.jsonl）
PYTHONPATH=src python3 -m grease_sub_rank.cli make-sample-package \
  --output-dir samples/extreme_temp_mixed_order --items 1000

# 运行线性时延与峰值内存基准
PYTHONPATH=src python3 -m grease_sub_rank.cli bench --items 1500 --batch-size 50

# 运行五态等价与异常场景回放
PYTHONPATH=src python3 -m grease_sub_rank.cli fault-replay

# 启动 HTTP 服务
PYTHONPATH=src python3 -m grease_sub_rank.cli serve --host 0.0.0.0 --port 8000
```

`run` 子命令是“检索入口 → 可用样本包 → 整单替代榜”的交付入口：

- 样本包可为目录树（`manifest.json` + `batches/*.jsonl`，或 `records.jsonl/.json/.csv`）、
  单个 JSON/JSONL/CSV 文件、内联记录列表/映射；字段名兼容核心候选契约并接受
  `grade_code`（脂号）与常见中文别名。
- 补齐裁定：样本数 ≥ `--min-samples`（默认 5）的健康脂号一律 `HEALTHY_DIRECT`，
  只按自身足量样本直算；稀缺脂号仅可在 `--adjacent-radius`（默认 1，即相邻 NLGI
  档）内借入健康邻档的等权画像做收缩补齐，借入证据带 `borrow_sources` 溯源且永不
  回写直算画像；半径内无安全邻档则 `SCARCE_UNFILLED` 并移出榜单、记入缺口。
- 隔离边界：锂铝复配（`lithium_aluminum_compound` / `锂铝复配` 等）与一切复配
  稠化剂、未知稠化剂在接入边界隔离；零方差恒定读数按牌号排除；混用禁令、未来窗、
  填充哨兵、超大偏移读数沿用既有门控隔离。
- 榜单按查询输出连续 `rank=1..N`（消除相邻批次跳号），并附带
  `direct_alignment`（健康脂号与直算分数最大偏差为 0）与 `perf`
  （千条混包相对整单直算的耗时/峰值内存比，预算 1.5×）。
- 发布幂等：以 `board-ck:<order_id>:<board_digest>` 为键写入 SQLite WAL，
  JSON/CSV/版本化榜单原子落盘；线程或进程并发重跑只入账一次，其余返回
  `REPLAYED`，榜单摘要一致、不覆盖损坏。
- HTTP 等价入口：`POST /api/v1/grease/order-board`（别名
  `/api/v1/grease/sample-package/run`），请求体可传 `package_path` 或内联
  `records`/`package`。

## 测试验证

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

## 容器部署

```bash
docker compose up -d --build
curl http://127.0.0.1:18412/healthz
```
