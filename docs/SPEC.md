# 接口与数据契约规范 (`grease_sub_rank`)

## 1. 核心数据对象

### 候选记录 (`GreaseQueryCandidate`)
- `query_id`: 替代查询单号（如 `Q-2026-001`）
- `candidate_id`: 候选牌号唯一标识（如 `LUBE-LC2-180`）
- `nlgi_shard`: NLGI 稠度分片标签（`NLGI-000`、`NLGI-00`、`NLGI-0`、`NLGI-1`、`NLGI-2`、`NLGI-3`）
- `seq_index`: 候选在原始查询中的序号
- `window_ts`: 配方生效时间戳（Unix 秒，须不晚于批处理截止时间 `cutoff_ts`）
- `target_thickener`: 目标设备原用润滑脂稠化剂体系
- `thickener_type`: 候选润滑脂稠化剂体系
- `features`: 数值特征映射（`dropping_point_c`、`base_oil_visc_40c`、`base_oil_visc_100c`、`nlgi_grade`、`four_ball_weld_n`、`worked_penetration_dmm`、`operating_temp_max_c`、`copper_corrosion_score`），缺失哨兵 `-999.0` 或非有限值将被隔离
- `thickener_slots`: 长度固定的稠化剂兼容性槽位向量
- `relevance_tier`: 替代适配等级（整数，越大越适配）
- `is_padded`: 填充槽位标记（`True` 时零贡献且不计入有效计数）

### 规则版本 (`RuleSnapshot`)
- `version_id`: 递增整型版本号
- `rule_tag`: 规则标签
- `feature_scales` / `feature_offsets`: 各物理特征的参考尺度与基线偏移
- `thickener_ban_matrix`: 目标稠化剂到禁止混用稠化剂集合的映射
- `decay_rate`: 步长指数衰减系数 `(0, 1]`
- `clip_norm`: 梯度 L2 裁剪上限
- `parity_tol`: 五态等价最大绝对误差容忍阈值
- `is_active`: 是否为当前唯一活跃版本

## 2. CLI 子命令契约

入口：`python3 -m grease_sub_rank.cli`

| 子命令 | 参数 | 输出 |
|---|---|---|
| `demo` | `--db-path`、`--batch-size` | 运行端到端替代检索重排、五态对拍与混用隔离诊断 JSON |
| `run`（别名 `sample-run`/`board`） | `--package/-p`（目录或 `.json/.jsonl/.csv`）、`--output/-o`、`--db-path`、`--order-id`、`--cutoff-ts`、`--min-samples`（默认 5）、`--adjacent-radius`（默认 1）、`--borrow-strength`（默认 5）、`--top-k`（0=全榜）、`--strict`、`--no-perf`、`--no-csv` | 整单替代榜 JSON：连续名次、健康直算对齐、邻档补齐裁定、隔离边界、1.5× 性能预算与幂等发布回执；`--output` 另写 JSON+CSV+`board_versions/` 摘要副本 |
| `make-sample-package`（别名 `gen-sample`/`init-sample`） | `--output-dir`、`--items`（默认 1000）、`--seed`（默认 2611）、`--order-id` | 确定性生成 `manifest.json` + `batches/*.jsonl` 可用样本包 |
| `bench` | `--items`、`--batch-size` | 输出吞吐（items/s）、P95 微批时延（ms）、`tracemalloc` 峰值内存（KiB）及线性扩展比 |
| `fault-replay` / `fuzz` | `--seed` | 回放极端尺度、大偏移、零方差、填充/哨兵、未来窗、换版回滚及五态等价验证 |
| `serve` | `--host`、`--port`、`--db-path` | 启动标准库 HTTP API 服务 |

## 3. HTTP API 契约

| 方法与路径 | 说明 | 状态码 |
|---|---|---|
| `GET /healthz` | 服务健康状态、当前活跃规则版本与存储状态 | `200` |
| `GET /routes` | 全部可用端点清单 | `200` |
| `GET /api/v1/grease/state` | 查询当前活跃规则版本、混用禁令矩阵、有效检查点与冻结批次 | `200` |
| `POST /api/v1/grease/batches` | 提交检索候选批，执行缩放、五态归约校验、排序步进、混用门控与幂等落库 | `200` / `400` / `409` |
| `POST /api/v1/grease/order-board`（别名 `/api/v1/grease/sample-package/run`、`/api/v1/grease/run`） | 提交样本包（`package_path` 服务端路径，或内联 `package`/`records` + `order_id`/`policy`/`output_path`），执行样本包加载、健康裁定、邻档借入、隔离与整单榜单发布 | `200` / `400` / `404` / `409` |
| `POST /api/v1/grease/policies/rollback` | 回滚规则至指定版本，失效新版本检查点并冻结陈旧批次 | `200` / `400` / `404` / `409` |
| `GET /api/v1/grease/audit` | 返回批前/批后对账摘要、混用拦截数与审计日志 | `200` |
| 其他未知路径 | 统一 JSON 错误响应 | `404` |

## 4. 样本包整单替代榜契约 (`sample_package`)

### 样本包 (`SamplePackage`)
- 目录形态：`manifest.json`（可选 `order_id`、`cutoff_ts`、`batch_timeline`、`policy`、
  `required_grades`）+ 递归发现的 `*.jsonl/*.ndjson/*.json/*.csv` 数据文件（按
  `batches/<batch_id>.jsonl` 分批次时 `batch_id` 取文件 stem）。
- 单文件形态：JSONL/CSV 行记录，或 JSON 对象（裸记录列表、`{"records": [...]}`、
  或 `{"manifest": {...}, "records": [...]}`）。
- 内联形态：记录映射序列，或含 `records/items/samples/candidates/rows` 的映射。
- 记录在核心候选字段之外接受脂号键 `grade_code/grease_grade/grade_id/grade/脂号/...`
  （缺省回退 `candidate_id`）；稠化剂标签接受中文别名与锂铝复配别名。
- `package_digest` 为与文件顺序/记录顺序无关的 SHA-256 内容摘要。

### 补齐裁定 (`PackagePolicy` / `FillDecision`)
- `min_direct_samples`（默认 5）：`eligible_rows >=` 阈值的脂号为 `HEALTHY_DIRECT`，
  仅用自身样本的高精度均值画像与生产同款 `score_candidate` 打分，**禁止借入**。
- 稀缺脂号（`0 < n < min` 或 manifest 声明的零样本脂号）在 `adjacent_radius`
  （默认 1，按 `NLGI_SHARDS` 序的 hop 数）内寻找同查询、同 hop 最近的健康邻档池；
  邻档池为该 shard 内健康脂号画像的**等权均值**（避免大样本牌号主导）。
- 补齐画像 = 收缩融合 `(n_own * own_mean + borrow_strength * pool_mean) /
  (n_own + borrow_strength)`，默认 `borrow_strength=min_direct_samples`；
  每条 `BoardEntry.borrow_sources` 记录 `shard/hop/grade_codes/row_count/profile_digest`。
- 半径内无合格邻档 → `SCARCE_UNFILLED`：不进榜单，写入 `grade_health` 与隔离缺口。
- 隔离边界：复配/锂铝 blend/未知稠化剂在解析边界即隔离；邻档池只由
  `HEALTHY_DIRECT` 且通过混用禁令、非零方差、非超大偏移门控的脂号构成；
  借入画像只用于稀缺条目，不回写任何直算画像或账本聚合
  （`IsolationBoundary.direct_profiles_untouched=true`）。

### 候选排除（硬性）
- 锂铝复配及一切复配稠化剂：`COMPOUND_LI_AL_BLEND_EXCLUDED` /
  `COMPOUND_THICKENER_BLEND_EXCLUDED`，不得出现在任何榜单条目。
- 零方差读数束（≥2 条有效行且各观测列总体方差均 ≤ `1e-18` 缩放单位）：
  牌号级 `ZERO_VARIANCE_EXCLUDED`。
- 既有门控继续生效：混用禁令 `THICKENER_MIX_BANNED`、未来窗、填充槽、撤回批次、
  缺失哨兵掩码；缩放后任一特征绝对值 > `extreme_scale_threshold`（默认 50）的行按
  `EXTREME_OFFSET_READING_ISOLATED` 隔离，防止大偏移主导排名。

### 榜单与对齐 (`OrderBoardReport`)
- `boards`：按 `query_id` 分组的 `QueryBoard`，条目按 `(-score, grade_code, candidate_id)`
  确定性排序并赋连续 `rank=1..N`（`rank_contiguous=true`），交付整单全部查询。
- `direct_alignment`：对所有 `HEALTHY_DIRECT` 榜单条目，与同一打分器的直算分数比较，
  要求 `exact_match=true`、`max_score_delta=0`（测试容差 `1e-12`）。
- `perf`：同一千条混包上，补齐全路径 vs 关闭借入的整单直算路径的墙钟与
  `tracemalloc` 峰值比，预算 `<= 1.5`（`within_budget`）。
- `publication`：幂等键 `board-ck:<order_id>:<board_digest[:16]>` 同时写入
  `batch_commits` 与 `order_board_publications`；榜单 JSON 经
  临时文件 + `os.replace` 原子落盘，CSV 伴生，版本化副本存于
  `board_versions/<order_id>-<board_digest>.json`；并发重跑首单 `COMMITTED`，
  其余 `REPLAYED`，不重复入账、不产生残缺榜单。
