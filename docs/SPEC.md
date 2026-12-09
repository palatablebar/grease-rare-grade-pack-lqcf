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
| `POST /api/v1/grease/policies/rollback` | 回滚规则至指定版本，失效新版本检查点并冻结陈旧批次 | `200` / `400` / `404` / `409` |
| `GET /api/v1/grease/audit` | 返回批前/批后对账摘要、混用拦截数与审计日志 | `200` |
| 其他未知路径 | 统一 JSON 错误响应 | `404` |
