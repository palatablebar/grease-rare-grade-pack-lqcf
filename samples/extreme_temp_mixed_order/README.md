# 极温稀缺脂号·高稠度常规混包样本包 (`extreme_temp_mixed_order`)

本目录是 `grease_sub_rank` 的**可用样本包**（sample package v1），由
`scripts/build_sample_package.py`（或 CLI `make-sample-package`）以固定种子
`2611` 确定性生成，共 **1000 条**混包读数，覆盖任务简报中的全部对抗场景。

## 目录结构

```
extreme_temp_mixed_order/
├── manifest.json            # 整单号、截止时间、补齐策略、批次时间线、必需脂号
├── README.md
└── batches/
    ├── B-2026-09.jsonl      # 相邻批次 1（339 行）
    ├── B-2026-10.jsonl      # 相邻批次 2（330 行）
    ├── B-2026-11.jsonl      # 相邻批次 3（325 行）
    └── B-2026-12.jsonl      # 未来窗批次（6 行，window_ts 晚于 cutoff，须隔离）
```

每行是一条脂号样本读数，字段兼容核心契约 `GreaseQueryCandidate`，并额外携带
`grade_code`（脂号）。

## 场景清单

| 场景 | 脂号 | 预期裁定 |
|---|---|---|
| 极温稀缺脂号，仅 2 条直算样本，且缺 B-2026-09 | `ET-EXT-900`（NLGI-1） | `SCARCE_ADJACENT_BORROW_FILLED`，仅借入 hop=1 的 `NLGI-0`/`NLGI-2` 健康池做收缩补齐 |
| 稀缺聚脲极温脂，缺 B-2026-10 | `ET-PU-EXT`（NLGI-0） | 借入 `NLGI-00`/`NLGI-1` 聚脲健康池 |
| 足量健康脂（16 个牌号，≥5 条） | `GW-2-LC`、`GW-3-LC`、`PU-1` 等 | `HEALTHY_DIRECT`，分数与足量直算逐位对齐（Δ=0） |
| 高稠度 NLGI-3 与常规 NLGI-1/2 混送 | `GW-3-LC`、`GW-3-AC`、`GW-HIGH-3`、`GW-REG-MIX` | 同一整单内按规范排序重排，榜单名次连续无跳号 |
| 锂铝复配（含中文标签 `锂铝复配`、`li-al-composite blend`） | `GW-2-LIAL`、`GW-3-LIAL-CN`、`GW-1-BLEND`、`PU-LIAL` | 边界隔离 `COMPOUND_LI_AL_BLEND_EXCLUDED`，共 68 行，不得入候选 |
| 复配稠化剂等其他混配 | — | `COMPOUND_THICKENER_BLEND_EXCLUDED` / 未知体系隔离 |
| 零方差恒定读数（4/16/10 条完全相同） | `GW-ZERO-00`、`PU-ZERO` | 牌号级 `ZERO_VARIANCE_EXCLUDED`，不得入候选 |
| 大偏移读数（1e11 量级） | `GW-BIGOFF-01`（20 行） | 缩放后超阈行隔离 `EXTREME_OFFSET_READING_ISOLATED` |
| 稠化剂混用禁令（膨润土/钠基/全氟聚醚） | `GW-2-BT`、`GW-3-SD`、`GW-0-PF`、`PU-BT` | 既有 ban matrix 拦截，56 行 |
| 缺失哨兵 `-999` | `GW-2-MISS`（每 7 行 1 条） | 掩码不计入均值/方差 |
| 未来时间窗 / 填充槽位 | `GW-FUT-*`（6）、`PAD-*`（7） | 分别隔离，不进候选 |

## 运行整单替代榜

```sh
# 直接交付榜单 JSON（stdout 同时打印完整诊断）
PYTHONPATH=src python3 -m grease_sub_rank.cli run \
  --package samples/extreme_temp_mixed_order \
  --output /tmp/order_board.json \
  --db-path /tmp/grease_board.db

# 重新生成样本包（确定性）
PYTHONPATH=src python3 -m grease_sub_rank.cli make-sample-package \
  --output-dir samples/extreme_temp_mixed_order --items 1000
# 或
python3 scripts/build_sample_package.py
```

产物：

- `order_board.json`：完整整单替代榜（每查询连续 `rank=1..N`、健康对齐证明、
  补齐裁定、隔离边界、千条混包 1.5× 性能预算、幂等入账回执）；
- `order_board.csv`：榜单扁平表；
- `board_versions/<order_id>-<board_digest>.json`：按内容摘要留存的不可变版本；
- `--db-path` SQLite WAL 中的 `batch_commits` / `order_board_publications`：
  以 `board-ck:<order_id>:<board_digest>` 为幂等键，并发重跑只入账一次。

并发重跑验证（4~8 进程/线程同时执行同一命令或 API）后，账本中该幂等键只有
一行，其余调用返回 `REPLAYED`，榜单摘要 `board_digest` 完全一致。
