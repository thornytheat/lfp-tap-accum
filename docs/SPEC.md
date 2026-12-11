# 数据契约与接口规范 (`lfp_tap_accum`)

## 1. 工艺特征与料斗观测字段

配置文件位于 `config/kiln_zones.json` 与 `config/powder_limits.json`。规范特征顺序固定为 4 维：

1. `carbon_coat_ratio`：包覆碳源比例（物理有效区间 `[0.002, 0.085]`）
2. `kiln_rpm`：回转窑体转速，单位 `r/min`（物理有效区间 `[0.3, 12.0]`）
3. `oxygen_ppm`：碳化段气氛氧含量，单位 `ppm`（物理有效区间 `[0.0, 650.0]`）
4. `peak_temp_c`：烧结峰值温度，单位 `°C`（物理有效区间 `[520.0, 880.0]`）

回归目标字段为 `tap_density`（正极粉体振实密度，单位 `g/cm³`，物理有效区间 `[0.75, 1.85]`）。

### 1.1 `HopperReading` 输入字段

| 字段名 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `kiln_id` | `str` | 是 | 回转碳化窑编号（如 `RCK-01`） |
| `hopper_id` | `str` | 是 | 料斗编号 |
| `sinter_ts_sec` | `int` | 是 | 烧结出料 Unix 秒级时间戳 |
| `seq_no` | `int` | 否 | 料斗采样序号，默认 `0` |
| `carbon_coat_ratio` | `float \| null` | 否 | 包覆碳源比例，允许缺失或哨兵 |
| `kiln_rpm` | `float \| null` | 否 | 窑体转速 |
| `oxygen_ppm` | `float \| null` | 否 | 气氛氧含量 |
| `peak_temp_c` | `float \| null` | 否 | 烧结峰值温度 |
| `tap_density` | `float \| null` | 是 | 振实密度观测值（非正或缺失时剔除） |
| `sample_weight` | `float` | 否 | 料斗质量权重，默认 `1.0`，须 `> 0` |
| `is_padding` | `bool` | 否 | 是否微批补齐占位槽，默认 `false` |
| `empty_hopper` | `bool` | 否 | 是否空料斗采样，默认 `false` |
| `recipe_version` | `str` | 否 | 碳化工艺版本，默认 `carb-v1` |
| `shard_id` | `str` | 否 | 逻辑分片标识，缺省回退 `kiln_id` |

### 1.2 异常裁决与长尾保留规则

- 缺失哨兵集合：`{-999.0, -9999.0, 999999.0}`、`null`、`NaN`、`±Inf`。
- 高碳包覆高压实长尾正极粉体条件：`carbon_coat_ratio >= 0.022`、`1.38 <= tap_density <= 1.72`、`oxygen_ppm <= 220.0`、`kiln_rpm >= 0.75`，满足时保持权重乘数 `1.0` 且不受分片尖峰误隔离。
- 氧传感尖峰（`oxygen_ppm >= 420.0`）或结圈拖速（`kiln_rpm < 0.75`）降权为 `0.15`；物理越界样本隔离降权为 `0.0`。
- 单分片样本数 `>= 3` 且异常占比 `>= 50%` 时触发分片隔离（长尾优质粉体除外）。

### 1.3 标定治理与分批入账不变量

- **尖峰不污染标定**：标定拟合仅纳入 `sentinel` 裁决为 `accepted` 的正常料斗；氧尖峰、结圈降速、物理越界与高碳高压实长尾样本均不进入标定中心/离散度估计。同一正常料斗在“伴随尖峰上报”与“干净上报”下得到完全相同的标准化读数。
- **纪元批次内冻结**：批次在首个分片到达时锁定当前标定纪元；该批所有分片（含重试与并发）都用同一 profile 变换，保证同批权重可比。标定 profile 只能在批次完成结算后切换，绝不在在途批次中途更换。
- **系统决定换标**：`drift_calibration` 维护有界在线窗口矩，当正常样本数达到 `min_normal_samples` 且每通道达到 `min_per_channel_samples` 后启用首个纪元；此后仅当最大归一化漂移 `>= drift_epsilon` 时，在下一个已完成批次边界滚动到新纪元。样本未收齐时维持旧纪元。
- **分批=整批**：分批/并发暂存在结算时按 `ShardAccumulator` 精确结合律合并，`weight_sum`、`active_count` 与 `key_digest` 与一次性整批上报严格一致。
- **崩溃续跑与幂等**：暂存分片与标定矩均落在 SQLite WAL 事务中；进程中断后重开可重合并出连续运行的同一账本。`(batch_id, shard_key)` 与结算 `batch_id` 均幂等，重试不重复入账。
- **有界资源**：标定统计为每通道固定大小的 52 位精度 `Decimal` 在线矩，峰值内存与料斗总长度无关；600 料斗分批路径耗时保持 O(N)。

## 2. HTTP API 规范

### `GET /healthz`
返回 `200 OK`：
```json
{
  "status": "ok",
  "service": "lfp_tap_accum",
  "journal_mode": "wal",
  "ledger_revision": 1,
  "active_recipe_version": "carb-v1"
}
```

### `GET /routes`
返回已注册的全部接口路径及用途说明。

### `POST /cathode/hoppers/align`
请求体：
```json
{
  "batch_id": "batch-20261210-001",
  "recipe_version": "carb-v1",
  "batch_span": 16,
  "shard_id": "multi-kiln",
  "window_start_sec": 1733800000,
  "window_end_sec": 1733803600,
  "expected_revision": 0,
  "verify_parity": true,
  "readings": []
}
```
响应状态码：`200 OK`（成功或幂等重放 `receipt.duplicate=true`）、`400 Bad Request`（参数校验失败）、`409 Conflict`（乐观锁或工艺版本锁冲突）。

### `POST /cathode/batches/stage`
分批或并发上报一个料斗分片。请求体：
```json
{
  "batch_id": "batch-20261210-001",
  "shard_key": "kiln-RCK-01-part-0",
  "recipe_version": "carb-v1",
  "shard_id": "multi-kiln",
  "batch_span": 16,
  "readings": []
}
```
- 幂等键为 `(batch_id, shard_key)`：重试同一分片返回 `stage_receipt.duplicate=true` 且不重复入账。
- 批次首次接触时锁定 `recipe_version`、`shard_id` 与当前标定纪元 `calibration_epoch`；后续分片身份或纪元不一致返回 `409 staging_conflict`，且不产生部分写入。
- 尖峰在标定前裁决，仅正常料斗进入有界在线标定统计；暂存只持久化固定大小矩，不保留原始读数。

### `POST /cathode/batches/finalize`
请求体：`{"batch_id": "batch-20261210-001", "expected_revision": 0, "verify_parity": true}`。合并该批全部分片的精确 `ShardAccumulator`，执行一次优化步进并幂等入账，随后仅在该已完成批次边界由系统评估是否切换标定纪元。重复结算返回 `receipt.duplicate=true`，不重复入账。

### `GET /cathode/batches/status?batch_id=...`
返回单个在途批次的分片数、去重分片数、高精度十进制 `staged_weight_sum`、活跃样本数、`key_digest` 与标定纪元；省略 `batch_id` 时返回全部在途批次。

### `GET /cathode/ledger?limit=20`
返回检查点修订号、当前参数权重/偏置、已提交/已撤回批次数及近期回执摘要。

### `POST /cathode/shards/retract`
请求体：`{"batch_id": "batch-20261210-001", "reason": "late_moisture_fault"}`。将批次标记为 `retracted`，回滚检查点至提交前快照并写入 `retraction_log`。

### `POST /cathode/rules`
请求体：`{"recipe_version": "carb-v2", "learning_rate": 0.03, "ridge_alpha": 0.02, "max_grad_norm": 3.5, "notes": "..."}`。返回 `201 Created`。

## 3. CLI 规范

- `python3 -m lfp_tap_accum demo [--hoppers 96] [--batch-span 12]`
- `python3 -m lfp_tap_accum bench [--hoppers 600] [--batch-span 32]`
- `python3 -m lfp_tap_accum fault-replay`
- `python3 -m lfp_tap_accum serve [--host 127.0.0.1] [--port 8080] [--db :memory:]`

## 4. 二期契约演进预留

- `ShardAccumulator` 快照 JSON 保留 `shard_id` 与高精度十进制字符串序列化，可直接承载后续跨班次时间衰减归约字段。
- `carbon_recipes` 表结构预留 `notes` 与超参数列，后续可直接扩展多目标振实密度/压实密度联合惩罚权重。
