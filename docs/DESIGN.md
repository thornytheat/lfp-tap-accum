# 系统设计文档 (`lfp_tap_accum`)

## 1. 业务背景与问题定义

磷酸铁锂（LFP）正极粉体在多台回转碳化窑并行烧结过程中，每个料斗产出的包覆碳源比（`carbon_coat_ratio`）、窑体转速（`kiln_rpm`）、气氛氧含量（`oxygen_ppm`）与烧结峰值温度（`peak_temp_c`）会按微批或分片异步汇聚。常规浮点梯度累加存在三类工程风险：

1. **分片与乱序漂移**：单条、微批、合批、乱序及多窑分片并行归约在 IEEE-754 双精度下因加法不满足结合律导致参数与残差漂移；当输入附带大基线偏移（如 `1e9 + delta`）时会触发严重有效数字抵消。
2. **异常传感与长尾粉体混淆**：窑段结圈拖慢转速或氧传感尖峰会污染梯度，但高碳包覆、高压实密度（`1.38–1.72 g/cm³`）的优质正极粉体属于正常业务长尾，不能按简单统计极值一刀切剔除。
3. **跨工艺换版串扰与重复提交**：更换碳化配方版本时若未清空旧版本挂起累积量，或网络重试重复提交同一 `batch_id`，会破坏参数一致性；迟到料斗数据发现含水异常时需可追溯撤回。

## 2. 子包 DAG 拓扑与隔离边界

系统由 9 个独立子包和 1 个顶层编排层构成，严格满足无环依赖（DAG）：

```text
hopper_slice
   ├──> carbon_rescale
   │       └──> kiln_sentinel
   │               ├──> rotary_combine
   │               │       ├──> tap_optimizer
   │               │       │       └──> cathode_ledger
   │               │       └──> batch_staging (持久化 ShardAccumulator 分片暂存)
   │               └──> drift_calibration (正常料斗在线标定矩与纪元治理)
   │                       └──> (经 pipeline 写入 cathode_ledger.calibration_state)
   └──> density_diff (依赖 kiln_sentinel / rotary_combine / tap_optimizer)
   └──> pipeline (顶层装配与 CLI / HTTP 入口)
```

- 每个子包固定包含 `__init__.py`、`contracts.py`、`service.py` 三个源码文件。
- 跨子包仅允许导入对方 `contracts` 或 `service`（或包入口导出符号），禁止穿透私有实现。
- `drift_calibration` 只依赖 `hopper_slice` / `carbon_rescale` / `kiln_sentinel`；`batch_staging` 只依赖 `rotary_combine`，二者互不依赖，均不反向引用 `cathode_ledger`，由 `pipeline` 负责装配与持久化。

## 3. 核心数值与事务机制

### 3.1 烧结半开窗口与槽位掩码 (`hopper_slice`)

- 烧结时段采用半开区间 `[start_sec, end_sec)` 裁剪，确保相邻班次窗口在边界秒 `end_sec` 不重复计量。
- 填充槽（`is_padding`）、空料斗（`empty_hopper`）与非有限目标值在接入阶段剥离并记入 `SliceAudit`；微批末尾补齐槽通过显式 `slot_mask` 屏蔽。
- 每条观测以规范键 `(kiln_id, sinter_ts_sec, hopper_id, seq_no)` 排序并去重。

### 3.2 尺度归一化方差与哨兵隔离 (`carbon_rescale`)

- 缺失哨兵（`-999.0`、`-9999.0`、`999999.0`、`None`、`NaN`、`Inf`）完全排除出均值与离散度估计，变换时置零并保留 `missing_mask`。
- 离散度计算先按最大绝对偏差归一化再平方求和，使 `1e120` 不发生平方上溢、`1e-120` 不发生平方下溢；零方差通道自动标记 `is_constant=True` 且 `spread=1.0`，杜绝除零。

### 3.3 高精度锚点平移差值归约 (`rotary_combine`)

- 所有分片与微批均归约为 `ShardAccumulator`，内部在 52 位精度 `Decimal` 上下文下保存以局部锚点 `(anchor_x, anchor_y)` 平移后的一阶与二阶加权中心矩（`shifted_wx`, `shifted_wy`, `shifted_wxx`, `shifted_wxy`, `shifted_wyy`）。
- 合并多个分片时取各分量最小锚点为公共锚点，利用精确平行轴平移公式转换每个分片的一阶与二阶矩后再求和。该归约在数学上满足结合律与交换律，保证单条、微批、合批、乱序与多窑分片五态等价。

### 3.4 版本锁定梯度步进与 WAL 账本 (`tap_optimizer` & `cathode_ledger`)

- `TapOptimizerService` 直接从 `ShardAccumulator` 精确求解加权岭回归梯度与目标函数值，执行防溢出 L2 梯度范数限幅后步进参数。
- 严格版本锁拒绝跨配方混入累积；调用 `switch_recipe_version` 强制清空挂起缓冲并递增 `version_reset_count`。
- `CathodeLedgerService` 使用 SQLite WAL 模式持久化 `carbon_recipes`、`ledger_checkpoint`、`batch_commits` 与 `retraction_log`，提供按 `batch_id` 幂等去重、基于 `expected_revision` 的乐观锁冲突拦截（HTTP 409）以及迟到分片撤回回滚。`calibration_state` 表以配方为主键保存标定纪元、活动 profile 与有界在线窗口矩。

### 3.5 尖峰免疫的有界在线标定治理 (`drift_calibration`)

- 标定资格由 `kiln_sentinel` 裁决前置：只有 `accepted` 正常料斗进入标定，氧尖峰/结圈降速/物理越界/高碳长尾样本一律不参与中心与离散度估计，因此混入尖峰不会改变正常料斗的标准化读数。
- `OnlineCalibrationAccumulator` 为每个特征通道维护锚点平移后的一阶、二阶 Decimal 在线矩（固定大小，无原始读数留存），并提供精确平行轴 `merge_snapshot`，使分批统计可按任意顺序结合。
- 标定纪元 `epoch` 仅在已完成批次边界由 `CalibrationGovernanceService` 决定：正常样本未达阈值时维持旧纪元（`insufficient_nominal_samples`）；首次收齐启用 `bootstrap_calibration_ready`；之后按中心/离散度相对活动 profile 的最大归一化漂移是否达到 `drift_epsilon`，决定 `slow_drift_epoch_rollover` 或 `within_drift_tolerance`。在途批次始终沿用开批时锁定的 profile，保证同批权重可比。

### 3.6 分批暂存、幂等与崩溃续跑 (`batch_staging`)

- `staged_batches` / `staged_shards` 两张 WAL 表以 `(batch_id, shard_key)` 为幂等键，重试同一分片只覆盖同一行并递增 `attempt`，绝不重复累加权重。
- 批次首次接触即锁定配方、逻辑分片与标定纪元，身份或纪元不符在写入前抛 `StagingConflictError`（HTTP 409），杜绝部分写入与跨版串扰。
- 每个分片持久化其精确 `ShardAccumulator` 快照与该分片正常料斗的有界标定矩；结算时 `merge_accumulators` 按结合律合并，使分批/并发上报的 `weight_sum`、`active_count`、`key_digest` 与一次性整批上报严格相等。
- 所有写入均为 SQLite 事务，崩溃后重开账本可重合并出与连续运行一致的状态；结算成功后保留 `finalized` 行以承接幂等重放，并拒绝任何迟到的新分片。

## 4. 后续迭代规划

在当前基线之上，系统预留以下二期扩展方向：

1. **多窑跨班次指数衰减遗忘因子**：在 `ShardAccumulator` 合并接口中引入按烧结时间差加权的衰减系数，平滑衔接长期窑衬老化漂移。
2. **批量多步重放与分支快照对比**：在 `cathode_ledger` 中扩展按修订号区间的批量重放查询，便于离线对比新旧碳化配方的振实密度收敛轨迹。
3. **分窑段残差热区告警**：基于 `density_diff` 残差对账输出按 `kiln_id` 与炉温区间细分残差分布，辅助提前识别局部结圈趋势。
