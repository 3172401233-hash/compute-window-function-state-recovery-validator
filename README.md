# 窗口函数状态机与重启恢复器

用纯 Python 模拟带 `PARTITION BY` / `ORDER BY` / 窗口帧的窗口算子，重点解决
**分批到达、乱序输入、算子重启、重复输出** 的状态管理与恢复对账问题。

> 本项目是一个**教学/验证用的状态机模拟器，不执行任何真实 SQL**，
> 也不依赖数据库引擎。所有“窗口结果”都由 `window_recovery` 包内的
> Python 代码自行计算。

## 解决的问题

窗口算子按批次消费数据，运行过程中可能发生算子重启。普通数据行已处理，
但窗口边界状态如果没有随 checkpoint 持久化，恢复后 `PARTITION BY` 的结果
可能重复或丢失。本实现把每个分区的水位线、缓存行、已输出行、输出位置全部
纳入 checkpoint，恢复时：

- 靠全局唯一的 `row_id` 识别重放的重复输入；
- 只输出 checkpoint 之后新确认的窗口行；
- 对越过水位线到达的迟到行进行丢弃并登记；
- 报告每个分区恢复后的水位线、已输出数量、下一待处理排序键。

## 核心概念

- `Row`：输入行，含全局唯一 `row_id`、分区键、排序键、数值。
- `FrameSpec`：窗口帧，采用 ROWS 相对偏移语义。
  - 累计窗口：`FrameSpec(preceding=None, following=0)`
    （`UNBOUNDED PRECEDING` 到 `CURRENT ROW`）。
  - 滑动窗口：例如 `FrameSpec(preceding=1, following=1)`。
  - `following=None` 表示 `UNBOUNDED FOLLOWING`，仅在分区关闭时输出。
- `Batch`：一批数据，可乱序；`is_boundary=True` 表示批次边界，
  边界上推进水位线。可显式传入 `watermark`，缺省取本批最大排序键。
- 水位线语义：边界即封口，帧右边界排序键 `<= 水位线` 才认为帧完整；
  后续批次中排序键 `<= 已推进水位线` 的行判定为迟到并丢弃。
- 相同排序键：按行的到达序号做稳定排序，保证结果确定。
- `Checkpoint`：固化全部分区状态、source offset 与帧定义。
- `RestartEvent`：携带 checkpoint 标识和重启后重放的批次。

## 目录结构

```
window_recovery/
  model.py    # 数据模型：行、帧、批次、事件、checkpoint、恢复结果
  engine.py   # WindowOperator 状态机与 RecoveryPlanner 恢复器
  runner.py   # 事件流驱动器（批次 / checkpoint / 重启）
tests/
  test_window_recovery.py
```

## 快速上手

```python
from window_recovery import (
    Batch, CheckpointEvent, FrameSpec, RecoveryPlanner,
    RestartEvent, Row, WindowOperator, run_event_stream,
)

frame = FrameSpec(preceding=None, following=0)  # 累计窗口
operator = WindowOperator(frame)
report = operator.process_batch(Batch("b1", [
    Row("r1", "p1", 1, 10),
    Row("r2", "p1", 2, 20),
], is_boundary=True, source_offset=2))

checkpoint = operator.checkpoint("cp1")
result = RecoveryPlanner.recover(checkpoint, [
    Batch("replay", [
        Row("r1", "p1", 1, 10),  # 重放的重复行
        Row("r3", "p1", 3, 30),  # 新行
    ], is_boundary=True, source_offset=3),
])

print([row.row_id for row in result.outputs_after_recovery])  # ['r3']
print([row.row_id for row in result.duplicate_rows])          # ['r1']
```

也可以用事件流一次性驱动 checkpoint 与重启：

```python
stream = run_event_stream(frame, [
    Batch("b1", [...], is_boundary=True),
    CheckpointEvent("cp1"),
    RestartEvent("cp1", replay=[Batch("r1", [...], is_boundary=True)]),
])
```

## 运行测试

```bash
python -m unittest
```

测试覆盖：

- 累计窗口的排序前缀输出、累计和与输出位置；
- 滑动窗口在右边界行缺失时阻塞、到达后续输出；
- 乱序批次的稳定重排、迟到行丢弃；
- 相同排序键按到达顺序处理；
- checkpoint + 重启重放的去重、恢复位置与多分区隔离。

## 边界与限制

- 仅模拟 ROWS 帧的相对偏移，不实现 RANGE/GROUPS 帧；
- 聚合仅提供求和 `frame_sum` 与计数 `frame_count`；
- 假设 `row_id` 全局唯一，去重完全依赖该标识；
- 不连接任何数据库，不解析也不执行 SQL 语句。
