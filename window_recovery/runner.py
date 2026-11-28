"""事件流驱动器：按顺序处理批次、checkpoint 屏障与重启事件。"""

from typing import Any, Dict, List

from .engine import RecoveryPlanner, WindowOperator
from .model import (
    Batch,
    BatchReport,
    Checkpoint,
    CheckpointEvent,
    RecoveryResult,
    RestartEvent,
    StreamReport,
)


def run_event_stream(frame, events: List[Any]) -> StreamReport:
    """运行算子直到事件流结束。

    事件支持三种类型：

    - :class:`Batch`：正常或重放的数据批次；
    - :class:`CheckpointEvent`：触发一次 checkpoint，状态被留存；
    - :class:`RestartEvent`：从指定 checkpoint 恢复并重放携带的批次。
    """

    operator = WindowOperator(frame)
    checkpoints: Dict[str, Checkpoint] = {}
    checkpoint_order: List[str] = []
    reports: List[BatchReport] = []
    recovery: RecoveryResult = None

    for event in events:
        if isinstance(event, Batch):
            reports.append(operator.process_batch(event))
        elif isinstance(event, CheckpointEvent):
            snapshot = operator.checkpoint(event.checkpoint_id)
            checkpoints[event.checkpoint_id] = snapshot
            checkpoint_order.append(event.checkpoint_id)
        elif isinstance(event, RestartEvent):
            if event.checkpoint_id not in checkpoints:
                raise KeyError(
                    "重启引用了未知 checkpoint: %s" % event.checkpoint_id
                )
            recovery = RecoveryPlanner.recover(
                checkpoints[event.checkpoint_id], list(event.replay)
            )
            operator = WindowOperator.restore(
                checkpoints[event.checkpoint_id]
            )
            for batch in event.replay:
                reports.append(operator.process_batch(batch))
        else:
            raise TypeError("不支持的事件类型: %r" % type(event))

    ordered_checkpoints = [checkpoints[item] for item in checkpoint_order]
    return StreamReport(
        checkpoints=ordered_checkpoints,
        reports=reports,
        recovery=recovery,
    )
