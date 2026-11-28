"""窗口算子的输入/输出数据模型。

所有类型都是普通数据类，Python 3.8 可用，不依赖任何第三方库。
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class Row:
    """一条输入行。

    ``row_id`` 必须全局唯一，用于在重放时判断某行是否已经处理/输出；
    ``partition_key`` 对应 SQL 的 PARTITION BY；``sort_key`` 对应 ORDER BY。
    """

    row_id: str
    partition_key: Any
    sort_key: Any
    value: Any = None


@dataclass(frozen=True)
class FrameSpec:
    """窗口帧定义（按排序后的相对行偏移，ROWS 语义）。

    - 累计窗口：``preceding`` 为 ``None``（UNBOUNDED PRECEDING），
      ``following`` 通常为 0（CURRENT ROW）。
    - 滑动窗口：``preceding`` / ``following`` 都是非负整数。
    - ``following=None`` 表示 UNBOUNDED FOLLOWING，只在分区关闭时输出。
    """

    preceding: Optional[int] = None
    following: Optional[int] = 0

    def __post_init__(self) -> None:
        if self.preceding is not None and self.preceding < 0:
            raise ValueError("preceding 不能为负数")
        if self.following is not None and self.following < 0:
            raise ValueError("following 不能为负数")

    def is_cumulative(self) -> bool:
        return self.preceding is None


@dataclass(frozen=True)
class Batch:
    """一个到达的输入批次。

    ``rows`` 可以乱序；``is_boundary`` 为 True 时批次结束推进水位线，
    水位线取本批次见到的最大排序键；``closed_partitions`` 表示这些分区
    不会再有数据，强制输出尾部（含 UNBOUNDED FOLLOWING）。
    """

    batch_id: str
    rows: List[Row]
    is_boundary: bool = False
    closed_partitions: Tuple[Any, ...] = ()
    source_offset: int = 0
    watermark: Optional[Any] = None


@dataclass(frozen=True)
class EmittedRow:
    """算子对某一行输出的窗口结果。"""

    row_id: str
    partition_key: Any
    sort_key: Any
    frame_row_ids: Tuple[str, ...]
    frame_sum: Any
    frame_count: int
    position: int


@dataclass(frozen=True)
class StoredRow:
    """算子内部缓存的行，``seq`` 是到达序号，用于相同排序键时稳定排序。"""

    row_id: str
    partition_key: Any
    sort_key: Any
    value: Any
    seq: int


@dataclass(frozen=True)
class PartitionStatus:
    """单个分区对外可见的状态摘要。"""

    partition_key: Any
    watermark: Optional[Any]
    closed: bool
    buffered_count: int
    emitted_count: int
    emitted_position: int
    next_sort_key: Optional[Any]


@dataclass(frozen=True)
class PartitionSnapshot:
    """checkpoint 中单个分区的完整可恢复状态。"""

    partition_key: Any
    watermark: Optional[Any]
    closed: bool
    stored_rows: List[StoredRow]
    emitted: List[EmittedRow]
    emitted_ids: List[str]


@dataclass(frozen=True)
class Checkpoint:
    """一次 checkpoint 持久化的窗口算子状态。"""

    checkpoint_id: str
    source_offset: int
    partitions: Dict[Any, PartitionSnapshot]
    frame: FrameSpec
    global_emitted_ids: List[str]


@dataclass(frozen=True)
class CheckpointEvent:
    """事件流中的 checkpoint 屏障。"""

    checkpoint_id: str


@dataclass(frozen=True)
class RestartEvent:
    """事件流中的算子重启事件。

    重启后从给定 checkpoint 恢复；``replay`` 是重启后重放/新到的批次，
    其中可能包含 checkpoint 之前已经处理过的行（at-least-once 重放）。
    """

    checkpoint_id: str
    replay: List[Batch] = field(default_factory=list)


@dataclass(frozen=True)
class BatchReport:
    """处理一个批次后的结果与分类计数。"""

    batch_id: str
    source_offset: int
    emitted: List[EmittedRow]
    duplicate_input_ids: Tuple[str, ...]
    discarded_late_ids: Tuple[str, ...]


@dataclass(frozen=True)
class StreamReport:
    """事件流整体运行报告。"""

    checkpoints: List[Checkpoint]
    reports: List[BatchReport]
    recovery: Optional["RecoveryResult"]


@dataclass(frozen=True)
class RecoveryResult:
    """重启恢复后的对账结果。"""

    checkpoint_id: str
    resumed_source_offset: int
    outputs_after_recovery: List[EmittedRow]
    duplicate_rows: List[EmittedRow]
    discarded_rows: List[Row]
    skipped_input_ids: Tuple[str, ...]
    recovery_position: Dict[Any, PartitionStatus]

