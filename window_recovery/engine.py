"""窗口算子状态机与恢复器。

状态机按批次驱动：缓存乱序行 -> 批次边界推进水位线 ->
按 (sort_key, 到达序号) 稳定排序 -> 逐行判断帧是否完整 -> 输出窗口结果。
checkpoint 固化全部分区状态；重启后靠 row_id 去重并从水位线之后继续。
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .model import (
    Batch,
    BatchReport,
    Checkpoint,
    EmittedRow,
    FrameSpec,
    PartitionStatus,
    PartitionSnapshot,
    RecoveryResult,
    Row,
    StoredRow,
)


@dataclass
class _PartitionState:
    """单个 PARTITION BY 分区的内部可变状态。"""

    partition_key: Any
    watermark: Optional[Any] = None
    closed: bool = False
    stored_rows: List[StoredRow] = field(default_factory=list)
    emitted: List[EmittedRow] = field(default_factory=list)
    emitted_ids: set = field(default_factory=set)

    @property
    def emitted_count(self) -> int:
        return len(self.emitted)

    def ordered_rows(self) -> List[StoredRow]:
        return sorted(self.stored_rows, key=lambda item: (item.sort_key, item.seq))


class WindowOperator:
    """窗口函数算子状态机（ROWS 帧，单帧规格作用于所有分区）。"""

    def __init__(self, frame: FrameSpec) -> None:
        self.frame = frame
        self._seq = 0
        self._source_offset = 0
        self._partitions: Dict[Any, _PartitionState] = {}
        self._global_emitted_ids: set = set()

    # ------------------------------------------------------------------
    # 批次驱动
    # ------------------------------------------------------------------
    def process_batch(self, batch: Batch) -> BatchReport:
        """摄入一个批次，返回本批次输出与输入行分类。"""

        self._source_offset = max(self._source_offset, batch.source_offset)
        duplicate_ids: List[str] = []
        late_ids: List[str] = []
        touched: set = set()
        max_sort_by_partition: Dict[Any, Any] = {}

        for row in batch.rows:
            state = self._partitions.setdefault(
                row.partition_key, _PartitionState(row.partition_key)
            )
            if self._is_duplicate(state, row.row_id):
                duplicate_ids.append(row.row_id)
                continue
            if state.closed:
                # 分区已关闭，后续到达的行不再接受。
                late_ids.append(row.row_id)
                continue
            if state.watermark is not None and row.sort_key <= state.watermark:
                # 水位线已越过该行排序键，属于迟到数据，丢弃。
                late_ids.append(row.row_id)
                continue

            stored = StoredRow(
                row_id=row.row_id,
                partition_key=row.partition_key,
                sort_key=row.sort_key,
                value=row.value,
                seq=self._seq,
            )
            self._seq += 1
            state.stored_rows.append(stored)
            touched.add(row.partition_key)
            current_max = max_sort_by_partition.get(row.partition_key)
            if current_max is None or row.sort_key > current_max:
                max_sort_by_partition[row.partition_key] = row.sort_key

        for partition_key in touched:
            state = self._partitions[partition_key]
            if batch.watermark is not None:
                new_max = batch.watermark
            else:
                new_max = max_sort_by_partition[partition_key]
            if state.watermark is None or new_max > state.watermark:
                state.watermark = new_max

        for partition_key in batch.closed_partitions:
            state = self._partitions.setdefault(
                partition_key, _PartitionState(partition_key)
            )
            state.closed = True
            if state.stored_rows:
                tail_max = max(item.sort_key for item in state.stored_rows)
                if state.watermark is None or tail_max > state.watermark:
                    state.watermark = tail_max

        emitted: List[EmittedRow] = []
        boundary_partitions = set(touched)
        boundary_partitions.update(batch.closed_partitions)
        if not batch.is_boundary:
            # 非边界批次只让已闭合分区输出，普通分区等待边界水位线。
            boundary_partitions = set(batch.closed_partitions)
        for partition_key in boundary_partitions:
            state = self._partitions[partition_key]
            while True:
                before = state.emitted_count
                chunk = self._emit_prefix(state)
                emitted.extend(chunk)
                # 分区关闭后乱序行可能补齐中间位置，需要重扫直到稳定。
                if not state.closed or state.emitted_count == before:
                    break

        return BatchReport(
            batch_id=batch.batch_id,
            source_offset=self._source_offset,
            emitted=emitted,
            duplicate_input_ids=tuple(duplicate_ids),
            discarded_late_ids=tuple(late_ids),
        )

    def _is_duplicate(self, state: _PartitionState, row_id: str) -> bool:
        if row_id in state.emitted_ids or row_id in self._global_emitted_ids:
            return True
        return any(item.row_id == row_id for item in state.stored_rows)

    def _emit_prefix(self, state: _PartitionState) -> List[EmittedRow]:
        """从已输出位置开始，尽可能多地输出帧已完整的连续前缀行。"""

        ordered = state.ordered_rows()
        emitted_rows: List[EmittedRow] = []
        total = len(ordered)

        while state.emitted_count < total:
            index = state.emitted_count
            current = ordered[index]
            start, end = self._frame_bounds(index, total)

            if not state.closed:
                if self.frame.following is None:
                    break  # UNBOUNDED FOLLOWING 必须等分区关闭
                if end >= total:
                    break  # 帧右边界的行尚未到达
                if ordered[end].sort_key > state.watermark:
                    # 边界批次的水位线即封口键，键 <= 水位线的帧视为完整；
                    # 更大键的行仍可能被乱序插入，继续等待。
                    break

            frame_members = ordered[start:end + 1]
            result = EmittedRow(
                row_id=current.row_id,
                partition_key=state.partition_key,
                sort_key=current.sort_key,
                frame_row_ids=tuple(item.row_id for item in frame_members),
                frame_sum=sum(item.value for item in frame_members),
                frame_count=len(frame_members),
                position=state.emitted_count,
            )
            state.emitted.append(result)
            state.emitted_ids.add(current.row_id)
            self._global_emitted_ids.add(current.row_id)
            emitted_rows.append(result)

        return emitted_rows

    def _frame_bounds(self, index: int, total: int) -> Tuple[int, int]:
        if self.frame.preceding is None:
            start = 0
        else:
            start = max(0, index - self.frame.preceding)
        if self.frame.following is None:
            end = total - 1
        else:
            end = min(total - 1, index + self.frame.following)
        return start, end

    # ------------------------------------------------------------------
    # 状态观测
    # ------------------------------------------------------------------
    @property
    def source_offset(self) -> int:
        return self._source_offset

    def partition_status(self, partition_key: Any) -> PartitionStatus:
        state = self._partitions[partition_key]
        ordered = state.ordered_rows()
        next_sort_key = None
        if state.emitted_count < len(ordered):
            next_sort_key = ordered[state.emitted_count].sort_key
        return PartitionStatus(
            partition_key=partition_key,
            watermark=state.watermark,
            closed=state.closed,
            buffered_count=len(state.stored_rows),
            emitted_count=state.emitted_count,
            emitted_position=state.emitted_count,
            next_sort_key=next_sort_key,
        )

    def all_statuses(self) -> Dict[Any, PartitionStatus]:
        return {
            key: self.partition_status(key)
            for key in sorted(self._partitions, key=lambda value: repr(value))
        }

    # ------------------------------------------------------------------
    # checkpoint 与恢复
    # ------------------------------------------------------------------
    def checkpoint(self, checkpoint_id: str) -> Checkpoint:
        snapshots: Dict[Any, PartitionSnapshot] = {}
        for key, state in self._partitions.items():
            snapshots[key] = PartitionSnapshot(
                partition_key=key,
                watermark=state.watermark,
                closed=state.closed,
                stored_rows=list(state.stored_rows),
                emitted=list(state.emitted),
                emitted_ids=list(state.emitted_ids),
            )
        return Checkpoint(
            checkpoint_id=checkpoint_id,
            source_offset=self._source_offset,
            partitions=snapshots,
            frame=self.frame,
            global_emitted_ids=list(self._global_emitted_ids),
        )

    @classmethod
    def restore(cls, checkpoint: Checkpoint) -> "WindowOperator":
        operator = cls(checkpoint.frame)
        operator._source_offset = checkpoint.source_offset
        operator._global_emitted_ids = set(checkpoint.global_emitted_ids)
        max_seq = -1
        for key, snapshot in checkpoint.partitions.items():
            state = _PartitionState(
                partition_key=key,
                watermark=snapshot.watermark,
                closed=snapshot.closed,
                stored_rows=list(snapshot.stored_rows),
                emitted=list(snapshot.emitted),
                emitted_ids=set(snapshot.emitted_ids),
            )
            for item in state.stored_rows:
                max_seq = max(max_seq, item.seq)
            operator._partitions[key] = state
        operator._seq = max_seq + 1
        return operator


class RecoveryPlanner:
    """根据 checkpoint 与重放批次计算恢复后应输出/重复/丢弃的行。"""

    @staticmethod
    def recover(checkpoint: Checkpoint, replay_batches: List[Batch]) -> RecoveryResult:
        operator = WindowOperator.restore(checkpoint)
        prior_outputs: Dict[str, EmittedRow] = {}
        for snapshot in checkpoint.partitions.values():
            for emitted in snapshot.emitted:
                prior_outputs[emitted.row_id] = emitted

        replayed_ids: Dict[str, Row] = {}
        new_outputs: List[EmittedRow] = []
        skipped_input: List[str] = []
        discarded_ids: List[str] = []

        for batch in replay_batches:
            for row in batch.rows:
                replayed_ids.setdefault(row.row_id, row)
            # 单遍重放：状态机靠 row_id 幂等，报告直接给出重复/迟到分类。
            report = operator.process_batch(batch)
            skipped_input.extend(report.duplicate_input_ids)
            discarded_ids.extend(report.discarded_late_ids)
            new_outputs.extend(report.emitted)

        duplicate_rows = [
            prior_outputs[row_id]
            for row_id in dict.fromkeys(skipped_input)
            if row_id in prior_outputs
        ]
        discarded_rows = [
            replayed_ids[row_id]
            for row_id in dict.fromkeys(discarded_ids)
            if row_id in replayed_ids
        ]

        return RecoveryResult(
            checkpoint_id=checkpoint.checkpoint_id,
            resumed_source_offset=operator.source_offset,
            outputs_after_recovery=new_outputs,
            duplicate_rows=duplicate_rows,
            discarded_rows=discarded_rows,
            skipped_input_ids=tuple(dict.fromkeys(skipped_input)),
            recovery_position=operator.all_statuses(),
        )
