import unittest

from window_recovery import (
    Batch,
    CheckpointEvent,
    FrameSpec,
    RecoveryPlanner,
    RestartEvent,
    Row,
    WindowOperator,
    run_event_stream,
)


def row(row_id, partition_key, sort_key, value):
    return Row(row_id=row_id, partition_key=partition_key,
               sort_key=sort_key, value=value)


class CumulativeWindowTest(unittest.TestCase):
    """累计窗口：UNBOUNDED PRECEDING -> CURRENT ROW。"""

    FRAME = FrameSpec(preceding=None, following=0)

    def test_boundary_emits_sorted_prefix(self):
        operator = WindowOperator(self.FRAME)
        report = operator.process_batch(Batch("b1", [
            row("a1", "p1", 1, 10),
            row("a2", "p1", 2, 20),
            row("a3", "p1", 3, 30),
        ], is_boundary=True, source_offset=3))
        self.assertEqual([item.row_id for item in report.emitted],
                         ["a1", "a2", "a3"])
        self.assertEqual([item.frame_sum for item in report.emitted],
                         [10, 30, 60])
        self.assertEqual([item.position for item in report.emitted],
                         [0, 1, 2])
        status = operator.partition_status("p1")
        self.assertEqual(status.watermark, 3)
        self.assertIsNone(status.next_sort_key)

    def test_restart_replay_dedup_and_resume(self):
        operator = WindowOperator(self.FRAME)
        operator.process_batch(Batch("b1", [
            row("a1", "p1", 1, 10),
            row("a2", "p1", 2, 20),
            row("a3", "p1", 3, 30),
        ], is_boundary=True, source_offset=3))
        checkpoint = operator.checkpoint("cp1")

        result = RecoveryPlanner.recover(checkpoint, [
            Batch("r1", [
                row("a1", "p1", 1, 10),   # 重放：checkpoint 前已输出
                row("a2", "p1", 2, 20),   # 重放：checkpoint 前已输出
                row("a4", "p1", 4, 40),
                row("b1", "p2", 7, 7),    # 另一个 PARTITION BY 分区
            ], is_boundary=True, source_offset=7),
        ])

        self.assertEqual(result.checkpoint_id, "cp1")
        self.assertEqual(result.resumed_source_offset, 7)
        recovered_ids = {
            item.row_id for item in result.outputs_after_recovery
        }
        self.assertEqual(recovered_ids, {"a4", "b1"})
        a4 = next(item for item in result.outputs_after_recovery
                  if item.row_id == "a4")
        self.assertEqual(a4.frame_row_ids, ("a1", "a2", "a3", "a4"))
        self.assertEqual(a4.frame_sum, 100)
        self.assertEqual(a4.position, 3)
        self.assertEqual(
            [item.row_id for item in result.duplicate_rows], ["a1", "a2"]
        )
        self.assertEqual(result.discarded_rows, [])
        self.assertEqual(set(result.skipped_input_ids), {"a1", "a2"})

        p1 = result.recovery_position["p1"]
        self.assertEqual(p1.watermark, 4)
        self.assertEqual(p1.emitted_count, 4)
        self.assertIsNone(p1.next_sort_key)
        self.assertEqual(result.recovery_position["p2"].emitted_count, 1)


class SlidingWindowTest(unittest.TestCase):
    """滑动窗口：ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING。"""

    FRAME = FrameSpec(preceding=1, following=1)

    def test_blocks_until_following_row_arrives(self):
        operator = WindowOperator(self.FRAME)
        first = operator.process_batch(Batch("b1", [
            row("s1", "p1", 1, 1),
            row("s2", "p1", 2, 2),
            row("s3", "p1", 3, 3),
        ], is_boundary=True, source_offset=3, watermark=2))
        # 水位线 2：s2 的帧右边界是键 3，尚未封口，因此只确认 s1。
        self.assertEqual([item.row_id for item in first.emitted],
                         ["s1"])
        self.assertEqual(
            operator.partition_status("p1").next_sort_key, 2
        )

        checkpoint = operator.checkpoint("cp-slide")
        result = RecoveryPlanner.recover(checkpoint, [
            Batch("r1", [
                row("s1", "p1", 1, 1),   # 重放重复
                row("s4", "p1", 4, 4),
            ], is_boundary=True, source_offset=4, watermark=4),
            Batch("r2", [row("s5", "p1", 5, 5)],
                  closed_partitions=("p1",), source_offset=5),
        ])
        self.assertEqual(
            [item.row_id for item in result.outputs_after_recovery],
            ["s2", "s3", "s4", "s5"],
        )
        s2, s3, s4, s5 = result.outputs_after_recovery
        self.assertEqual(s2.frame_row_ids, ("s1", "s2", "s3"))
        self.assertEqual(s3.frame_row_ids, ("s2", "s3", "s4"))
        self.assertEqual(s3.frame_sum, 9)
        # s4 在水位线 4 时输出，s5 尚未到达，按现有行夹帧。
        self.assertEqual(s4.frame_row_ids, ("s3", "s4"))
        # 分区关闭后尾部行按实际存在的行夹帧。
        self.assertEqual(s5.frame_row_ids, ("s4", "s5"))
        self.assertEqual(
            [item.row_id for item in result.duplicate_rows], ["s1"]
        )
        self.assertEqual(result.skipped_input_ids, ("s1",))
        self.assertTrue(result.recovery_position["p1"].closed)


class OutOfOrderTest(unittest.TestCase):
    """乱序批次、迟到丢弃与相同排序键。"""

    def test_cumulative_reorders_buffered_rows(self):
        operator = WindowOperator(FrameSpec(preceding=None, following=0))
        report = operator.process_batch(Batch("o1", [
            row("o3", "p1", 3, 30),
            row("o1", "p1", 1, 10),
            row("o4", "p1", 4, 40),
            row("o2", "p1", 2, 20),
        ], is_boundary=True, source_offset=4))
        self.assertEqual(
            [item.row_id for item in report.emitted],
            ["o1", "o2", "o3", "o4"],
        )
        self.assertEqual([item.frame_sum for item in report.emitted],
                         [10, 30, 60, 100])

        later = operator.process_batch(Batch("o2", [
            row("o0", "p1", 1, 5),   # 键 <= 已推进水位线 4：迟到丢弃
            row("o5", "p1", 5, 50),
        ], is_boundary=True, source_offset=5))
        self.assertEqual(later.discarded_late_ids, ("o0",))
        self.assertEqual(
            [item.row_id for item in later.emitted], ["o5"]
        )
        self.assertEqual(later.emitted[0].frame_sum, 150)

    def test_sliding_out_of_order_frames(self):
        operator = WindowOperator(FrameSpec(preceding=1, following=1))
        first = operator.process_batch(Batch("b1", [
            row("w2", "p1", 2, 2),
            row("w4", "p1", 4, 4),
        ], is_boundary=True, source_offset=4, watermark=0))
        # w2 需要 w3、w4 需要 w5，都不完整。
        self.assertEqual(first.emitted, [])

        report = operator.process_batch(Batch("b2", [
            row("w1", "p1", 1, 1),
            row("w3", "p1", 3, 3),
            row("w5", "p1", 5, 5),
        ], is_boundary=True, source_offset=5, watermark=4))
        self.assertEqual(
            [item.row_id for item in report.emitted],
            ["w1", "w2", "w3"],
        )
        w2 = next(item for item in report.emitted if item.row_id == "w2")
        self.assertEqual(w2.frame_row_ids, ("w1", "w2", "w3"))

        tail = operator.process_batch(Batch("b3", [],
                                            closed_partitions=("p1",)))
        self.assertEqual(
            [item.row_id for item in tail.emitted], ["w4", "w5"]
        )
        w4 = next(item for item in tail.emitted if item.row_id == "w4")
        self.assertEqual(w4.frame_row_ids, ("w3", "w4", "w5"))
        w5 = next(item for item in tail.emitted if item.row_id == "w5")
        self.assertEqual(w5.frame_row_ids, ("w4", "w5"))

    def test_tie_sort_key_uses_arrival_order(self):
        operator = WindowOperator(FrameSpec(preceding=None, following=0))
        first = operator.process_batch(Batch("t1", [
            row("t1a", "p1", 1, 1),
            row("t1b", "p1", 1, 2),
        ], is_boundary=True, source_offset=2))
        # 相同排序键保持到达顺序（稳定排序）。
        self.assertEqual(
            [item.row_id for item in first.emitted], ["t1a", "t1b"]
        )

        second = operator.process_batch(Batch("t2", [
            row("t1c", "p1", 1, 3),   # 同键且水位线已越过：迟到
            row("t2a", "p1", 2, 4),
        ], is_boundary=True, source_offset=4))
        self.assertEqual(second.discarded_late_ids, ("t1c",))
        self.assertEqual(
            [item.row_id for item in second.emitted], ["t2a"]
        )
        self.assertEqual(second.emitted[0].frame_sum, 7)


class EventStreamTest(unittest.TestCase):
    """checkpoint 屏障与重启事件的端到端驱动。"""

    FRAME = FrameSpec(preceding=None, following=0)

    def test_restart_event_dedup_and_resume(self):
        report = run_event_stream(self.FRAME, [
            Batch("b1", [
                row("e1", "p1", 1, 1),
                row("e2", "p1", 2, 2),
            ], is_boundary=True, source_offset=2),
            CheckpointEvent("cp1"),
            RestartEvent("cp1", replay=[
                Batch("r1", [
                    row("e1", "p1", 1, 1),   # 重复
                    row("e3", "p1", 3, 3),
                ], is_boundary=True, source_offset=3),
            ]),
        ])
        self.assertEqual(
            [cp.checkpoint_id for cp in report.checkpoints], ["cp1"]
        )
        self.assertIsNotNone(report.recovery)
        self.assertEqual(
            [item.row_id for item in report.recovery.duplicate_rows],
            ["e1"],
        )
        self.assertEqual(
            [item.row_id
             for item in report.recovery.outputs_after_recovery],
            ["e3"],
        )

    def test_operator_keeps_running_after_restart(self):
        report = run_event_stream(self.FRAME, [
            Batch("b1", [
                row("e1", "p1", 1, 1),
                row("e2", "p1", 2, 2),
            ], is_boundary=True, source_offset=2),
            CheckpointEvent("cp1"),
            RestartEvent("cp1", replay=[
                Batch("r1", [row("e3", "p1", 3, 3)],
                      is_boundary=True, source_offset=3),
            ]),
            Batch("b2", [row("e4", "p1", 4, 4)],
                  is_boundary=True, source_offset=4),
        ])
        last = report.reports[-1].emitted[0]
        self.assertEqual(last.row_id, "e4")
        self.assertEqual(last.frame_sum, 10)

    def test_unknown_checkpoint_raises(self):
        with self.assertRaises(KeyError):
            run_event_stream(self.FRAME, [RestartEvent("missing")])


if __name__ == "__main__":
    unittest.main()
