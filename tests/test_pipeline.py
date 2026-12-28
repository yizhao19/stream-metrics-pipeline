import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stream_metrics import Event, WindowAggregator


class WindowAggregatorTest(unittest.TestCase):
    def test_window_triggers_when_watermark_passes(self):
        agg = WindowAggregator(window_size=60, allowed_lateness=10)
        self.assertEqual(agg.add(Event("/home", 5)), [])
        self.assertEqual(agg.add(Event("/home", 20)), [])
        results = agg.add(Event("/home", 75))  # 水位线 65，触发 [0,60)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].count, 2)
        self.assertEqual(results[0].window_start, 0)

    def test_out_of_order_within_lateness_is_counted(self):
        agg = WindowAggregator(window_size=60, allowed_lateness=10)
        agg.add(Event("/home", 65))
        agg.add(Event("/home", 55))  # 乱序但未超容忍
        results = agg.add(Event("/home", 130))
        first = [r for r in results if r.window_start == 0]
        self.assertEqual(first[0].count, 1)

    def test_too_late_event_is_dropped(self):
        agg = WindowAggregator(window_size=60, allowed_lateness=10)
        agg.add(Event("/home", 130))
        agg.add(Event("/home", 40))
        self.assertEqual(agg.dropped_late, 1)

    def test_flush_outputs_remaining(self):
        agg = WindowAggregator(window_size=60, allowed_lateness=10)
        agg.add(Event("/a", 10, value=2.0))
        agg.add(Event("/a", 20, value=4.0))
        results = agg.flush()
        self.assertEqual(results[0].count, 2)
        self.assertEqual(results[0].average, 3.0)


if __name__ == "__main__":
    unittest.main()


class SlidingAndSessionTest(unittest.TestCase):
    def test_sliding_window_snapshot(self):
        from stream_metrics import SlidingWindowAggregator
        agg = SlidingWindowAggregator(window_size=300, slide=60)
        for ts in (10, 100, 200, 400):
            agg.add(Event("/home", ts))
        snapshot = agg.snapshot(at=300)
        self.assertEqual(snapshot[0].count, 3)

    def test_session_window_splits_on_gap(self):
        from stream_metrics import SessionWindowAggregator
        agg = SessionWindowAggregator(gap=1800)
        agg.add(Event("user-1", 0))
        agg.add(Event("user-1", 600))
        finished = agg.add(Event("user-1", 3600))
        self.assertEqual(finished[0].count, 2)
        self.assertEqual(agg.flush()[0].count, 1)
