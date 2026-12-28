"""模拟页面访问事件流：乱序与迟到事件下的分钟级 PV 聚合。"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stream_metrics import Event, WindowAggregator


def main() -> None:
    agg = WindowAggregator(window_size=60, allowed_lateness=10)
    events = [
        Event("/home", 5), Event("/home", 20), Event("/docs", 35),
        Event("/home", 58), Event("/home", 65),
        Event("/home", 50),   # 乱序但在容忍范围内，计入上一窗口
        Event("/docs", 80),
        Event("/home", 130),  # 推进水位线，触发前两个窗口
        Event("/home", 40),   # 过迟，被丢弃
    ]
    for event in events:
        for result in agg.add(event):
            print(f"[{result.window_start:.0f}-{result.window_end:.0f}) {result.key} PV={result.count}")
    for result in agg.flush():
        print(f"[{result.window_start:.0f}-{result.window_end:.0f}) {result.key} PV={result.count}")
    print(f"丢弃迟到事件: {agg.dropped_late}")


if __name__ == "__main__":
    main()
