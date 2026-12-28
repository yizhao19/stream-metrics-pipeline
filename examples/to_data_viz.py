"""与 data-viz-kit 联调：把窗口指标输出为 MetricCard 约定的 JSON 结构。"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stream_metrics import Event, WindowAggregator


def main() -> None:
    agg = WindowAggregator(window_size=60, allowed_lateness=10)
    results = []
    for event in [Event("/home", 5), Event("/home", 20), Event("/home", 75)]:
        results.extend(agg.add(event))
    metrics = [
        {"label": f"{r.key} PV", "value": r.count, "window": [r.window_start, r.window_end]}
        for r in results
    ]
    print(json.dumps(metrics, ensure_ascii=False))


if __name__ == "__main__":
    main()
