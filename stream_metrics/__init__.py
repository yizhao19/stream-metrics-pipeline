"""实时指标管道：事件时间窗口聚合 + 水位线 + 迟到事件处理。

用零依赖 Python 复刻 Flink 的核心语义（滚动窗口、Watermark、Allowed Lateness），
便于理解原理；生产环境对应 Kafka 输入 + Flink 窗口算子 + ClickHouse/Redis 输出。
"""
from .pipeline import Event, SessionWindowAggregator, SlidingWindowAggregator, WindowAggregator, WindowResult

__all__ = ["Event", "WindowResult", "WindowAggregator", "SlidingWindowAggregator", "SessionWindowAggregator"]
__version__ = "0.1.0"
