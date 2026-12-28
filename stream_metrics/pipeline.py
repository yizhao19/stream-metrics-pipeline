"""滚动窗口聚合器：按事件时间分窗，水位线推进后触发窗口输出。"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Event:
    key: str          # 分组键，如页面路径 / 用户 ID
    timestamp: float  # 事件时间（秒）
    value: float = 1.0


@dataclass(frozen=True)
class WindowResult:
    key: str
    window_start: float
    window_end: float
    count: int
    total: float

    @property
    def average(self) -> float:
        return self.total / self.count if self.count else 0.0


@dataclass
class _Bucket:
    count: int = 0
    total: float = 0.0


class WindowAggregator:
    """事件时间滚动窗口聚合。

    - window_size: 窗口长度（秒）
    - allowed_lateness: 水位线越过窗口结束后再等待多久才丢弃迟到事件
    水位线 = 已见最大事件时间 - allowed_lateness，窗口在水位线越过其结束时触发。
    """

    def __init__(self, window_size: float = 60.0, allowed_lateness: float = 10.0):
        if window_size <= 0 or allowed_lateness < 0:
            raise ValueError("window_size 必须为正，allowed_lateness 不能为负")
        self.window_size = window_size
        self.allowed_lateness = allowed_lateness
        self._buckets: dict[tuple[str, float], _Bucket] = {}
        self._max_seen = float("-inf")
        self.dropped_late = 0

    @property
    def watermark(self) -> float:
        return self._max_seen - self.allowed_lateness

    def add(self, event: Event) -> list[WindowResult]:
        """喂入一个事件，返回本次触发的窗口结果（可能为空）。"""
        self._max_seen = max(self._max_seen, event.timestamp)
        window_start = (event.timestamp // self.window_size) * self.window_size
        if window_start + self.window_size <= self.watermark:
            self.dropped_late += 1
            return self._drain()
        bucket = self._buckets.setdefault((event.key, window_start), _Bucket())
        bucket.count += 1
        bucket.total += event.value
        return self._drain()

    def flush(self) -> list[WindowResult]:
        """流结束时输出全部剩余窗口。"""
        results = [self._result(key, start, bucket)
                   for (key, start), bucket in sorted(self._buckets.items())]
        self._buckets.clear()
        return results

    def _drain(self) -> list[WindowResult]:
        ready = [(key, start) for (key, start) in self._buckets
                 if start + self.window_size <= self.watermark]
        results = []
        for key, start in sorted(ready, key=lambda item: item[1]):
            results.append(self._result(key, start, self._buckets.pop((key, start))))
        return results

    def _result(self, key: str, start: float, bucket: _Bucket) -> WindowResult:
        return WindowResult(key=key, window_start=start,
                            window_end=start + self.window_size,
                            count=bucket.count, total=bucket.total)


class SlidingWindowAggregator:
    """滑动窗口：窗口长度 window_size，每 slide 秒滑动一次，事件落入多个窗口。"""

    def __init__(self, window_size: float = 300.0, slide: float = 60.0):
        self.window_size = window_size
        self.slide = slide
        self._events: list[Event] = []

    def add(self, event: Event) -> None:
        self._events.append(event)

    def snapshot(self, at: float) -> list[WindowResult]:
        """输出 (at-window_size, at] 区间内按 key 聚合的结果。"""
        buckets: dict[str, _Bucket] = {}
        for event in self._events:
            if at - self.window_size < event.timestamp <= at:
                bucket = buckets.setdefault(event.key, _Bucket())
                bucket.count += 1
                bucket.total += event.value
        return [WindowResult(key, at - self.window_size, at, b.count, b.total)
                for key, b in sorted(buckets.items())]


class SessionWindowAggregator:
    """会话窗口：同一 key 的事件间隔超过 gap 视为新会话。"""

    def __init__(self, gap: float = 1800.0):
        self.gap = gap
        self._sessions: dict[str, list[Event]] = {}

    def add(self, event: Event) -> list[WindowResult]:
        """喂入事件；若与上一事件间隔超过 gap，先结算并返回旧会话。"""
        events = self._sessions.setdefault(event.key, [])
        finished: list[WindowResult] = []
        if events and event.timestamp - events[-1].timestamp > self.gap:
            finished.append(self._result(event.key, events))
            events.clear()
        events.append(event)
        return finished

    def flush(self) -> list[WindowResult]:
        results = [self._result(key, events) for key, events in sorted(self._sessions.items()) if events]
        self._sessions.clear()
        return results

    @staticmethod
    def _result(key: str, events: list[Event]) -> WindowResult:
        return WindowResult(key, events[0].timestamp, events[-1].timestamp,
                            len(events), sum(e.value for e in events))
