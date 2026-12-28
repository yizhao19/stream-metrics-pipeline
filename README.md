# stream-metrics-pipeline

> 实时指标管道：事件时间窗口聚合 + 水位线 + 迟到事件处理，零依赖复刻 Flink 核心语义。

![Python](https://img.shields.io/badge/Python-3.10%2B-blue?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

## 业务场景

**问题**：运营大屏要分钟级 PV、活跃、转化，事件却乱序、迟到到达。按到达时间简单求和，指标会错位甚至重复，业务方不敢用。

**方案**：按事件时间滚动窗口聚合，水位线决定窗口何时输出，容忍延迟内的乱序事件正确归窗、过迟事件丢弃并计数；滑动/会话窗口覆盖近 N 分钟与用户会话分析；Kafka 输入、ClickHouse 输出有生产示例。

**效果**：示例中乱序事件正确计入所属分钟、过迟事件被丢弃计数，窗口指标可直接喂给 data-viz-kit 大屏。6 个单元测试覆盖触发、乱序、迟到、滑动与会话。

## 为什么需要它

实时指标（分钟级 PV、活跃用户、转化率）最容易错的地方不是求和，而是时间：
事件乱序到达、迟到数据、窗口什么时候该输出结果。
这个项目用最小实现把 Flink 的三个核心概念讲清并跑通：

```
事件流（Kafka）→ 按事件时间分窗 → 水位线推进触发 → 窗口指标（ClickHouse / Redis）
```

| 概念 | 本实现 | Flink 对应 |
|---|---|---|
| 滚动窗口 | `window_size` 按事件时间切分 | `TumblingEventTimeWindows` |
| 水位线 | 最大事件时间 − 容忍延迟 | `WatermarkStrategy` |
| 迟到处理 | 超过容忍的事件丢弃并计数 | `allowedLateness` + 侧输出 |

## 快速开始

```python
from stream_metrics import Event, WindowAggregator

agg = WindowAggregator(window_size=60, allowed_lateness=10)
for event in [Event("/home", 5), Event("/home", 20), Event("/home", 75)]:
    for result in agg.add(event):
        print(result.key, result.window_start, result.count)
# /home 0.0 2   ← 水位线越过 60 后触发 [0,60) 窗口
```

## 运行示例与测试

```bash
python3 examples/demo.py                 # 乱序与迟到事件下的分钟级 PV 聚合
python3 -m unittest discover -s tests -v # 4 个单元测试
```

## 路线图

- [x] 滚动窗口、水位线、迟到丢弃与计数
- [x] 滑动窗口与会话窗口
- [x] Kafka 消费端与 ClickHouse 输出端示例
- [x] 与 data-viz-kit 指标接口联调

## License

[MIT](LICENSE)
