"""Kafka 消费端 + ClickHouse 输出端示例（可选依赖）。

运行前：pip install kafka-python clickhouse-connect，并准备对应服务。
核心聚合逻辑与本地示例完全一致，只是事件来源与结果去向换成生产组件。
"""
import json
import os

from stream_metrics import Event, WindowAggregator


def main() -> None:
    from kafka import KafkaConsumer
    import clickhouse_connect

    consumer = KafkaConsumer(
        os.getenv("KAFKA_TOPIC", "page-events"),
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        database=os.getenv("CLICKHOUSE_DB", "metrics"),
    )
    agg = WindowAggregator(window_size=60, allowed_lateness=10)
    for message in consumer:
        payload = message.value
        event = Event(key=payload["path"], timestamp=payload["ts"], value=payload.get("value", 1.0))
        for result in agg.add(event):
            client.insert(
                "minute_metrics",
                [[result.key, result.window_start, result.window_end, result.count, result.total]],
                column_names=["key", "window_start", "window_end", "count", "total"],
            )


if __name__ == "__main__":
    main()
