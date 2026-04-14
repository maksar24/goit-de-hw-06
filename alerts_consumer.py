import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "hw_goit_max_temperature_alerts",
    "hw_goit_max_humidity_alerts",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="alerts-group"
)

for msg in consumer:
    print("ALERT RECEIVED:", msg.value)