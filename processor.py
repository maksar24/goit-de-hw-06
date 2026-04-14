import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    "hw_goit_max_building_sensors",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="processor-group"
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

for msg in consumer:
    data = msg.value
    temp = data["temperature"]
    humidity = data["humidity"]

    if temp > 40:
        alert = {
            "sensor_id": data["sensor_id"],
            "timestamp": data["timestamp"],
            "temperature": temp,
            "message": "Temperature too high"
        }
        producer.send("hw_goit_max_temperature_alerts", alert)
        print("TEMP ALERT:", alert)

    if humidity > 80 or humidity < 20:
        alert = {
            "sensor_id": data["sensor_id"],
            "timestamp": data["timestamp"],
            "humidity": humidity,
            "message": "Humidity out of range"
        }
        producer.send("hw_goit_max_humidity_alerts", alert)
        print("HUM ALERT:", alert)