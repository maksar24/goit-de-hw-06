from kafka.admin import KafkaAdminClient, NewTopic

admin_client = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id="admin"
)

topics = [
    NewTopic(name="hw_goit_max_building_sensors", num_partitions=1, replication_factor=1),
    NewTopic(name="hw_goit_max_temperature_alerts", num_partitions=1, replication_factor=1),
    NewTopic(name="hw_goit_max_humidity_alerts", num_partitions=1, replication_factor=1),
    NewTopic(name="hw_goit_max_aggregated_alerts", num_partitions=1, replication_factor=1)
]

existing = admin_client.list_topics()

for topic in topics:
    if topic.name not in existing:
        admin_client.create_topics([topic])
        print(f"Created: {topic.name}")

print([t for t in admin_client.list_topics() if "hw_goit_max" in t])