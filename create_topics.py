from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:9092", client_id="admin")
my_id = "oleg"

topics = [
    NewTopic(name=f"building_sensors_{my_id}", num_partitions=1, replication_factor=1),
    NewTopic(name=f"temperature_alerts_{my_id}", num_partitions=1, replication_factor=1),
    NewTopic(name=f"humidity_alerts_{my_id}", num_partitions=1, replication_factor=1),
]

try:
    admin.create_topics(new_topics=topics, validate_only=False)
    print("Topics created")
except TopicAlreadyExistsError:
    print("Topics already exist")
except Exception as e:
    print(f"Error creating topics: {e}")

print("\nExisting topics:")
for topic in admin.list_topics():
    if my_id in topic:
        print(topic)
