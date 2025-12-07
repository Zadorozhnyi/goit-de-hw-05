import argparse
import json
from kafka import KafkaConsumer
from collections import defaultdict

def json_deserializer(data):
    if data is None:
        return None
    return json.loads(data.decode("utf-8"))

def pretty(obj):
    return json.dumps(obj, ensure_ascii=False)

def main():
    parser = argparse.ArgumentParser(description="Consume alerts from temperature and humidity topics")
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--suffix", default="oleg")
    parser.add_argument("--group-id", default="alert_consumer_group")
    parser.add_argument("--auto-offset-reset", default="earliest", choices=["earliest", "latest"])
    args = parser.parse_args()

    temp_topic = f"temperature_alerts_{args.suffix}"
    hum_topic = f"humidity_alerts_{args.suffix}"

    consumer = KafkaConsumer(
        temp_topic,
        hum_topic,
        bootstrap_servers=args.bootstrap_server,
        auto_offset_reset=args.auto_offset_reset,
        enable_auto_commit=True,
        group_id=args.group_id,
        value_deserializer=json_deserializer,
    )

    counters = defaultdict(int)
    print(f"Consuming alerts from: {temp_topic}, {hum_topic}. Ctrl+C to stop.")
    try:
        for msg in consumer:
            topic = msg.topic
            alert = msg.value
            counters[topic] += 1
            print(f"\n[{counters[topic]}] Alert from {topic}: {pretty(alert)}")
    except KeyboardInterrupt:
        print("\nStopping alert consumer.")
        print("Summary:")
        for t, c in counters.items():
            print(f"  {t}: {c} messages")
    finally:
        try:
            consumer.close()
        except Exception:
            pass

if __name__ == "__main__":
    main()
