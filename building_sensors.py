import argparse
import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

def main():
    parser = argparse.ArgumentParser(description="Simulate a single sensor sending data to Kafka")
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--sensor-id", type=int, default=None, help="Sensor ID (if not provided, random will be used)")
    parser.add_argument("--suffix", default="oleg", help="Topic suffix")
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between messages")
    args = parser.parse_args()

    sensor_id = args.sensor_id if args.sensor_id is not None else random.randint(1000, 9999)
    topic = f"building_sensors_{args.suffix}"

    producer = KafkaProducer(bootstrap_servers=args.bootstrap_server, value_serializer=json_serializer)

    print(f"Starting sensor {sensor_id} -> topic {topic}. Press Ctrl+C to stop.")
    try:
        while True:
            temperature = round(random.uniform(25.0, 45.0), 2)
            humidity = round(random.uniform(15.0, 85.0), 2)
            payload = {
                "sensor_id": sensor_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "temperature": temperature,
                "humidity": humidity,
            }
            producer.send(topic, value=payload)
            producer.flush()
            print("Sent:", payload)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("Stopping sensor.")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
