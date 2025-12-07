import argparse
import json
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

def json_deserializer(data):
    if data is None:
        return None
    return json.loads(data.decode("utf-8"))

def make_alert(sensor_id, value_name, value, message):
    return {
        "sensor_id": sensor_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        value_name: value,
        "message": message,
    }

def main():
    parser = argparse.ArgumentParser(description="Process building_sensors messages and produce alerts")
    parser.add_argument("--bootstrap-server", default="localhost:9092", help="Kafka bootstrap server")
    parser.add_argument("--suffix", default="oleg", help="Topic suffix")
    parser.add_argument("--group-id", default="alert_processor_group", help="Consumer group id")
    parser.add_argument("--auto-offset-reset", default="earliest", choices=["earliest", "latest"])
    args = parser.parse_args()

    input_topic = f"building_sensors_{args.suffix}"
    temp_topic = f"temperature_alerts_{args.suffix}"
    hum_topic = f"humidity_alerts_{args.suffix}"

    consumer = KafkaConsumer(
        input_topic,
        bootstrap_servers=args.bootstrap_server,
        auto_offset_reset=args.auto_offset_reset,
        enable_auto_commit=True,
        group_id=args.group_id,
        value_deserializer=json_deserializer,
    )

    producer = KafkaProducer(bootstrap_servers=args.bootstrap_server, value_serializer=json_serializer)

    print(f"Listening to {input_topic} and producing alerts to {temp_topic} and {hum_topic}. Ctrl+C to stop.")
    try:
        for msg in consumer:
            data = msg.value
            if not data:
                continue

            sensor_id = data.get("sensor_id")
            temperature = data.get("temperature")
            humidity = data.get("humidity")

            # Temperature alert
            if temperature is not None and temperature > 40.0:
                alert = make_alert(sensor_id, "temperature", temperature, "Temperature exceeds 40°C")
                producer.send(temp_topic, value=alert)
                producer.flush()
                print("Generated alerts:", [alert])
                print(f"Produced to topic: {temp_topic} -> {alert}")

            # Humidity alert
            if humidity is not None and (humidity > 80.0 or humidity < 20.0):
                alert = make_alert(sensor_id, "humidity", humidity, "Humidity out of range (20–80%)")
                producer.send(hum_topic, value=alert)
                producer.flush()
                print("Generated alerts:", [alert])
                print(f"Produced to topic: {hum_topic} -> {alert}")

    except KeyboardInterrupt:
        print("Stopping alert processor.")
    except Exception as e:
        print("Error in alert processor:", e)
    finally:
        try:
            consumer.close()
        except Exception:
            pass
        try:
            producer.close()
        except Exception:
            pass

if __name__ == "__main__":
    main()
