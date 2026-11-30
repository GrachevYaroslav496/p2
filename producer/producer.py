
import json
import random
import time

from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "client.id": "iot-event-producer",
    "enable.idempotence": True,
    "acks": "all",
    "retries": 10
}

TOPIC = "telemetry.events"

TOTAL_EVENTS = 100
DUPLICATE_EVENTS = 10
SENSORS = 5

random.seed(42)



# Доставка отчёта о доставке сообщений в Kafka
def delivery_report(err, message):
    if err is not None:
        print(f"Ошибка доставки: {err}")
    else:
        print(
            f"Событие доставлено в "
            f"{message.topic()} "
            f"[раздел {message.partition()}]"
        )


# Генерация случайных событий IoT с дублирующимися сообщениями и случайным порядком
def generate_events():
    events = []

    current_time = datetime.now(timezone.utc)

    for i in range(TOTAL_EVENTS):
        event_time = current_time - timedelta(
            seconds=random.randint(0, 86400)
        )

        event = {
            "event_id": f"event-{i + 1:04d}",
            "sensor_id": f"sensor-{random.randint(1, SENSORS):02d}",
            "event_time": event_time.isoformat(),
            "temperature": round(random.uniform(18.0, 35.0), 2),
            "humidity": round(random.uniform(30.0, 80.0), 2)
        }

        events.append(event)

    duplicates = random.sample(events, DUPLICATE_EVENTS)
    events.extend(duplicates)
    random.shuffle(events)

    return events


# кафка продюсер для генерации событий IoT и отправки их в топик Kafka
def main():
    producer = Producer(KAFKA_CONFIG)

    events = generate_events()

    print("=" * 50)
    print("ПРОДЮСЕР СОБЫТИЙ IoT")
    print("=" * 50)

    print(f"Уникальных событий: {TOTAL_EVENTS}")
    print(f"Дублирующихся событий: {DUPLICATE_EVENTS}")
    print(f"Всего сообщений: {len(events)}")
    print("Отправка событий в Kafka...")
    print("-" * 50)

    sent = 0

    for event in events:
        try:
            producer.produce(
                topic=TOPIC,
                key=event["event_id"],
                value=json.dumps(event),
                callback=delivery_report
            )

            producer.poll(0)
            sent += 1

        except BufferError:
            producer.poll(1)
            producer.produce(
                topic=TOPIC,
                key=event["event_id"],
                value=json.dumps(event),
                callback=delivery_report
            )
            sent += 1

    remaining = producer.flush(timeout=30)

    print("-" * 50)
    print(f"Отправлено сообщений: {sent}")
    print(f"Не доставлено сообщений: {remaining}")
    print("Работа продюсера завершена.")


if __name__ == "__main__":
    main()
