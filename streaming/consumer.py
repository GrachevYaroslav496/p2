
import json
import os
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Consumer, KafkaException


KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "streaming-consumer-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False
}

TOPIC = "telemetry.events"

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "lab2",
    "user": "user",
    "password": "pupupu"
}

WINDOW_SECONDS = 60


# Валидация события IoT и извлечение необходимых полей
def validate_event(event):
    required_fields = [
        "event_id",
        "sensor_id",
        "event_time",
        "temperature"
    ]

    for field in required_fields:
        if field not in event:
            raise ValueError(f"Отсутствует поле: {field}")

    if not event["event_id"] or not event["sensor_id"]:
        raise ValueError("Поле event_id или sensor_id пустое")

    event_time = datetime.fromisoformat(
        event["event_time"].replace("Z", "+00:00")
    )

    if event_time.tzinfo is None:
        raise ValueError("В event_time должен быть указан часовой пояс")

    temperature = float(event["temperature"])

    if not -100 <= temperature <= 200:
        raise ValueError("Недопустимое значение температуры")

    return event_time.astimezone(timezone.utc), temperature


# Определение начала временного окна для события
def get_window_start(event_time):
    timestamp = int(event_time.timestamp())

    window_timestamp = (
        timestamp // WINDOW_SECONDS
    ) * WINDOW_SECONDS

    return datetime.fromtimestamp(
        window_timestamp,
        tz=timezone.utc
    )


# Процесс события: сохранение в базу данных и обновление метрик1
def process_event(connection, event):
    event_time, temperature = validate_event(event)

    window_start = get_window_start(event_time)

    with connection.transaction():
        inserted = connection.execute(
            """
            INSERT INTO raw_events (
                event_id,
                sensor_id,
                event_time,
                received_at,
                temperature,
                payload
            )
            VALUES (
                %s, %s, %s, NOW(), %s, %s
            )
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                event["event_id"],
                event["sensor_id"],
                event_time,
                temperature,
                json.dumps(event)
            )
        ).fetchone()

        if inserted is None:
            return False

        connection.execute(
            """
            INSERT INTO live_metrics (
                sensor_id,
                window_start,
                event_count,
                avg_temperature,
                min_temperature,
                max_temperature,
                updated_at
            )
            VALUES (%s, %s, 1, %s, %s, %s, NOW())

            ON CONFLICT (sensor_id, window_start)
            DO UPDATE SET
                avg_temperature = (
                    live_metrics.avg_temperature
                    * live_metrics.event_count
                    + EXCLUDED.avg_temperature
                ) / (
                    live_metrics.event_count + 1
                ),

                event_count =
                    live_metrics.event_count + 1,

                min_temperature = LEAST(
                    live_metrics.min_temperature,
                    EXCLUDED.min_temperature
                ),

                max_temperature = GREATEST(
                    live_metrics.max_temperature,
                    EXCLUDED.max_temperature
                ),

                updated_at = NOW()
            """,
            (
                event["sensor_id"],
                window_start,
                temperature,
                temperature,
                temperature
            )
        )

    return True


# streaming consumer
def main():
    consumer = Consumer(KAFKA_CONFIG)
    connection = psycopg.connect(**DB_CONFIG)
    consumer.subscribe([TOPIC])

    processed = 0
    duplicates = 0
    errors = 0

    print("=" * 50)
    print("ПОТОКОВЫЙ ПОТРЕБИТЕЛЬ ЗАПУЩЕН")
    print("=" * 50)

    try:
        while True:

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            try:
                event = json.loads(
                    message.value().decode("utf-8")
                )

                is_new = process_event(connection, event)

                consumer.commit(
                    message=message,
                    asynchronous=False
                )

                if is_new:
                    processed += 1

                    print(
                        f"[ОБРАБОТАНО] "
                        f"{event['event_id']} | "
                        f"{event['sensor_id']} | "
                        f"{event['temperature']} °C"
                    )

                else:
                    duplicates += 1

                    print(
                        f"[ДУБЛИКАТ] {event['event_id']}"
                    )

            except Exception as error:
                errors += 1

                print(
                    f"[ОШИБКА] "
                    f"Раздел={message.partition()}, "
                    f"смещение={message.offset()}: {error}"
                )

                raise

    except KeyboardInterrupt:
        print("\nОстановка consumer...")

    finally:
        print("-" * 50)
        print(f"Обработано уникальных событий: {processed}")
        print(f"Обнаружено дубликатов: {duplicates}")
        print(f"Ошибок: {errors}")

        consumer.close()
        connection.close()

        print("Потребитель остановлен.")


if __name__ == "__main__":
    main()
