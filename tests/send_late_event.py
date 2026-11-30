import json
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,
    "acks": "all"
})

event = {
    "event_id": "late-event-001",
    "sensor_id": "sensor-01",
    "event_time": "2026-11-29T12:00:00+00:00",
    "temperature": 31.5,
    "humidity": 55.0
}

producer.produce(
    topic="telemetry.events",
    key=event["event_id"],
    value=json.dumps(event)
)

remaining = producer.flush(30)

if remaining == 0:
    print("Позднее событие успешно доставлено!")
else:
    raise RuntimeError(f"Не доставлено сообщений: {remaining}")
