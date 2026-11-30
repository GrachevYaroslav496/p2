import psycopg

DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5433,
    "dbname": "lab2",
    "user": "user",
    "password": "pupupu"
}

# BATCH процесс
def generate_daily_reports(connection):
    print("ПАКЕТНАЯ ОБРАБОТКА ЗАПУЩЕНА")

    with connection.transaction():

        reports = connection.execute(
            """
            SELECT
                (event_time AT TIME ZONE 'UTC')::DATE
                    AS report_date,

                sensor_id,

                COUNT(*) AS event_count,

                ROUND(AVG(temperature), 2)
                    AS avg_temperature,

                MIN(temperature)
                    AS min_temperature,

                MAX(temperature)
                    AS max_temperature

            FROM raw_events

            GROUP BY
                (event_time AT TIME ZONE 'UTC')::DATE,
                sensor_id

            ORDER BY
                report_date,
                sensor_id
            """
        ).fetchall()

        print(f"Рассчитано групп отчётов: {len(reports)}")

        for report in reports:

            connection.execute(
                """
                INSERT INTO daily_reports (
                    report_date,
                    sensor_id,
                    event_count,
                    avg_temperature,
                    min_temperature,
                    max_temperature,
                    generated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, NOW())

                ON CONFLICT (report_date, sensor_id)
                DO UPDATE SET

                    event_count = EXCLUDED.event_count,

                    avg_temperature =
                        EXCLUDED.avg_temperature,

                    min_temperature =
                        EXCLUDED.min_temperature,

                    max_temperature =
                        EXCLUDED.max_temperature,

                    generated_at = NOW()
                """,
                report
            )

    print("Ежедневные отчёты успешно сохранены.")


def main():

    connection = psycopg.connect(**DB_CONFIG)

    try:
        generate_daily_reports(connection)

    finally:
        connection.close()

    print("Пакетная обработка завершена.")


if __name__ == "__main__":
    main()
