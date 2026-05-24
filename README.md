# openweather_clickhouse_streaming

A small realtime demo that grabs weather data, streams it through Kafka, and stores it in ClickHouse with Spark.

## What this is

This repo shows a simple streaming pipeline:

- Airflow runs a task that fetches weather for a few cities.
- The task sends each weather record to Kafka.
- Spark reads the Kafka stream, parses the JSON, and writes it into ClickHouse.

It’s a nice example of how scheduled ingestion, streaming, and realtime storage can work together.

## Flow diagram

```mermaid
flowchart TD
  A[Airflow DAG\nweather_to_kafka.py]
  B[OpenWeather API]
  C[Kafka topic\nweather-data]
  D[Spark Structured Streaming\nspark_consumer.py]
  E[ClickHouse\nweather_data table]
  F[Console\noutput]

  A -->|requests weather| B
  B -->|returns JSON| A
  A -->|publishes events| C
  C -->|consumes stream| D
  D -->|writes batch| E
  D -->|prints records| F
```

## What’s inside

- `airflow/dags/weather_to_kafka.py`
  - An Airflow DAG that runs every minute
  - Fetches weather for London, New York, and Tokyo
  - Sends `city`, `temp`, `humidity`, and `timestamp` to Kafka

- `spark/spark_consumer.py`
  - Spark Structured Streaming job
  - Reads the `weather-data` Kafka topic
  - Parses JSON into rows
  - Writes the stream to ClickHouse
  - Also logs records to console for easy debugging

- `docker-compose.yml`
  - Brings up Zookeeper, Kafka, Kafka Control Center, ClickHouse, Airflow, and Spark
  - Sets up the Docker network and service configuration

## How the data moves

1. Airflow triggers the weather fetch.
2. The DAG calls the OpenWeather API.
3. Weather data is sent to Kafka.
4. Spark reads the Kafka stream.
5. Spark writes the data into ClickHouse.

## Requirements

- Docker
- Docker Compose
- OpenWeather API key

## Quick start

1. Clone the repo.
2. Add a `.env` file with:

```env
OPENWEATHER_API_KEY=your_openweather_api_key
```

3. Run:

```bash
docker compose up --build
```

4. Open:

- Airflow: `http://localhost:8081`
- Kafka Control Center: `http://localhost:9021`
- ClickHouse HTTP: `http://localhost:8123`

## Tips

- The Airflow DAG is set to run every 60 seconds and does not backfill old runs.
- Kafka is reachable inside Docker as `kafka:9092`.
- ClickHouse creates the `weather_data` table automatically when Spark writes data.

## Using it

- Check that the Airflow DAG is visible in the UI.
- Trigger it manually or wait for the schedule.
- Confirm Kafka is receiving messages in the `weather-data` topic.
- Watch Spark logs to see the data being processed.
- Query ClickHouse to see the stored weather records.

## Example ClickHouse query

```sql
SELECT city, avg(temp) AS avg_temp, avg(humidity) AS avg_humidity
FROM weather_data
GROUP BY city
ORDER BY city;
```

## Why this is useful

It’s a handy mini-pipeline for learning realtime data flow:

- scheduled ingestion with Airflow
- streaming transport with Kafka
- realtime processing with Spark
- fast storage with ClickHouse
