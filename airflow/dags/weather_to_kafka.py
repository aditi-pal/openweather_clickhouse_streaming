from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os, json, requests
from kafka import KafkaProducer

OPENWEATHER_API_KEY = os.getenv("OPENWEATHER_API_KEY")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = "weather-data"

cities = [
    {"name": "London", "lat": 51.5, "lon": -0.12},
    {"name": "New York", "lat": 40.7, "lon": -74.0},
    {"name": "Tokyo", "lat": 35.6, "lon": 139.7},
]

def get_weather_data(**kwargs):
    if not OPENWEATHER_API_KEY:
        raise ValueError("Missing API key")
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    for c in cities:
        url = f"[api.openweathermap.org](https://api.openweathermap.org/data/2.5/weather?lat={c['lat']}&lon={c['lon']}&appid={OPENWEATHER_API_KEY}&units=metric"
        resp = requests.get(url)
        if resp.status_code == 200:
            data = resp.json()
            data_obj = {
                "city": c["name"],
                "temp": data["main"]["temp"],
                "humidity": data["main"]["humidity"],
                "timestamp": datetime.utcnow().isoformat()
            }
            producer.send(TOPIC, data_obj)
            print(f"Sent data for {c['name']}")
        else:
            print(f"Failed to fetch {c['name']}")
    producer.flush()
    producer.close()

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024,1,1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "weather_to_kafka",
    default_args=default_args,
    description="Fetch weather data and publish to Kafka",
    schedule=timedelta(seconds=60),
    catchup=False,
)

task = PythonOperator(
    task_id="fetch_and_publish_weather",
    python_callable=get_weather_data,
    dag=dag,
)
