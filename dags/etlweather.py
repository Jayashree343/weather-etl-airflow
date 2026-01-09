from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime
import requests

LATITUDE = "51.5074"
LONGITUDE = "-0.1278"
POSTGRES_CONN_ID = "postgres_default"

with DAG(
    dag_id="weather_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    @task
    def extract_weather_data():
        url = (
            "https://api.open-meteo.com/v1/forecast"
            f"?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"
        )
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        return response.json()

    @task
    def transform_weather_data(weather_data):
        current_weather = weather_data["current_weather"]
        return {
            "latitude": float(LATITUDE),
            "longitude": float(LONGITUDE),
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
            "weathercode": current_weather["weathercode"],
        }

    @task
    def load_weather_data(transformed_data):
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather_data (
                latitude FLOAT,
                longitude FLOAT,
                temperature FLOAT,
                windspeed FLOAT,
                winddirection FLOAT,
                weathercode INT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)

        cursor.execute("""
            INSERT INTO weather_data (
                latitude, longitude, temperature,
                windspeed, winddirection, weathercode
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            transformed_data["latitude"],
            transformed_data["longitude"],
            transformed_data["temperature"],
            transformed_data["windspeed"],
            transformed_data["winddirection"],
            transformed_data["weathercode"],
        ))

        conn.commit()
        cursor.close()
        conn.close()

    weather = extract_weather_data()
    transformed = transform_weather_data(weather)
    load_weather_data(transformed)
