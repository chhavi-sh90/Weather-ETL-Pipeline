

from datetime import datetime, timezone

from airflow.sdk import dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


# Configuration
LATITUDE = 51.5074
LONGITUDE = -0.1278

POSTGRES_CONN_ID = "postgres_default"
API_CONN_ID = "open_meteo_api"


@dag(
    dag_id="weather_etl_pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    tags=["weather", "etl", "postgres"]
)
def weather_etl_pipeline():

    # -------------------------
    # 1. EXTRACT
    # -------------------------
    @task()
    def extract_weather_data():

        """Extract weather data from Open-Meteo API."""

        http_hook = HttpHook(
            http_conn_id=API_CONN_ID,
            method="GET"
        )

        endpoint = (
            f"/v1/forecast?"
            f"latitude={LATITUDE}"
            f"&longitude={LONGITUDE}"
            f"&current_weather=true"
        )

        response = http_hook.run(endpoint=endpoint)

        if response.status_code == 200:
            return response.json()

        else:
            raise Exception(
                f"API request failed: {response.status_code}"
            )

    # -------------------------
    # 2. TRANSFORM
    # -------------------------
    @task()
    def transform_weather_data(weather_data):

        """Transform extracted weather data."""

        current_weather = weather_data["current_weather"]

        transformed_data = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
            "weathercode": current_weather["weathercode"]
        }

        return transformed_data

    # -------------------------
    # 3. LOAD
    # -------------------------
    @task()
    def load_weather_data(transformed_data):

        """Load transformed weather data into PostgreSQL."""

        pg_hook = PostgresHook(
            postgres_conn_id=POSTGRES_CONN_ID
        )

        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        try:

            # Create table if it does not exist
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS weather_data (
                    latitude FLOAT,
                    longitude FLOAT,
                    temperature FLOAT,
                    windspeed FLOAT,
                    winddirection FLOAT,
                    weathercode INT,
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            # Insert weather data
            cursor.execute("""
                INSERT INTO weather_data (
                    latitude,
                    longitude,
                    temperature,
                    windspeed,
                    winddirection,
                    weathercode
                )
                VALUES (%s, %s, %s, %s, %s, %s);
            """, (
                transformed_data["latitude"],
                transformed_data["longitude"],
                transformed_data["temperature"],
                transformed_data["windspeed"],
                transformed_data["winddirection"],
                transformed_data["weathercode"]
            ))

            conn.commit()

            print("Weather data loaded successfully!")

        except Exception:
            conn.rollback()
            raise

        finally:
            cursor.close()
            conn.close()

    # -------------------------
    # DAG WORKFLOW
    # -------------------------

    weather_data = extract_weather_data()

    transformed_data = transform_weather_data(weather_data)

    load_weather_data(transformed_data)


# Instantiate DAG
weather_etl_pipeline()
