import json
import requests
from airflow import DAG
from airflow.decorators import task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, date

cities = {
        "Erode": (11.341, 77.717),
        "Chennai": (13.083, 80.270),
        "Coimbatore": (11.017, 76.956),
        "Madurai": (9.925, 78.120),
    }

s3_hook = S3Hook(
     aws_conn_id='weather_aws_s3'
)

with DAG(
    dag_id= 'weather-pipeline',
    start_date= datetime(2026,1,1),
    catchup= False,
    tags=['weather']
) as dag:

    @task
    def get_weather_api():
        for city, (lat, lon) in cities.items():
                url = 'https://api.open-meteo.com/v1/forecast'
                parameter = {
                    'latitude' : lat,
                    'longitude' : lon,
                    'daily' : 'temperature_2m_max,temperature_2m_min,precipitation_sum',
                    'timezone' : 'Asia/Kolkata',
                    'start_date' : date.today(),
                    'end_date' : date.today(),
                }
                response = requests.get(url=url, params= parameter)
                response.raise_for_status()
                payload = response.json()
                payload['city'] = city
                s3_hook.load_string(
                    string_data = json.dumps(payload, indent= 4),
                    key = f'raw/{date.today()}/{city}.json',
                    bucket_name="weather-etl-pipeline-portfolio",
                    replace=True
                )
                print(f'{city} json load to S3')
                

    get_weather_api()
