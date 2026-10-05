import json
import requests
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

cities = {
        "Erode": (11.341, 77.717),
        "Chennai": (13.083, 80.270),
        "Coimbatore": (11.017, 76.956),
        "Madurai": (9.925, 78.120),
    }

# s3- Hook
s3_hook = S3Hook(
     aws_conn_id='weather_aws_s3'
)

# DBT-CONFIGURATION
DBT_PROJECT_PATH = "/opt/airflow/dags/dbt/dbt_weather_port"
DBT_EXECUTABLE_PATH = "/opt/airflow/dbt_venv/bin/dbt"

profile_config = ProfileConfig(
    profile_name= 'weather_project',
    target_name='dev',
    profile_mapping=SnowflakeUserPasswordProfileMapping(
        conn_id='weather_snowflake',
        profile_args= {
            "database": "WEATHER",
            "schema" : "CLEAN"
        }
    )
)

execution_config = ExecutionConfig(
    dbt_executable_path= DBT_EXECUTABLE_PATH
)

# AIRFLOW - DEFAULT ARGUMENTS
DEFAULT_ARGS = {
     'owner' : 'airflow',
     'retries': 2,
    'retry_delay': timedelta(minutes=1)
}

with DAG(
    dag_id= 'weather-pipeline',
    start_date= datetime(2026,1,1),
    catchup= False,
    tags=['weather'],
    default_args= DEFAULT_ARGS,
    schedule='@daily'
) as dag:

    @task
    def extract_to_s3(ds= None):
        for city, (lat, lon) in cities.items():
            url = 'https://api.open-meteo.com/v1/forecast'
            parameter = {
                    'latitude' : lat,
                    'longitude' : lon,
                    'daily' : 'temperature_2m_max,temperature_2m_min,precipitation_sum',
                    'timezone' : 'Asia/Kolkata',
                    'start_date' : ds,
                    'end_date' : ds,
                }
            response = requests.get(url=url, params= parameter)
            response.raise_for_status()
            payload = response.json()
            payload['city'] = city
            s3_hook.load_string(
                    string_data = json.dumps(payload, indent= 4),
                    key = f'raw/{ds}/{city}.json',
                    bucket_name="weather-etl-pipeline-portfolio",
                    replace=True
                )
            print(f'{city} json load to S3')

    @task
    def load_to_snowflake(ds=None):
        query = f"""
            COPY INTO weather.raw.weather_raw(payload, fila_name)
            FROM (
                SELECT $1,METADATA$FILENAME
                FROM @weather.raw.S3_STAGE/{ds}/
            )
            FILE_FORMAT = (TYPE = JSON)
        """
        print(f'sql query: {query}')
        hook = SnowflakeHook(
             snowflake_conn_id = 'weather_snowflake'
        )
        with hook.get_conn().cursor() as cursor:
            try:
                cursor.execute(query)
                result = cursor.fetchall()
                for row in result:
                    print(f'Result: {row}')
            finally:
                cursor.close()

    transform_weather = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=ProjectConfig(DBT_PROJECT_PATH),
        profile_config=profile_config,
        execution_config=execution_config,
    )

    extract_to_s3() >> load_to_snowflake() >> transform_weather
