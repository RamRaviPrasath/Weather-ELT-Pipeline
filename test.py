import requests
from datetime import date
import json
import boto3

def fetch_weather_data_api():
    cities = {
        "Erode": (11.341, 77.717),
        # "Chennai": (13.083, 80.270),
        # "Coimbatore": (11.017, 76.956),
        # "Madurai": (9.925, 78.120),
    }

    # s3
    s3_client = boto3.client('s3')
    BUCKET_NAME = 'weather-etl-pipeline-portfolio'
    OUTPUT_PATH = 'raw'

    #fetch data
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
        s3_client.put_object(
            Body= json.dumps(payload, indent= 4),
            Bucket= BUCKET_NAME,
            Key= f"{OUTPUT_PATH}/{date.today()}/{city}.json",
            ContentType='application/json'
        )
        print(f'{city} data storred in S3')

        sts_client = boto3.client('sts')
        identity = sts_client.get_caller_identity()
        print("--- Active AWS Configuration ---")
        print(f"AWS Account ID: {identity['Account']}")
        print(f"Active IAM User/Role ARN: {identity['Arn']}")
        
        # Check the active region
        session = boto3.session.Session()
        print(f"Active AWS Region: {session.region_name}")

fetch_weather_data_api()

def logger():
    print(date.today())

logger()