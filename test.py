import requests
from datetime import date
import json

def fetch_weather_data_api():
    cities = {
        "Erode": (11.341, 77.717),
        "Chennai": (13.083, 80.270),
        "Coimbatore": (11.017, 76.956),
        "Madurai": (9.925, 78.120),
    }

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
        print(json.dumps(payload))

fetch_weather_data_api()

def logger():
    print(date.today())

logger()