{{
  config(
    materialized = 'table',
    )
}}

SELECT 
    city,
    weather_date,
    temp_max_c,
    temp_min_c,
    round((temp_max_c + temp_min_c) / 2, 1) as temp_avg_c,
    precipitation_mm,
    precipitation_mm > 0 as is_rainy
FROM {{ ref('weather_stage') }}