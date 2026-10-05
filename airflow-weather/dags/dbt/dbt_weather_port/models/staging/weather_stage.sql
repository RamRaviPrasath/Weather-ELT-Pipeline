{{
  config(
    materialized = 'table',
    )
}}

with src as (
    SELECT
        PAYLOAD:city::string as city,
        PAYLOAD:daily:time[0]::date as weather_date,
        PAYLOAD:daily:temperature_2m_max[0]::float   as temp_max_c,
        PAYLOAD:daily:temperature_2m_min[0]::float   as temp_min_c,
        PAYLOAD:daily:precipitation_sum[0]::float    as precipitation_mm,
        loaded_at
    FROM {{ source('dbt_weather_raw', 'weather_raw') }}
)
SELECT *
FROM SRC
qualify row_number() over(partition by city, weather_date order by loaded_at desc) = 1