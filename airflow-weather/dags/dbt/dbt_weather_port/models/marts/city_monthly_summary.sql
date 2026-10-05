{{ config(materialized='table') }}

select
    city,
    date_trunc('month', weather_date) as month,
    round(avg(temp_avg_c), 1)         as avg_temp_c,
    max(temp_max_c)                   as hottest_c,
    sum(precipitation_mm)             as total_rain_mm,
    count_if(is_rainy)                as rainy_days
from {{ ref('daily_city_weather') }}
group by 1, 2