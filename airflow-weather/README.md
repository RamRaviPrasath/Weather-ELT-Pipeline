# airflow-starter

## Start
1. docker compose up airflow-init (first time only)
2. docker compose up -d
3. Open http://localhost:8080  (login: airflow / airflow)

## Stop / Reset
- docker compose down
- docker compose down -v   (deletes all data)

## Notes
- Docker- need atleast 4GB RAM
- DAG files -> dags/ inside folder

## Errors I faced