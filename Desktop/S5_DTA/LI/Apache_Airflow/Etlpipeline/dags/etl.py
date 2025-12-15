from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.operators.http import SimpleHttpOperator  # type: ignore
from airflow.providers.postgres.hooks.postgres import PostgresHook  # type: ignore
from datetime import datetime  # <- correction ici
import json

with DAG(
    dag_id="nasa_apod_postgres",
    start_date=datetime(2024, 1, 1),  # <- module datetime standard
    schedule="@daily",
    catchup=False,
    tags=["NASA", "APOD", "ETL"]
) as dag:

    @task
    def create_table():
        postgres_hook = PostgresHook(postgres_conn_id="my_postgres_connection")
        create_table_query = """
        CREATE TABLE IF NOT EXISTS apod_data (
            id SERIAL PRIMARY KEY,
            title VARCHAR(255),
            explanation TEXT,
            url TEXT,
            date DATE,
            media_type VARCHAR(50)
        );
        """
        postgres_hook.run(create_table_query)

    extract_apod = SimpleHttpOperator(
        task_id="extract_apod",
        http_conn_id="nasa_api",
        endpoint="planetary/apod?api_key=DEMO_KEY",
        method="GET",
        response_filter=lambda response: json.loads(response.text),
        log_response=True
    )

    @task
    def transform_apod_data(response):
        apod_data = {
            "title": response.get("title"),
            "explanation": response.get("explanation"),
            "url": response.get("url"),
            "date": response.get("date"),
            "media_type": response.get("media_type")
        }
        return apod_data

    @task
    def load_apod_data(apod_data):
        postgres_hook = PostgresHook(postgres_conn_id="my_postgres_connection")
        insert_query = """
        INSERT INTO apod_data (title, explanation, url, date, media_type)
        VALUES (%s, %s, %s, %s, %s);
        """
        postgres_hook.run(
            insert_query,
            parameters=(
                apod_data["title"],
                apod_data["explanation"],
                apod_data["url"],
                apod_data["date"],
                apod_data["media_type"]
            )
        )

    create_table_task = create_table()
    api_response = extract_apod.output
    transformed_data = transform_apod_data(api_response)
    load_task = load_apod_data(transformed_data)

    create_table_task >> extract_apod >> transformed_data >> load_task