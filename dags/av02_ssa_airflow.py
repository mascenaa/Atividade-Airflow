from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, task
from airflow.utils.trigger_rule import TriggerRule
import pendulum

from stream_pipeline_lib import (
    create_average_rating_file,
    create_total_by_artist_file,
    enrich_with_genre_name,
    filter_empty_song_names,
    normalize_execution_dates,
    sql_result_to_dicts,
)

DATA_DIR = Path(os.getenv("STREAM_DATA_DIR", "/opt/airflow/data"))
POSTGRES_CONN_ID = os.getenv("STREAM_DB_CONN_ID", "postgres")

SOURCE_FILE = DATA_DIR / "dados-stream.csv"
INPUT_FILE = DATA_DIR / "entrada.csv"
TASK2_FILE = DATA_DIR / "task2.csv"
TASK3_FILE = DATA_DIR / "task3.csv"
TASK4_FILE = DATA_DIR / "task4.csv"
MEDIA_FILE = DATA_DIR / "media_avaliacao.csv"
TOTAL_ARTISTA_FILE = DATA_DIR / "total_artista.csv"


with DAG(
    dag_id="av02_ssa_stream_pipeline",
    description="Pipeline da atividade AV-02 de Self Service Analytics com Airflow.",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    schedule=None,
    catchup=False,
    tags=["atividade", "ssa", "stream"],
) as dag:
    task1_copy_file = BashOperator(
        task_id="task1_copy_file",
        bash_command=f"cp {SOURCE_FILE} {INPUT_FILE}",
    )

    @task(task_id="task2_normalize_dates")
    def task2_normalize_dates() -> str:
        return normalize_execution_dates(INPUT_FILE, TASK2_FILE)

    @task(task_id="task3_filter_empty_song_names", multiple_outputs=True)
    def task3_filter_empty_song_names(task2_path: str) -> dict[str, object]:
        return filter_empty_song_names(task2_path, TASK3_FILE)

    task4_insert_discarded = SQLExecuteQueryOperator(
        task_id="task4_insert_discarded",
        conn_id=POSTGRES_CONN_ID,
        autocommit=True,
        sql="""
        INSERT INTO descartados (total)
        VALUES ({{ ti.xcom_pull(task_ids='task3_filter_empty_song_names', key='discarded_count') }});
        """,
    )

    task5_load_genres = SQLExecuteQueryOperator(
        task_id="task5_load_genres",
        conn_id=POSTGRES_CONN_ID,
        sql="""
        SELECT id_genero, nome_genero
        FROM genero_musical
        ORDER BY id_genero;
        """,
        handler=sql_result_to_dicts,
        do_xcom_push=True,
    )

    @task(task_id="task6_enrich_with_genres")
    def task6_enrich_with_genres(task3_path: str, genre_rows: list[dict[str, Any]]) -> str:
        return enrich_with_genre_name(task3_path, TASK4_FILE, genre_rows)

    @task(task_id="task7_generate_average_rating")
    def task7_generate_average_rating(task4_path: str) -> str:
        return create_average_rating_file(task4_path, MEDIA_FILE)

    @task(task_id="task8_generate_total_by_artist")
    def task8_generate_total_by_artist(task4_path: str) -> str:
        return create_total_by_artist_file(task4_path, TOTAL_ARTISTA_FILE)

    task9_cleanup_input = BashOperator(
        task_id="task9_cleanup_input",
        bash_command=f"rm -f {INPUT_FILE}",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    task10_finish = EmptyOperator(task_id="task10_finish")

    task2_result = task2_normalize_dates()
    task3_result = task3_filter_empty_song_names(task2_result)
    task6_result = task6_enrich_with_genres(task3_result["task3_path"], task5_load_genres.output)
    task7_result = task7_generate_average_rating(task6_result)
    task8_result = task8_generate_total_by_artist(task6_result)

    task1_copy_file >> task2_result
    task3_result >> task4_insert_discarded >> task5_load_genres
    [task7_result, task8_result] >> task9_cleanup_input >> task10_finish
