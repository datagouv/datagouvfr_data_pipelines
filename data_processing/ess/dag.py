from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG
from datagouvfr_data_pipelines.data_processing.ess.task_functions import (
    DAG_ID,
    TMP_FOLDER,
    check_for_new_data,
    gather_data,
    publish_on_datagouv,
)
from datagouvfr_data_pipelines.utils.tasks import (
    clean_up_folder,
    force_rebuild_params,
)

with DAG(
    dag_id=DAG_ID,
    schedule="0 6 * * 0",
    start_date=datetime(2026, 12, 3, tzinfo=ZoneInfo("Europe/Paris")),
    dagrun_timeout=timedelta(minutes=30),
    tags=["data_processing", "consolidation", "entreprises"],
    catchup=False,
    params=force_rebuild_params(
        "Rebuild and publish the file even if its period is already published."
    ),
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
):
    (
        ShortCircuitOperator(
            task_id="check_for_new_data",
            python_callable=check_for_new_data,
        )
        >> clean_up_folder(TMP_FOLDER, recreate=True)
        >> gather_data()
        >> publish_on_datagouv()
        >> clean_up_folder(TMP_FOLDER)
    )
