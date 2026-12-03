import csv
import json
import logging
import os
import re
from collections.abc import Iterator
from urllib.parse import urljoin

import openpyxl
import requests
from airflow.sdk import task
from datagouvfr_data_pipelines.config import (
    AIRFLOW_DAG_HOME,
    AIRFLOW_DAG_TMP,
    AIRFLOW_ENV,
)
from datagouvfr_data_pipelines.utils.datagouv import demo_client, local_client
from datagouvfr_data_pipelines.utils.tasks import force_rebuild_requested

DAG_ID = "data_processing_ess_consolidation"
TMP_FOLDER = f"{AIRFLOW_DAG_TMP}{DAG_ID}/"
with open(
    f"{AIRFLOW_DAG_HOME}datagouvfr_data_pipelines/data_processing/ess/config.json"
) as fp:
    config = json.load(fp)

# Publish on demo even when running on prod until the dataset is ready on data.gouv.fr
PUBLISH_ON_DEMO = True
publish_client = demo_client if PUBLISH_ON_DEMO else local_client
csv_ids = config["csv"][
    "prod" if not PUBLISH_ON_DEMO and AIRFLOW_ENV == "prod" else "demo"
]

# Same columns and order as the CSV previously published by ESS France
# https://www.data.gouv.fr/datasets/liste-des-entreprises-de-less
COLUMNS = [
    "SIREN",
    "Nom ou raison sociale de l'entreprise",
    "Famille juridique de l'entreprise",
    "Code postal",
    "Libellé de la commune de l'établissement",
    "Code du département de l'établissement",
    "Département de l'établissement",
    "Région de l'établissement",
]


def get_source_urls(html: str) -> list[str]:
    """Return the Excel files URLs, the data is split in several regional files."""
    urls = sorted(
        {
            urljoin(config["source_page"], href)
            for href in re.findall(r'href="([^"]+\.xlsx)"', html)
        }
    )
    if not urls:
        raise ValueError(f"No Excel file found on {config['source_page']}")
    return urls


def get_files_updated_date(urls: list[str]) -> str:
    """Return the most recent uploaded date (yyyy-mm).

    Dates are extracted from the file names, e.g. /system/files/2026-06/Liste1CvlNorHdfPdl_0.xlsx
    """
    periods = []
    for url in urls:
        match = re.search(r"/(?P<date>\d{4}-\d{2})/[^/]+$", url)
        if not match:
            raise ValueError(f"No year and month found in {url}")
        periods.append(match.group("date"))
    return max(periods)


def get_output_file(period: str) -> str:
    """The file name is also the title of the resource on datagouv."""
    return f"entreprises_ess_{period}.csv"


def get_published_period() -> str | None:
    """Return the year-month value of the file currently on datagouv from its title."""
    resource = publish_client.resource(
        id=csv_ids["resource_id"],
        dataset_id=csv_ids["dataset_id"],
    )
    match = re.fullmatch(r"entreprises_ess_(?P<date>\d{4}-\d{2})\.csv", resource.title)
    return match.group("date") if match else None


def convert_cell_to_str(value) -> str:
    """Convert any cell to a string."""
    if value is None:
        return ""
    return str(value)


def read_source_file(path: str) -> Iterator[list[str]]:
    """Yield the rows of the first sheet, in the order of COLUMNS.

    The sheet is streamed so that the whole file is never loaded in memory.
    """
    wb = openpyxl.load_workbook(path, read_only=True)
    try:
        rows = wb.worksheets[0].iter_rows(values_only=True)
        header = [convert_cell_to_str(cell).strip() for cell in next(rows)]
        # Source files use "N°SIREN", the CSV previously published by ESS France used "SIREN"
        header = ["SIREN" if cell == "N°SIREN" else cell for cell in header]
        if sorted(header) != sorted(COLUMNS):
            raise ValueError(
                f"Unexpected columns in {path}: {header} (expected: {COLUMNS})"
            )
        # Columns in input are not in the same position as the expected output
        columns_positions = [header.index(cell) for cell in COLUMNS]
        for row in rows:
            values = [
                convert_cell_to_str(row[position]) for position in columns_positions
            ]
            if not any(values):
                continue
            yield values
    finally:
        wb.close()


def check_for_new_data(**context) -> bool:
    """Return True if ESS France published files for a new period.

    The DAG runs weekly but the datagouv resource is only updated
    if ESS France publishes files for a new date so we don't overwrite
    the update date if the underlying data stays the same.
    """
    r = requests.get(config["source_page"])
    r.raise_for_status()
    urls = get_source_urls(r.text)
    period = get_files_updated_date(urls)
    if not force_rebuild_requested(context.get("dag_run")):
        published_period = get_published_period()
        if published_period and period <= published_period:
            logging.info(f"No new data: {period} is already published")
            return False
        logging.info(f"New data: {period} (published: {published_period})")
    context["ti"].xcom_push(key="urls", value=urls)
    context["ti"].xcom_push(key="period", value=period)
    return True


@task()
def gather_data(**context):
    urls = context["ti"].xcom_pull(key="urls", task_ids="check_for_new_data")
    period = context["ti"].xcom_pull(key="period", task_ids="check_for_new_data")
    total = 0
    with open(
        TMP_FOLDER + get_output_file(period), "w", encoding="utf8", newline=""
    ) as ess_csv:
        writer = csv.writer(ess_csv, lineterminator="\n")
        writer.writerow(COLUMNS)
        for url in urls:
            logging.info(f"Processing {url}")
            r = requests.get(url)
            r.raise_for_status()
            path = TMP_FOLDER + url.split("/")[-1]
            with open(path, "wb") as f:
                f.write(r.content)
            count = 0
            for row in read_source_file(path):
                writer.writerow(row)
                count += 1
            os.remove(path)
            logging.info(f"> {count} rows processed")
            total += count
    logging.info(f"Total: {total} rows processed")


@task()
def publish_on_datagouv(**context):
    """Updating the existing resource. The file is ~120 Mo."""
    period = context["ti"].xcom_pull(key="period", task_ids="check_for_new_data")
    output_file = get_output_file(period)
    publish_client.resource(
        id=csv_ids["resource_id"],
        dataset_id=csv_ids["dataset_id"],
    ).update(
        file_to_upload=TMP_FOLDER + output_file,
        timeout=600,
        payload={
            "title": output_file,
            "description": (
                f"Liste des entreprises de l'ESS ({period}), consolidée à partir des "
                f"[fichiers régionaux publiés par ESS France]({config['source_page']})."
            ),
        },
    )
