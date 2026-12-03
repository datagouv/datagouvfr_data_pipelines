from io import BytesIO
from unittest.mock import MagicMock

import openpyxl
import pandas as pd
import pytest
from datagouvfr_data_pipelines.data_processing.ess import task_functions
from datagouvfr_data_pipelines.data_processing.ess.task_functions import (
    COLUMNS,
    check_for_new_data,
    gather_data,
    get_files_updated_date,
    get_source_urls,
    read_source_file,
)

HTML = """
<a href="/system/files/2026-06/Liste2OccIdf_2.xlsx" class="link link--download">Liste 2</a>
<a href="/system/files/2026-06/Liste1CvlNorHdfPdl_0.xlsx" class="link link--download">Liste 1</a>
<a href="/system/files/2025-07/FAQ%20-%20Publication%20liste%20LDDS.pdf">FAQ</a>
<a href="https://www.ess-france.org/system/files/2026-06/Liste2OccIdf_2.xlsx" class="link link--download">Liste 2</a>
"""


def test_get_source_urls_returns_absolute_sorted_excel_links():
    assert get_source_urls(HTML) == [
        "https://www.ess-france.org/system/files/2026-06/Liste1CvlNorHdfPdl_0.xlsx",
        "https://www.ess-france.org/system/files/2026-06/Liste2OccIdf_2.xlsx",
    ]


def test_get_source_urls_keeps_absolute_links():
    url = "https://www.ess-france.org/system/files/2026-06/Liste3.xlsx"
    assert get_source_urls(f'<a href="{url}">Liste 3</a>') == [url]


def test_get_source_urls_fails_without_excel_link():
    with pytest.raises(ValueError):
        get_source_urls("<p>Page en maintenance</p>")


def test_get_period_uses_most_recent_upload_month():
    assert (
        get_files_updated_date(
            [
                "https://www.ess-france.org/system/files/2026-06/Liste1CvlNorHdfPdl_0.xlsx",
                "https://www.ess-france.org/system/files/2026-07/Liste2OccIdf_2.xlsx",
            ]
        )
        == "2026-07"
    )


def test_get_period_fails_without_month_in_url():
    with pytest.raises(ValueError):
        get_files_updated_date(["https://www.ess-france.org/files/Liste1.xlsx"])


SOURCE_ROW = {
    "N°SIREN": ["015650955"],
    "Nom ou raison sociale de l'entreprise": ["IMPRIMERIE COOPERATIVE "],
    "Famille juridique de l'entreprise": ["COOPERATIVES"],
    "Libellé de la commune de l'établissement": ["MOULINS"],
    "Code postal": ["3000.0"],
    "Code du département de l'établissement": ["003"],
    "Département de l'établissement": ["ALLIER"],
    "Région de l'établissement": ["AUVERGNE RHONE ALPES"],
}


@pytest.mark.parametrize(
    "source_columns",
    [list(SOURCE_ROW), list(reversed(SOURCE_ROW))],
    ids=["source_order", "reversed_order"],
)
def test_read_source_file(tmp_path, source_columns):
    path = tmp_path / "liste.xlsx"
    pd.DataFrame({column: SOURCE_ROW[column] for column in source_columns}).to_excel(
        path, index=False, sheet_name="Liste"
    )
    rows = list(read_source_file(str(path)))
    assert len(rows) == 1
    assert dict(zip(COLUMNS, rows[0])) == {
        "SIREN": "015650955",
        "Nom ou raison sociale de l'entreprise": "IMPRIMERIE COOPERATIVE ",
        "Famille juridique de l'entreprise": "COOPERATIVES",
        "Code postal": "3000.0",
        "Libellé de la commune de l'établissement": "MOULINS",
        "Code du département de l'établissement": "003",
        "Département de l'établissement": "ALLIER",
        "Région de l'établissement": "AUVERGNE RHONE ALPES",
    }


@pytest.mark.parametrize(
    "header",
    [
        [*SOURCE_ROW, "Autre"],
        list(SOURCE_ROW)[:-1],
        [*SOURCE_ROW, "Code postal"],
        ["SIRENE", *list(SOURCE_ROW)[1:]],
    ],
    ids=["extra", "missing", "duplicated", "renamed"],
)
def test_read_source_file_fails_on_unexpected_columns(tmp_path, header):
    path = tmp_path / "liste.xlsx"
    # pandas renames duplicated columns so the header is written with openpyxl
    wb = openpyxl.Workbook()
    wb.active.append(header)
    wb.active.append(["x"] * len(header))
    wb.save(path)
    with pytest.raises(ValueError):
        list(read_source_file(str(path)))


def _excel_bytes(sirens: list[str]) -> bytes:
    buffer = BytesIO()
    pd.DataFrame(
        {
            "N°SIREN": sirens,
            "Nom ou raison sociale de l'entreprise": ["NOM"] * len(sirens),
            "Famille juridique de l'entreprise": ["ASSOCIATIONS"] * len(sirens),
            "Libellé de la commune de l'établissement": ["PARIS"] * len(sirens),
            "Code postal": ["75001"] * len(sirens),
            "Code du département de l'établissement": ["75"] * len(sirens),
            "Département de l'établissement": ["PARIS"] * len(sirens),
            "Région de l'établissement": ["ILE DE FRANCE"] * len(sirens),
        }
    ).to_excel(buffer, index=False)
    return buffer.getvalue()


def test_gather_data_appends_all_files_with_a_single_header(tmp_path, monkeypatch):
    pages = {
        task_functions.config["source_page"]: HTML,
        "https://www.ess-france.org/system/files/2026-06/Liste1CvlNorHdfPdl_0.xlsx": _excel_bytes(
            ["000000001", "000000002"]
        ),
        "https://www.ess-france.org/system/files/2026-06/Liste2OccIdf_2.xlsx": _excel_bytes(
            ["000000002"]
        ),
    }
    monkeypatch.setattr(
        task_functions.requests,
        "get",
        lambda url: MagicMock(text=pages[url], content=pages[url]),
    )
    monkeypatch.setattr(task_functions, "TMP_FOLDER", f"{tmp_path}/")
    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda key, task_ids: {
        "urls": get_source_urls(HTML),
        "period": "2026-06",
    }[key]
    gather_data(ti=ti)
    df = pd.read_csv(tmp_path / "entreprises_ess_2026-06.csv", dtype=str)
    assert list(df.columns) == COLUMNS
    # duplicated SIREN are kept as is
    assert list(df["SIREN"]) == ["000000001", "000000002", "000000002"]


@pytest.mark.parametrize(
    "published_title, expected",
    [
        ("entreprises_ess_2026-05.csv", True),
        ("entreprises_ess_2026-06.csv", False),
        ("entreprises_ess.csv", True),
    ],
)
def test_check_for_new_data(monkeypatch, published_title, expected):
    monkeypatch.setattr(
        task_functions.requests,
        "get",
        lambda url: {task_functions.config["source_page"]: MagicMock(text=HTML)}[url],
    )
    publish_client = MagicMock()
    publish_client.resource.return_value.title = published_title
    monkeypatch.setattr(task_functions, "publish_client", publish_client)
    ti = MagicMock()
    assert check_for_new_data(ti=ti) is expected
    if expected:
        ti.xcom_push.assert_any_call(key="urls", value=get_source_urls(HTML))
        ti.xcom_push.assert_any_call(key="period", value="2026-06")
    else:
        ti.xcom_push.assert_not_called()


def test_check_for_new_data_with_force_rebuild(monkeypatch):
    monkeypatch.setattr(
        task_functions.requests,
        "get",
        lambda url: {task_functions.config["source_page"]: MagicMock(text=HTML)}[url],
    )
    monkeypatch.setattr(task_functions, "force_rebuild_requested", lambda dag_run: True)
    publish_client = MagicMock()
    monkeypatch.setattr(task_functions, "publish_client", publish_client)
    ti = MagicMock()
    assert check_for_new_data(ti=ti, dag_run=MagicMock()) is True
    publish_client.resource.assert_not_called()
    ti.xcom_push.assert_any_call(key="urls", value=get_source_urls(HTML))
    ti.xcom_push.assert_any_call(key="period", value="2026-06")
