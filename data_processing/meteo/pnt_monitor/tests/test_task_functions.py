"""Tests for the PNT filetree logic (`update_tree` / `build_tree`).

`update_tree` must rebuild the tree from the S3 archive alone, without reading
it back from the data.gouv.fr resource (which is only a write-only output and
can 404, see issues #922 and #923). The rebuilt tree is therefore guaranteed to
match the current state of the bucket even if the published tree is missing or
stale.
"""

import json
import os
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
from datagouvfr_data_pipelines.data_processing.meteo.pnt_monitor import (
    task_functions,
)

_RUN1 = "2024-10-09T18:00:00Z"
_RUN2 = "2024-10-10T06:00:00Z"
_PREF1 = f"pnt/{_RUN1}/"
_PREF2 = f"pnt/{_RUN2}/"


class _FakeDatetime:
    @classmethod
    def today(cls):
        return datetime(2024, 10, 12, 8, 0, 0)


def _file(run: str, paquet: str = "arome-om") -> str:
    return (
        f"pnt/{run}/{paquet}/ANTIL/0025/HP1/"
        f"arome-om-ANTIL__0025__HP1__001H__{run}.grib2"
    )


def _expected_run_subtree(run: str) -> dict:
    return {"arome-om": {"ANTIL": {"0025": {"HP1": [_file(run).split("/")[-1]]}}}}


def _run_update_tree(current_runs, files_by_pref) -> dict:
    with patch.object(task_functions, "S3Client") as s3_client_cls:
        s3_instance = s3_client_cls.return_value
        s3_instance.get_folders_from_prefix.return_value = current_runs
        s3_instance.get_files_from_prefix.side_effect = lambda prefix, **kwargs: (
            files_by_pref.get(prefix, [])
        )
        return task_functions.update_tree()


def test_update_tree_rebuilds_tree_from_s3():
    tree = _run_update_tree(
        current_runs=[_PREF1, _PREF2],
        files_by_pref={_PREF1: [_file(_RUN1)], _PREF2: [_file(_RUN2)]},
    )

    assert sorted(tree["pnt"]) == [_RUN1, _RUN2]
    assert tree["pnt"][_RUN1] == _expected_run_subtree(_RUN1)
    assert tree["pnt"][_RUN2] == _expected_run_subtree(_RUN2)


def test_update_tree_drops_runs_no_longer_on_s3():
    # _RUN1 has been purged from S3 since the last run: the rebuilt tree must
    # reflect it without needing the previous published tree.
    tree = _run_update_tree(
        current_runs=[_PREF2],
        files_by_pref={_PREF2: [_file(_RUN2)]},
    )

    assert list(tree["pnt"]) == [_RUN2]


def test_update_tree_keeps_one_run_per_folder_invariant():
    current_runs = [_PREF1, _PREF2]
    tree = _run_update_tree(
        current_runs=current_runs,
        files_by_pref={_PREF1: [_file(_RUN1)], _PREF2: [_file(_RUN2)]},
    )

    assert len(tree["pnt"]) == len(current_runs)


@pytest.mark.parametrize(
    "paths,expected_paquet",
    [([_file(_RUN1, paquet="arome-om")], "arome-om")],
)
def test_build_tree_nests_files_under_run_and_paquet(paths, expected_paquet):
    tree = task_functions.build_tree(paths)

    assert list(tree["pnt"]) == [_RUN1]
    assert expected_paquet in tree["pnt"][_RUN1]


@pytest.fixture
def dummy_tree():
    return {"pnt": {_RUN1: _expected_run_subtree(_RUN1)}}


@pytest.fixture
def patched_dump_and_send_tree(monkeypatch, tmp_path, dummy_tree):
    tree_path = tmp_path / "pnt_tree.json"
    monkeypatch.setattr(task_functions, "pnt_tree_path", str(tree_path))
    monkeypatch.setattr(task_functions, "update_tree", lambda: dummy_tree)
    monkeypatch.setattr(task_functions, "datetime", _FakeDatetime)
    monkeypatch.setattr(task_functions, "local_client", MagicMock())
    return tree_path


def test_dump_and_send_tree_uploads_and_deletes_file(patched_dump_and_send_tree):
    tree_path = patched_dump_and_send_tree
    tree_path.write_text("{}")

    task_functions.dump_and_send_tree()

    resource = task_functions.local_client.resource.return_value
    resource.update.assert_called_once_with(
        file_to_upload=str(tree_path),
        payload={"title": "Arborescence des dossiers sur le dépôt"},
    )
    dataset = task_functions.local_client.dataset.return_value
    dataset.update.assert_called_once_with(
        payload={
            "temporal_coverage": {
                "start": _RUN1[:-1] + ".000000+00:00",
                "end": "2024-10-12T08:00:00.000000Z",
            },
            "tags": ["hvd", "meteorologiques", "meteodatagouvfr", "pnt"],
        },
    )
    assert not os.path.exists(tree_path)


def test_dump_and_send_tree_writes_tree_to_disk(
    monkeypatch,
    patched_dump_and_send_tree,
):
    tree_path = patched_dump_and_send_tree
    monkeypatch.setattr(task_functions.os, "remove", lambda *a, **k: None)

    task_functions.dump_and_send_tree()

    assert json.loads(tree_path.read_text())["pnt"] == {
        _RUN1: _expected_run_subtree(_RUN1)
    }
