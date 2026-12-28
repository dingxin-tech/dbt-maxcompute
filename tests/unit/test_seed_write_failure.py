"""Seed failures must reach dbt, without retrying an uncertain write.

Use the actual adapter, seed materialization and dbtRunner. Only remote
metadata, DDL, and write operations are replaced by a deterministic fake.
"""

from types import SimpleNamespace

import agate
import pytest

from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.factory import reset_adapters
from dbt.adapters.maxcompute import impl
from dbt.adapters.maxcompute.connections import MaxComputeConnectionManager
from dbt.adapters.maxcompute.external_catalog import ExternalCatalogMetadata
from dbt.adapters.maxcompute.impl import MaxComputeAdapter
from dbt.cli.main import dbtRunner
from odps.errors import NoPermission, NoSuchObject, ODPSError


@pytest.mark.parametrize(
    ("mode", "docs", "expected_calls", "expected_sleeps", "expected_rows", "error"),
    [
        ("pre_apply", False, 1, 0, 0, "seed write rejected"),
        ("permission", False, 1, 0, 0, "seed permission denied"),
        ("response_lost", False, 1, 0, 1, "seed commit response lost"),
        ("missing_always", False, 0, 9, 0, "target not visible"),
        ("missing_then_visible", False, 1, 2, 1, None),
        ("success", False, 1, 0, 1, None),
        ("success", True, 1, 0, 1, None),
        ("header_only", False, 0, 0, 0, None),
    ],
)
def test_seed_write_receipt(
    tmp_path, monkeypatch, mode, docs, expected_calls, expected_sleeps, expected_rows, error
):
    (tmp_path / "seeds").mkdir()
    (tmp_path / "seeds" / "sample.csv").write_text(
        "id,name\n" + ("" if mode == "header_only" else "1,alice\n")
    )
    (tmp_path / "seeds" / "schema.yml").write_text(
        "version: 2\nseeds:\n  - name: sample\n    description: Fixture seed\n"
        "    columns:\n      - name: id\n        description: Fixture ID\n"
    )
    (tmp_path / "dbt_project.yml").write_text(
        "name: seed_probe\nversion: '1.0'\nconfig-version: 2\n"
        "profile: seed_probe\nseed-paths: ['seeds']\n"
        "seeds:\n  seed_probe:\n    +quote_columns: false\n"
        f"    +persist_docs:\n      relation: {str(docs).lower()}\n"
        f"      columns: {str(docs).lower()}\n"
    )
    (tmp_path / "profiles.yml").write_text(
        "seed_probe:\n  target: dev\n  outputs:\n    dev:\n"
        "      type: maxcompute\n      project: fixture_project\n"
        "      schema: default\n      endpoint: http://127.0.0.1:1/api\n"
        "      access_key_id: fixture\n      access_key_secret: fixture\n"
        "      threads: 1\n"
    )
    state = SimpleNamespace(writes=0, lookups=0, rows=[], sleeps=[], docs=[])

    def write_table(name, frame, **kwargs):
        state.writes += 1
        assert name == "sample"
        assert kwargs == {
            "project": "fixture_project",
            "schema": "default",
            "create_table": False,
            "create_partition": False,
        }
        if mode == "pre_apply":
            raise ODPSError("seed write rejected")
        if mode == "permission":
            raise NoPermission("seed permission denied")
        state.rows.extend(frame.to_dict("records"))
        if mode == "response_lost":
            raise ODPSError("seed commit response lost")

    def reload_table():
        state.lookups += 1
        if mode == "missing_always" or (mode == "missing_then_visible" and state.lookups <= 2):
            raise NoSuchObject("target not visible")

    client = SimpleNamespace(
        write_table=write_table,
        get_table=lambda *args, **kwargs: SimpleNamespace(reload=reload_table),
    )

    def open_connection(connection):
        connection.state = "open"
        connection.handle = SimpleNamespace(
            close=lambda: None, rollback=lambda: None, commit=lambda: None, odps=client
        )
        return connection

    def execute(self, sql, **kwargs):
        return AdapterResponse(_message="OK"), agate.Table([], [])

    def persist_docs(self, relation, description, column_dict):
        state.docs.append((description, column_dict))
        return True

    monkeypatch.setattr(MaxComputeConnectionManager, "open", staticmethod(open_connection))
    monkeypatch.setattr(ExternalCatalogMetadata, "is_bound", lambda *a, **k: False)
    monkeypatch.setattr(MaxComputeAdapter, "execute", execute)
    monkeypatch.setattr(MaxComputeAdapter, "get_odps_client", lambda *a, **k: client)
    monkeypatch.setattr(MaxComputeAdapter, "get_relation", lambda *a, **k: None)
    monkeypatch.setattr(MaxComputeAdapter, "list_schemas", lambda *a, **k: ["default"])
    monkeypatch.setattr(MaxComputeAdapter, "list_relations_without_caching", lambda *a, **k: [])
    monkeypatch.setattr(MaxComputeAdapter, "check_schema_exists", lambda *a, **k: True)
    monkeypatch.setattr(MaxComputeAdapter, "persist_table_comments_via_catalog", persist_docs)
    monkeypatch.setattr(impl, "time", SimpleNamespace(sleep=state.sleeps.append))
    monkeypatch.chdir(tmp_path)
    reset_adapters()
    try:
        result = dbtRunner().invoke(
            [
                "seed",
                "--project-dir",
                str(tmp_path),
                "--profiles-dir",
                str(tmp_path),
                "--no-partial-parse",
                "--no-send-anonymous-usage-stats",
                "--no-use-colors",
            ]
        )
    finally:
        reset_adapters()

    assert result.exception is None
    assert len(result.result.results) == 1
    node = result.result.results[0]
    assert state.writes == expected_calls
    assert state.sleeps == [10] * expected_sleeps
    assert state.rows == [{"id": "1", "name": "alice"}] * expected_rows
    if error:
        assert not result.success
        assert node.status == "error"
        assert error in node.message
        assert not node.adapter_response
    else:
        assert result.success
        assert node.status == "success"
        assert node.adapter_response["rows_affected"] == expected_rows
        assert node.message == f"INSERT {expected_rows}"
    assert bool(state.docs) == docs
