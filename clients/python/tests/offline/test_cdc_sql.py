"""Offline tests for CDC manager SQL generation and helpers."""

from __future__ import annotations

import datetime
import json
from dataclasses import replace
from types import SimpleNamespace
from typing import List, Optional
from unittest.mock import AsyncMock, Mock, call

import pytest

import matrixone.cdc as cdc_module
from matrixone import cli_tools
from matrixone.cdc import (
    AsyncCDCManager,
    CDCManager,
    CDCSinkType,
    CDCTaskInfo,
    CDCWatermarkInfo,
    build_mysql_uri,
)
from matrixone.exceptions import QueryError


@pytest.fixture
def fixed_cdc_clock(monkeypatch):
    class FixedDateTime(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2025, 11, 6, 10, 45, tzinfo=datetime.timezone.utc)

    monkeypatch.setattr(
        cdc_module,
        "datetime",
        SimpleNamespace(datetime=FixedDateTime, timezone=datetime.timezone, timedelta=datetime.timedelta),
    )


def catalog_unavailable(table="mo_cdc_task"):
    return QueryError(f"Object not found: mo_catalog.{table} does not exist", errno=1146)


def test_build_mysql_uri() -> None:
    base = build_mysql_uri(host="127.0.0.1", port=6001, user="root", password="111")
    assert base == "mysql://root:111@127.0.0.1:6001"

    scoped = build_mysql_uri(host="127.0.0.1", port=6001, user="admin", password="pwd", account="acc")
    assert scoped == "mysql://acc#admin:pwd@127.0.0.1:6001"

    with pytest.raises(ValueError):
        build_mysql_uri(host="", port=6001, user="root", password="111")

    with pytest.raises(ValueError):
        build_mysql_uri(host="127.0.0.1", port="6001", user="root", password="111")


@pytest.mark.parametrize(
    "account,user,password",
    [
        (None, "root", "normal"),
        ("tenant", "admin", "p:a:ss"),
        (None, "user%name", "p%40word"),
        ("组%1", "user@name", "密 码@:/%"),
    ],
)
def test_build_mysql_uri_roundtrips_cdc_credentials(account, user, password) -> None:
    from urllib.parse import unquote

    uri = build_mysql_uri("db.example", 6001, user, password, account)
    credentials, host_port = uri.removeprefix("mysql://").rsplit("@", 1)
    encoded_identity, encoded_password = credentials.rsplit(":", 1)

    assert unquote(encoded_identity) == (f"{account}#{user}" if account else user)
    assert unquote(encoded_password) == password
    assert host_port == "db.example:6001"


class TestCDCManagerSQLGeneration:
    """Validate SQL emitted by synchronous CDC manager."""

    def setup_method(self) -> None:
        self.mock_client = Mock()
        self.mock_client.execute = Mock()
        self.manager = CDCManager(self.mock_client)

    def test_create_cdc_with_options(self) -> None:
        options = {"Level": "database", "NoFull": True, "Frequency": "1h"}
        self.manager.create(
            task_name="cdc_task",
            source_uri="mysql://acc#user:pwd@127.0.0.1:6001",
            sink_type=CDCSinkType.MYSQL,
            sink_uri="mysql://root:pwd@127.0.0.1:3306",
            table_mapping="test_db.*:sink_db.*",
            options=options,
        )

        sql = self.mock_client.execute.call_args[0][0]
        assert sql.startswith("CREATE CDC cdc_task")
        assert "'Level'='database'" in sql
        assert "'NoFull'='true'" in sql
        assert "'Frequency'='1h'" in sql

    def test_create_database_task_helper(self) -> None:
        self.mock_client.execute.reset_mock()
        self.manager.create_database_task(
            task_name="cdc_db",
            source_uri="mysql://source",
            sink_type=CDCSinkType.MATRIXONE,
            sink_uri="mysql://sink",
            source_database="db1",
            sink_database="db2",
            options={"Frequency": "30m"},
        )

        sql = self.mock_client.execute.call_args[0][0]
        assert "CREATE CDC cdc_db" in sql
        assert "'Level'='database'" in sql
        assert "db1:db2" in sql

    def test_create_database_task_level_mismatch(self) -> None:
        with pytest.raises(ValueError):
            self.manager.create_database_task(
                task_name="cdc_db",
                source_uri="mysql://source",
                sink_type="matrixone",
                sink_uri="mysql://sink",
                source_database="db1",
                options={"Level": "table"},
            )

    def test_create_table_task_helper(self) -> None:
        self.mock_client.execute.reset_mock()
        self.manager.create_table_task(
            task_name="cdc_tables",
            source_uri="mysql://src",
            sink_type=CDCSinkType.MYSQL,
            sink_uri="mysql://sink",
            table_mappings=[
                ("db1", "orders", "db2", "orders_copy"),
                ("db1.customers", "db2.customers"),
            ],
            options={"NoFull": True},
        )

        sql = self.mock_client.execute.call_args[0][0]
        assert "CREATE CDC cdc_tables" in sql
        assert "db1.orders:db2.orders_copy" in sql
        assert "db1.customers:db2.customers" in sql
        assert "'Level'='table'" in sql

    def test_create_table_task_level_mismatch(self) -> None:
        with pytest.raises(ValueError):
            self.manager.create_table_task(
                task_name="cdc_tables",
                source_uri="mysql://src",
                sink_type=CDCSinkType.MYSQL,
                sink_uri="mysql://sink",
                table_mappings=[("db1", "t1")],
                options={"Level": "database"},
            )

    def test_create_table_task_sql_examples(self) -> None:
        """Verify SQL strings for varied table-level CDC configurations."""

        base_kwargs = {
            "source_uri": "mysql://src",
            "sink_uri": "mysql://sink",
        }

        cases = [
            {
                "task_name": "table_alpha",
                "mappings": [("db1", "orders", "backup_db", "orders")],
                "options": {"NoFull": True, "Frequency": "1h"},
                "expected": "CREATE CDC table_alpha 'mysql://src' 'matrixone' 'mysql://sink' "
                "'db1.orders:backup_db.orders' {'NoFull'='true', 'Frequency'='1h', 'Level'='table'}",
                "watermarks": [
                    (
                        "task-alpha",
                        "table_alpha",
                        "db1",
                        "orders",
                        "2025-11-07 10:00:00",
                        None,
                    )
                ],
                "expected_late": False,
            },
            {
                "task_name": "table_beta",
                "mappings": [("db1.customers", "backup_db.customers")],
                "options": {"Frequency": "2h", "MaxSqlLength": 2097152},
                "expected": "CREATE CDC table_beta 'mysql://src' 'matrixone' 'mysql://sink' "
                "'db1.customers:backup_db.customers' {'Frequency'='2h', 'MaxSqlLength'='2097152', 'Level'='table'}",
                "watermarks": [
                    (
                        "task-beta",
                        "table_beta",
                        "db1",
                        "customers",
                        "2025-11-07 08:00:00",
                        None,
                    )
                ],
                "expected_late": False,
            },
            {
                "task_name": "table_gamma",
                "mappings": [("db1", "events", "backup_db", "events")],
                "options": {"Frequency": "24h", "SendSqlTimeout": "45m", "InitSnapshotSplitTxn": False},
                "expected": "CREATE CDC table_gamma 'mysql://src' 'matrixone' 'mysql://sink' "
                "'db1.events:backup_db.events' {'Frequency'='24h', 'SendSqlTimeout'='45m', "
                "'InitSnapshotSplitTxn'='false', 'Level'='table'}",
                "watermarks": [
                    (
                        "task-gamma",
                        "table_gamma",
                        "db1",
                        "events",
                        "2025-11-06 00:00:00",
                        "target timeout",
                    )
                ],
                "expected_late": True,
            },
        ]

        for case in cases:
            task_name = case["task_name"]
            self.mock_client.execute.reset_mock()
            self.manager.create_table_task(
                task_name=task_name,
                sink_type=CDCSinkType.MATRIXONE,
                table_mappings=case["mappings"],
                options=case["options"],
                **base_kwargs,
            )

            sql = self.mock_client.execute.call_args[0][0]
            assert sql == case["expected"]

        # Expand helper coverage with mocked list/list_watermarks flows
        # Configure list() to return the CDCTaskInfo objects corresponding to our cases
        tasks = [
            CDCTaskInfo(
                task_id=f"task-{case['task_name']}",
                task_name=case["task_name"],
                source_uri="mysql://src",
                sink_uri="mysql://sink",
                sink_type=CDCSinkType.MATRIXONE.value,
                table_mapping=case["expected"].split(" '")[2],
                state="running",
                checkpoint=None,
                err_msg="error" if case["expected_late"] else None,
                created_time=None,
                additional_config=case["options"],
            )
            for case in cases
        ]

        self.mock_client.execute.reset_mock()
        # Mock list() and list_watermarks() helpers to test operational helpers
        manager = CDCManager(self.mock_client)
        manager.list = Mock(return_value=tasks)  # type: ignore

        def _fake_list_watermarks(task_name: Optional[str] = None) -> List[CDCWatermarkInfo]:
            items: List[CDCWatermarkInfo] = []
            for case in cases:
                if task_name and case["task_name"] != task_name:
                    continue
                items.extend(CDCWatermarkInfo(*row) for row in case["watermarks"])
            return items

        manager.list_watermarks = Mock(side_effect=_fake_list_watermarks)  # type: ignore

        failing = manager.list_failing_tasks()
        assert {task.task_name for task in failing} == {"table_gamma"}

        stuck = manager.list_stuck_tasks()
        assert {task.task_name for task in stuck} == {"table_gamma"}

        late = manager.list_late_table_watermarks(task_name="table_gamma")
        assert {mark.table for mark in late} == {"events"}

    def test_drop_and_pause_variants(self) -> None:
        self.manager.drop("cdc_task")
        assert self.mock_client.execute.call_args_list[-1][0][0] == "DROP CDC TASK cdc_task"

        self.manager.drop_all()
        assert self.mock_client.execute.call_args_list[-1][0][0] == "DROP CDC ALL"

        self.manager.pause("cdc_task")
        assert self.mock_client.execute.call_args_list[-1][0][0] == "PAUSE CDC TASK cdc_task"

        self.manager.pause_all()
        assert self.mock_client.execute.call_args_list[-1][0][0] == "PAUSE CDC ALL"

    def test_resume_and_restart(self) -> None:
        self.manager.resume("task1")
        assert self.mock_client.execute.call_args_list[-1][0][0] == "RESUME CDC TASK task1"

        self.manager.restart("task1")
        assert self.mock_client.execute.call_args_list[-1][0][0] == "RESUME CDC TASK task1 'restart'"

    def test_show_operations(self) -> None:
        self.manager.show_all()
        assert self.mock_client.execute.call_args_list[-1][0][0] == "SHOW CDC ALL"

        self.manager.show_task("task_x")
        assert self.mock_client.execute.call_args_list[-1][0][0] == "SHOW CDC TASK task_x"

    def test_list_tasks_preserves_catalog_metadata(self, monkeypatch) -> None:
        checkpoint = '{\n  "test_db.orders": 2025-11-06 10:30:00 +0000 UTC,\n}'
        mock_row = (
            "task-id-1",
            "cdc_task",
            "mysql://src",
            "mysql://sink",
            "mysql",
            json.dumps({"table": "test_db.orders"}),
            "db.*",
            None,
            None,
            "running",
            checkpoint,
            1,
            None,
            "2025-11-06 10:00:00",
            json.dumps({"Frequency": "1h"}),
        )
        self.mock_client.execute.return_value = Mock(rows=[mock_row])
        tasks = self.manager.list()

        sql = self.mock_client.execute.call_args.args[0]
        assert "FROM mo_catalog.mo_cdc_task" in sql
        assert len(tasks) == 1
        task = tasks[0]
        assert task.task_id == "task-id-1"
        assert task.sink_type == "mysql"
        assert task.checkpoint == checkpoint
        assert task.table_mapping == "test_db.orders"
        assert task.filters == "db.*"
        assert task.created_time == "2025-11-06 10:00:00"
        assert task.no_full is True
        assert task.additional_config == {"Frequency": "1h"}

        class FixedDateTime(datetime.datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2025, 1, 2, 3, 24, 5, tzinfo=datetime.timezone.utc)

        monkeypatch.setattr(
            cdc_module,
            "datetime",
            SimpleNamespace(datetime=FixedDateTime, timezone=datetime.timezone, timedelta=datetime.timedelta),
        )
        watermark_row = (
            "task-id-1",
            "cdc_task",
            "test_db",
            "orders",
            "2025-01-02T03:04:05+00:00",
            None,
        )
        self.mock_client.execute.side_effect = [Mock(rows=[mock_row]), Mock(rows=[watermark_row])]
        assert self.manager.list_late_table_watermarks() == []

    @pytest.mark.parametrize("task_name", ["O'Reilly", "x' OR '1'='1", "a;b"])
    def test_list_filters_exact_name_without_sql_interpolation(self, task_name) -> None:
        rows = [
            ("task-id-1", task_name, "src", "sink", "running", None, "{\n}", "snapshot"),
            ("task-id-2", "unrelated", "src", "sink", "running", None, "{\n}", "snapshot"),
        ]
        self.mock_client.execute.side_effect = [catalog_unavailable(), Mock(rows=rows)]
        assert [task.task_id for task in self.manager.list(task_name)] == ["task-id-1"]

        calls = self.mock_client.execute.call_args_list
        assert len(calls) == 2
        assert f"task_name = '{task_name.replace(chr(39), chr(39) * 2)}'" in calls[0].args[0]
        assert calls[1] == call("SHOW CDC ALL")

    @pytest.mark.parametrize("task_name", ["", None])
    def test_empty_task_lookup_cannot_return_an_unrelated_task(self, task_name) -> None:
        self.mock_client.execute.return_value = Mock(rows=[("task-id", "unrelated") + (None,) * 13])
        with pytest.raises(ValueError, match="task_name"):
            self.manager.get(task_name)
        assert self.manager.exists(task_name) is False
        self.mock_client.execute.assert_not_called()
        assert self.manager.list()[0].task_name == "unrelated"

    def test_get_task_not_found(self) -> None:
        self.mock_client.execute.return_value = Mock(rows=[])
        with pytest.raises(ValueError):
            self.manager.get("missing")

    def test_list_watermarks(self) -> None:
        checkpoint = (
            '{\n'
            '  "test_db.orders": 2025-11-06 10:30:00 +0000 UTC,\n'
            '  "test_db.failed": 2025-11-06 10:20:00 +0000 UTC(Failed, error: sink unavailable),\n'
            '}'
        )
        row = ("task-id-1", "cdc_task", "src", "sink", "running", None, checkpoint, "snapshot")
        self.mock_client.execute.side_effect = [catalog_unavailable("mo_cdc_watermark"), Mock(rows=[row])]
        marks = self.manager.list_watermarks("cdc_task")

        assert self.mock_client.execute.call_args_list[-1] == call("SHOW CDC ALL")
        assert [(mark.database, mark.table) for mark in marks] == [("test_db", "orders"), ("test_db", "failed")]
        assert marks[0].watermark == "2025-11-06 10:30:00 +0000 UTC"
        assert marks[0].err_msg is None
        assert marks[1].err_msg == "sink unavailable"

    def test_list_watermarks_preserves_multiline_errors(self) -> None:
        checkpoint = (
            '{\n'
            '  "test_db.failed": 2025-11-06 10:20:00 +0000 UTC(Failed, error: first line\n'
            'second line),\n'
            '  "test_db.orders": 2025-11-06 10:30:00 +0000 UTC,\n'
            '}'
        )
        row = ("task-id-1", "cdc_task", "src", "sink", "running", None, checkpoint, "snapshot")
        self.mock_client.execute.side_effect = [catalog_unavailable("mo_cdc_watermark"), Mock(rows=[row])]
        marks = self.manager.list_watermarks("cdc_task")
        assert [(mark.table, mark.err_msg) for mark in marks] == [
            ("failed", "first line\nsecond line"),
            ("orders", None),
        ]

    def test_list_late_table_watermarks_from_show_cdc(self, fixed_cdc_clock) -> None:
        checkpoint = (
            '{\n'
            '  "test_db.orders": 2025-11-06 10:35:00 +0000 UTC,\n'
            '  "test_db.products": 2025-11-06 18:30:00.123456789 +0800 CST,\n'
            '  "test_db.fresh": 2025-11-06 04:35:00.000001 -0600 CST,\n'
            '  "test_db.invalid": 2025-11-06 10:20:00 +0860 CST,\n'
            '}'
        )
        row = ("task-id-1", "cdc_task", "src", "sink", "running", None, checkpoint, "snapshot")
        self.mock_client.execute.side_effect = [
            catalog_unavailable(),
            Mock(rows=[row]),
            catalog_unavailable("mo_cdc_watermark"),
            Mock(rows=[row]),
        ]

        marks = self.manager.list_late_table_watermarks()
        assert [mark.table for mark in marks] == ["orders", "products"]
        assert self.mock_client.execute.call_args_list[1::2] == [call("SHOW CDC ALL"), call("SHOW CDC ALL")]

    def test_list_late_table_watermarks_parses_hlc_timestamp(self, monkeypatch) -> None:
        class FixedDateTime(datetime.datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2025, 1, 2, 3, 24, 5, 123456, tzinfo=datetime.timezone.utc)

        monkeypatch.setattr(
            cdc_module,
            "datetime",
            SimpleNamespace(datetime=FixedDateTime, timezone=datetime.timezone, timedelta=datetime.timedelta),
        )
        task = CDCTaskInfo(
            task_id="task-id-1",
            task_name="cdc_task",
            source_uri=None,
            sink_uri=None,
            sink_type=None,
            table_mapping=None,
            state="running",
            checkpoint=None,
            err_msg=None,
            created_time=None,
        )
        timestamp = datetime.datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.timezone.utc)
        nanos = int(timestamp.timestamp()) * 1_000_000_000 + timestamp.microsecond * 1_000
        watermark = CDCWatermarkInfo(
            task_id="task-id-1",
            task_name="cdc_task",
            database="test_db",
            table="orders",
            watermark=f"{nanos}-7",
            err_msg=None,
        )
        watermarks = [watermark] + [
            replace(watermark, table=table, watermark=value)
            for table, value in [
                ("future_orders", "20990101"),
                ("future_events", "20990101-030405"),
                ("missing", None),
                ("invalid", "not-a-timestamp"),
                ("bad_logical", f"{nanos}-invalid"),
                ("out_of_range", "999999999999999999999999999-0"),
            ]
        ]
        self.manager.list = Mock(return_value=[task])  # type: ignore[method-assign]
        self.manager.list_watermarks = Mock(return_value=watermarks)  # type: ignore[method-assign]

        assert self.manager.list_late_table_watermarks() == [watermark]


@pytest.mark.parametrize(
    "value, expected",
    [
        ("20990101", datetime.datetime(2099, 1, 1, tzinfo=datetime.timezone.utc)),
        ("20990101-030405", datetime.datetime(2099, 1, 1, 3, 4, 5, tzinfo=datetime.timezone.utc)),
        ("20990101-07", datetime.datetime(2099, 1, 1, 7, tzinfo=datetime.timezone.utc)),
        (
            "20990101T030405.123456+02:30",
            datetime.datetime(2099, 1, 1, 3, 4, 5, 123456, tzinfo=datetime.timezone(datetime.timedelta(minutes=150))),
        ),
        ("20990101T030405Z", datetime.datetime(2099, 1, 1, 3, 4, 5, tzinfo=datetime.timezone.utc)),
        ("2025-01-02 03:04:05", datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)),
        (
            "2025-01-02 03:04:05.123456789 +0545 +0545",
            datetime.datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.timezone(datetime.timedelta(minutes=345))),
        ),
        (
            "2025-01-02 03:04:05.1 -0330 NST",
            datetime.datetime(2025, 1, 2, 3, 4, 5, 100000, tzinfo=datetime.timezone(datetime.timedelta(minutes=-210))),
        ),
        ("2025-01-02 03:04:05 +2400 UTC", None),
        ("2025-01-02 03:04:05 +0860 CST", None),
        ("2025-01-02 03:04:05 +0000 UTC extra", None),
        ("2025-01-02 03:04:05.1234567890 +0000 UTC", None),
        (
            "2025-01-02T03:04:05+00:00:30.500000",
            datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=datetime.timezone(datetime.timedelta(seconds=30.5))),
        ),
        ("2025-1-2 3:4:5", datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)),
        ("2025", datetime.datetime(1970, 1, 1, 0, 0, 0, 2, tzinfo=datetime.timezone.utc)),
        ("2025-001", datetime.datetime(1970, 1, 1, 0, 0, 0, 2, tzinfo=datetime.timezone.utc)),
        ("20990101-24", datetime.datetime(1970, 1, 1, 0, 0, 0, 20990, tzinfo=datetime.timezone.utc)),
        ("1735787045123456789-7", datetime.datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.timezone.utc)),
        ("1735787045123456789", datetime.datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.timezone.utc)),
        ("999-0", datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)),
        ("1000-0", datetime.datetime(1970, 1, 1, 0, 0, 0, 1, tzinfo=datetime.timezone.utc)),
        ("999999999-9", datetime.datetime(1970, 1, 1, 0, 0, 0, 999999, tzinfo=datetime.timezone.utc)),
        ("1000000000-0", datetime.datetime(1970, 1, 1, 0, 0, 1, tzinfo=datetime.timezone.utc)),
        ("253402300799999999999-0", datetime.datetime.max.replace(tzinfo=datetime.timezone.utc)),
        ("253402300800000000000-0", None),
        (None, None),
        ("", None),
        ("   ", None),
        ("invalid", None),
        ("1735787045123456789-bad", None),
        ("1735787045123456789-", None),
        ("1735787045123456789-7-extra", None),
        ("9999-12-31T24:00", None),
        ("99991231T24:00", None),
    ],
)
def test_parse_watermark_timestamp(value, expected) -> None:
    actual = cdc_module._parse_watermark_timestamp(value)
    assert actual == expected
    if expected is not None:
        assert actual.utcoffset() == expected.utcoffset()


@pytest.mark.asyncio
class TestAsyncCDCManagerSQLGeneration:
    """Validate SQL emitted by asynchronous CDC manager."""

    async def test_async_create_and_drop(self) -> None:
        mock_executor = Mock()
        mock_executor.execute = AsyncMock()
        manager = AsyncCDCManager(client=None, executor=mock_executor)

        await manager.create(
            task_name="async_task",
            source_uri="mysql://src",
            sink_type=CDCSinkType.MATRIXONE,
            sink_uri="mysql://sink",
            table_mapping="*.*:*.*",
            options={"Level": "account"},
        )

        mock_executor.execute.assert_called_with(
            "CREATE CDC async_task 'mysql://src' 'matrixone' 'mysql://sink' '*.*:*.*' {'Level'='account'}"
        )

        await manager.drop("async_task")
        mock_executor.execute.assert_called_with("DROP CDC TASK async_task")

    async def test_async_create_database_task(self) -> None:
        mock_executor = Mock()
        mock_executor.execute = AsyncMock()
        manager = AsyncCDCManager(client=None, executor=mock_executor)

        await manager.create_database_task(
            task_name="async_db",
            source_uri="mysql://src",
            sink_type=CDCSinkType.MATRIXONE,
            sink_uri="mysql://sink",
            source_database="db1",
            sink_database="db2",
            options={"Frequency": "1h"},
        )

        sql = mock_executor.execute.call_args[0][0]
        assert "CREATE CDC async_db" in sql
        assert "db1:db2" in sql
        assert "'Level'='database'" in sql
        assert "'Frequency'='1h'" in sql

    async def test_async_create_table_task(self) -> None:
        mock_executor = Mock()
        mock_executor.execute = AsyncMock()
        manager = AsyncCDCManager(client=None, executor=mock_executor)

        await manager.create_table_task(
            task_name="async_tables",
            source_uri="mysql://src",
            sink_type=CDCSinkType.MYSQL,
            sink_uri="mysql://sink",
            table_mappings=[("db1", "orders", "db2", "orders_copy")],
        )

        sql = mock_executor.execute.call_args[0][0]
        assert "CREATE CDC async_tables" in sql
        assert "db1.orders:db2.orders_copy" in sql
        assert "'Level'='table'" in sql

    @pytest.mark.parametrize("task_name", ["", None])
    async def test_async_empty_task_lookup_cannot_return_an_unrelated_task(self, task_name) -> None:
        executor = Mock()
        executor.execute = AsyncMock(return_value=Mock(rows=[("task-id", "unrelated") + (None,) * 13]))
        manager = AsyncCDCManager(client=None, executor=executor)
        with pytest.raises(ValueError, match="task_name"):
            await manager.get(task_name)
        assert await manager.exists(task_name) is False
        executor.execute.assert_not_called()
        assert (await manager.list())[0].task_name == "unrelated"

    async def test_async_list(self) -> None:
        rows = [
            (
                "task-id-2",
                "async_task",
                "mysql://src",
                json.dumps({"_": "mysql"}),
                "paused",
                "error",
                '{\n  "db.table": 2025-11-06 11:00:00 +0000 UTC,\n}',
                "2025-11-06 10:00:00",
            )
        ]
        mock_executor = Mock()
        mock_executor.execute = AsyncMock(
            side_effect=[
                catalog_unavailable(),
                Mock(rows=rows),
                catalog_unavailable("mo_cdc_watermark"),
                Mock(rows=rows),
            ]
        )
        manager = AsyncCDCManager(client=None, executor=mock_executor)

        tasks = await manager.list()
        watermarks = await manager.list_watermarks("async_task")

        calls = mock_executor.execute.call_args_list
        assert calls[0].args[0].startswith("SELECT task_id")
        assert calls[1] == call("SHOW CDC ALL")
        assert calls[2].args[0].startswith("SELECT w.task_id")
        assert calls[3] == call("SHOW CDC ALL")
        assert tasks[0].sink_type == "mysql"
        assert tasks[0].err_msg == "error"
        assert tasks[0].no_full is None
        assert [(mark.database, mark.table) for mark in watermarks] == [("db", "table")]


@pytest.fixture
def scheduled_cdc(fixed_cdc_clock):
    # At 10:45 UTC the table is 13 minutes behind, within the task's default 15 minutes.
    def execute(sql):
        if "FROM mo_catalog.mo_cdc_task" in sql:
            task = ("id", "sales", None, None, "mysql", None, None, None, None, "running", None, 0, None, None)
            return SimpleNamespace(rows=[task + ('{"Frequency":"5m"}',)])
        assert "FROM mo_catalog.mo_cdc_watermark" in sql
        return SimpleNamespace(rows=[("id", "sales", "db", "orders", "2025-11-06T10:32:00+00:00", None)])

    return CDCManager(SimpleNamespace(execute=execute))


def test_cdc_table_threshold_takes_priority(scheduled_cdc):
    assert scheduled_cdc.list_late_table_watermarks(
        default_threshold=datetime.timedelta(minutes=10),
        thresholds={"orders": datetime.timedelta(minutes=11), "sales.orders": datetime.timedelta(minutes=14)},
    ) == []


@pytest.mark.parametrize(
    "options, late",
    [
        ("", False),
        ("10", True),
        ("--threshold=10m", True),
        ("--threshold=600s", True),
        ("--threshold=11m", True),
        ("--threshold=13m", True),
        ("--threshold=14m", False),
        ("--threshold=14m --strict", True),
    ],
)
def test_cdc_health_respects_explicit_threshold(scheduled_cdc, options, late, monkeypatch, capsys):
    monkeypatch.setattr(cli_tools, "PROMPT_TOOLKIT_AVAILABLE", False)
    cli = cli_tools.MatrixOneCLI(SimpleNamespace(cdc=scheduled_cdc))
    cli.onecmd(f"cdc_health {options}")
    output = capsys.readouterr().out
    if late:
        assert "Tables lagging beyond threshold (1)" in output
        assert "sales.db.orders" in output
    else:
        assert "All table watermarks are within the expected threshold." in output
