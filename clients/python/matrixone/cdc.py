# Copyright 2021 - 2022 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""MatrixOne Change Data Capture (CDC) client helpers.

The module exposes synchronous :class:`CDCManager` and asynchronous
:class:`AsyncCDCManager` helpers that wrap common CDC SQL commands and convert
result sets into typed data classes.  Each manager only requires a connected
MatrixOne client (or session) and takes care of building the appropriate SQL
statements.

Both helpers are reused by the ``mo-diag`` tooling to provide CDC management in
interactive shells (``cdc_task``, ``cdc_create`` and friends) as well as the
non-interactive ``mo-diag cdc`` command family.  Updating the helpers therefore
automatically benefits the CLI experience and vice versa.

Typical usage::

    from matrixone import Client
    from matrixone.cdc import CDCManager

    client = Client()
    client.connect(host="127.0.0.1", port=6001, user="root", password="111", database="test")

    cdc = CDCManager(client)
    task = cdc.create_table_task(
        task_name="orders_sync",
        source_uri="mysql://sys#root:111@127.0.0.1:6001",
        sink_type="matrixone",
        sink_uri="mysql://sys#root:111@127.0.0.1:6001",
        table_mappings=[("sales", "orders", "backup", "orders")],
        options={"Frequency": "1h"},
    )
    # ... pause/resume/list/drop as required ...
    cdc.drop(task.task_name)

Refer to ``examples/example_31_cdc_operations.py`` for a more complete
end-to-end lifecycle demonstration.
"""

from __future__ import annotations

import datetime
import json
import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Iterable, List, Optional, Sequence
from urllib.parse import quote

from dateutil.parser import isoparse

from .exceptions import QueryError
from ._sql_literals import sql_literal, sql_object_name, sql_string_token
from ._utils import require_non_empty, rows_from_result


class CDCSinkType(str, Enum):
    """Supported CDC sink types."""

    MYSQL = "mysql"
    MATRIXONE = "matrixone"

    def __str__(self) -> str:  # pragma: no cover - str(Enum)
        return self.value


def build_mysql_uri(host: str, port: int, user: str, password: str = "", account: Optional[str] = None) -> str:
    """Construct a CDC-friendly MySQL URI.

    Parameters
    ----------
    host:
        Hostname or IP address of the MatrixOne/MySQL endpoint.
    port:
        TCP port number.  Must be supplied as an integer.
    user:
        Login username.
    password:
        Optional password.  Defaults to the empty string which generates a
        trailing ``":"`` segment in the authority portion of the URI.
    account:
        Optional MatrixOne account name.  When provided, the URI is rendered in
        ``account#user`` form which is required for cross-account CDC tasks.

    Returns
    -------
    str
        A URI compatible with MatrixOne CDC ``CREATE CDC`` statements.

    Examples
    --------
    >>> build_mysql_uri(host="127.0.0.1", port=6001, user="root", password="111")
    'mysql://root:111@127.0.0.1:6001'
    >>> build_mysql_uri("127.0.0.1", 6001, user="admin", password="pwd", account="demo")
    'mysql://demo#admin:pwd@127.0.0.1:6001'
    """

    if not host:
        raise ValueError("host is required")
    if port is None:
        raise ValueError("port is required")
    if not isinstance(port, int):
        raise ValueError("port must be an integer")
    if not user:
        raise ValueError("user is required")

    identity = f"{account}#{user}" if account else user
    # The server splits credentials at the last colon and URL-decodes them.
    identity = quote(identity, safe=":#")
    password = quote(password or "", safe="")
    return f"mysql://{identity}:{password}@{host}:{port}"


_FREQUENCY_PATTERN = re.compile(r"^(?P<value>\d+)(?P<unit>ms|s|m|h)$", re.IGNORECASE)


def _parse_frequency_to_timedelta(value: str) -> datetime.timedelta:
    match = _FREQUENCY_PATTERN.match(value.strip())
    if not match:
        raise ValueError(f"Unsupported frequency value: {value!r}")
    amount = int(match.group("value"))
    unit = match.group("unit").lower()
    if unit == "ms":
        return datetime.timedelta(milliseconds=amount)
    if unit == "s":
        return datetime.timedelta(seconds=amount)
    if unit == "m":
        return datetime.timedelta(minutes=amount)
    if unit == "h":
        return datetime.timedelta(hours=amount)
    raise ValueError(f"Unsupported frequency unit: {unit}")


def _parse_watermark_timestamp(value: Optional[str]) -> Optional[datetime.datetime]:
    if not value:
        return None
    value = value.strip()

    # SHOW CDC uses Go Time.String(). The numeric offset is authoritative;
    # abbreviations such as CST alone cannot identify a time zone.
    shown = re.fullmatch(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))? ([+-]\d{4}) \S+", value)
    if shown:
        stamp, fraction, offset = shown.groups()
        micros = (fraction or "0")[:6]
        try:
            return datetime.datetime.strptime(f"{stamp}.{micros} {offset}", "%Y-%m-%d %H:%M:%S.%f %z")
        except ValueError:
            return None

    dt: Optional[datetime.datetime] = None
    for candidate in (value, value.replace(" ", "T")):
        try:
            dt = datetime.datetime.fromisoformat(candidate)
            break
        except ValueError:
            dt = None
    if dt is None:
        try:
            iso_dt = isoparse(value)
        except (ValueError, OverflowError):
            pass
        else:
            # Older Python versions reject basic ISO forms. Admit only a
            # complete calendar date, not reduced/ordinal forms that overlap
            # numeric HLC values, or a normalized next-day 24:00 value.
            calendar_date = iso_dt.date().isoformat()
            if value.startswith((calendar_date, calendar_date.replace("-", ""))):
                dt = iso_dt
    if dt is None:
        hlc_match = re.fullmatch(r"(?P<physical>\d+)-\d+", value)
        raw_nanos = hlc_match.group("physical") if hlc_match else value
        if raw_nanos.isdigit():
            try:
                seconds, remaining_nanos = divmod(int(raw_nanos), 1_000_000_000)
                return datetime.datetime.fromtimestamp(seconds, tz=datetime.timezone.utc) + datetime.timedelta(
                    microseconds=remaining_nanos // 1_000
                )
            except (OSError, ValueError, OverflowError):
                return None

        formats = (
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M:%S.%f",
            "%Y-%m-%d %H:%M:%S%z",
            "%Y-%m-%d %H:%M:%S.%f%z",
        )
        for fmt in formats:
            try:
                dt = datetime.datetime.strptime(value, fmt)
                break
            except ValueError:
                continue
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt


@dataclass
class CDCTaskInfo:
    """High-level CDC task metadata returned by manager helper methods."""

    task_id: Optional[str]
    task_name: str
    source_uri: Optional[str]
    sink_uri: Optional[str]
    sink_type: Optional[str]
    table_mapping: Optional[str]
    state: Optional[str]
    checkpoint: Optional[Any]
    err_msg: Optional[str]
    created_time: Optional[Any]
    no_full: Optional[bool] = None
    filters: Optional[str] = None
    additional_config: Optional[Dict[str, Any]] = None
    raw_row: Optional[Sequence[Any]] = field(default=None, repr=False)


@dataclass
class CDCWatermarkInfo:
    """Per-table CDC watermark information."""

    task_id: str
    task_name: Optional[str]
    database: Optional[str]
    table: Optional[str]
    watermark: Optional[str]
    err_msg: Optional[str]
    raw_row: Optional[Sequence[Any]] = field(default=None, repr=False)


def _endpoint(value):
    """Read SHOW CDC hex JSON and catalog JSON without exposing stored credentials."""
    if not isinstance(value, str):
        return value, None
    if value.startswith("mysql://"):
        return re.sub(r"^mysql://([^:@]+):.*@", r"mysql://\1:******@", value), None
    try:
        info = json.loads(value if value.lstrip().startswith("{") else bytes.fromhex(value))
    except ValueError:
        return value, None
    if not isinstance(info, dict):
        return value, None
    kind = info.get("_") or info.get("sink_type")
    user, host, port = info.get("user"), info.get("ip"), info.get("port")
    if isinstance(user, str) and user and isinstance(host, str) and host and isinstance(port, int) and port:
        user = quote(user, safe=":#")
        return f"mysql://{user}:******@{host}:{port}", kind
    return value, kind


class BaseCDCManager:
    """Shared SQL builders and helpers for CDC managers.

    The base class is primarily an implementation detail – it exposes utility
    methods for constructing CDC SQL statements and parsing result sets.  Most
    applications should interact with :class:`CDCManager` or
    :class:`AsyncCDCManager` instead of instantiating this class directly.
    """

    def __init__(self, client):
        self.client = client

    def _build_create_sql(
        self,
        task_name: str,
        source_uri: str,
        sink_type: CDCSinkType | str,
        sink_uri: str,
        table_mapping: str,
        options: Optional[Dict[str, Any]] = None,
    ) -> str:
        # Released servers accept these identifiers at creation but cannot
        # reliably look them up for subsequent SHOW / DROP operations.
        if isinstance(task_name, str) and "'" in task_name:
            raise ValueError("CDC task names cannot contain an apostrophe")
        sql_parts = [
            "CREATE CDC",
            sql_object_name(task_name),
            sql_string_token(source_uri, context='CDC'),
            sql_string_token(str(sink_type), context='CDC'),
            sql_string_token(sink_uri, context='CDC'),
            sql_string_token(table_mapping, context='CDC'),
        ]

        options_sql = self._build_options(options)
        if options_sql:
            sql_parts.append(options_sql)

        return " ".join(sql_parts)

    def _build_drop_sql(self, task_name: Optional[str] = None, all_tasks: bool = False) -> str:
        if all_tasks:
            return "DROP CDC ALL"
        if not task_name:
            raise ValueError("task_name is required when all_tasks is False")
        return f"DROP CDC TASK {sql_object_name(task_name)}"

    def _build_pause_sql(self, task_name: Optional[str] = None, all_tasks: bool = False) -> str:
        if all_tasks:
            return "PAUSE CDC ALL"
        if not task_name:
            raise ValueError("task_name is required when all_tasks is False")
        return f"PAUSE CDC TASK {sql_object_name(task_name)}"

    def _build_resume_sql(self, task_name: str, restart: bool = False) -> str:
        if not task_name:
            raise ValueError("task_name is required")
        if restart:
            return f"RESUME CDC TASK {sql_object_name(task_name)} 'restart'"
        return f"RESUME CDC TASK {sql_object_name(task_name)}"

    @staticmethod
    def _build_show_all_sql() -> str:
        return "SHOW CDC ALL"

    @staticmethod
    def _build_show_task_sql(task_name: str) -> str:
        if not task_name:
            raise ValueError("task_name is required")
        return f"SHOW CDC TASK {sql_object_name(task_name)}"

    @classmethod
    def _build_list_sql(cls) -> str:
        """Read through the tenant-aware CDC interface, not catalog tables."""
        return cls._build_show_all_sql()

    @staticmethod
    def _build_select_tasks_sql(task_name: Optional[str] = None) -> str:
        base_sql = (
            "SELECT task_id, task_name, source_uri, sink_uri, sink_type, tables, filters, "
            "start_ts, end_ts, state, checkpoint, no_full, err_msg, task_create_time, additional_config "
            "FROM mo_catalog.mo_cdc_task "
            "WHERE account_id = current_account_id()"
        )
        if task_name:
            base_sql += f" AND task_name = {sql_literal(task_name.lower())}"
        return base_sql

    @staticmethod
    def _build_select_watermarks_sql(task_name: Optional[str] = None) -> str:
        base_sql = (
            "SELECT w.task_id, t.task_name, w.db_name, w.table_name, w.watermark, w.err_msg "
            "FROM mo_catalog.mo_cdc_watermark w "
            "JOIN mo_catalog.mo_cdc_task t ON w.task_id = t.task_id "
            "WHERE w.account_id = current_account_id()"
        )
        if task_name:
            base_sql += f" AND t.task_name = {sql_literal(task_name.lower())}"
        return base_sql

    #: Catalog relations read directly by the manager. A tenant that cannot see
    #: them falls back to the ``SHOW CDC`` interface instead of failing.
    _CDC_MISSING_TABLE = re.compile(
        r"no\s+such\s+table\s*:?\s*['\"]?(?:[\w$]+\.)?(?:mo_cdc_task|mo_cdc_watermark)"
        r"|(?:[\w$]+\.)?(?:mo_cdc_task|mo_cdc_watermark)['\"]?\s+"
        r"(?:does\s+not\s+exist|doesn't\s+exist)",
        re.IGNORECASE,
    )

    @staticmethod
    def _catalog_unavailable(error: QueryError) -> bool:
        """Recognize only CDC catalog visibility errors, not arbitrary query failures.

        MatrixOne reports an invisible catalog relation as parser error ``1064``
        (``SQL parser error: table "mo_cdc_task" does not exist``), while
        MySQL-compatible servers report ``1146``. Privilege failures surface as
        ``1044``/``1045``. Any other error propagates, so a genuine defect can
        never be silently downgraded to the ``SHOW CDC`` fallback.
        """
        errno = getattr(error, 'errno', None)
        if errno in (1044, 1045):
            # These statements only touch the CDC catalog, so a privilege error
            # here is exactly the visibility failure this fallback exists for.
            return True
        if errno is not None and errno not in (1064, 1146, 20403):
            return False
        return BaseCDCManager._CDC_MISSING_TABLE.search(str(error)) is not None

    @staticmethod
    def _normalise_table_mappings(table_mappings) -> str:
        """Normalise Python structures into CDC table mapping strings."""

        if table_mappings is None:
            raise ValueError("table_mappings cannot be None")

        if isinstance(table_mappings, str):
            return table_mappings

        parts = []
        if isinstance(table_mappings, dict):
            for src, dest in table_mappings.items():
                parts.append(f"{src}:{dest}")
        else:
            for item in table_mappings:
                if isinstance(item, str):
                    parts.append(item)
                    continue

                if not isinstance(item, (list, tuple)):
                    raise ValueError(f"Unsupported table mapping entry: {item!r}")

                if len(item) == 2:
                    src, dest = item
                    if "." in src and "." in dest:
                        parts.append(f"{src}:{dest}")
                    else:
                        src_db, src_table = src, dest
                        parts.append(f"{src_db}.{src_table}:{src_db}.{src_table}")
                elif len(item) == 3:
                    src_db, src_table, sink_table = item
                    parts.append(f"{src_db}.{src_table}:{src_db}.{sink_table}")
                elif len(item) == 4:
                    src_db, src_table, sink_db, sink_table = item
                    parts.append(f"{src_db}.{src_table}:{sink_db}.{sink_table}")
                else:
                    raise ValueError(f"Unsupported table mapping tuple: {item!r}")

        if not parts:
            raise ValueError("table_mappings cannot be empty")
        return ",".join(parts)

    @staticmethod
    def _prepare_options(options: Optional[Dict[str, Any]], level: Optional[str] = None) -> Dict[str, Any]:
        """Copy and normalise options, enforcing Level when provided."""

        prepared = dict(options or {})
        if level:
            existing = prepared.get("Level")
            if existing is not None and str(existing).lower() != level.lower():
                raise ValueError(f"Level option mismatch: expected '{level}', got '{existing}'")
            prepared.setdefault("Level", level)
        return prepared

    def _build_options(self, options: Optional[Dict[str, Any]]) -> Optional[str]:
        if not options:
            return None

        option_pairs = []
        for key, value in options.items():
            key_str = str(key)
            if isinstance(value, bool):
                value_str = "true" if value else "false"
            else:
                value_str = str(value)
            option_pairs.append(
                sql_string_token(key_str, context='CDC') + '=' + sql_string_token(value_str, context='CDC')
            )

        return "{" + ", ".join(option_pairs) + "}"

    def _catalog_rows_to_tasks(self, rows: Iterable[Sequence[Any]]) -> List[CDCTaskInfo]:
        """Preserve the complete metadata contract for catalog-capable callers."""
        tasks: List[CDCTaskInfo] = []
        for row in rows or []:
            (
                task_id,
                task_name,
                source_uri,
                sink_uri,
                sink_type,
                tables,
                filters,
                start_ts,
                end_ts,
                state,
                checkpoint,
                no_full,
                err_msg,
                task_create_time,
                additional_config,
            ) = row

            table_mapping = None
            if tables:
                try:
                    parsed_tables = json.loads(tables)
                    table_mapping = parsed_tables.get("table") or tables if isinstance(parsed_tables, dict) else tables
                except (json.JSONDecodeError, TypeError):
                    table_mapping = tables

            parsed_additional = None
            if additional_config:
                try:
                    parsed = json.loads(additional_config)
                    if isinstance(parsed, dict):
                        parsed_additional = parsed
                except (json.JSONDecodeError, TypeError):
                    pass

            tasks.append(
                CDCTaskInfo(
                    task_id=task_id,
                    task_name=task_name,
                    source_uri=_endpoint(source_uri)[0],
                    sink_uri=_endpoint(sink_uri)[0],
                    sink_type=sink_type,
                    table_mapping=table_mapping,
                    state=state,
                    checkpoint=checkpoint,
                    err_msg=err_msg,
                    created_time=task_create_time,
                    no_full=bool(no_full) if no_full is not None else None,
                    filters=filters,
                    additional_config=parsed_additional,
                    raw_row=row,
                )
            )
        return tasks

    def _catalog_rows_to_watermarks(self, rows: Iterable[Sequence[Any]]) -> List[CDCWatermarkInfo]:
        watermarks: List[CDCWatermarkInfo] = []
        for row in rows or []:
            task_id, task_name, db_name, table_name, watermark, err_msg = row
            watermarks.append(
                CDCWatermarkInfo(
                    task_id=task_id,
                    task_name=task_name,
                    database=db_name,
                    table=table_name,
                    watermark=watermark,
                    err_msg=err_msg,
                    raw_row=row,
                )
            )
        return watermarks

    def _rows_to_tasks(self, rows: Iterable[Sequence[Any]], task_name: Optional[str] = None) -> List[CDCTaskInfo]:
        """Convert the eight columns exposed by ``SHOW CDC``.

        The server intentionally exposes less metadata than its internal catalog.
        Fields outside that public contract remain ``None`` instead of requiring
        catalog privileges that ordinary tenants do not have.
        """
        key = task_name.lower() if task_name is not None else None
        tasks: List[CDCTaskInfo] = []
        for row in rows or []:
            task_id, name, source_uri, sink_uri, state, err_msg, checkpoint, snapshot_ts = row
            if key is not None and name.lower() != key:
                continue
            source_uri, _ = _endpoint(source_uri)
            sink_uri, sink_type = _endpoint(sink_uri)
            tasks.append(
                CDCTaskInfo(
                    task_id=task_id,
                    task_name=name,
                    source_uri=source_uri,
                    sink_uri=sink_uri,
                    sink_type=sink_type,
                    table_mapping=None,
                    state=state,
                    checkpoint=checkpoint,
                    err_msg=err_msg,
                    created_time=None,
                    raw_row=row,
                )
            )
        return tasks

    def _rows_to_watermarks(
        self, rows: Iterable[Sequence[Any]], task_name: Optional[str] = None, *, task_keys=None
    ) -> List[CDCWatermarkInfo]:
        watermarks: List[CDCWatermarkInfo] = []
        for task in self._rows_to_tasks(rows, task_name):
            # SHOW returns every task. Unrelated checkpoints may use a format
            # we cannot parse, so establish membership before decoding them.
            if task_keys is not None and (task.task_id, task.task_name) not in task_keys:
                continue
            for database, table, watermark, err_msg in self._parse_watermarks(task.checkpoint):
                values = (task.task_id, task.task_name, database, table, watermark, err_msg)
                watermarks.append(CDCWatermarkInfo(*values, raw_row=values))
        return watermarks

    @staticmethod
    def _parse_watermarks(checkpoint) -> List[tuple]:
        """Parse ``SHOW CDC`` watermarks, including multiline sink errors."""
        if not checkpoint:
            return []
        payload = str(checkpoint)
        # SHOW formats db.table verbatim, including embedded double quotes.
        entry_start = re.compile(r'(?m)^[ \t]*"(?P<qualified>[^\r\n]+?)":[ \t]*')
        entries = list(entry_start.finditer(payload))
        if not entries:
            if re.fullmatch(r'\s*\{\s*\}\s*', payload):
                return []
            raise ValueError("Invalid CDC watermark payload")
        closing = re.search(r'(?m)^\s*\}\s*$', payload)
        payload_end = closing.start() if closing else len(payload)
        parsed = []
        for index, entry in enumerate(entries):
            if entry.start() >= payload_end:
                break
            body_end = entries[index + 1].start() if index + 1 < len(entries) else payload_end
            body = payload[entry.end() : body_end].strip()
            if body.endswith(','):
                body = body[:-1].rstrip()
            match = re.fullmatch(
                r'(?P<watermark>.*?)(?:\(Failed, error:\s*(?P<error>.*)\))?',
                body,
                flags=re.DOTALL,
            )
            qualified = entry.group('qualified')
            if not match or not match.group('watermark') or '.' not in qualified:
                raise ValueError(f"Invalid CDC watermark entry for {qualified!r}")
            database, table = qualified.rsplit('.', 1)
            parsed.append((database, table, match.group('watermark'), match.group('error')))
        return parsed

    @staticmethod
    def _failing_tasks(tasks):
        return [task for task in tasks if task.err_msg]

    @staticmethod
    def _running_tasks(tasks):
        # Include both identifiers so a task recreated under the same name
        # cannot inherit the previous task's errors between the two reads.
        return {
            (task.task_id, task.task_name): task for task in tasks if not task.state or task.state.lower() == 'running'
        }

    @staticmethod
    def _stuck_tasks(running, watermarks):
        failures = {(mark.task_id, mark.task_name) for mark in watermarks if mark.err_msg}
        return [task for key, task in running.items() if key in failures]

    @staticmethod
    def _late_watermarks(tasks, watermarks, default_threshold, thresholds):
        tasks_by_key = {(task.task_id, task.task_name): task for task in tasks}
        thresholds = thresholds or {}
        now = datetime.datetime.now(datetime.timezone.utc)

        buffer = datetime.timedelta(minutes=10)

        def resolve_threshold(task: CDCTaskInfo, table: str) -> datetime.timedelta:
            keys = [f"{task.task_name}.{table}", table]
            for key in keys:
                if key in thresholds:
                    return thresholds[key]

            if default_threshold is not None:
                return default_threshold
            freq = (task.additional_config or {}).get("Frequency")
            if freq:
                try:
                    return _parse_frequency_to_timedelta(str(freq)) + buffer
                except ValueError:
                    pass
            return buffer

        late_watermarks: List[CDCWatermarkInfo] = []
        for mark in watermarks:
            task = tasks_by_key.get((mark.task_id, mark.task_name))
            if task is None:
                continue

            watermark_time = _parse_watermark_timestamp(mark.watermark)
            if watermark_time is None:
                continue
            threshold = resolve_threshold(task, mark.table or "")
            if now - watermark_time >= threshold:
                late_watermarks.append(mark)

        return late_watermarks


class CDCManager(BaseCDCManager):
    """Synchronous helper for managing MatrixOne CDC tasks.

        Parameters
        ----------
        client:
            A connected :class:`~matrixone.client.Client` (or session) used to
            execute CDC SQL statements. The manager does **not** open or close
            connections on your behalf.
        executor:
            Optional alternative executor object. When provided the executor must
            expose an ``execute(sql: str)`` method. This is primarily used by the
            SQLAlchemy integration where a session object is supplied.

        Notes
        -----
        All methods in :class:`CDCManager` return Python data classes or ``None``
        and never attempt to parse or coerce complex result sets. For advanced
        scenarios where raw cursor access is required, call
        :meth:`matrixone.client.Client.execute` directly.

    The helper also powers the CDC commands exposed by ``mo-diag`` (interactive
    ``cdc_*`` commands and the ``mo-diag cdc`` sub-commands), keeping scripted and
    manual workflows consistent.

        Examples
        --------
        >>> from matrixone import Client
        >>> from matrixone.cdc import CDCManager
        >>> client = Client()
        >>> client.connect(host="127.0.0.1", port=6001, user="root", password="111", database="test")
        >>> cdc = CDCManager(client)
        >>> task = cdc.create_table_task(
        ...     task_name="orders_sync",
        ...     source_uri="mysql://sys#root:111@127.0.0.1:6001",
        ...     sink_type="matrixone",
        ...     sink_uri="mysql://sys#root:111@127.0.0.1:6001",
        ...     table_mappings=[("sales", "orders", "backup", "orders")],
        ...     options={"Frequency": "1h"},
        ... )
        >>> cdc.pause(task.task_name)
        >>> cdc.resume(task.task_name)
        >>> cdc.drop(task.task_name)
    """

    def __init__(self, client, executor=None):
        super().__init__(client)
        self.executor = executor

    def _get_executor(self):
        return self.executor if self.executor else self.client

    def create(
        self,
        task_name: str,
        source_uri: str,
        sink_type: CDCSinkType | str,
        sink_uri: str,
        table_mapping: str,
        options: Optional[Dict[str, Any]] = None,
    ) -> CDCTaskInfo:
        """Create a CDC task from a raw table-mapping string.

        Parameters
        ----------
        task_name:
            Name of the CDC task. Must be unique within the account.
        source_uri:
            MatrixOne connection URI identifying the source cluster/account.
        sink_type:
            Target sink type. ``"mysql"`` and ``"matrixone"`` are supported.
        sink_uri:
            Connection URI for the target sink.
        table_mapping:
            Raw table mapping string (``source_db.table:sink_db.table``). Use
            :meth:`create_table_task` or :meth:`create_database_task` for
            higher-level helpers.
        options:
            Optional dictionary of ``CREATE CDC`` options. Boolean values are
            converted to ``true``/``false`` automatically.

        Returns
        -------
        CDCTaskInfo
            Lightweight descriptor describing the newly created task. Note that
            MatrixOne assigns task IDs asynchronously, therefore ``task_id`` in
            the returned object is always ``None``.

        Examples
        --------
        >>> cdc.create(
        ...     task_name="simple_sync",
        ...     source_uri="mysql://sys#root:111@127.0.0.1:6001",
        ...     sink_type="matrixone",
        ...     sink_uri="mysql://sys#root:111@127.0.0.1:6001",
        ...     table_mapping="sales.orders:backup.orders",
        ...     options={"NoFull": True},
        ... )
        """
        sql = self._build_create_sql(task_name, source_uri, sink_type, sink_uri, table_mapping, options)
        self._get_executor().execute(sql)
        return CDCTaskInfo(
            task_id=None,
            task_name=task_name,
            source_uri=source_uri,
            sink_uri=sink_uri,
            sink_type=sink_type,
            table_mapping=table_mapping,
            state=None,
            checkpoint=None,
            err_msg=None,
            created_time=None,
            additional_config=options,
        )

    def create_database_task(
        self,
        task_name: str,
        source_uri: str,
        sink_type: CDCSinkType | str,
        sink_uri: str,
        source_database: str,
        sink_database: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> CDCTaskInfo:
        """Create a CDC task that replicates an entire database.

        Parameters
        ----------
        task_name:
            Name of the CDC task.
        source_uri:
            MatrixOne URI of the source cluster/account.
        sink_type:
            CDC sink type (``"mysql"`` or ``"matrixone"``).
        sink_uri:
            Target connection URI.
        source_database:
            Name of the source database.
        sink_database:
            Optional sink database.  When omitted, the source database name is
            reused.
        options:
            Additional ``CREATE CDC`` options. The ``Level`` option is enforced
            to ``"database"``.

        Notes
        -----
        This helper is invoked by the interactive ``cdc_create`` command and by
        ``mo-diag cdc create`` when database-level replication is selected.

        Returns
        -------
        CDCTaskInfo
            Minimal descriptor of the created task.
        """

        target_database = sink_database or source_database
        prepared_options = self._prepare_options(options, level="database")
        mapping = f"{source_database}:{target_database}"
        return self.create(
            task_name=task_name,
            source_uri=source_uri,
            sink_type=sink_type,
            sink_uri=sink_uri,
            table_mapping=mapping,
            options=prepared_options,
        )

    def create_table_task(
        self,
        task_name: str,
        source_uri: str,
        sink_type: str,
        sink_uri: str,
        table_mappings,
        options: Optional[Dict[str, Any]] = None,
    ) -> CDCTaskInfo:
        """Create a CDC task for one or more tables.

        Parameters
        ----------
        task_name:
            Name of the CDC task.
        source_uri:
            MatrixOne URI of the source cluster/account.
        sink_type:
            CDC sink type (``"mysql"`` or ``"matrixone"``).
        sink_uri:
            Target connection URI.
        table_mappings:
            Table mapping specification expressed as

            * raw mapping string, e.g. ``"db1.t1:backup.t1"``;
            * sequence of mapping strings;
            * dictionary mapping source to sink tables;
            * sequence of tuples describing source/sink components (see
              :meth:`_normalise_table_mappings`).
        options:
            Additional ``CREATE CDC`` options. ``Level`` is enforced to
            ``"table"``.

        Notes
        -----
        This routine backs the ``cdc_create`` interactive helper and the
        ``mo-diag cdc create`` entry point when table-level replication is
        selected.

        Returns
        -------
        CDCTaskInfo
            Minimal descriptor of the created task.
        """

        mapping = self._normalise_table_mappings(table_mappings)
        prepared_options = self._prepare_options(options, level="table")
        return self.create(
            task_name=task_name,
            source_uri=source_uri,
            sink_type=sink_type,
            sink_uri=sink_uri,
            table_mapping=mapping,
            options=prepared_options,
        )

    def drop(self, task_name: str) -> None:
        """Drop a single CDC task.

        Issues ``DROP CDC TASK`` for the supplied task name. The interactive
        ``cdc_drop`` command and the ``mo-diag cdc drop`` entry point use this
        helper and layer user confirmations on top.
        """
        sql = self._build_drop_sql(task_name=task_name)
        self._get_executor().execute(sql)

    def drop_all(self) -> None:
        """Drop all CDC tasks owned by the current account."""
        sql = self._build_drop_sql(all_tasks=True)
        self._get_executor().execute(sql)

    def pause(self, task_name: str) -> None:
        """Pause a running CDC task."""
        sql = self._build_pause_sql(task_name=task_name)
        self._get_executor().execute(sql)

    def pause_all(self) -> None:
        """Pause every CDC task in the account."""
        sql = self._build_pause_sql(all_tasks=True)
        self._get_executor().execute(sql)

    def resume(self, task_name: str) -> None:
        """Resume a paused CDC task."""
        sql = self._build_resume_sql(task_name, restart=False)
        self._get_executor().execute(sql)

    def restart(self, task_name: str) -> None:
        """Restart a CDC task (pause + resume)."""
        sql = self._build_resume_sql(task_name, restart=True)
        self._get_executor().execute(sql)

    def show_all(self):
        """Execute ``SHOW CDC ALL`` and return the raw cursor/result."""
        sql = self._build_show_all_sql()
        return self._get_executor().execute(sql)

    def show_task(self, task_name: str):
        """Execute ``SHOW CDC TASK`` for a specific task."""
        sql = self._build_show_task_sql(task_name)
        return self._get_executor().execute(sql)

    def list(self, task_name: Optional[str] = None) -> List[CDCTaskInfo]:
        """Return complete task metadata, falling back to tenant-visible SHOW rows."""
        try:
            result = self._get_executor().execute(self._build_select_tasks_sql(task_name))
        except QueryError as error:
            if not self._catalog_unavailable(error):
                raise
        else:
            return self._catalog_rows_to_tasks(rows_from_result(result))
        result = self._get_executor().execute(self._build_list_sql())
        return self._rows_to_tasks(rows_from_result(result), task_name or None)

    def get(self, task_name: str) -> CDCTaskInfo:
        """Retrieve a single CDC task or raise :class:`ValueError`."""
        require_non_empty(task_name, "task_name")
        tasks = self.list(task_name)
        if not tasks:
            raise ValueError(f"CDC task '{task_name}' not found")
        return tasks[0]

    def exists(self, task_name: str) -> bool:
        """Return ``True`` when the task exists, ``False`` otherwise."""
        try:
            self.get(task_name)
            return True
        except ValueError:
            return False

    def list_watermarks(self, task_name: Optional[str] = None) -> List[CDCWatermarkInfo]:
        """Return structured catalog watermarks or tenant-visible SHOW watermarks."""
        return self._list_watermarks(task_name)

    def _list_watermarks(self, task_name=None, *, task_keys=None):
        try:
            result = self._get_executor().execute(self._build_select_watermarks_sql(task_name))
        except QueryError as error:
            if not self._catalog_unavailable(error):
                raise
        else:
            return self._catalog_rows_to_watermarks(rows_from_result(result))
        result = self._get_executor().execute(self._build_list_sql())
        return self._rows_to_watermarks(rows_from_result(result), task_name or None, task_keys=task_keys)

    # ------------------------------------------------------------------
    # Operational helpers
    # ------------------------------------------------------------------
    def list_failing_tasks(self) -> List[CDCTaskInfo]:
        """Return tasks with non-empty ``err_msg`` fields."""

        return self._failing_tasks(self.list())

    def list_stuck_tasks(self) -> List[CDCTaskInfo]:
        """Return running tasks whose tables report errors."""
        running = self._running_tasks(self.list())
        if not running:
            return []
        marks = self._list_watermarks(task_keys=running.keys())
        return self._stuck_tasks(running, marks)

    def list_late_table_watermarks(
        self,
        *,
        task_name: Optional[str] = None,
        default_threshold: Optional[datetime.timedelta] = None,
        thresholds: Optional[Dict[str, datetime.timedelta]] = None,
    ) -> List[CDCWatermarkInfo]:
        """Find tables whose watermarks lag behind their expected schedule.

        For each watermark the helper attempts to determine an acceptable lag
        threshold:

        * If ``thresholds`` contains an entry for ``task_name.table`` (or just
          ``table`` when ``task_name`` is not provided) that value is used.
        * An explicit default_threshold overrides the task frequency.
        * Otherwise allow the task frequency plus ten minutes, or ten
          minutes when no frequency can be determined.
        """

        return self._late_watermarks(
            self.list(task_name), self.list_watermarks(task_name), default_threshold, thresholds
        )


class AsyncCDCManager(BaseCDCManager):
    """Asynchronous CDC manager for MatrixOne.

    Task operations and health diagnostics mirror :class:`CDCManager`
    and are awaitable.
    """

    def __init__(self, client, executor=None):
        super().__init__(client)
        self.executor = executor

    def _get_executor(self):
        return self.executor if self.executor else self.client

    async def create(
        self,
        task_name: str,
        source_uri: str,
        sink_type: str,
        sink_uri: str,
        table_mapping: str,
        options: Optional[Dict[str, Any]] = None,
    ) -> CDCTaskInfo:
        sql = self._build_create_sql(task_name, source_uri, sink_type, sink_uri, table_mapping, options)
        await self._get_executor().execute(sql)
        return CDCTaskInfo(
            task_id=None,
            task_name=task_name,
            source_uri=source_uri,
            sink_uri=sink_uri,
            sink_type=sink_type,
            table_mapping=table_mapping,
            state=None,
            checkpoint=None,
            err_msg=None,
            created_time=None,
            additional_config=options,
        )

    async def create_database_task(
        self,
        task_name: str,
        source_uri: str,
        sink_type: str,
        sink_uri: str,
        source_database: str,
        sink_database: Optional[str] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> CDCTaskInfo:
        """Create a database-level CDC task asynchronously."""

        target_database = sink_database or source_database
        prepared_options = self._prepare_options(options, level="database")
        mapping = f"{source_database}:{target_database}"
        return await self.create(
            task_name=task_name,
            source_uri=source_uri,
            sink_type=sink_type,
            sink_uri=sink_uri,
            table_mapping=mapping,
            options=prepared_options,
        )

    async def create_table_task(
        self,
        task_name: str,
        source_uri: str,
        sink_type: str,
        sink_uri: str,
        table_mappings,
        options: Optional[Dict[str, Any]] = None,
    ) -> CDCTaskInfo:
        """Create a table-level CDC task asynchronously."""

        mapping = self._normalise_table_mappings(table_mappings)
        prepared_options = self._prepare_options(options, level="table")
        return await self.create(
            task_name=task_name,
            source_uri=source_uri,
            sink_type=sink_type,
            sink_uri=sink_uri,
            table_mapping=mapping,
            options=prepared_options,
        )

    async def drop(self, task_name: str) -> None:
        """Asynchronous variant of :meth:`CDCManager.drop`."""
        sql = self._build_drop_sql(task_name=task_name)
        await self._get_executor().execute(sql)

    async def drop_all(self) -> None:
        """Asynchronous variant of :meth:`CDCManager.drop_all`."""
        sql = self._build_drop_sql(all_tasks=True)
        await self._get_executor().execute(sql)

    async def pause(self, task_name: str) -> None:
        sql = self._build_pause_sql(task_name=task_name)
        await self._get_executor().execute(sql)

    async def pause_all(self) -> None:
        sql = self._build_pause_sql(all_tasks=True)
        await self._get_executor().execute(sql)

    async def resume(self, task_name: str) -> None:
        sql = self._build_resume_sql(task_name, restart=False)
        await self._get_executor().execute(sql)

    async def restart(self, task_name: str) -> None:
        sql = self._build_resume_sql(task_name, restart=True)
        await self._get_executor().execute(sql)

    async def show_all(self):
        sql = self._build_show_all_sql()
        return await self._get_executor().execute(sql)

    async def show_task(self, task_name: str):
        sql = self._build_show_task_sql(task_name)
        return await self._get_executor().execute(sql)

    async def list(self, task_name: Optional[str] = None) -> List[CDCTaskInfo]:
        try:
            result = await self._get_executor().execute(self._build_select_tasks_sql(task_name))
        except QueryError as error:
            if not self._catalog_unavailable(error):
                raise
        else:
            return self._catalog_rows_to_tasks(rows_from_result(result))
        result = await self._get_executor().execute(self._build_list_sql())
        return self._rows_to_tasks(rows_from_result(result), task_name or None)

    async def get(self, task_name: str) -> CDCTaskInfo:
        require_non_empty(task_name, "task_name")
        tasks = await self.list(task_name)
        if not tasks:
            raise ValueError(f"CDC task '{task_name}' not found")
        return tasks[0]

    async def exists(self, task_name: str) -> bool:
        try:
            await self.get(task_name)
            return True
        except ValueError:
            return False

    async def list_watermarks(self, task_name: Optional[str] = None) -> List[CDCWatermarkInfo]:
        """Return structured catalog watermarks or tenant-visible SHOW watermarks."""
        return await self._list_watermarks(task_name)

    async def _list_watermarks(self, task_name=None, *, task_keys=None):
        try:
            result = await self._get_executor().execute(self._build_select_watermarks_sql(task_name))
        except QueryError as error:
            if not self._catalog_unavailable(error):
                raise
        else:
            return self._catalog_rows_to_watermarks(rows_from_result(result))
        result = await self._get_executor().execute(self._build_list_sql())
        return self._rows_to_watermarks(rows_from_result(result), task_name or None, task_keys=task_keys)

    async def list_failing_tasks(self) -> List[CDCTaskInfo]:
        """Return tasks with non-empty error messages."""
        return self._failing_tasks(await self.list())

    async def list_stuck_tasks(self) -> List[CDCTaskInfo]:
        """Return running tasks whose tables report errors."""
        running = self._running_tasks(await self.list())
        if not running:
            return []
        marks = await self._list_watermarks(task_keys=running.keys())
        return self._stuck_tasks(running, marks)

    async def list_late_table_watermarks(
        self,
        *,
        task_name: Optional[str] = None,
        default_threshold: Optional[datetime.timedelta] = None,
        thresholds: Optional[Dict[str, datetime.timedelta]] = None,
    ) -> List[CDCWatermarkInfo]:
        """Apply the same per-table thresholds and frequency defaults as CDCManager."""
        return self._late_watermarks(
            await self.list(task_name), await self.list_watermarks(task_name), default_threshold, thresholds
        )
