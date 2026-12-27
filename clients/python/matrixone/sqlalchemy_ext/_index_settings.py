# Copyright 2026 Matrix Origin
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

"""Connection-scoped access to vector index settings."""

from contextlib import closing

from sqlalchemy import text


def decode_boolean_setting(value):
    if isinstance(value, bytes):
        value = value.decode('ascii')
    value = str(value).strip().lower()
    if value in ('1', 'on', 'true'):
        return True
    if value in ('0', 'off', 'false'):
        return False
    raise ValueError('Unrecognized server boolean setting: %r' % value)


def execute_setting(connection, sql: str):
    """Execute SQL safely, bypassing bind parameter parsing when possible."""
    if hasattr(connection, 'exec_driver_sql'):
        # Escape % to %% for pymysql's format string handling
        escaped_sql = sql.replace('%', '%%')
        return connection.exec_driver_sql(escaped_sql)
    else:
        return connection.execute(text(sql))


def fetch_setting(connection, sql: str):
    """Release the cursor before conversion or the next statement."""
    with closing(execute_setting(connection, sql)) as result:
        return result.fetchone()
