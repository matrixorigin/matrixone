# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

def native_execute(client, sql):
    """Independent native control bypasses SDK listeners and never retries."""
    raw = client.get_sqlalchemy_engine().raw_connection()
    try:
        cursor = raw.cursor()
        try:
            cursor.execute(sql)
            return cursor.fetchall()
        finally:
            cursor.close()
    finally:
        try:
            raw.rollback()
        finally:
            raw.close()
