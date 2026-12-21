# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from matrixone.branch import BranchManager, AsyncBranchManager
from matrixone.exceptions import BranchError
from matrixone.sql_builder import MatrixOneSQLBuilder


@pytest.mark.parametrize('method', ['where_in', 'where_nin'])
@pytest.mark.parametrize('invalid', [None, 0, False, '12', '', b'', bytearray(b'1'), memoryview(b'1'), {}])
def test_invalid_membership_does_not_change_a_write(method, invalid):
    write = MatrixOneSQLBuilder().delete_from('records').where_eq('tenant', 7)
    before = write.build()
    with pytest.raises(TypeError):
        getattr(write, method)('id', invalid)
    assert write.build() == before


@pytest.mark.parametrize('method, empty', [('where_in', '1=0'), ('where_nin', '1=1')])
def test_membership_binds_generators_once(method, empty):
    def build():
        return MatrixOneSQLBuilder().select_all().from_table('records')

    assert getattr(build(), method)('id', iter([12, 13])).build() == getattr(build(), method)('id', [12, 13]).build()
    assert getattr(build(), method)('id', []).build()[0].endswith(empty)


@pytest.mark.parametrize(
    'write',
    [
        MatrixOneSQLBuilder().delete_from('archive').where_eq('id', 2),
        MatrixOneSQLBuilder().update('archive').set(n=5).where_eq('id', 2),
        MatrixOneSQLBuilder().insert_into('archive').values(id=2),
    ],
)
def test_projection_cannot_retarget_pending_write(write):
    before = write.build()
    clone = write.clone()
    for action in (
        clone.select_all,
        lambda: clone.select('id'),
        lambda: clone.from_table('items'),
        lambda: clone.add_vector_distance('v', [1]),
    ):
        with pytest.raises(ValueError, match='reset'):
            action()
        assert clone.build() == before
    assert clone.reset().select_all().from_table('items').build() == ('SELECT * FROM items', [])
    assert write.build() == before


@pytest.mark.asyncio
async def test_pick_validates_before_dispatch_and_uses_the_selected_executor():
    client = SimpleNamespace(_engine=object(), execute=Mock())
    for manager_cls, execute in [(BranchManager, Mock()), (AsyncBranchManager, AsyncMock())]:
        manager = manager_cls(client, executor=SimpleNamespace(execute=execute))

        async def pick(keys):
            result = manager.pick('db.src', 'db.dst', keys, 'accept')
            if manager_cls is AsyncBranchManager:
                await result

        for invalid in [None, [], '12', {}, [None], [(1, 2)], ['valid', 'a\x00b'], [r'c:\$dir']]:
            with pytest.raises(BranchError):
                await pick(invalid)
        for binary in (b"hello", bytearray(b"hello"), memoryview(b"hello")):
            with pytest.raises(BranchError, match="binary"):
                await pick(["valid", binary])
        execute.assert_not_called()
        await pick(iter([1, 2]))
        execute.assert_called_once_with("data branch pick db.src into db.dst keys(1, 2) when conflict accept")
        execute.reset_mock()
        await pick(iter([1, "O'Reilly"]))
        execute.assert_called_once_with("data branch pick db.src into db.dst keys(1, 'O''Reilly') when conflict accept")
        error = BranchError("executor rejected PICK")
        execute.side_effect = error
        with pytest.raises(BranchError) as caught:
            await pick([1])
        assert caught.value is error
        execute.side_effect = RuntimeError("server error")
        with pytest.raises(BranchError) as caught:
            await pick([1])
        assert caught.value.__cause__ is execute.side_effect
    client.execute.assert_not_called()


@pytest.mark.asyncio
async def test_pick_never_starts_or_commits_a_session_transaction():
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import Session

    client = SimpleNamespace(_engine=object())
    with Session() as session:
        manager = BranchManager(client, executor=session)
        with pytest.raises(BranchError, match='requires a client'):
            manager.pick('src', 'dst', ['1.119'])
        assert not session.in_transaction()
        with session.begin():
            with pytest.raises(BranchError, match='requires a client'):
                manager.pick('src', 'dst', [1])
            assert session.in_transaction()
    async with AsyncSession() as session:
        manager = AsyncBranchManager(client, executor=session)
        with pytest.raises(BranchError, match='requires a client'):
            await manager.pick('src', 'dst', ['1.119'])
        assert not session.in_transaction()
        async with session.begin():
            with pytest.raises(BranchError, match='requires a client'):
                await manager.pick('src', 'dst', [1])
            assert session.in_transaction()


def test_pick_preserves_native_literals_without_schema_lookup():
    from datetime import timedelta
    from decimal import Decimal
    from uuid import UUID

    execute = Mock()
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    key = UUID('01234567-89ab-cdef-0123-456789abcdef')
    manager.pick('src', 'dst', [Decimal('1.119'), '001', timedelta(hours=1000), key])
    execute.assert_called_once_with(
        f"data branch pick src into dst keys(1.119, '001', '1000:00:00', '{key}') when conflict skip"
    )


def test_numeric_literals_ignore_display_formatting():
    from decimal import Decimal
    from enum import IntEnum

    import numpy as np

    from matrixone._sql_literals import sql_literal

    class Code(IntEnum):
        BLUE = 1

    class Display:
        def __str__(self):
            return '1.00'

        def __format__(self, spec):
            return '1.00'

    for scalar in (int, float, np.uint64, np.float32, np.float64, Decimal):
        formatted = type('Formatted', (scalar,), {'__str__': Display.__str__, '__format__': Display.__format__})
        assert sql_literal(formatted(100)) == sql_literal(scalar(100))
    assert sql_literal(Code.BLUE) == '1'
    assert sql_literal(np.uint64(2**64 - 1)) == str(2**64 - 1)


def test_temporal_and_uuid_literals_ignore_display_formatting():
    from datetime import date, datetime, time, timedelta, timezone
    from uuid import UUID

    from matrixone._sql_literals import sql_literal

    offset = timezone(timedelta(hours=-3, minutes=-30))
    for cls, args, expected in [
        (date, (2025, 1, 2), '2025-01-02'),
        (datetime, (2025, 1, 2, 3, 4, 5, 123, offset), '2025-01-02 03:04:05.000123-03:30'),
        (time, (3, 4, 5, 123, offset), '03:04:05.000123-03:30'),
        (timedelta, (0, -1, 1), '-0:00:00.999999'),
        (UUID, ('0123456789abcdef0123456789abcdef',), '01234567-89ab-cdef-0123-456789abcdef'),
    ]:
        display = type('Display', (cls,), {'__str__': lambda self: 'other'})
        assert sql_literal(display(*args)) == f"'{expected}'"


def test_vector_column_and_limit_boundaries():
    import numpy as np

    from matrixone.vector_manager import _VectorManagerBase

    def build(column, limit):
        return _VectorManagerBase._build_similarity_search_sql('db.docs', column, [1, 2], limit, ['id'], None, 'l2')

    class DisplayInt(int):
        def __format__(self, spec):
            return '100'

    class Count:
        def __index__(self):
            return 1

    for value in (1, np.int64(1), np.uint32(1), DisplayInt(1), Count()):
        sql = build('db.docs.`v.x`', value)
        assert 'l2_distance(db.docs.`v.x`,' in sql and sql.endswith(' LIMIT 1')
    assert build('v', 0).endswith(' LIMIT 0')
    for invalid in (-1, np.int32(-1), True, np.bool_(True), 1.5, '1', None):
        with pytest.raises(ValueError, match='limit'):
            build('v', invalid)
    for column in ('a.b.c.d', 'a..b', 'db.docs.', 'db.`docs`.'):
        with pytest.raises(ValueError):
            build(column, 1)
