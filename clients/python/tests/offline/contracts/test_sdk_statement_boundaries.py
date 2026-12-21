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
        execute.return_value = SimpleNamespace(rows=[('k', 'int')])
        await pick(iter([1, 2]))
        assert execute.call_count == 2
        execute.assert_called_with("data branch pick db.src into db.dst keys(1, 2) when conflict accept")
        execute.reset_mock()
        execute.return_value = SimpleNamespace(rows=[('k', 'varchar(64)')])
        await pick(iter([1, "O'Reilly"]))
        assert execute.call_count == 2
        execute.assert_called_with("data branch pick db.src into db.dst keys(1, 'O''Reilly') when conflict accept")
    client.execute.assert_not_called()


@pytest.mark.asyncio
async def test_pick_scale_is_checked_once_before_dispatch():
    from decimal import Decimal

    client = SimpleNamespace(_engine=object(), execute=Mock())
    for cls, execute in [(BranchManager, Mock()), (AsyncBranchManager, AsyncMock())]:
        manager = cls(client, executor=SimpleNamespace(execute=execute))

        async def pick(keys):
            result = manager.pick('db.src', 'db.dst', keys, 'accept')
            if cls is AsyncBranchManager:
                await result

        for key in [Decimal('1.119'), 1.119, '1.119', '1119e-3', '-.001', '0.0010']:
            execute.reset_mock()
            execute.return_value = SimpleNamespace(rows=[('k', 'DECIMAL(20,2)')])
            with pytest.raises(BranchError, match='exactly'):
                await pick(iter([1, key]))
            assert execute.call_count == 1 and execute.call_args[0][0].startswith('SHOW COLUMNS')
        execute.reset_mock()
        await pick([Decimal('1.1200'), '112e-2', 1.11])
        assert execute.call_count == 2
        for rows in ([], [('k', 'decimal')], [('k', 'int'), ('j', 'int')]):
            execute.reset_mock()
            execute.return_value = SimpleNamespace(rows=rows)
            with pytest.raises(BranchError):
                await pick(['1.119'])
            assert execute.call_count == 1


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


@pytest.mark.parametrize('key', ['1.11 9', '1.1+19', '1.119+', '11 19e-3', '0x10', '1_000', 'NaN'])
def test_pick_checks_text_against_actual_key_type(key):
    execute = Mock(return_value=SimpleNamespace(rows=[('k', 'decimal(20,2)')]))
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    with pytest.raises(BranchError, match='DECIMAL'):
        manager.pick('src', 'dst', ['1.11', key], 'accept')
    assert execute.call_count == 1
    assert execute.call_args[0][0].startswith('SHOW COLUMNS')
    execute.return_value = SimpleNamespace(rows=[('k', 'varchar(64)')])
    manager.pick('src', 'dst', [key], 'accept')
    assert f"keys('{key}')" in execute.call_args[0][0]


def test_pick_decimal_precision_is_independent_of_python_context():
    from decimal import Decimal, localcontext

    execute = Mock(return_value=SimpleNamespace(rows=[('k', 'decimal(38,2)')]))
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    with localcontext() as ctx:
        ctx.prec = 3
        manager.pick('src', 'dst', [Decimal('9' * 36 + '.9900'), '112e-2'])
        assert execute.call_count == 2
        for key in ['1e36', '1e-10000', '9' * 36 + '.991']:
            with pytest.raises(BranchError, match='exactly'):
                manager.pick('src', 'dst', [key])


def test_pick_decimal_renders_the_checked_value():
    import numpy as np

    execute = Mock(return_value=SimpleNamespace(rows=[('k', 'decimal(20,2) unsigned zerofill')]))
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    manager.pick('src', 'dst', [np.bool_(True), np.int64(2), '+1.10', '0E-1', '112e-2'])
    execute.assert_called_with('data branch pick src into dst keys(1.00, 2.00, 1.10, 0, 1.12) when conflict skip')


@pytest.mark.parametrize('kind,valid,invalid', [
    ('DATE(0)', '2025-02-01', '2025-02-01 12:13:14'),
    ('date', '2024-02-29', '2025-02-29'),
    ('time(3)', '12:34:56.1200', '12:34:56.1201'),
    ('time', '-12:34:56', '12:34:56.1'),
    ('datetime(6)', '2025-02-01 10:11:12.123456', '2025-02-01 10:11:12.1234567'),
    ('timestamp(2)', '2025-02-01 10:11:12.12', '2025-02-01 10:11:12+02:00'),
])
def test_pick_validates_entire_temporal_batch(kind, valid, invalid):
    execute = Mock(return_value=SimpleNamespace(rows=[('k', kind)]))
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    for bad in (invalid, 20250201, True):
        execute.reset_mock()
        with pytest.raises(BranchError, match='temporal'):
            manager.pick('src', 'dst', [valid, bad], 'accept')
        execute.assert_called_once_with("SHOW COLUMNS FROM src WHERE `Key`='PRI'")
    execute.reset_mock()
    manager.pick('src', 'dst', [valid])
    assert execute.call_count == 2


@pytest.mark.parametrize('kind,bad', [
    ('boolean', 2), ('BOOL(0)', -1), ('boolean', 'yes'), ('boolean', 1.0),
    ("enum('b','a','1')", '1'), ('SET(0)', '1'), ('future_type', 1),
    ('float', 1), ('DOUBLE(0)', 1), ('binary(32)', '1'), ('bit(3)', 8), ('uuid', 10**31),
    ('tinyint unsigned', -1), ('INT(24)', 8388608), ('bigint unsigned(64)', 2**64),
    ('int', 1.0), ('int', '01'), ('varchar(32)', 1.25), ('varchar(32)', True),
])
def test_pick_rejects_ambiguous_key_types_before_writing(kind, bad):
    execute = Mock(return_value=SimpleNamespace(rows=[('k', kind)]))
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    with pytest.raises(BranchError):
        manager.pick('src', 'dst', [1, bad], 'accept')
    execute.assert_called_once_with("SHOW COLUMNS FROM src WHERE `Key`='PRI'")


@pytest.mark.parametrize('kind,keys', [
    ('BOOL(0)', [False, True, 0, 1]), ('boolean', [0, 1]),
    ('INT(24)', [-8388608, 8388607]), ('bigint unsigned(64)', [0, 2**64 - 1]),
    ('tinyint unsigned', [0, 255]), ('bit(3)', [0, 7]),
])
def test_pick_accepts_exact_keys_on_both_metadata_formats(kind, keys):
    execute = Mock(return_value=SimpleNamespace(rows=[('k', kind)]))
    BranchManager(SimpleNamespace(_engine=object(), execute=execute)).pick('src', 'dst', keys)
    assert execute.call_count == 2


def test_pick_uuid_accepts_only_explicit_wire_formats():
    from uuid import UUID

    execute = Mock(return_value=SimpleNamespace(rows=[('k', 'UUID(0)')]))
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    key = '01234567-89ab-cdef-0123-456789abcdef'
    for value in (UUID(key), key, key.upper(), key.replace('-', ''), '{' + key + '}', 'urn:uuid:' + key):
        manager.pick('src', 'dst', [value])
        assert f"keys('{value}')" in execute.call_args[0][0]


def test_pick_uuid_punctuation_mutations_never_reach_the_write():
    execute = Mock(return_value=SimpleNamespace(rows=[('k', 'uuid')]))
    manager = BranchManager(SimpleNamespace(_engine=object(), execute=execute))
    key = '01234567-89ab-cdef-0123-456789abcdef'
    malformed = [key[:i] + '-' + key[i:] for i in range(len(key) + 1)]
    malformed.extend(key[:i] + key[i + 1:] for i, char in enumerate(key) if char == '-')
    malformed.extend(['{{' + key + '}}', key.upper() + '}', 'urn:uuid:{' + key + '}', '０' + key[1:]])
    for bad in malformed:
        execute.reset_mock()
        with pytest.raises(BranchError, match='UUID'):
            manager.pick('src', 'dst', [key, bad], 'accept')
        execute.assert_called_once_with("SHOW COLUMNS FROM src WHERE `Key`='PRI'")
