"""Public SDK ownership and SQL contracts independent of the server version."""

from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy import Column, Integer, MetaData, Table, text
from sqlalchemy.orm import declarative_base

from matrixone import AsyncClient, Client
from matrixone.load_data import AsyncLoadDataManager, LoadDataManager
from matrixone.stage import AsyncStageManager, Stage, StageManager


@pytest.mark.parametrize('asynchronous', [False, True])
@pytest.mark.parametrize('method', ['read_csv_stage', 'read_json_stage', 'load_csv', 'load_tsv', 'load_json'])
@pytest.mark.asyncio
async def test_stage_load_rejects_inline_before_executing(asynchronous, method):
    client = AsyncClient() if asynchronous else Client()
    client.execute = AsyncMock() if asynchronous else Mock()
    stage = Stage('warehouse', 'file:///unused', _client=client)

    with pytest.raises(ValueError, match='inline'):
        if method.startswith('read_'):
            result = getattr(client.load_data, method)('warehouse', 'input', 'sales', inline=True)
        else:
            result = getattr(stage, method)('input', 'sales', inline=True)
        if asynchronous:
            await result
    client.execute.assert_not_called()


@pytest.mark.parametrize('asynchronous', [False, True])
@pytest.mark.parametrize('format_name, data', [('csv', 'stage://warehouse/input'), ('json', '{"id":1}')])
@pytest.mark.asyncio
async def test_stage_file_and_direct_inline_loads_keep_their_sources(asynchronous, format_name, data):
    client = AsyncClient() if asynchronous else Client()
    client.execute = AsyncMock() if asynchronous else Mock()
    read_stage = getattr(client.load_data, f'read_{format_name}_stage')
    for options in ({}, {'inline': False}):
        result = read_stage('warehouse', 'input', 'sales', **options)
        if asynchronous:
            await result
        sql = client.execute.call_args.args[0]
        assert sql.startswith('LOAD DATA INFILE ') and "'stage://warehouse/input'" in sql

    result = getattr(client.load_data, f'read_{format_name}')(data, 'sales', inline=True)
    if asynchronous:
        await result
    sql = client.execute.call_args.args[0]
    assert sql.startswith('LOAD DATA INLINE ') and f"DATA='{data}'" in sql
    assert client.execute.call_count == 3


@pytest.mark.parametrize('asynchronous', [False, True])
@pytest.mark.asyncio
async def test_stage_helpers_keep_the_session_executor(asynchronous):
    owner = Mock()
    owner.execute = AsyncMock() if asynchronous else Mock()
    owner.load_data = (
        AsyncLoadDataManager(Mock(), executor=owner) if asynchronous else LoadDataManager(Mock(), executor=owner)
    )
    from matrixone.export import AsyncExportManager, ExportManager

    owner.export = AsyncExportManager(owner) if asynchronous else ExportManager(owner)
    manager = (AsyncStageManager if asynchronous else StageManager)(Mock(), executor=owner)
    stage = manager._process_get_result([('st', 'file:///tmp', 'enabled', None, None)], 'st')
    for operation in (stage.load_csv('in.csv', 't'), stage.export_to_csv('out.csv', 'SELECT 1')):
        if asynchronous:
            await operation
    assert owner.execute.call_count == 2
    statements = [str(call.args[0]) for call in owner.execute.call_args_list]
    assert 'LOAD DATA' in statements[0] and 'INTO OUTFILE' in statements[1]


@pytest.mark.parametrize('asynchronous', [False, True])
@pytest.mark.parametrize('route', ['file', 'local', 'csv_inline', 'json_inline', 'stage'])
@pytest.mark.asyncio
async def test_mapped_table_schema_is_used_for_load(asynchronous, route):
    base = declarative_base(metadata=MetaData(schema='archive'))
    mapped = Table('item.dot', base.metadata, Column('id', Integer, primary_key=True))

    class Item(base):
        __table__ = mapped

    owner = Mock()
    owner._connection_params = {'local_infile': True}
    owner.execute = AsyncMock() if asynchronous else Mock()
    manager = (AsyncLoadDataManager if asynchronous else LoadDataManager)(owner)
    for table in (mapped, Item):
        if route == 'file':
            result = manager.from_file('/tmp/input.csv', table)
        elif route == 'local':
            result = manager.from_local_file('/tmp/input.csv', table)
        elif route == 'csv_inline':
            result = manager.read_csv_inline('1', table)
        elif route == 'json_inline':
            result = manager.read_json_inline('{"id":1}', table)
        else:
            result = manager.read_csv_stage('stage', 'input.csv', table)
        if asynchronous:
            await result
        assert 'INTO TABLE archive.`item.dot`' in str(owner.execute.call_args.args[0])


@pytest.mark.parametrize(
    'sql',
    [
        'BEGIN',
        '/* trace */ START /* x */ TRANSACTION',
        'COMMIT',
        'ROLLBACK TO s',
        text('SAVEPOINT s'),
        '/*! RELEASE SAVEPOINT s */',
    ],
)
@pytest.mark.asyncio
async def test_client_rejects_unscoped_transaction_control(sql):
    sync, async_client = Client(), AsyncClient()
    sync._engine = Mock()
    async_client._engine = Mock()
    with pytest.raises(ValueError, match=r'client\.session'):
        sync.execute(sql)
    with pytest.raises(ValueError, match=r'client\.session'):
        await async_client.execute(sql)
    sync._engine.connect.assert_not_called()
    async_client._engine.connect.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('asynchronous', [False, True])
async def test_stage_show_escapes_pattern_without_rewriting_predicate(asynchronous):
    owner = Mock()
    owner.execute = AsyncMock(return_value=Mock(rows=[])) if asynchronous else Mock(return_value=Mock(rows=[]))
    manager = (AsyncStageManager if asynchronous else StageManager)(owner)
    result = manager.show("x' OR '1'='1")
    if asynchronous:
        await result
    assert owner.execute.call_args.args[0] == "SHOW STAGES LIKE 'x'' OR ''1''=''1'"
