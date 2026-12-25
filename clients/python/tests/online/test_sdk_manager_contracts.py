# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Version-qualified manager inputs, catalog identities and transaction outcomes."""

import asyncio
import gzip
import inspect
import os
import uuid
from pathlib import Path
from decimal import Decimal

import pytest
import sqlalchemy as sa

from matrixone import Client, SnapshotLevel
from matrixone.exceptions import BranchError, CloneError, PubSubError, QueryError, SnapshotError
from .test_sdk_quality_contracts import server, client, async_client  # noqa: F401

pytestmark = pytest.mark.skipif(os.environ.get('MO_SDK_ONLINE') != '1', reason='explicit isolated target required')


async def resolve(value):
    return await value if inspect.isawaitable(value) else value


def name(prefix):
    return prefix + uuid.uuid4().hex[:10]


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_empty_database_branch_delete_native_contract(client, async_client, kind, record_property):
    from matrixone.branch_builder import delete_database_branch

    c = client if kind == 'sync' else async_client
    source, native, managed = name('empty_src_'), name('empty_native_'), name('empty_sdk_')
    client.execute('CREATE DATABASE ' + source)
    try:
        client.execute(f'DATA BRANCH CREATE DATABASE {native} FROM {source}')
        await resolve(c.branch.create_database_branch(managed, source))
        client.execute(str(delete_database_branch(native)))
        await resolve(c.branch.delete_database_branch(managed))
        expected = 0
        record_property('matrixone.feature.empty_database_branch_delete', 'supported')
        for target in (native, managed):
            assert (
                client.execute(
                    'SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?', (target,)
                ).scalar()
                == expected
            )
        assert (
            client.execute('SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?', (source,)).scalar()
            == 1
        )
    finally:
        for database in (managed, native, source):
            client.execute('DROP DATABASE IF EXISTS ' + database)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_clone_missing_database_preserves_absent_target(client, async_client, kind):
    c = client if kind == 'sync' else async_client
    target, missing = name('clone_target_'), name('clone_missing_')
    try:
        with pytest.raises(CloneError):
            await resolve(c.clone.clone_database(target, missing))
        assert (
            client.execute('SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?', (target,)).scalar()
            == 0
        )
        assert (await resolve(c.execute('SELECT 42'))).scalar() == 42
    finally:
        client.execute('DROP DATABASE IF EXISTS ' + target)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_clone_snapshot_retains_deleted_source_database(client, async_client, kind):
    c = client if kind == 'sync' else async_client
    source, target, snapshot = name('hist_src_'), name('hist_dst_'), name('hist_snap_')
    client.execute('CREATE DATABASE ' + source)
    try:
        client.execute(f'CREATE TABLE {source}.t(id INT PRIMARY KEY)')
        client.execute(f'INSERT INTO {source}.t VALUES(7)')
        client.execute(f'CREATE SNAPSHOT {snapshot} FOR DATABASE {source}')
        client.execute('DROP DATABASE ' + source)
        await resolve(c.clone.clone_database(target, source, snapshot_name=snapshot))
        assert client.execute(f'SELECT id FROM {target}.t').rows == [(7,)]
    finally:
        client.execute('DROP DATABASE IF EXISTS ' + target)
        client.execute('DROP DATABASE IF EXISTS ' + source)
        client.execute('DROP SNAPSHOT IF EXISTS ' + snapshot)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_catalog_names_and_publication_all(client, async_client, kind):
    c = client if kind == 'sync' else async_client
    db = client._connection_params['database']
    snap, pub, tabpub, table = name('MixedSnap'), name('MixedPub'), name('TablePub'), name('pub_src_')
    client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY)')
    try:
        saved = await resolve(c.snapshots.create(snap, SnapshotLevel.DATABASE, database=db))
        assert saved.name == snap.lower()
        assert (await resolve(c.snapshots.get(snap))).name == saved.name
        assert await resolve(c.snapshots.exists(snap))
        with pytest.raises(SnapshotError):
            await resolve(c.snapshots.create(snap, SnapshotLevel.DATABASE, database=db))
        assert (await resolve(c.snapshots.get(snap))).name == saved.name
        p = await resolve(c.pubsub.create_database_publication(pub, db, 'aLl'))
        assert p.name == pub.lower() and p.sub_account == '*'
        p = await resolve(c.pubsub.create_table_publication(tabpub, db, table, 'ALL'))
        assert p.tables == table and p.sub_account == '*'
        assert (await resolve(c.pubsub.get_publication(pub))).name == pub.lower()
        with pytest.raises(PubSubError):
            await resolve(c.pubsub.get_publication(name('missing_')))
        assert (await resolve(c.execute('SELECT 42'))).scalar() == 42
    finally:
        for publication in (pub, tabpub):
            client.execute('DROP PUBLICATION IF EXISTS ' + publication)
        client.execute('DROP SNAPSHOT IF EXISTS ' + snap)
        client.execute('DROP TABLE ' + table)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_branch_uses_snapshot_without_version_veto(client, async_client, kind):
    c = client if kind == 'sync' else async_client
    source, target, invalid = name('branch_src_'), name('branch_dst_'), name('branch_bad_')
    snap = name('branch_snap_')
    client.execute('CREATE DATABASE ' + source)
    try:
        client.execute(f'CREATE TABLE {source}.t(id INT PRIMARY KEY)')
        client.execute(f'INSERT INTO {source}.t VALUES(1)')
        client.execute(f'CREATE SNAPSHOT {snap} FOR DATABASE {source}')
        client.execute(f'INSERT INTO {source}.t VALUES(2)')
        c._version_manager.set_backend_version('1.3.0')
        await resolve(c.branch.create(target, source, snapshot=snap, database=True))
        assert client.execute(f'SELECT id FROM {target}.t ORDER BY id').rows == [(1,)]
        assert client.execute(f'SELECT id FROM {source}.t ORDER BY id').rows == [(1,), (2,)]
        await resolve(c.branch.create(source + '.historical', source + '.t', snapshot=snap))
        assert client.execute(f'SELECT id FROM {source}.historical').rows == [(1,)]
        with pytest.raises(BranchError):
            await resolve(c.branch.create(invalid, source, snapshot=name('absent_'), database=True))
        assert (
            client.execute('SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?', (invalid,)).scalar()
            == 0
        )
    finally:
        for database in (target, invalid, source):
            client.execute('DROP DATABASE IF EXISTS ' + database)
        client.execute('DROP SNAPSHOT IF EXISTS ' + snap)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_load_preserves_format_options(client, async_client, kind):
    c = client if kind == 'sync' else async_client
    table = name('load_')
    local = Path(os.environ['MO_SDK_EXPORT_LOCAL_DIR'])
    remote = os.environ['MO_SDK_EXPORT_DIR'].rstrip('/')
    files = []

    def source(suffix, data):
        path = local / (name('load_') + suffix)
        path.write_bytes(data)
        files.append(path)
        return remote + '/' + path.name

    client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(100),flag INT DEFAULT 9)')

    async def rows():
        result = (await resolve(c.execute(f'SELECT id,s,flag FROM {table} ORDER BY id'))).rows
        await resolve(c.execute('DELETE FROM ' + table))
        return result

    try:
        path = source('.csv', b'1|alpha|0;2|beta|0;')
        await resolve(c.load_data.read_csv(path, table, sep='|', lines_terminated_by=';'))
        assert await rows() == [(1, 'alpha', 0), (2, 'beta', 0)]
        with pytest.raises(ValueError, match='sep'):
            await resolve(c.load_data.read_csv(path, table, fields_terminated_by='|'))
        with pytest.raises(ValueError, match='NULLIF'):
            await resolve(c.load_data.read_csv(path, table, set_clause={'flag': '1'}))
        assert await rows() == []
        path = source('.payload', gzip.compress(b'1,alpha,0\n2,beta,0\n'))
        await resolve(c.load_data.from_file(path, table, compression='gzip'))
        assert await rows() == [(1, 'alpha', 0), (2, 'beta', 0)]
        path = source('.jsonline', b'HEADER\n{"id":1,"s":"alpha","flag":0}\n')
        await resolve(
            c.load_data.from_file(
                path, table, format='jsonline', jsondata='object', ignore_lines=1, set_clause={'flag': 'NULLIF(flag,0)'}
            )
        )
        assert await rows() == [(1, 'alpha', None)]
        path = source('.jsonline', b'["alpha",1]\n')
        await resolve(c.load_data.from_file(path, table, format='jsonline', jsondata='array', columns=['s', 'id']))
        assert await rows() == [(1, 'alpha', 9)]
        import pyarrow as pa
        import pyarrow.parquet as pq

        path = local / (name('load_') + '.parquet')
        files.append(path)
        pq.write_table(pa.table({'id': [1], 's': ['alpha']}), path)
        await resolve(c.load_data.read_parquet(remote + '/' + path.name, table, columns=['id', 's']))
        assert await rows() == [(1, 'alpha', 9)]
        await resolve(
            c.load_data.read_csv(
                's,id\nalpha!,beta,1\n', table=table, inline=True, skiprows=1, names=['s', 'id'], escapechar='!'
            )
        )
        assert await rows() == [(1, 'alpha,beta', 9)]
        await resolve(c.load_data.read_csv("1,it's 雪 $mo$,0\n", table=table, inline=True, escapechar='!'))
        assert await rows() == [(1, "it's 雪 $mo$", 0)]
        with pytest.raises(ValueError, match='backslashes'):
            await resolve(c.load_data.read_csv("1,a\\path,0\n", table=table, inline=True))
        assert await rows() == []
        with pytest.raises(ValueError):
            await resolve(
                c.load_data.read_csv('1,x,0', table=table, inline=True, set_clause={'flag': 'NULLIF(flag,0)'})
            )
        assert await rows() == []
        assert (await resolve(c.execute('SELECT 42'))).scalar() == 42
    finally:
        client.execute('DROP TABLE ' + table)
        for path in files:
            path.unlink(missing_ok=True)


def test_dialect_keeps_initialized_driver_owner(client):
    table, view = name('reflect_'), name('view_')
    client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY,v VECF32(2))')
    client.execute(f'CREATE VIEW {view} AS SELECT id FROM {table}')
    try:
        engines = [client._engine]
        for initialized in (False, True):
            engine = sa.create_engine(client._engine.url)
            engines.append(engine)
            original = engine.dialect
            if initialized:
                with engine.connect() as connection:
                    connection.exec_driver_sql('SELECT 1')
            Client.from_engine(engine)
            assert engine.dialect is original
        for engine in engines:
            assert view in sa.inspect(engine).get_view_names()
            metadata = sa.MetaData()
            metadata.reflect(bind=engine, views=True, only=[view, table])
            assert view in metadata.tables
            with engine.connect() as connection:
                native = connection.exec_driver_sql('SELECT @@transaction_isolation').scalar()
                assert connection.get_isolation_level() == native.replace('-', ' ').upper()
                assert connection.exec_driver_sql('SELECT 42').scalar() == 42
    finally:
        for engine in locals().get('engines', [])[1:]:
            engine.dispose()
        client.execute('DROP VIEW ' + view)
        client.execute('DROP TABLE ' + table)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_session_clone_commit_rollback_and_reuse(client, async_client, kind):
    source, target = name('clone_src_'), name('clone_dst_')
    client.execute(f'CREATE TABLE {source}(id INT PRIMARY KEY)')
    client.execute(f'INSERT INTO {source} VALUES(1)')
    try:
        if kind == 'sync':
            with client.session() as session:
                session.clone.clone_table(target, source)
            client.execute('DROP TABLE ' + target)
            with pytest.raises(CloneError):
                with client.session() as session:
                    session.execute(f'INSERT INTO {source} VALUES(2)')
                    session.clone.clone_table(target, source)
                    session.clone.clone_table(name('clone_bad_'), name('absent_'))
        else:
            async with async_client.session() as session:
                await session.clone.clone_table(target, source)
            client.execute('DROP TABLE ' + target)
            with pytest.raises(CloneError):
                async with async_client.session() as session:
                    await session.execute(f'INSERT INTO {source} VALUES(2)')
                    await session.clone.clone_table(target, source)
                    await session.clone.clone_table(name('clone_bad_'), name('absent_'))
        assert client.execute('SHOW TABLES LIKE ?', (target,)).rows == []
        assert client.execute(f'SELECT id FROM {source}').rows == [(1,)]
        assert client.execute('SELECT 42').scalar() == 42
    finally:
        client.execute('DROP TABLE IF EXISTS ' + target)
        client.execute('DROP TABLE ' + source)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('scope', ['database', 'table'])
async def test_snapshot_restore_rolls_back_real_data(client, async_client, kind, scope):
    from matrixone.exceptions import RestoreError

    c = client if kind == 'sync' else async_client
    db, snap = name('restore_db_'), name('restore_sp_')
    client.execute('CREATE DATABASE ' + db)
    try:
        client.execute(f'CREATE TABLE {db}.t(id INT PRIMARY KEY, amount DECIMAL(20,6))')
        client.execute(f'INSERT INTO {db}.t VALUES (1, 1.250000)')
        client.execute(f'CREATE VIEW {db}.v AS SELECT id, amount FROM {db}.t')
        target = db if scope == 'database' else db + ' t'
        client.execute(f'CREATE SNAPSHOT {snap} FOR {scope.upper()} {target}')
        client.execute(f'INSERT INTO {db}.t VALUES (2, 2.500000)')
        method = c.restore.restore_database if scope == 'database' else c.restore.restore_table
        args = (snap, 'sys', db) if scope == 'database' else (snap, 'sys', db, 't')
        with pytest.raises(RestoreError):
            await resolve(method(name('missing_'), *args[1:]))
        assert client.execute(f'SELECT id FROM {db}.t ORDER BY id').rows == [(1,), (2,)]
        assert await resolve(method(*args))
        assert client.execute(f'SELECT id, amount FROM {db}.v ORDER BY id').rows == [(1, Decimal('1.250000'))]
        assert (await resolve(c.execute('SELECT 42'))).scalar() == 42
    finally:
        client.execute('DROP SNAPSHOT IF EXISTS ' + snap)
        client.execute('DROP DATABASE IF EXISTS ' + db)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_fulltext_embedded_backtick_column(client, async_client, kind, record_property):
    from matrixone.sqlalchemy_ext.fulltext_search import boolean_match

    c = client if kind == 'sync' else async_client
    table = name('ft_ident_')
    client.execute(f'CREATE TABLE {table}(id BIGINT PRIMARY KEY, `tick``col` TEXT)')
    try:
        client.execute(f"INSERT INTO {table} VALUES (1, 'alpha beta'), (2, 'gamma')")
        client.execute(f'CREATE FULLTEXT INDEX ft_idx ON {table} (`tick``col`)')
        predicate = boolean_match('tick`col').must('alpha').compile()
        assert (await resolve(c.execute(f'SELECT id FROM {table} WHERE {predicate}'))).rows == [(1,)]
        client.execute(f"INSERT INTO {table} VALUES (3, 'alpha delta')")
        assert (await resolve(c.execute(f'SELECT id FROM {table} WHERE {predicate} ORDER BY id'))).rows == [(1,), (3,)]
        client.execute(f"UPDATE {table} SET `tick``col`='gamma' WHERE id=1")
        assert (await resolve(c.execute(f'SELECT id FROM {table} WHERE {predicate} ORDER BY id'))).rows == [(3,)]
        client.execute(f'DELETE FROM {table} WHERE id=3')
        assert (await resolve(c.execute(f'SELECT id FROM {table} WHERE {predicate} ORDER BY id'))).rows == []
        assert client.execute(f'SELECT id, `tick``col` FROM {table} ORDER BY id').rows == [
            (1, 'gamma'),
            (2, 'gamma'),
        ]
    finally:
        client.execute('DROP TABLE IF EXISTS ' + table)


@pytest.mark.asyncio
async def test_async_fulltext_special_identifiers_catch_up(client, record_property):
    table = name('ft_async_ident_')
    parser_table = name('ft_async_parser_')
    key, body, title = ('`key``id`', '`tick``col`', '`order`')
    record_property(
        'matrixone.feature.async_fulltext_quoted_identifiers',
        'supported',
    )
    try:
        client.execute(
            f'CREATE TABLE {table} ({key} BIGINT PRIMARY KEY, {body} TEXT, '
            f'{title} TEXT, FULLTEXT ft_idx ({body}, {title}) ASYNC)'
        )
        client.execute(f"INSERT INTO {table} VALUES (1, 'uniquestarttoken', 'reservedtoken')")

        async def wait_for(token, expected):
            predicate = f"MATCH({body}, {title}) AGAINST('{token}')"
            for _ in range(120):
                rows = client.execute(f'SELECT {key} FROM {table} WHERE {predicate} ORDER BY {key}').rows
                if rows == expected:
                    return
                await asyncio.sleep(0.5)
            pytest.fail(f'Async fulltext index did not catch up for {token}: {rows!r}')

        await wait_for('uniquestarttoken', [(1,)])
        await wait_for('reservedtoken', [(1,)])
        client.execute(f"UPDATE {table} SET {body}='uniquenewtoken' WHERE {key}=1")
        await wait_for('uniquenewtoken', [(1,)])
        await wait_for('uniquestarttoken', [])
        client.execute(f'DELETE FROM {table} WHERE {key}=1')
        await wait_for('uniquenewtoken', [])
        assert client.execute(f'SELECT * FROM {table}').rows == []

        client.execute(
            f'CREATE TABLE {parser_table} (id BIGINT PRIMARY KEY, body TEXT, '
            'FULLTEXT ft_idx(body) WITH PARSER gojieba ASYNC)'
        )
        record_property(
            'matrixone.feature.async_fulltext_parser',
            'supported',
        )
        client.execute(f"INSERT INTO {parser_table} VALUES (1, '苹果香蕉')")
        for _ in range(120):
            rows = client.execute(f"SELECT id FROM {parser_table} WHERE MATCH(body) AGAINST('苹果香蕉')").rows
            if rows == [(1,)]:
                break
            await asyncio.sleep(0.5)
        assert rows == [(1,)], 'Async fulltext parser configuration did not reach the writer'
    finally:
        client.execute('DROP TABLE IF EXISTS ' + parser_table)
        client.execute('DROP TABLE IF EXISTS ' + table)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_branch_lineage_ddl_uses_client_autocommit(client, async_client, kind):
    c = client if kind == 'sync' else async_client
    source, branch, ordinary = name('ddl_src_'), name('ddl_branch_'), name('ddl_plain_')
    try:
        client.execute(f'CREATE TABLE {source}(id INT PRIMARY KEY)')
        client.execute(f'INSERT INTO {source} VALUES (1), (2)')
        client.execute(f'CREATE TABLE {ordinary}(id INT PRIMARY KEY)')
        await resolve(c.branch.create(branch, source))
        with pytest.raises(QueryError):
            if kind == 'sync':
                with c.session() as session:
                    session.execute(f'ALTER TABLE {branch} ADD COLUMN extra INT DEFAULT 9')
            else:
                async with c.session() as session:
                    await session.execute(f'ALTER TABLE {branch} ADD COLUMN extra INT DEFAULT 9')
        assert client.execute(f'SELECT id FROM {branch} ORDER BY id').rows == [(1,), (2,)]
        await resolve(c.execute(f'ALTER TABLE {branch} ADD COLUMN extra INT DEFAULT 9'))
        assert client.execute(f'SELECT id,extra FROM {branch} ORDER BY id').rows == [(1, 9), (2, 9)]
        await resolve(c.execute(f'ALTER TABLE {ordinary} ADD COLUMN extra INT DEFAULT 9'))
        await resolve(c.execute(f'TRUNCATE TABLE {branch}'))
        assert client.execute(f'SELECT id FROM {branch}').rows == []
        assert client.execute(f'SELECT id FROM {source} ORDER BY id').rows == [(1,), (2,)]
        assert (await resolve(c.execute('SELECT 42'))).scalar() == 42
        pool = c._engine.pool if kind == 'sync' else c._engine.sync_engine.pool
        assert pool.checkedout() == 0
    finally:
        for table in (branch, ordinary, source):
            client.execute('DROP TABLE IF EXISTS ' + table)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_column_projection_join_keeps_mapped_sources(client, async_client, kind):
    from sqlalchemy import Column, Integer, String
    from sqlalchemy.orm import aliased, declarative_base

    c = client if kind == 'sync' else async_client
    other_db, fact, dim = name('join_db_'), name('fact_'), name('dim_')
    client.execute('CREATE DATABASE ' + other_db)
    try:
        client.execute(f'CREATE TABLE {fact}(id INT PRIMARY KEY)')
        client.execute(f'CREATE TABLE {other_db}.{dim}(id INT PRIMARY KEY,label VARCHAR(20))')
        client.execute(f'CREATE TABLE {dim}(id INT PRIMARY KEY,label VARCHAR(20))')
        client.execute(f'INSERT INTO {fact} VALUES (17),(18)')
        client.execute(f"INSERT INTO {other_db}.{dim} VALUES (17,'remote')")
        client.execute(f"INSERT INTO {dim} VALUES (17,'local')")
        base = declarative_base()
        Fact = type('Fact', (base,), {'__tablename__': fact, 'id': Column(Integer, primary_key=True)})
        Dim = type(
            'Dim',
            (base,),
            {
                '__tablename__': dim,
                '__table_args__': {'schema': other_db},
                'id': Column(Integer, primary_key=True),
                'label': Column(String(20)),
            },
        )
        query = c.query(Fact.id, Dim.label)
        with pytest.raises(ValueError, match='JOIN'):
            await resolve(query.all())
        with pytest.raises(ValueError, match='JOIN'):
            await resolve(c.query(Fact.id, Dim.label).update(id=999).execute())
        with pytest.raises(ValueError, match='JOIN'):
            await resolve(c.query(Fact.id, Dim.label).delete())
        assert client.execute(f'SELECT id FROM {fact} ORDER BY id').rows == [(17,), (18,)]
        rows = await resolve(query.join(Dim, Fact.id == Dim.id).all())
        assert [tuple(row) for row in rows] == [(17, 'remote')]
        peer = aliased(Fact, name='peer')
        rows = await resolve(c.query(Fact.id, peer.id.label('peer_id')).join(peer, peer.id == Fact.id + 1).all())
        assert [tuple(row) for row in rows] == [(17, 18)]
    finally:
        client.execute('DROP TABLE IF EXISTS ' + fact)
        client.execute('DROP TABLE IF EXISTS ' + dim)
        client.execute('DROP DATABASE IF EXISTS ' + other_db)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('scope', ['account', 'cluster'])
async def test_disposable_snapshot_restore_account_and_cluster(client, async_client, kind, scope):
    if os.environ.get('MO_SDK_DISPOSABLE_SERVER') != '1':
        pytest.fail('Account and cluster restore require an exclusively owned disposable server')
    c = client if kind == 'sync' else async_client
    db, snap = name('restore_global_db_'), name('restore_global_sp_')
    client.execute('CREATE DATABASE ' + db)
    try:
        client.execute(f'CREATE TABLE {db}.t(id INT PRIMARY KEY)')
        client.execute(f'INSERT INTO {db}.t VALUES (1)')
        client.execute(f'CREATE SNAPSHOT {snap} FOR {scope.upper()}')
        client.execute(f'INSERT INTO {db}.t VALUES (2)')
        if scope == 'account':
            assert await resolve(c.restore.restore_tenant(snap, 'sys'))
        else:
            assert await resolve(c.restore.restore_cluster(snap))
        assert client.execute(f'SELECT id FROM {db}.t ORDER BY id').rows == [(1,)]
        assert (await resolve(c.execute('SELECT 42'))).scalar() == 42
    finally:
        try:
            client.execute('DROP SNAPSHOT IF EXISTS ' + snap)
        finally:
            client.execute('DROP DATABASE IF EXISTS ' + db)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_disposable_restore_account_to_another_account(client, async_client, kind):
    if os.environ.get('MO_SDK_DISPOSABLE_SERVER') != '1':
        pytest.fail('Cross-account restore requires an exclusively owned disposable server')
    import secrets

    c = client if kind == 'sync' else async_client
    source, destination, snapshot = name('restore_src_'), name('restore_dst_'), name('restore_sp_')
    password = secrets.token_hex(16)
    source_client, destination_client = Client(sql_log_mode='off'), Client(sql_log_mode='off')
    try:
        try:
            client.account.create_account(source, 'restore_admin', password)
            client.account.create_account(destination, 'restore_admin', password)
        except Exception:
            raise RuntimeError('Could not create disposable account fixtures') from None
        options = dict(
            host=os.environ['MO_HOST'], port=int(os.environ['MO_PORT']), password=password, database='mo_catalog'
        )
        source_client.connect(user=source + ':restore_admin', **options)
        source_client.execute('CREATE DATABASE restore_data')
        source_client.execute('CREATE TABLE restore_data.t(id INT PRIMARY KEY)')
        source_client.execute('INSERT INTO restore_data.t VALUES (1)')
        client.execute(f'CREATE SNAPSHOT {snapshot} FOR ACCOUNT {source}')
        source_client.execute('INSERT INTO restore_data.t VALUES (2)')
        assert await resolve(c.restore.restore_tenant(snapshot, source, destination))
        destination_client.connect(user=destination + ':restore_admin', **options)
        assert destination_client.execute('SELECT id FROM restore_data.t ORDER BY id').rows == [(1,)]
        assert source_client.execute('SELECT id FROM restore_data.t ORDER BY id').rows == [(1,), (2,)]
    finally:
        source_client.disconnect()
        destination_client.disconnect()
        try:
            client.execute('DROP SNAPSHOT IF EXISTS ' + snapshot)
        finally:
            for account in (destination, source):
                client.execute('DROP ACCOUNT IF EXISTS ' + account)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_session_stage_load_and_export_share_transaction(client, async_client, kind):
    import csv

    stage_name, table = name('tx_stage_'), name('tx_table_')
    file_name, output_name = name('tx_rows_') + '.csv', name('tx_out_') + '.csv'
    local = Path(os.environ['MO_SDK_EXPORT_LOCAL_DIR'])
    source, output = local / file_name, local / output_name
    server_dir = os.environ['MO_SDK_EXPORT_DIR'].rstrip('/')

    class Rollback(Exception):
        pass

    async def exercise(session):
        stage = await resolve(session.stage.get(stage_name))
        await resolve(stage.load_csv(file_name, table))
        await resolve(stage.export_to_csv(output_name, f'SELECT id FROM {table} ORDER BY id'))
        with output.open(newline='') as stream:
            assert [int(row[0]) for row in csv.reader(stream) if row and row[0] != 'id'] == [1, 2]
        raise Rollback()

    try:
        source.write_text('2,uncommitted\n')
        client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY, name VARCHAR(32))')
        client.stage.create(stage_name, 'file://' + server_dir + '/')
        client.execute(f"INSERT INTO {table} VALUES(1,'committed')")
        with pytest.raises(Rollback):
            if kind == 'sync':
                with client.session() as session:
                    await exercise(session)
            else:
                async with async_client.session() as session:
                    await exercise(session)
        assert client.execute(f'SELECT id FROM {table}').rows == [(1,)]
        assert client.execute('SELECT 42').scalar() == 42
    finally:
        client.stage.drop(stage_name, if_exists=True)
        client.execute('DROP TABLE IF EXISTS ' + table)
        source.unlink(missing_ok=True)
        output.unlink(missing_ok=True)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_mapped_load_targets_its_schema(client, async_client, kind, server):
    database, table, file_name = name('load_schema_'), name('load_table_'), name('load_file_') + '.csv'
    source = Path(os.environ['MO_SDK_EXPORT_LOCAL_DIR']) / file_name
    server_path = os.environ['MO_SDK_EXPORT_DIR'].rstrip('/') + '/' + file_name
    source.write_text('17\n')
    c = client if kind == 'sync' else async_client
    try:
        client.execute('CREATE DATABASE ' + database)
        client.execute(f'CREATE TABLE {database}.{table}(id INT)')
        client.execute(f'CREATE TABLE {table}(id INT)')
        mapped = sa.Table(table, sa.MetaData(), sa.Column('id', sa.Integer), schema=database)
        await resolve(c.load_data.from_file(server_path, mapped))
        assert client.execute(f'SELECT id FROM {database}.{table}').rows == [(17,)]
        assert client.execute(f'SELECT id FROM {table}').rows == []
    finally:
        client.execute('DROP TABLE IF EXISTS ' + table)
        client.execute('DROP DATABASE IF EXISTS ' + database)
        source.unlink(missing_ok=True)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_branch_merge_and_pick_outside_session(client, async_client, kind):
    owner = client if kind == 'sync' else async_client
    src, dst = name('pick_src_'), name('pick_dst_')
    try:
        for table in (src, dst):
            client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY, v INT)')
        client.execute(f'INSERT INTO {src} VALUES (1,10),(2,20)')
        client.execute(f'INSERT INTO {dst} VALUES (1,1)')
        await resolve(owner.branch.merge_table(src, dst, 'accept'))
        client.execute(f'INSERT INTO {src} VALUES (3,30),(4,40)')
        await resolve(owner.branch.pick(src, dst, [3]))
        assert client.execute(f'SELECT * FROM {dst} ORDER BY id').rows == [(1, 10), (2, 20), (3, 30)]

        class DisplayInt(int):
            def __str__(self):
                return '1.00'

        client.execute(f'UPDATE {dst} SET v=0')
        await resolve(owner.branch.pick(src, dst, [DisplayInt(2)], 'accept'))
        assert client.execute(f'SELECT * FROM {dst} ORDER BY id').rows == [(1, 0), (2, 20), (3, 0)]
        assert (await resolve(owner.execute('SELECT 1'))).scalar() == 1
    finally:
        for table in (src, dst):
            client.execute(f'DROP TABLE IF EXISTS {table}')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_computed_predicate_preserves_write_scope(client, async_client, kind):
    owner = client if kind == 'sync' else async_client
    table = name('computed_scope_')

    class Flags(sa.orm.declarative_base()):
        __tablename__ = table
        id = sa.Column(sa.Integer, primary_key=True)
        x = sa.Column(sa.Integer)
        y = sa.Column(sa.Integer)
        marked = sa.Column(sa.Integer)
        active = sa.orm.column_property(sa.or_(x == 1, y == 1))

    def inactive():
        return owner.query(Flags).filter_by(active=False)

    client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY, x INT, y INT, marked INT)')
    try:
        client.execute(f'INSERT INTO {table} VALUES (1,1,0,0),(2,0,1,0),(3,0,0,0),(4,1,1,0),(5,NULL,0,0)')
        assert [r.id for r in await resolve(inactive().all())] == [3]
        await resolve(inactive().update(marked=1).execute())
        assert client.execute(f'SELECT id, marked FROM {table} ORDER BY id').rows == [
            (1, 0),
            (2, 0),
            (3, 1),
            (4, 0),
            (5, 0),
        ]
        await resolve(inactive().delete())
        assert client.execute(f'SELECT id FROM {table} ORDER BY id').rows == [(1,), (2,), (4,), (5,)]
    finally:
        client.execute(f'DROP TABLE IF EXISTS {table}')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_pick_string_keys_preserve_exact_values(client, async_client, kind):
    owner = client if kind == 'sync' else async_client
    src, dst = name('pick_src_'), name('pick_dst_')
    keys = [r'c:\new', "O'Reilly", 'trailing\\', '1.119', '1.12', '1.11 9', '1.1+19', '1.119+']
    try:
        for table in (src, dst):
            client.execute(f'CREATE TABLE {table}(k VARCHAR(80) PRIMARY KEY, v INT)')
        for i, key in enumerate(keys + ['c:new', 'c:\new', 'trailing']):
            client.execute(f'INSERT INTO {src} VALUES (?, ?)', (key, i))
        await resolve(owner.branch.pick(src, dst, keys))
        assert client.execute(f'SELECT k FROM {dst} ORDER BY v').rows == [(key,) for key in keys]
    finally:
        for table in (src, dst):
            client.execute(f'DROP TABLE IF EXISTS {table}')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_pick_rejects_binary_key_before_accept_can_replace_text(client, async_client, kind):
    owner = client if kind == 'sync' else async_client
    src, dst = name('pick_src_'), name('pick_dst_')
    try:
        for table in (src, dst):
            client.execute(f'CREATE TABLE {table}(k VARCHAR(64) PRIMARY KEY, v INT)')
        client.execute(f"INSERT INTO {src} VALUES ('hello',11),('0x68656c6c6f',22)")
        client.execute(f"INSERT INTO {dst} VALUES ('hello',1),('0x68656c6c6f',2)")
        for binary in (b'hello', bytearray(b'hello'), memoryview(b'hello')):
            with pytest.raises(BranchError, match='binary'):
                await resolve(owner.branch.pick(src, dst, ['hello', binary], on_conflict='accept'))
        select = f'SELECT k, v FROM {dst} ORDER BY k'
        assert client.execute(select).rows == [('0x68656c6c6f', 2), ('hello', 1)]
        await resolve(owner.branch.pick(src, dst, ['hello'], on_conflict='accept'))
        assert client.execute(select).rows == [('0x68656c6c6f', 2), ('hello', 11)]
    finally:
        for table in (src, dst):
            client.execute(f'DROP TABLE IF EXISTS {table}')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_pick_matches_native_key_conversion(client, async_client, kind):
    owner = client if kind == 'sync' else async_client
    src, dst, native = (name('pick_decimal_') for _ in range(3))
    try:
        for table in (src, dst, native):
            client.execute(f'CREATE TABLE {table}(k DECIMAL(8,2) PRIMARY KEY, v INT)')
        client.execute(f'INSERT INTO {src} VALUES (1.11,10),(1.12,20)')
        for table in (dst, native):
            client.execute(f'INSERT INTO {table} VALUES (1.11,110),(1.12,120)')
        # The server owns rounding. Compare with the same literal in native SQL.
        client.execute(f'DATA BRANCH PICK {src} INTO {native} KEYS(1.11, 1.119) WHEN CONFLICT ACCEPT')
        await resolve(owner.branch.pick(src, dst, [Decimal('1.11'), Decimal('1.119')], 'accept'))
        expected = client.execute(f'SELECT k,v FROM {native} ORDER BY k').rows
        assert expected[0] == (Decimal('1.11'), 10)
        assert client.execute(f'SELECT k,v FROM {dst} ORDER BY k').rows == expected
    finally:
        for table in (src, dst, native):
            client.execute(f'DROP TABLE IF EXISTS {table}')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_pick_uses_stored_key_not_display_text(client, async_client, kind):
    from datetime import date, datetime, time

    owner = client if kind == 'sync' else async_client
    for domain, cls, args, key, other in [
        ('DATE', date, (2025, 1, 2), '2025-01-02', '2025-02-01'),
        ('DATETIME', datetime, (2025, 1, 2, 3, 4, 5), '2025-01-02 03:04:05', '2025-01-02 03:04:00'),
        ('TIME', time, (3, 4, 5), '03:04:05', '03:04:00'),
        ('UUID', uuid.UUID, ('0' * 31 + '1',), str(uuid.UUID(int=1)), str(uuid.UUID(int=2))),
    ]:
        display = type('Display', (cls,), {'__str__': lambda self, text=other: text})
        src, dst = name('src_'), name('dst_')
        try:
            for table, value in ((src, 1), (dst, 2)):
                client.execute(f'CREATE TABLE {table}(k {domain} PRIMARY KEY, v INT)')
                client.execute(f'INSERT INTO {table} VALUES (?, ?), (?, ?)', (key, value, other, value))
            await resolve(owner.branch.pick(src, dst, [display(*args)], 'accept'))
            assert client.execute(f'SELECT v FROM {dst} ORDER BY k = ? DESC', (key,)).rows == [(1,), (2,)]
        finally:
            for table in (src, dst):
                client.execute(f'DROP TABLE IF EXISTS {table}')


def test_search_index_and_enum_clone(client):
    client.execute("SET experimental_hnsw_index = 1")
    client.execute("SET experimental_fulltext_index = 1")
    source, clone = name('source_'), name('clone_')
    engine = client.get_sqlalchemy_engine()
    client.execute(
        f"CREATE TABLE {source} (id BIGINT PRIMARY KEY, `v)``x` vecf32(2), body TEXT, "
        r"e ENUM('UP','O''Brien','Back\\slash','Back\\''quote'), "
        r"s SET('UP','O''Brien','Back\\slash','Back\\''quote'))"
    )
    client.execute(f"CREATE INDEX vi USING ivfflat ON {source}(`v)``x`) lists=2 op_type 'vector_l2_ops'")
    client.execute(f"CREATE INDEX vh USING hnsw ON {source}(`v)``x`) M 16 EF_SEARCH 64 op_type 'vector_l2_ops'")
    client.execute(f"CREATE FULLTEXT INDEX ft ON {source}(body) WITH PARSER ngram")
    indexes = sa.inspect(engine).get_indexes(source)
    assert {i['name']: i['column_names'] for i in indexes} == {'vi': ['v)`x'], 'vh': ['v)`x'], 'ft': ['body']}
    table = sa.Table(source, sa.MetaData(), autoload_with=engine)
    assert table.c.e.type.enums == ['UP', "O'Brien", r'Back\slash', r"Back\'quote"]
    assert {i.name for i in table.indexes} == {'vi', 'vh', 'ft'}
    table.to_metadata(sa.MetaData(), name=clone).create(engine)
    cloned = sa.inspect(engine).get_indexes(clone)
    assert {i['name']: i for i in cloned} == {i['name']: i for i in indexes}
    ddl = client.execute('SHOW CREATE TABLE ' + clone).rows[0][1].lower()
    assert 'with parser ngram' in ddl and 'ef_search = 64' in ddl and 'lists = 2' in ddl
    assert list(table.c.s.type.values) == table.c.e.type.enums
    columns = sa.inspect(engine).get_columns(clone)
    assert columns[-2]['type'].enums == table.c.e.type.enums
    assert columns[-1]['type'].values == table.c.s.type.values
    for target in (source, clone):
        client.execute(f"INSERT INTO {target} VALUES (1, '[1,0]', 'text', " + r"'Back\\''quote', 'Back\\slash')")


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('operator', ['vector_l2_ops', 'vector_l2sq_ops', 'vector_l1_ops'])
async def test_mixed_vector_upsert_and_reserved_metadata(client, async_client, kind, operator):
    client.execute("SET experimental_hnsw_index = 1")
    table = name('mixed_')
    client.execute(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, embedding vecf32(2), `order` VARCHAR(30))")
    client.execute(f"INSERT INTO {table} VALUES (1, '[0,1]', 'before')")
    c = client if kind == 'sync' else async_client
    index = c.get_pinecone_index(table, 'embedding')
    upsert = index.upsert if kind == 'sync' else index.upsert_async
    query = index.query if kind == 'sync' else index.query_async
    response = await resolve(query([1, 0], top_k=1, include_metadata=True))
    assert response.matches[0].metadata == {'order': 'before'}
    for algo in ('hnsw', 'ivfflat'):
        metric = operator if algo == 'ivfflat' else 'vector_l2_ops'
        client.execute(f"CREATE INDEX idx_{algo} USING {algo} ON {table}(embedding) op_type '{metric}'")
    await resolve(upsert([{'id': 1, 'embedding': [1, 0], 'order': 'after'}]))
    assert client.execute(f"SELECT `order` FROM {table} WHERE id=1").rows == [('after',)]


def test_index_detail_after_use(client, server):
    db = name('other_')
    client.execute(f'CREATE DATABASE {db}')
    try:
        client.execute('CREATE TABLE items (id INT PRIMARY KEY, a INT, KEY idx_a(a))')
        client.execute(f'USE {db}')
        client.execute('CREATE TABLE items (id INT PRIMARY KEY, b INT, KEY idx_b(b))')
        assert [i['index_name'] for i in client.get_table_indexes_detail('items')] == ['idx_b']
        assert [i['index_name'] for i in client.get_table_indexes_detail('items', server['database'])] == ['idx_a']
    finally:
        client.execute('USE ' + server['database'])
        client.execute('DROP DATABASE ' + db)


def test_privilege_wildcard_scope(client, server):
    role = name('reader_')
    client.execute('CREATE ROLE ' + role)
    try:
        scope = server['database'] + '.*'
        client.account.grant_privilege('SELECT', 'TABLE', scope, to_role=role)
        client.account.revoke_privilege('SELECT', 'TABLE', scope, from_role=role)
    finally:
        client.execute('DROP ROLE ' + role)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_session_database_identity_and_read_visibility(client, async_client, server, kind):
    from contextlib import AsyncExitStack

    owner = client if kind == 'sync' else async_client
    original, other = server['database'], name('switch_')

    class Item(owner.Base):
        __tablename__ = name('items_')
        id = sa.Column(sa.Integer, primary_key=True)
        val = sa.Column(sa.Integer)

    table = Item.__tablename__
    client.execute(f'CREATE DATABASE {other}')
    try:
        for db, value in [(original, 10), (other, 90)]:
            client.execute(f'CREATE TABLE {db}.{table} (id INT PRIMARY KEY, val INT)')
            client.execute(f'INSERT INTO {db}.{table} VALUES (1, {value})')
        async with AsyncExitStack() as stack:
            context = owner.session()
            session = stack.enter_context(context) if kind == 'sync' else await stack.enter_async_context(context)
            await resolve(session.execute('USE ' + original))
            item = await resolve(session.query(Item).first())
            assert item.val == 10
            with pytest.raises(ValueError, match='USE'):
                await resolve(session.execute('USE ' + other))
            item.val = 73
            conn = await resolve(session.connection())
            with pytest.raises(ValueError, match='USE'):
                await resolve(conn.exec_driver_sql('/* switch */ USE ' + other))
            with session.no_autoflush:
                assert await resolve(session.query(Item.val).scalar()) == 10
            assert await resolve(session.query(Item.val).scalar()) == 73
            item.val += 1
            assert await resolve(session.query(Item).filter_by(val=74).count()) == 1
        assert client.execute(f'SELECT val FROM {original}.{table}').scalar() == 74
        assert client.execute(f'SELECT val FROM {other}.{table}').scalar() == 90
    finally:
        client.execute('DROP DATABASE IF EXISTS ' + other)


def test_covering_quantized_index_clone(client):
    source, clone = name('covering_'), name('recreated_')
    client.execute(f'CREATE TABLE {source}(id BIGINT PRIMARY KEY, v vecf32(4), title VARCHAR(20), category INT)')
    client.execute(
        f"CREATE INDEX vi USING ivfflat ON {source}(v) lists=2 op_type 'vector_l2_ops' "
        "quantization 'int8' INCLUDE (title, category) COMMENT 'original lists = 8'"
    )
    engine = client.get_sqlalchemy_engine()
    table = sa.Table(source, sa.MetaData(), autoload_with=engine)
    table.to_metadata(sa.MetaData(), name=clone).create(engine)
    original, copied = [client.execute('SHOW CREATE TABLE ' + t).rows[0][1] for t in (source, clone)]
    assert "quantization 'int8'" in original and 'INCLUDE (`title`, `category`)' in original
    assert "COMMENT 'original lists = 8'" in original and 'lists = 2' in original
    assert original.partition('(')[2] == copied.partition('(')[2]


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('operation', ['query', 'flush', 'wildcard_flush'])
async def test_session_orm_identity_survives_pool_reuse(client, async_client, server, kind, operation):
    from contextlib import AsyncExitStack

    owner = client if kind == 'sync' else async_client
    db, other = server['database'], name('borrower_')

    class Item(owner.Base):
        __tablename__ = name('identity_')
        id = sa.Column(sa.Integer, primary_key=True)
        val = sa.Column(sa.Integer)

    table = Item.__tablename__
    client.execute(f'CREATE DATABASE {other}')
    try:
        for database, value in [(db, 10), (other, 90)]:
            client.execute(f'CREATE TABLE {database}.{table} (id INT PRIMARY KEY, val INT)')
            client.execute(f'INSERT INTO {database}.{table} VALUES (1, {value})')
        async with AsyncExitStack() as stack:
            ctx = owner.session()
            session = stack.enter_context(ctx) if kind == 'sync' else await stack.enter_async_context(ctx)
            if operation == 'wildcard_flush':
                obj, *_ = await resolve(session.query(Item, f'{table}.*').first())
            else:
                obj = await resolve(session.query(Item).first())
            assert obj.val == 10
            await resolve(session.commit())
            await resolve(owner.execute('USE ' + other))
            if operation == 'query':
                for _ in range(2):
                    with pytest.raises((ValueError, QueryError), match='database changed'):
                        await resolve(session.query(Item).first())
            else:
                obj.val += 1
                with pytest.raises((ValueError, QueryError), match='database changed'):
                    await resolve(session.flush())
            await resolve(session.rollback())
        assert client.execute(f'SELECT val FROM {db}.{table}').scalar() == 10
        assert client.execute(f'SELECT val FROM {other}.{table}').scalar() == 90
    finally:
        await resolve(owner.execute('USE ' + db))
        client.execute('DROP DATABASE IF EXISTS ' + other)


def test_database_identity_probe_precedes_streaming_cursor(client):
    class Item(client.Base):
        __tablename__ = name('stream_')
        id = sa.Column(sa.Integer, primary_key=True)

    client.execute(f'CREATE TABLE {Item.__tablename__} (id INT PRIMARY KEY)')
    client.execute(f'INSERT INTO {Item.__tablename__} VALUES (1), (2), (3)')
    with client.session() as session:
        statement = sa.select(Item).order_by(Item.id).execution_options(yield_per=1, stream_results=True)
        assert [row.id for row in session.execute(statement).scalars()] == [1, 2, 3]


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize(
    'algo,options',
    [('hnsw', 'max_index_capacity 1000000'), ('ivfflat', 'kmeans_train_percent 5 kmeans_max_iteration 20')],
)
async def test_tuned_index_search_and_clone(client, async_client, kind, algo, options):
    client.execute('SET experimental_hnsw_index = 1')
    table, clone = name('tuned_'), name('copy_')
    client.execute(f'CREATE TABLE {table}(id BIGINT PRIMARY KEY, v vecf32(4))')
    client.execute(f"INSERT INTO {table} VALUES (1,'[1,0,0,0]'),(2,'[0,1,0,0]')")
    lists = 'lists=2' if algo == 'ivfflat' else ''
    client.execute(f"CREATE INDEX vi USING {algo} ON {table}(v) {lists} op_type 'vector_l2_ops' {options}")
    owner = client if kind == 'sync' else async_client
    index = owner.get_pinecone_index(table, 'v')
    query = index.query if kind == 'sync' else index.query_async
    result = await resolve(query([1, 0, 0, 0], top_k=1))
    assert [m.id for m in result.matches] == ['1']
    engine = client.get_sqlalchemy_engine()
    sa.Table(table, sa.MetaData(), autoload_with=engine).to_metadata(sa.MetaData(), name=clone).create(engine)
    original, copied = [client.execute('SHOW CREATE TABLE ' + t).rows[0][1] for t in (table, clone)]
    assert options.split()[0] in original.lower()
    assert original.partition('(')[2] == copied.partition('(')[2]


@pytest.mark.parametrize('options', ["COMMENT 'parser ngram'", "WITH PARSER ngram ASYNC COMMENT 'note'"])
def test_fulltext_index_options_roundtrip(client, options):
    client.execute('SET experimental_fulltext_index = 1')
    source, clone = name('ft_source_'), name('ft_clone_')
    engine = client.get_sqlalchemy_engine()
    client.execute(f'CREATE TABLE {source}(id BIGINT PRIMARY KEY, title TEXT, body TEXT)')
    try:
        client.execute(f'CREATE FULLTEXT INDEX ft ON {source}(title, body) {options}')
        reflected = sa.inspect(engine).get_indexes(source)[0]['dialect_options']
        assert reflected.get('matrixone_with_parser') == ('ngram' if options.startswith('WITH') else None)
        table = sa.Table(source, sa.MetaData(), autoload_with=engine)
        table.to_metadata(sa.MetaData(), name=clone).create(engine)
        for target in (source, clone):
            ddl = client.execute(f'SHOW CREATE TABLE {target}').rows[0][1]
            assert ddl.split('FULLTEXT ', 1)[1].splitlines()[0] == f'`ft`(`title`,`body`) {options}'
    finally:
        for target in (clone, source):
            client.execute(f'DROP TABLE IF EXISTS {target}')


@pytest.mark.parametrize('multiline', [False, True])
def test_index_comment_bytes_survive_clone(client, multiline):
    engine = client.get_sqlalchemy_engine()
    source, clone = name('comment_src_'), name('comment_copy_')
    client.execute('SET experimental_fulltext_index = 1')
    client.execute('SET experimental_hnsw_index = 1')
    client.execute(f'CREATE TABLE {source}(id BIGINT PRIMARY KEY, body TEXT, v VECF32(2))')

    def comments(table):
        rows = client.execute(
            'SELECT i.name, HEX(i.comment) FROM mo_catalog.mo_indexes i '
            'JOIN mo_catalog.mo_tables t ON t.rel_id = i.table_id '
            "WHERE t.reldatabase = DATABASE() AND t.relname = ? AND i.name IN ('ft', 'vi', 'vh', 'plain`key', 'uq')",
            (table,),
        ).rows
        return set(rows)

    try:
        # An old server and a current server can print the same backslashes
        # for different values. Compare stored bytes, not just SHOW CREATE.
        suffix = r" COMMENT 'C:\\\\new `a` abc\\\\xyz 100% 中文'"
        if multiline:
            suffix = " COMMENT 'first line, PARTITION\nsecond line'"
        client.execute(f'CREATE FULLTEXT INDEX ft ON {source}(body)' + suffix)
        client.execute(f"CREATE INDEX vi USING ivfflat ON {source}(v) lists 1 op_type 'vector_l2_ops'" + suffix)
        client.execute(f"CREATE INDEX vh USING hnsw ON {source}(v) op_type 'vector_l2_ops'" + suffix)
        client.execute(f'CREATE INDEX `plain``key` ON {source}(id)' + suffix)
        client.execute(f'CREATE UNIQUE INDEX uq ON {source}(id)' + suffix)
        expected = comments(source)
        assert {key for key, value in expected if value} == {'ft', 'vi', 'vh', 'plain`key', 'uq'}
        table = sa.Table(source, sa.MetaData(), autoload_with=engine)
        table.to_metadata(sa.MetaData(), name=clone).create(engine)
        assert comments(clone) == expected
        assert {idx.name for idx in table.indexes if idx.unique} == {'uq'}
    finally:
        for target in (clone, source):
            client.execute(f'DROP TABLE IF EXISTS {target}')


@pytest.mark.asyncio
async def test_orm_projection_and_managed_entities(client, async_client):
    class User(client.Base):
        __tablename__ = name('mapped_')
        id = sa.Column(sa.Integer, primary_key=True)
        display_name = sa.Column('full_name', sa.String(50))
        age = sa.Column('age_years', sa.Integer)

    table = User.__tablename__
    client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY, full_name VARCHAR(50), age_years INT)')
    try:
        client.execute(f"INSERT INTO {table} VALUES (1, 'Ada', 10)")
        for owner in (client, async_client):
            row = await resolve(owner.query(User.display_name, User.age).first())
            assert (row.display_name, row.age) == ('Ada', 10)
            assert not hasattr(row, 'full_name') and not hasattr(row, 'age_years')
        with client.session() as session:
            obj = session.query(User).one()
            assert obj is session.get(User, 1)
            obj.age = 20
            assert obj in session.dirty
        async with async_client.session() as session:
            obj = await session.query(User).first()
            assert obj.age == 20 and obj is await session.get(User, 1)
            obj.age = 30
            assert obj in session.dirty
        assert client.execute(f'SELECT age_years FROM {table}').scalar() == 30
    finally:
        client.execute(f'DROP TABLE IF EXISTS {table}')


@pytest.mark.asyncio
async def test_async_pinecone_batch_insert_and_readback(client, async_client):
    table = name('batch_vec_')
    client.execute(f'CREATE TABLE {table}(id INT PRIMARY KEY, embedding VECF32(2), note VARCHAR(20))')
    try:
        index = async_client.get_pinecone_index(table, 'embedding')
        assert await index.batch_insert_async([]) == {'inserted_count': 0}
        data = [{'id': 1, 'embedding': [1.0, 0.0], 'note': 'one'}]
        assert await index.batch_insert_async(data) == {'inserted_count': 1}
        assert client.execute(f"SELECT id, note, l2_distance(embedding,'[1,0]') FROM {table}").rows == [(1, 'one', 0)]
    finally:
        client.execute(f'DROP TABLE IF EXISTS {table}')


@pytest.mark.asyncio
async def test_async_cdc_health_matches_sync(client, async_client):
    for method in ('list_failing_tasks', 'list_stuck_tasks', 'list_late_table_watermarks'):
        assert await getattr(async_client.cdc, method)() == getattr(client.cdc, method)()


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_entity_rows_and_typed_cte_joins(client, async_client, kind):  # noqa: F811
    from contextlib import AsyncExitStack

    owner = client if kind == 'sync' else async_client

    class Parent(client.Base):
        __tablename__ = name('proj_parent_')
        id = sa.Column(sa.Integer, primary_key=True)
        value = sa.Column('amount', sa.Integer)

    class Child(client.Base):
        __tablename__ = name('proj_child_')
        id = sa.Column(sa.Integer, primary_key=True)
        parent_id = sa.Column(sa.Integer)

    p, c = Parent.__tablename__, Child.__tablename__
    client.execute(f'CREATE TABLE {p}(id INT PRIMARY KEY, amount INT)')
    try:
        client.execute(f'CREATE TABLE {c}(id INT PRIMARY KEY, parent_id INT)')
        client.execute(f'INSERT INTO {p} VALUES (1,10),(2,20),(3,30)')
        client.execute(f'INSERT INTO {c} VALUES (11,1),(12,1),(13,2)')
        parent, extra = await resolve(owner.query(Parent, Parent.id).order_by(Parent.id).first())
        assert isinstance(parent, Parent) and (parent.id, parent.value, extra) == (1, 10, 1)
        pairs = owner.query(Parent, Child).join(Child, Parent.id == Child.parent_id).order_by(Child.id)
        assert [(a.id, b.id) for a, b in await resolve(pairs.all())] == [(1, 11), (1, 12), (2, 13)]
        stats = owner.query(Parent).filter(Parent.value >= 15).cte('stats')
        assert stats.id is stats.c.id
        selected = owner.query(Parent).with_cte(stats).join(stats, Parent.id == stats.id).order_by(Parent.id)
        assert [obj.id for obj in await resolve(selected.all())] == [2, 3]
        totals = owner.query(sa.func.sum(Parent.value)).cte('totals')
        total = owner.query(Parent.id, totals.c.sum).with_cte(totals).join(totals, Parent.id == 1)
        assert tuple(await resolve(total.first())) == (1, 60)
        async with AsyncExitStack() as stack:
            ctx = owner.session()
            session = stack.enter_context(ctx) if kind == 'sync' else await stack.enter_async_context(ctx)
            obj, key, amount = await resolve(session.query(Parent, f'{p}.*').filter(Parent.id == 1).first())
            assert sa.inspect(obj).persistent and (key, amount) == (1, 10)
            left, right = await resolve(session.query(Parent, Parent).filter(Parent.id == 1).first())
            assert left is right is obj
            managed = await resolve(session.query(Parent).filter(Parent.id == 1).first())
            joined = session.query(Parent, Child, Parent.value).join(Child, Parent.id == Child.parent_id)
            results = await resolve(joined.order_by(Child.id).all())
            assert results[0][0] is results[1][0] is managed
            assert [(child.id, amount) for _, child, amount in results] == [(11, 10), (12, 10), (13, 20)]
            session.expire(obj, ['value'])
            with session.no_autoflush:
                obj.value = 99
                again, _, stored = await resolve(session.query(Parent, f'{p}.*').filter(Parent.id == 1).first())
                assert again is obj and stored == 10 and obj.value == 99
            await resolve(session.commit())
        assert client.execute(f'SELECT amount FROM {p} WHERE id=1').scalar() == 99
    finally:
        for table in (c, p):
            client.execute(f'DROP TABLE IF EXISTS {table}')
