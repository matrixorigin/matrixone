# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""MatrixOne sessions honor SQLAlchemy factory options when committing ORM rows."""

import pytest
from sqlalchemy import Column, Integer, create_engine, inspect
from sqlalchemy.ext import asyncio as sa_async
from sqlalchemy.orm import declarative_base, sessionmaker

from matrixone import AsyncClient, AsyncSession, Client, Session
from matrixone.client import Session as ClientSession

Base = declarative_base()


class Item(Base):
    __tablename__ = 'items'
    id = Column(Integer, primary_key=True)


# Direct SDK sessions keep loaded values. SQLAlchemy factories default to expiration.
expiration_cases = pytest.mark.parametrize(
    'via_factory, options, expected',
    [
        pytest.param(False, {}, False, id='direct-default'),
        pytest.param(False, {'expire_on_commit': True}, True, id='direct-opt-in'),
        pytest.param(True, {}, True, id='factory-default'),
        pytest.param(True, {'expire_on_commit': False}, False, id='factory-opt-out'),
    ],
)


@expiration_cases
@pytest.mark.parametrize('session_class', [Session, ClientSession], ids=['public', 'client'])
def test_session_expiration(session_class, via_factory, options, expected):
    engine = create_engine('sqlite://')
    try:
        Base.metadata.create_all(engine)
        if not via_factory:
            session = session_class(bind=engine, client=Client(), **options)
        else:
            factory = sessionmaker(bind=engine, class_=session_class, client=Client(), **options)
            session = factory()
        with session:
            item = Item(id=1)
            session.add(item)
            session.commit()
            assert inspect(item).expired is expected
    finally:
        engine.dispose()


@pytest.mark.asyncio
@expiration_cases
async def test_async_session_expiration(via_factory, options, expected):
    engine = sa_async.create_async_engine('sqlite+aiosqlite://')
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        if not via_factory:
            session = AsyncSession(bind=engine, client=AsyncClient(), **options)
        else:
            # SQLAlchemy 1.4 uses sessionmaker for asynchronous sessions too.
            make_factory = getattr(sa_async, 'async_sessionmaker', sessionmaker)
            factory = make_factory(bind=engine, class_=AsyncSession, client=AsyncClient(), **options)
            session = factory()
        async with session:
            item = Item(id=1)
            session.add(item)
            await session.commit()
            assert inspect(item).expired is expected
    finally:
        await engine.dispose()
