import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import IntegrityError

from app import collector, config
from app.db import Base, create_engine_and_factory
from app.models import ClientTrafficSample


@pytest.fixture
async def factory(tmp_path, monkeypatch):
    monkeypatch.setenv("VPNPANEL_DATA_DIR", (tmp_path / "data").as_posix())
    config.get_settings.cache_clear()
    engine, f = create_engine_and_factory(
        f"sqlite+aiosqlite:///{(tmp_path / 'c.db').as_posix()}"
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield f
    await engine.dispose()
    config.get_settings.cache_clear()


async def test_store_client_samples_writes_rows(factory):
    samples = [
        {
            "server_id": 1,
            "clients": [
                {"protocol": "awg", "client_id": "PUB=", "rx": 10, "tx": 20},
                {"protocol": "openvpn", "client_id": "abc", "rx": 5, "tx": 7},
            ],
        },
        {"server_id": 2, "clients": []},  # xray/без данных — ничего не пишем
        {"server_id": 3},
        {
            "server_id": 4,
            "clients": [
                {"protocol": "awg", "client_id": "PUB=", "rx": 0, "tx": 2**40},
            ],
        },
    ]
    await collector._store_client_samples(factory, samples)
    async with factory() as s:
        rows = list(await s.scalars(select(ClientTrafficSample)))
    assert sorted((r.server_id, r.protocol, r.client_id, r.rx, r.tx) for r in rows) == [
        (1, "awg", "PUB=", 10, 20),
        (1, "openvpn", "abc", 5, 7),
        (4, "awg", "PUB=", 0, 2**40),
    ]
    assert len({r.ts for r in rows}) == 1


async def test_store_client_samples_batches_sqlite_inserts(factory):
    clients = [
        {"protocol": "awg", "client_id": str(i), "rx": i, "tx": i}
        for i in range(500)
    ]
    inserts = []
    engine = factory.kw["bind"].sync_engine

    def capture(_conn, _cursor, statement, *_args):
        if statement.lstrip().upper().startswith("INSERT"):
            inserts.append(statement)

    event.listen(engine, "before_cursor_execute", capture)
    try:
        await collector._store_client_samples(factory, [{"server_id": 1, "clients": clients}])
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert len(inserts) == 1
    assert "RETURNING" not in inserts[0].upper()
    async with factory() as s:
        assert sorted(await s.scalars(select(ClientTrafficSample.rx))) == list(range(500))


async def test_store_client_samples_rolls_back_whole_batch(factory):
    clients = [
        {"protocol": "awg", "client_id": "valid", "rx": 1, "tx": 2},
        {"protocol": "awg", "client_id": None, "rx": 3, "tx": 4},
    ]
    with pytest.raises(IntegrityError):
        await collector._store_client_samples(factory, [{"server_id": 1, "clients": clients}])
    async with factory() as s:
        assert await s.scalar(select(ClientTrafficSample.id)) is None
