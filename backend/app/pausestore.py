"""Хранилище «поставленных на паузу» клиентов (снятых с сервера, но обратимо)."""

import json
from datetime import timezone
from itertools import batched

from sqlalchemy import delete, literal, select, union_all
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app import bulk_issue_state
from app.models import ClientTrafficSample, PausedClient


async def list_paused(
    session: AsyncSession, server_id: int, protocol: str
) -> dict[str, dict]:
    """{client_id: {"name": str, "data": dict}} — все клиенты на паузе."""
    rows = await session.scalars(
        select(PausedClient).where(
            PausedClient.server_id == server_id,
            PausedClient.protocol == protocol,
        )
    )
    out: dict[str, dict] = {}
    for r in rows:
        try:
            data = json.loads(r.data or "{}")
        except (json.JSONDecodeError, ValueError):
            data = {}
        out[r.client_id] = {"name": r.name, "data": data}
    return out


async def paused_view(
    session: AsyncSession, server_id: int, protocol: str, paused: dict[str, dict], client_ids
) -> dict[str, dict]:
    """Трафик и последнее подключение клиентов на паузе: {client_id: {"rx", "tx",
    "seen"}}. Счетчики, снятые в момент паузы (AWG их запоминает), точнее всего;
    без них - история сборщика (last_traffic)."""
    snapshots = {cid: (paused.get(cid) or {}).get("data") or {} for cid in client_ids}
    missing = [cid for cid, data in snapshots.items() if "rx" not in data or not data.get("handshake")]
    out = await last_traffic(session, server_id, protocol, missing)
    for cid, data in snapshots.items():
        if "rx" in data:
            out[cid] = {"rx": data.get("rx") or 0, "tx": data.get("tx") or 0,
                        "seen": data.get("handshake") or out.get(cid, {}).get("seen")}
    return out


async def last_traffic(
    session: AsyncSession, server_id: int, protocol: str, client_ids
) -> dict[str, dict]:
    """Трафик и последняя активность клиентов на паузе по истории сборщика:
    {client_id: {"rx", "tx", "seen"}}. На паузе клиента на ноде нет, она
    отдает нули и "не подключался", а последний снимок сборщика - это счетчики
    на момент паузы. seen (unix-время) - снимок, где трафик последний раз вырос;
    None, если за хранимую историю он не менялся."""
    if not client_ids:
        return {}
    sample = ClientTrafficSample
    last = aliased(sample)

    def lookup(column, cid):
        return select(column).where(
            sample.server_id == server_id, sample.protocol == protocol, sample.client_id == cid,
        ).limit(1)

    # Те же три поиска по ix_cts_lookup, но одним запросом на пачку. Сначала
    # находим предыдущие отличающиеся счётчики, затем первый снимок строго позже.
    before = (
        lookup(sample.ts, last.client_id)
        .where((sample.rx != last.rx) | (sample.tx != last.tx))
        .order_by(sample.ts.desc()).correlate(last).scalar_subquery()
    )
    seen = (
        lookup(sample.ts, last.client_id).where(sample.ts > before)
        .order_by(sample.ts).correlate(last).scalar_subquery()
    )
    out: dict[str, dict] = {}
    # Не выбираем всю историю клиента. Размер пачки ниже лимита UNION ALL в SQLite.
    for batch in batched(dict.fromkeys(client_ids), 250):
        requested = union_all(*(select(literal(cid).label("cid")) for cid in batch)).subquery()
        last_id = (
            lookup(sample.id, requested.c.cid).order_by(sample.ts.desc())
            .correlate(requested).scalar_subquery()
        )
        query = select(last.client_id, last.rx, last.tx, seen).select_from(
            requested.join(last, last.id == last_id)
        )
        for cid, rx, tx, ts in await session.execute(query):
            if ts is not None and ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            out[cid] = {"rx": rx, "tx": tx, "seen": int(ts.timestamp()) if ts is not None else None}
    return out


async def paused_ips(session: AsyncSession, server_id: int, protocol: str) -> set[str]:
    """Адреса клиентов AWG на паузе: их нет среди живых пиров, но выдавать их
    новым клиентам нельзя - возобновление вернет адрес прежнему."""
    paused = await list_paused(session, server_id, protocol)
    reserved = await bulk_issue_state.reserve_ips(session, server_id, protocol)
    return reserved | {ip for rec in paused.values() if (ip := rec["data"].get("ip"))}


async def add(
    session: AsyncSession, server_id: int, protocol: str,
    client_id: str, name: str, data: dict, *, commit: bool = True,
) -> None:
    await session.execute(
        delete(PausedClient).where(
            PausedClient.server_id == server_id,
            PausedClient.protocol == protocol,
            PausedClient.client_id == client_id,
        )
    )
    session.add(
        PausedClient(
            server_id=server_id, protocol=protocol, client_id=client_id,
            name=name, data=json.dumps(data, ensure_ascii=False),
        )
    )
    if commit:
        await session.commit()


async def pop(
    session: AsyncSession, server_id: int, protocol: str, client_id: str
) -> dict | None:
    """Возвращает {"name", "data"} и удаляет запись; None, если не на паузе."""
    row = await session.scalar(
        select(PausedClient).where(
            PausedClient.server_id == server_id,
            PausedClient.protocol == protocol,
            PausedClient.client_id == client_id,
        )
    )
    if row is None:
        return None
    try:
        data = json.loads(row.data or "{}")
    except (json.JSONDecodeError, ValueError):
        data = {}
    payload = {"name": row.name, "data": data}
    await session.delete(row)
    await session.commit()
    return payload


async def drop(
    session: AsyncSession, server_id: int, protocol: str, client_id: str
) -> None:
    """Удаляет запись о паузе без возврата (напр. при полном отзыве). Без commit."""
    await session.execute(
        delete(PausedClient).where(
            PausedClient.server_id == server_id,
            PausedClient.protocol == protocol,
            PausedClient.client_id == client_id,
        )
    )
