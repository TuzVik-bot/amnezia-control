import asyncio
import os
import shutil
import subprocess
from contextlib import asynccontextmanager
from unittest.mock import Mock

import pytest
from fastapi import HTTPException

from app import awg_boot, deploy, nodelock
from app.models import Server


@pytest.mark.skipif(shutil.which("bash") is None, reason="requires bash")
@pytest.mark.parametrize(("state", "actions", "success"), [
    ("ready", [], True),
    ("missing", ["up"], True),
    ("partial", ["down", "up"], True),
    ("broken", ["up"], False),
])
def test_awg3_boot_keeps_ready_peers_and_repairs_an_incomplete_interface(tmp_path, state, actions, success):
    scripts = {
        "awg": 'if [ "$STATE" = ready ] || [ -f started ]; then echo 47300; else echo 0; fi',
        "ip": (
            'case "$*" in\n'
            "'-o -4 addr show up dev awg0 scope global')\n"
            '  if [ "$STATE" = ready ] || [ -f started ]; then echo "awg0 up"; fi;;\n'
            "'link show dev awg0') [ \"$STATE\" = partial ];;\n"
            "'-4 route show dev awg0 proto kernel scope link') echo 10.8.3.0/24;;\n"
            'esac'
        ),
        "awg-quick": (
            'printf "%s\\n" "$1" >> actions\n'
            'if [ "$1" = up ]; then [ "$STATE" != broken ] && touch started; fi'
        ),
        "iptables": 'case " $* " in *" -D "*) exit 1;; esac',
    }
    for command, script in scripts.items():
        target = tmp_path / command
        target.write_text("#!/bin/sh\n" + script + "\n", encoding="utf-8", newline="\n")
        target.chmod(0o755)

    env = os.environ | {"STATE": state}
    # Git Bash needs a POSIX path in its PATH, including when pytest runs from C:.
    path = f'export PATH="$(cygpath -u \'{tmp_path.as_posix()}\'):$PATH"\n' if os.name == "nt" else ""
    if os.name != "nt":
        env["PATH"] = str(tmp_path) + os.pathsep + env["PATH"]
    result = subprocess.run(["bash", "-s"], input=(path + deploy._boot_bringup_v3()).encode(),
                            cwd=tmp_path, env=env, capture_output=True, timeout=10)
    assert (result.returncode == 0) is success, result.stderr
    log = tmp_path / "actions"
    assert (log.read_text().splitlines() if log.exists() else []) == actions


def test_awg3_unit_keeps_explicit_reload_available_for_config_changes():
    assert "ready()" in deploy._systemd_unit_v3()
    assert "ready()" not in deploy._systemd_unit_v3(legacy=True)
    assert deploy._bringup(deploy.SUBNET_V3).startswith("awg-quick down ")


async def _prepare_pass(session_factory, monkeypatch, info):
    async with session_factory() as session:
        session.add_all(Server(id=i, name=f"node-{i}", host=f"node-{i}.invalid", last_check_info=info)
                        for i in range(1, 10))
        await session.commit()

    async def sleep(seconds):
        if seconds == awg_boot.CHECK_EVERY:
            raise asyncio.CancelledError

    monkeypatch.setattr(awg_boot, "asyncio", Mock(wraps=asyncio, sleep=sleep))


async def test_slow_node_does_not_block_the_rest_of_the_pass(session_factory, monkeypatch):
    await _prepare_pass(session_factory, monkeypatch, '["acontrol-wireguard", "amnezia-awg3"]')
    stages = {}
    workers = set()
    healed = []
    others_done = asyncio.Event()

    async def native(server, settings):
        workers.add(asyncio.current_task())
        stages.setdefault(server.id, []).append("native")
        if len(stages) == 1:
            await asyncio.wait_for(others_done.wait(), 2)
            raise ConnectionResetError
        await asyncio.sleep(0)

    async def upgrade(server, settings):
        stages[server.id].append("upgrade")
        raise TimeoutError

    async def heal(server, settings):
        stages[server.id].append("heal")
        healed.append(server.id)
        if len(healed) == 8:
            others_done.set()

    monkeypatch.setattr(awg_boot, "native_node", native)
    monkeypatch.setattr(awg_boot, "upgrade_node", upgrade)
    monkeypatch.setattr(awg_boot, "heal_node", heal)
    with pytest.raises(asyncio.CancelledError):
        await awg_boot.watch_loop(session_factory, None)
    assert 1 < len(workers) <= 4
    assert healed[-1] == next(iter(stages))
    assert stages == {i: ["native", "upgrade", "heal"] for i in range(1, 10)}


async def test_cancelling_pass_closes_active_connections_and_releases_node_locks(session_factory, monkeypatch):
    await _prepare_pass(session_factory, monkeypatch, '["amnezia-awg3"]')
    started = []
    closed = []
    busy = asyncio.Event()

    @asynccontextmanager
    async def connect(server, settings):
        started.append(server.id)
        if len(started) == 4:
            busy.set()
        try:
            await asyncio.Event().wait()
            yield
        finally:
            closed.append(server.id)

    monkeypatch.setattr(awg_boot.cascadejob, "connect", connect)
    watcher = asyncio.create_task(awg_boot.watch_loop(session_factory, None))
    try:
        await asyncio.wait_for(busy.wait(), 2)
        for sid in started:
            with pytest.raises(HTTPException) as busy_node:
                async with nodelock.hold("awg", sid, wait=0.01):
                    pass
            assert busy_node.value.status_code == 409
    finally:
        watcher.cancel()
        with pytest.raises(asyncio.CancelledError):
            await watcher
    assert len(set(started)) == len(started) == 4
    assert sorted(closed) == sorted(started)
    for sid in started:
        async with nodelock.hold("awg3", sid, wait=0.1):
            pass
