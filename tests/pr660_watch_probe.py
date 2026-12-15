import asyncio
import contextlib
import importlib.metadata
import os
import platform
import tempfile
from pathlib import Path

from deploy.installer.toml_config import TOML_Config
from watchfiles import awatch

def write_value(path, value):
    path.write_text(f'[General]\nchannel = "{value}"\n', encoding="utf-8")

async def probe(directory_watch, initially_exists):
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp).resolve()
        config_root = root / "config"
        config_root.mkdir()
        setup = root / "setup.toml"
        sentinel = config_root / "ready.json"
        if initially_exists:
            write_value(setup, "stable")
        ready = asyncio.Event()
        changes = asyncio.Queue()
        async def monitor():
            paths = [root] if directory_watch else [config_root] + ([setup] if setup.exists() else [])
            async for batch in awatch(*paths, recursive=True, force_polling=False):
                for _, raw_path in batch:
                    if Path(raw_path) == sentinel:
                        ready.set()
                    elif Path(raw_path) == setup and setup.exists():
                        changes.put_nowait(TOML_Config(setup).get("General.channel"))
        task = asyncio.create_task(monitor())
        try:
            for _ in range(25):
                if ready.is_set():
                    break
                if task.done():
                    await task
                    raise AssertionError("watcher stopped")
                sentinel.write_text(str(_), encoding="utf-8")
                await asyncio.sleep(0.16)
            assert ready.is_set(), "watcher startup sentinel did not arrive"
            values = ["dev", "stable"] if initially_exists else ["stable", "dev"]
            result = []
            for index, value in enumerate(values):
                if not initially_exists and index == 0:
                    write_value(setup, value)
                else:
                    config = TOML_Config(setup)
                    config.set_and_save("General.channel", value)
                assert TOML_Config(setup).get("General.channel") == value, "disk roundtrip failed"
                try:
                    async def await_expected():
                        while await changes.get() != value:
                            pass
                    await asyncio.wait_for(await_expected(), 2.0)
                    result.append(True)
                except asyncio.TimeoutError:
                    result.append(False)
            print(f"directory={directory_watch}, initially_exists={initially_exists}, delivered={result}", flush=True)
            return result
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

async def main():
    print(platform.platform(), platform.python_version(), "watchfiles", importlib.metadata.version("watchfiles"), flush=True)
    for directory in (False, True):
        for existing in (True, False):
            result = await probe(directory, existing)
            if directory:
                assert result == [True, True], "candidate directory watcher did not deliver both events"

asyncio.run(main())
