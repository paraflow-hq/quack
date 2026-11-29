import json
import os
import subprocess
import sys
import textwrap
import threading
import time
import uuid

import pytest

from quack.services.command_manager import CommandManager


@pytest.fixture
def fresh_manager():
    CommandManager._instance = None
    yield CommandManager.get()
    CommandManager._instance = None


def test_termination_takes_no_lock(fresh_manager):
    """The signal handler interrupts the main thread wherever it is, including while it holds the manager's lock."""
    outcome = []

    def terminate():
        try:
            fresh_manager.request_termination(130)
        except SystemExit as error:
            outcome.append(error.code)

    with fresh_manager._lock:
        thread = threading.Thread(target=terminate)
        thread.start()
        thread.join(timeout=2)

    assert outcome == [130]
    assert fresh_manager.terminating


def run_script(tmp_path, body: str, timeout: float = 20) -> tuple[subprocess.CompletedProcess[str], float]:
    script = tmp_path / "scenario.py"
    script.write_text(textwrap.dedent(body))
    start = time.monotonic()
    result = subprocess.run(
        [sys.executable, str(script), str(tmp_path)], capture_output=True, text=True, timeout=timeout
    )
    return result, time.monotonic() - start


def leftover(marker: str) -> str:
    return subprocess.run(["pgrep", "-f", marker], capture_output=True, text=True).stdout


def test_signal_while_the_main_thread_spawns_a_command_exits_and_stops_it(tmp_path):
    marker = f"30.{uuid.uuid4().int % 10**8}"
    result, elapsed = run_script(
        tmp_path,
        f"""
        import os, signal, subprocess
        from quack.__main__ import _signal_handler
        from quack.models.command import Command

        signal.signal(signal.SIGINT, _signal_handler)
        real_popen = subprocess.Popen

        class SignalDuringSpawn(real_popen):
            def __init__(self, *args, **kwargs):
                os.kill(os.getpid(), signal.SIGINT)
                for _ in range(1000):
                    pass
                super().__init__(*args, **kwargs)

        subprocess.Popen = SignalDuringSpawn
        Command(command="sleep {marker}").execute()
        """,
    )
    time.sleep(0.5)

    assert result.returncode == 130, result.stderr
    assert elapsed < 10
    assert leftover(f"sleep {marker}") == ""


def test_signal_during_a_slow_cache_load_exits_without_waiting_for_it(tmp_path):
    result, elapsed = run_script(
        tmp_path,
        """
        import os, signal, sys, threading, time
        from pathlib import Path
        from quack.__main__ import _signal_handler
        from quack.config import Config
        from quack.spec import Spec

        signal.signal(signal.SIGINT, _signal_handler)
        tmp = Path(sys.argv[1])

        class SlowBackend:
            NAME = "slow"
            def __init__(self, config, app_name): pass
            def exists(self, target): return target.name != "x:top"
            def load(self, target): time.sleep(30)
            def save(self, target): pass

        def target(name, deps):
            return {"name": f"x:{name}", "description": name,
                    "dependencies": [{"type": "target", "name": f"x:{dep}"} for dep in deps],
                    "outputs": {"paths": []}, "operations": {"build": {"command": "true"}}}

        spec = Spec.model_validate({"app_name": "t", "cwd": str(tmp), "path": str(tmp / "quack.yaml"),
            "targets": [target("a", []), target("b", []), target("top", ["a", "b"])],
            "scripts": [], "global_dependencies": []})
        spec.post_process()
        for item in spec.targets.values():
            item._checksum_value = "0" * 64
        threading.Timer(0.5, lambda: os.kill(os.getpid(), signal.SIGINT)).start()
        spec.targets["x:top"].execute(Config.model_construct(jobs=8), "t", SlowBackend)
        """,
    )

    assert result.returncode == 130, result.stderr
    assert elapsed < 10


def run_quack(
    tmp_path, targets: list[dict], prelude: str, timeout: float = 30
) -> tuple[subprocess.CompletedProcess[str], float]:
    """Run the real CLI entry point on a spec, after `prelude` patches the process to stage a race."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    # The root spec is recognised by its first line; JSON is valid YAML for the rest.
    (workspace / "quack.yaml").write_text(f"app_name: t\ntargets: {json.dumps(targets)}\n")
    script = tmp_path / "scenario.py"
    script.write_text(
        textwrap.dedent(prelude)
        + "\nimport sys\nfrom quack.__main__ import main\nsys.argv = ['quack', 't:top']\nmain()\n"
    )
    env = {
        **os.environ,
        "HOME": str(tmp_path / "home"),
        "XDG_CONFIG_HOME": str(tmp_path / "config"),
        "XDG_CACHE_HOME": str(tmp_path / "cache"),
        "QUACK_CACHE": "false",
    }
    env.pop("QUACK_CONFIG_FILE", None)
    start = time.monotonic()
    result = subprocess.run(
        [sys.executable, str(script)], cwd=workspace, env=env, capture_output=True, text=True, timeout=timeout
    )
    return result, time.monotonic() - start


def target(name: str, command: str, deps: tuple[str, ...] = (), outputs: tuple[str, ...] = ()) -> dict:
    return {
        "name": f"t:{name}",
        "description": name,
        "dependencies": [{"type": "target", "name": f"t:{dep}"} for dep in deps],
        "outputs": {"paths": list(outputs)},
        "operations": {"build": {"command": command}},
    }


def test_signal_while_a_worker_spawns_a_dependency_stops_it(tmp_path):
    """The signal handler cannot see a command a worker has forked but not registered; shutdown must still stop it."""
    marker = f"31.{uuid.uuid4().int % 10**8}"
    result, elapsed = run_quack(
        tmp_path,
        [target("a", f"sleep {marker}"), target("top", "true", deps=("a",))],
        """
        import os, signal, subprocess, time
        real_popen = subprocess.Popen

        class SignalAfterFork(real_popen):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                # The child exists; the worker yields the GIL before registering it, as Popen's own pipe read can.
                os.kill(os.getpid(), signal.SIGINT)
                time.sleep(1)

        subprocess.Popen = SignalAfterFork
        """,
    )
    time.sleep(0.5)

    assert result.returncode == 130, result.stderr
    assert elapsed < 10
    assert leftover(f"sleep {marker}") == ""


def test_signal_during_a_cache_restore_lets_it_finish_and_starts_no_more(tmp_path):
    """A worker frozen mid-extraction would leave partial outputs and temporary files in the workspace."""
    result, elapsed = run_quack(
        tmp_path,
        [
            target("a", "true", outputs=("a",)),
            target("b", "true", outputs=("b",)),
            target("top", "true", deps=("a", "b")),
        ],
        """
        import os, shutil, signal, threading, time
        from pathlib import Path
        from quack import cache
        from quack.services.workspace import WORKSPACE

        def restore(path):
            with WORKSPACE.write():
                Path(path).mkdir()
                Path(path, "part1").write_text("1")
                time.sleep(1.5)
                Path(path, "part2").write_text("2")

        class RestoringBackend:
            NAME = "restoring"
            def __init__(self, config, app_name): pass
            def exists(self, target): return target.name != "t:top"
            def load(self, target): restore(next(iter(target.outputs.paths)))
            def save(self, target): pass

        cache.TargetCacheBackendTypeMap["false"] = RestoringBackend
        threading.Timer(0.5, lambda: os.kill(os.getpid(), signal.SIGINT)).start()
        """,
    )

    workspace = tmp_path / "workspace"
    restored = [name for name in ("a", "b") if (workspace / name).exists()]
    assert result.returncode == 130, result.stderr
    assert elapsed < 10
    # The restore in flight completed; the other never started.
    assert len(restored) == 1
    assert sorted(p.name for p in (workspace / restored[0]).iterdir()) == ["part1", "part2"]


def test_children_that_ignore_sigterm_are_killed_after_the_grace_period(tmp_path):
    marker = f"32.{uuid.uuid4().int % 10**8}"
    result, elapsed = run_quack(
        tmp_path,
        # The shell exits on SIGTERM, but the background child ignores it, as tsgo does.
        [target("top", f"(trap '' TERM; exec sleep {marker}) & wait")],
        """
        import os, signal, threading
        import quack.services.shutdown as shutdown
        shutdown.TERMINATION_GRACE_SECONDS = 1.0
        threading.Timer(1.0, lambda: os.kill(os.getpid(), signal.SIGINT)).start()
        """,
    )
    time.sleep(0.5)

    assert result.returncode == 130, result.stderr
    assert elapsed < 10
    assert "已强制结束" in result.stderr
    assert leftover(f"sleep {marker}") == ""


def test_a_nested_quack_stops_its_own_commands_before_the_outer_one_gives_up(tmp_path):
    """The inner Quack starts commands in their own sessions, beyond the outer Quack's process-group kill."""
    marker = f"33.{uuid.uuid4().int % 10**8}"
    result, elapsed = run_quack(
        tmp_path,
        [
            target("inner", f"(trap '' TERM; exec sleep {marker}) & wait"),
            target("top", f"{sys.executable} -m quack t:inner"),
        ],
        """
        import os, signal, threading
        threading.Timer(2.0, lambda: os.kill(os.getpid(), signal.SIGINT)).start()
        """,
    )
    time.sleep(0.5)

    assert result.returncode == 130, result.stderr
    assert elapsed < 15
    assert leftover(f"sleep {marker}") == ""


def test_a_second_signal_force_stops_commands_at_once(tmp_path):
    marker = f"34.{uuid.uuid4().int % 10**8}"
    result, elapsed = run_quack(
        tmp_path,
        [target("top", f"(trap '' TERM; exec sleep {marker}) & wait")],
        """
        import os, signal, threading
        threading.Timer(1.0, lambda: os.kill(os.getpid(), signal.SIGINT)).start()
        threading.Timer(1.5, lambda: os.kill(os.getpid(), signal.SIGINT)).start()
        """,
    )
    time.sleep(0.5)

    assert result.returncode == 130, result.stderr
    # Well before the 5-second grace period would have ended.
    assert elapsed < 4
    assert leftover(f"sleep {marker}") == ""
