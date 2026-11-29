import threading

import pytest

from quack.exceptions import CommandTerminatedError
from quack.services import shutdown
from quack.services.workspace import WorkspaceAccess


def hold(access_context, release: threading.Event) -> threading.Thread:
    entered = threading.Event()

    def run():
        with access_context():
            entered.set()
            release.wait()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    entered.wait()
    return thread


def test_close_waits_for_a_write_and_then_refuses_new_access():
    workspace = WorkspaceAccess()
    release = threading.Event()
    hold(workspace.write, release)

    assert workspace.close(timeout=0.1) is False
    release.set()
    assert workspace.close(timeout=1) is True
    with pytest.raises(CommandTerminatedError), workspace.write():
        pass
    with pytest.raises(CommandTerminatedError), workspace.read():
        pass


def test_close_does_not_wait_for_a_read():
    """Reads (archiving outputs) leave the workspace unchanged, so shutdown may abandon them."""
    workspace = WorkspaceAccess()
    release = threading.Event()
    hold(workspace.read, release)

    assert workspace.close(timeout=0.1) is True
    release.set()


@pytest.mark.parametrize(("depth", "grace"), [(0, 5.0), (1, 4.0), (2, 3.0), (9, 1.0)])
def test_each_nesting_level_gets_a_shorter_grace_period(monkeypatch, depth, grace):
    monkeypatch.setattr(shutdown, "_nesting_depth", depth)
    assert shutdown.grace_seconds() == grace
