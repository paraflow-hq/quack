#!/usr/bin/env python3

from __future__ import annotations

import time

from loguru import logger

from quack.services.command_manager import CommandManager
from quack.services.workspace import WORKSPACE

# Matches the usual stop sequence (docker stop, systemd): SIGTERM, a short grace period, then SIGKILL. It stays well
# inside the 7.5 seconds GitHub Actions waits between SIGINT and SIGTERM when it cancels a job.
TERMINATION_GRACE_SECONDS = 5.0
KILL_WAIT_SECONDS = 2.0
_POLL_SECONDS = 0.05


def shutdown_after_signal() -> None:
    """Stop all work once a signal's SystemExit has unwound the main thread.

    Worker threads are daemons that the interpreter freezes at exit, so before exiting this stops every command
    (including one a worker was still spawning), lets the workspace write in flight finish, and refuses new ones.
    It runs outside the signal handler, so it may take locks and log; another signal interrupts it and exits at once.
    """
    deadline = time.monotonic() + TERMINATION_GRACE_SECONDS
    manager = CommandManager._instance
    commands = manager.terminate_all() if manager is not None else []
    drained = WORKSPACE.close(timeout=_remaining(deadline))

    while any(command.group_alive() for command in commands) and _remaining(deadline) > 0:
        time.sleep(_POLL_SECONDS)
    survivors = [command for command in commands if command.group_alive()]
    for command in survivors:
        command.kill()
    if survivors:
        logger.warning(f"{len(survivors)} 个命令未在 {TERMINATION_GRACE_SECONDS:g} 秒内响应 SIGTERM，已强制结束")

    if not drained:
        drained = WORKSPACE.close(timeout=KILL_WAIT_SECONDS)
    if not drained:
        logger.warning("工作区写入未能在退出前结束，部分输出可能不完整")


def _remaining(deadline: float) -> float:
    return max(0.0, deadline - time.monotonic())
