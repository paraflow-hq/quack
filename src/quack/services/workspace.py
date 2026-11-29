#!/usr/bin/env python3

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager

from quack.exceptions import CommandTerminatedError


class WorkspaceWrites:
    """Serializes every write into the shared workspace and lets shutdown drain the one in flight.

    Builds and cache restores write into the shared workspace, and targets do not declare every file they touch
    (tool caches, build info, package installs). Every workspace write therefore runs one at a time; only remote
    cache lookups, downloads and uploads run concurrently. Writes run on daemon worker threads, which the interpreter
    freezes at exit, so shutdown closes the workspace and waits for the current write instead of abandoning it.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._closed = False

    @contextmanager
    def write(self) -> Iterator[None]:
        with self._lock:
            if self._closed:
                raise CommandTerminatedError("Quack is shutting down; the workspace write was skipped")
            yield

    def close(self, timeout: float) -> bool:
        """Refuse new writes and wait up to `timeout` seconds for the current one; return whether it finished."""
        # Closed before waiting, so a writer queued behind the current one backs out instead of starting.
        self._closed = True
        acquired = self._lock.acquire(timeout=timeout)
        if acquired:
            self._lock.release()
        return acquired


WORKSPACE = WorkspaceWrites()
