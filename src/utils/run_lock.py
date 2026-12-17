"""Cross-platform, OS-held single-instance lock.

The operating system releases the lock when the owning process exits, so a
stale lock file never blocks a later run. No lock file cleanup is required.
"""
from __future__ import annotations

import atexit
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any


class SingleInstanceLock:
    """A non-blocking exclusive lock backed by the operating system."""

    def __init__(self, lock_path: str | os.PathLike[str]):
        self.lock_path = Path(lock_path)
        self._fd: int | None = None
        self._held = False

    def acquire(self) -> bool:
        """Try to acquire the lock; return False without blocking if held."""
        if self._held:
            return True
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                # A held first byte denies even a same-length write on Windows.
                # Only initialize an empty file before attempting the lock.
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"\0")
                os.lseek(fd, 0, os.SEEK_SET)
                try:
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                except OSError:
                    os.close(fd)
                    return False
            else:
                import fcntl

                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    os.close(fd)
                    return False

            holder = {
                "pid": os.getpid(),
                "started_at": datetime.now().isoformat(timespec="seconds"),
                "argv": list(os.sys.argv),
            }
            payload = json.dumps(holder, ensure_ascii=False).encode("utf-8")
            os.lseek(fd, 0, os.SEEK_SET)
            os.ftruncate(fd, 0)
            os.write(fd, payload)
            os.fsync(fd)
            self._fd = fd
            self._held = True
            atexit.register(self.release)
            return True
        except Exception:
            # Covers metadata/write failures after the OS lock was obtained.
            try:
                if os.name == "nt":
                    import msvcrt
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(fd)
            raise

    def read_holder(self) -> dict[str, Any] | None:
        """Best-effort read of the current holder; never raises for bad JSON."""
        try:
            if self._held and self._fd is not None:
                os.lseek(self._fd, 0, os.SEEK_SET)
                raw = os.read(self._fd, 65536).decode("utf-8").lstrip("\0")
            else:
                # On Windows another process's byte lock can deny even reads.
                raw = self.lock_path.read_text(encoding="utf-8").lstrip("\0")
            if not raw:
                return None
            value = json.loads(raw)
            return value if isinstance(value, dict) else None
        except (OSError, ValueError, UnicodeError):
            return None

    def release(self) -> None:
        """Release this process's lock. Safe to call repeatedly."""
        if not self._held or self._fd is None:
            return
        fd, self._fd = self._fd, None
        self._held = False
        try:
            if os.name == "nt":
                import msvcrt
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
        try:
            atexit.unregister(self.release)
        except (AttributeError, ValueError):
            pass

    def __enter__(self) -> "SingleInstanceLock":
        if not self.acquire():
            raise BlockingIOError(f"lock is held: {self.lock_path}")
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()
