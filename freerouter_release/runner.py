"""All operating-system effects used by the release tools.

Tests replace this class's command and network methods. File writes are confined to
callers' temporary roots (or to an explicitly requested unit installation directory).
"""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tarfile
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from io import BytesIO
from typing import Iterator, Sequence
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


@dataclass(frozen=True)
class HTTPResult:
    status: int | None
    body: bytes = b""
    error: str | None = None


class SystemRunner:
    """Production runner; no method performs service changes implicitly."""

    def run(
        self,
        args: Sequence[str],
        *,
        cwd: Path | None = None,
        env: dict[str, str] | None = None,
        check: bool = True,
        text: bool = True,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess:
        return subprocess.run(
            list(args),
            cwd=cwd,
            env=env,
            check=check,
            capture_output=True,
            text=text,
            timeout=timeout,
        )

    def http_get(self, url: str, *, timeout: float = 1.0, headers: dict[str, str] | None = None) -> HTTPResult:
        request_headers = {"User-Agent": "freerouter-release"}
        request_headers.update(headers or {})
        request = Request(url, method="GET", headers=request_headers)
        try:
            with urlopen(request, timeout=timeout) as response:  # noqa: S310
                return HTTPResult(response.status, response.read(65536))
        except HTTPError as exc:
            return HTTPResult(exc.code, error=f"HTTP {exc.code}")
        except (URLError, OSError) as exc:
            return HTTPResult(None, error=type(exc).__name__)

    def port_open(self, host: str, port: int, *, timeout: float = 0.25) -> bool | None:
        try:
            with socket.create_connection((host, port), timeout=timeout):
                return True
        except (ConnectionRefusedError, TimeoutError):
            return False
        except OSError:
            return None

    def mkdir(self, path: Path, *, mode: int = 0o755) -> None:
        path.mkdir(parents=True, exist_ok=True, mode=mode)

    def write_bytes(self, path: Path, content: bytes, *, mode: int = 0o644) -> None:
        """Atomically replace a regular file, refusing symlink traversal at the leaf."""
        if path.is_symlink():
            raise RuntimeError(f"refusing to replace symlink: {path}")
        self.mkdir(path.parent)
        fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(temporary, mode)
            os.replace(temporary, path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    def write_text(self, path: Path, content: str, *, mode: int = 0o644) -> None:
        self.write_bytes(path, content.encode("utf-8"), mode=mode)

    def write_json(self, path: Path, value: object) -> None:
        self.write_text(path, json.dumps(value, indent=2, sort_keys=True) + "\n")

    def switch_symlink(self, link: Path, target: str) -> None:
        if Path(target).is_absolute():
            raise ValueError("release links must be relative")
        if link.exists() and not link.is_symlink():
            raise RuntimeError(f"refusing to replace non-symlink: {link}")
        self.mkdir(link.parent)
        temporary = link.parent / f".{link.name}.tmp-{os.getpid()}"
        try:
            if temporary.is_symlink() or temporary.exists():
                temporary.unlink()
            os.symlink(target, temporary)
            os.replace(temporary, link)
        finally:
            if temporary.is_symlink():
                temporary.unlink()

    def remove_symlink(self, link: Path) -> None:
        if link.is_symlink():
            link.unlink()
        elif link.exists():
            raise RuntimeError(f"refusing to remove non-symlink: {link}")

    def copy_file(self, source: Path, destination: Path) -> None:
        if not source.is_file() or source.is_symlink():
            raise RuntimeError(f"not a regular source file: {source}")
        self.write_bytes(destination, source.read_bytes())

    def remove_tree(self, path: Path) -> None:
        if path.is_symlink():
            raise RuntimeError(f"refusing to recursively remove symlink: {path}")
        if path.exists():
            shutil.rmtree(path)

    def rename(self, source: Path, destination: Path) -> None:
        if destination.exists() or destination.is_symlink():
            raise FileExistsError(destination)
        os.rename(source, destination)

    def extract_tar(self, content: bytes, destination: Path) -> None:
        """Extract regular files/directories only; never trust archive link targets."""
        self.mkdir(destination)
        with tarfile.open(fileobj=BytesIO(content), mode="r:") as archive:
            members = archive.getmembers()
            for member in members:
                path = Path(member.name)
                if path.is_absolute() or ".." in path.parts:
                    raise RuntimeError(f"unsafe archive path: {member.name}")
                if not (member.isfile() or member.isdir()):
                    raise RuntimeError(f"links/devices are forbidden: {member.name}")
            archive.extractall(destination, members=members, filter="data")

    @contextmanager
    def temporary_directory(self) -> Iterator[Path]:
        with tempfile.TemporaryDirectory(prefix="freerouter-release-") as path:
            yield Path(path)

    @contextmanager
    def exclusive_lock(self, path: Path) -> Iterator[None]:
        self.mkdir(path.parent)
        with path.open("a+") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(f"deployment is already locked: {path}") from exc
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
