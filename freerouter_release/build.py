"""Immutable source archive, virtualenv and integrity manifest creation."""

from __future__ import annotations

from datetime import datetime, timezone
import fnmatch
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Callable

from freerouter_release.config import DeploymentConfig, require_production_opt_in
from freerouter_release.locking import dependency_hash
from freerouter_release.runner import SystemRunner
from freerouter_release.util import (
    read_manifest,
    release_files,
    safe_relative,
    sanitize_repository,
    sha256,
)

# These self-contained pages are runtime assets, not disposable lab reports.
# Keep the rest of reports/ (screenshots, captures and raw experiments) out.
RUNTIME_REPORT_ASSETS = (
    "reports/router/nim-settings.html",
    "reports/router/opencode-go-settings.html",
    "reports/router/how-to-connect.html",
)

# Exclusions are applied to git archive and repeated after extraction.
EXCLUDED_PATHS = (
    ".env",
    ".env.*",
    ".worktree",
    ".worktree/*",
    ".tmp",
    ".tmp/*",
    "reports",
    "reports/*",
    "router.env",
    "image-api-key",
    "NIM_MONITOR_PROBE_KEY",
    "NIM_API_KEYS",
)
SECRET_NAMES = {
    ".env",
    "router.env",
    "image-api-key",
    "nim_monitor_probe_key",
    "nim_api_keys",
    "id_rsa",
    "id_ed25519",
}
SECRET_SUFFIXES = (".pem", ".p12", ".pfx", ".key", ".keystore", ".cookie", ".cookies")


def excluded(path: str) -> bool:
    if path in RUNTIME_REPORT_ASSETS:
        return False
    parts = Path(path).parts
    lowered = [part.lower() for part in parts]
    if any(part in {".worktree", ".tmp", "reports"} for part in parts):
        return True
    if any(fnmatch.fnmatch(path, pattern) for pattern in EXCLUDED_PATHS):
        return True
    for part in lowered:
        if part in SECRET_NAMES or part.endswith(SECRET_SUFFIXES):
            return True
        if part.startswith(".env"):
            return True
        if "cookie" in part or "credential" in part:
            return True
        # Scripts which detect or describe secrets are source code, not secret
        # artifacts. Actual secret-bearing names are rejected by SECRET_NAMES,
        # private-key suffixes and the separate content gate.
        if "secret" in part and Path(path).suffix.lower() not in {".py", ".js", ".sh", ".md"}:
            return True
        if "chrome" in part and any(
            word in part for word in ("profile", "cookie", "login", "session", "history")
        ):
            return True
    return False


def validate_tree(root: Path) -> None:
    for path in root.rglob("*"):
        relative = path.relative_to(root).as_posix()
        if path.is_dir() and not path.is_symlink():
            continue
        if relative == ".venv" or relative.startswith(".venv/"):
            # The generated virtualenv legitimately uses relative symlinks
            # (bin/python -> python3, lib64 -> lib); it is rebuilt per release
            # and excluded from SHA256SUMS, so skip archive-style checks.
            continue
        if excluded(relative):
            raise RuntimeError(f"forbidden content in release: {relative}")
        if path.is_symlink():
            raise RuntimeError(f"archive unexpectedly contains a symlink: {relative}")


class ReleaseBuilder:
    def __init__(
        self,
        repository: Path,
        *,
        runner: SystemRunner | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.repository = repository.absolute()
        self.runner = runner or SystemRunner()
        self.now = now or (lambda: datetime.now(timezone.utc))

    def _git(self, *args: str, text: bool = True, check: bool = True) -> subprocess.CompletedProcess:
        result = self.runner.run(
            ["git", "-C", str(self.repository), *args], text=text, check=False
        )
        if check and result.returncode:
            error = result.stderr if text else result.stderr.decode(errors="replace")
            raise RuntimeError(error.strip() or "git failed")
        return result

    def build(
        self,
        ref: str,
        *,
        output_root: Path | None = None,
        skip_venv: bool = False,
        live: bool = False,
    ) -> dict:
        # ``^{commit}`` accepts any commit-ish, never a working tree or index.
        commit = self._git("rev-parse", "--verify", f"{ref}^{{commit}}").stdout.strip()
        if not re.fullmatch(r"[0-9a-f]{40}", commit):
            raise RuntimeError("ref did not resolve to a full commit hash")
        config = DeploymentConfig.load(output_root)
        require_production_opt_in(config.root, live, "build")
        built = self.now().astimezone(timezone.utc)
        release_id = f"{built.strftime('%Y%m%dT%H%M%S')}Z-{commit}"
        destination = config.release(release_id)
        if destination.exists() or destination.is_symlink():
            raise FileExistsError(destination)
        # Git pathspec exclusions cannot be selectively re-included. Select the
        # commit's files first, so non-runtime reports never enter the archive.
        listing = self._git("ls-tree", "-r", "--name-only", "-z", commit)
        source_paths = [
            path for path in listing.stdout.split("\0") if path and not excluded(path)
        ]
        if not source_paths:
            raise RuntimeError("commit has no files eligible for a release")
        archive = self._git(
            "archive", "--format=tar", commit, "--", *source_paths, text=False
        )
        self.runner.extract_tar(archive.stdout, destination)
        try:
            validate_tree(destination)
            lock = destination / "requirements.lock"
            if not lock.is_file():
                raise RuntimeError("commit must contain requirements.lock; run lock first")
            if not skip_venv:
                self._build_venv(destination, lock)
            dependency_digest = dependency_hash(lock)
            remote = self._git("config", "--get", "remote.origin.url", check=False)
            metadata = {
                "release_id": release_id,
                "commit": commit,
                "built_at": built.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "python": {
                    "version": ".".join(map(str, sys.version_info[:3])),
                    "executable": sys.executable,
                },
                "dependencies": {
                    "file": "requirements.lock",
                    "sha256": dependency_digest,
                },
                "source_repository": sanitize_repository(remote.stdout.strip()),
                "virtualenv": not skip_venv,
            }
            self.runner.write_json(destination / "release.json", metadata)
            files = release_files(destination)
            manifest = "".join(f"{sha256(destination / name)}  {name}\n" for name in files)
            self.runner.write_text(destination / "SHA256SUMS", manifest)
            if not skip_venv:
                metadata["runtime_inventory"] = self._runtime_inventory(destination)
                self.runner.write_json(destination / "release.json", metadata)
            metadata["source_files"] = len(files)
            return metadata
        except BaseException:
            self.runner.remove_tree(destination)
            raise

    @staticmethod
    def _runtime_inventory(destination: Path) -> dict:
        """Fingerprint generated venv metadata without hashing host symlinks.

        The virtualenv is rebuilt, not immutable source. Package METADATA files
        still provide a useful tamper check and complete package inventory.
        """
        packages = {}
        for metadata_path in sorted(destination.glob(".venv/lib/python*/site-packages/*.dist-info/METADATA")):
            relative = metadata_path.relative_to(destination).as_posix()
            packages[relative] = sha256(metadata_path)
        return {
            "python_executable": ".venv/bin/python",
            "package_metadata": packages,
            "scope": "generated virtualenv; host interpreter symlinks are platform-owned",
        }

    def _build_venv(self, destination: Path, lock: Path) -> None:
        self.runner.run([sys.executable, "-m", "venv", str(destination / ".venv")])
        self.runner.run(
            [
                str(destination / ".venv/bin/python"),
                "-m",
                "pip",
                "install",
                "--disable-pip-version-check",
                "-r",
                str(lock),
            ],
            cwd=destination,
        )


def verify_release_integrity(release: Path) -> dict:
    manifest_path = release / "SHA256SUMS"
    metadata_path = release / "release.json"
    if not manifest_path.is_file() or not metadata_path.is_file():
        raise RuntimeError("release.json and SHA256SUMS are required")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    manifest = read_manifest(manifest_path)
    errors = []
    for name in sorted(set(manifest) | set(release_files(release))):
        path = release / safe_relative(name)
        if name not in manifest:
            errors.append(f"unlisted file: {name}")
        elif not path.is_file() or path.is_symlink():
            errors.append(f"missing file: {name}")
        elif sha256(path) != manifest[name]:
            errors.append(f"checksum mismatch: {name}")
    if sha256(release / "requirements.lock") != metadata["dependencies"]["sha256"]:
        errors.append("dependency lock hash does not match release.json")
    if metadata.get("virtualenv"):
        inventory = metadata.get("runtime_inventory") or {}
        expected_packages = inventory.get("package_metadata") or {}
        if inventory.get("python_executable") != ".venv/bin/python" or not expected_packages:
            errors.append("generated virtualenv package inventory is missing")
        actual_packages = {
            path.relative_to(release).as_posix(): sha256(path)
            for path in release.glob(".venv/lib/python*/site-packages/*.dist-info/METADATA")
            if path.is_file() and not path.is_symlink()
        }
        if actual_packages != expected_packages:
            errors.append("generated virtualenv package metadata drift")
    if errors:
        raise RuntimeError("release integrity failed: " + "; ".join(errors))
    return {"ok": True, "files": len(manifest), "release": metadata}
