#!/usr/bin/env python3
"""Reject local secret artifacts without ever printing their contents.

The scan is deliberately local: index blobs, tracked worktree files, and
non-ignored untracked files are inspected independently.  It needs only git and
the Python standard library and makes no changes to the repository.
"""

from __future__ import annotations

import argparse
import json
import re
import struct
import subprocess
import sys
import zlib
from dataclasses import asdict, dataclass
from pathlib import Path, PurePosixPath

MAX_CONTENT_BYTES = 256 * 1024
_EXAMPLE_MARKERS = (".example.", ".sample.", ".template.")
_GENERIC_NAME_RE = re.compile(
    r"(?:^|[-_.])(?:secrets?|credentials?|api[-_.]?keys?|"
    r"(?:access|auth|refresh|session|bearer)[-_.]?tokens?)(?:$|[-_.])"
)
_ENV_NAME_RE = re.compile(r"^\.env(?:\..+)?$")
_PRIVATE_KEY_NAME_RE = re.compile(
    r"(?:^|[-_.])private[-_.]?key(?:$|[-_.])|"
    r"(?:^id_(?:rsa|dsa|ecdsa|ed25519)$)|(?:\.(?:pem|key|p12|pfx|jks)$)",
    re.IGNORECASE,
)
# Whole-line shell/JSON/YAML/TOML assignments only.  This avoids interpreting
# ordinary Python annotations and prose as credentials.  Values never leave the
# scanner; reports contain only this rule identifier.
_ASSIGNMENT_RE = re.compile(
    r"^[\t ]*(?:export[\t ]+)?[\"']?"
    r"(?:(?:[A-Z][A-Z0-9_]*_)?(?:API_KEY|API_KEYS|ACCESS_TOKEN|AUTH_TOKEN|"
    r"REFRESH_TOKEN|SECRET|CLIENT_SECRET|PASSWORD|PASSWD|CREDENTIAL|NIM_MONITOR_PROBE_KEY|"
    r"PRIVATE_KEY)|api[_-]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|"
    r"password|passwd|private[_-]?key|credential)"
    r"[\"']?[\t ]*[:=][\t ]*"
    r"(?:[rubfRUBF]{0,2})?([\"'])(?P<quoted>[^\"'\r\n]{1,4096})\1"
    r"[\t ]*[,;]?[\t ]*(?:#.*)?$"
    r"|"
    r"^[\t ]*(?:export[\t ]+)?"
    r"(?:(?:[A-Z][A-Z0-9_]*_)?(?:API_KEY|API_KEYS|ACCESS_TOKEN|AUTH_TOKEN|"
    r"REFRESH_TOKEN|SECRET|CLIENT_SECRET|PASSWORD|PASSWD|CREDENTIAL|NIM_MONITOR_PROBE_KEY|"
    r"PRIVATE_KEY)|api[_-]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|"
    r"password|passwd|private[_-]?key|credential)"
    r"[\t ]*[:=][\t ]*(?P<bare>[^\s,;#\r\n]+)[\t ]*(?:#.*)?$",
    re.IGNORECASE | re.MULTILINE,
)
_PLACEHOLDER_VALUES = {
    "changeme",
    "change-me",
    "dummy",
    "example",
    "example-key",
    "example-secret",
    "example-token",
    "fake",
    "fake-key",
    "fake-secret",
    "fake-token",
    "none",
    "null",
    "placeholder",
    "redacted",
    "sample",
    "secret",
    "test",
    "test-key",
    "test-secret",
    "test-token",
    "token",
    "your-api-key",
    "your-secret",
    "your-token",
    "xxx",
    "xxxx",
    "xxxxx",
    "<redacted>",
    "${secret}",
    "${token}",
    "${api_key}",
}
_PRIVATE_KEY_MARKERS = tuple(
    "-----BEGIN " + label + "PRIVATE KEY-----"
    for label in ("", "RSA ", "EC ", "OPENSSH ")
) + ("-----BEGIN PGP " + "PRIVATE KEY BLOCK-----",)


@dataclass(frozen=True)
class Finding:
    path: str
    source: str
    rule: str
    detail: str


def _run_git(root: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ["git", "-C", str(root), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def _git_paths(root: Path) -> list[str]:
    result = _run_git(
        root,
        "ls-files",
        "-z",
        "--cached",
        "--others",
        "--exclude-standard",
    )
    if result.returncode:
        raise RuntimeError(_error_message("git ls-files", result))
    return sorted(
        path.decode("utf-8", errors="surrogateescape")
        for path in result.stdout.split(b"\0")
        if path
    )


def _index_entries(root: Path) -> dict[str, list[tuple[int, str, str]]]:
    result = _run_git(root, "ls-files", "-z", "--stage")
    if result.returncode:
        raise RuntimeError(_error_message("git ls-files --stage", result))
    entries: dict[str, list[tuple[int, str, str]]] = {}
    for record in result.stdout.split(b"\0"):
        if not record:
            continue
        try:
            metadata, raw_path = record.split(b"\t", 1)
            mode, object_id, raw_stage = metadata.split()
            stage = int(raw_stage)
        except (ValueError, TypeError) as exc:
            raise RuntimeError("cannot parse git index metadata") from exc
        path = raw_path.decode("utf-8", errors="surrogateescape")
        entries.setdefault(path, []).append((stage, object_id.decode("ascii"), mode.decode("ascii")))
    return entries


def _error_message(action: str, result: subprocess.CompletedProcess[bytes]) -> str:
    detail = result.stderr.decode("utf-8", errors="replace").strip()
    return f"{action} failed: {detail or f'exit {result.returncode}'}"


def _status_sources(root: Path) -> dict[str, set[str]]:
    result = _run_git(root, "status", "-z", "--porcelain=v1", "--untracked-files=all")
    if result.returncode:
        raise RuntimeError(_error_message("git status", result))
    sources: dict[str, set[str]] = {}
    records = result.stdout.split(b"\0")
    index = 0
    while index < len(records):
        record = records[index]
        index += 1
        if len(record) < 4:
            continue
        status, raw_path = record[:2], record[3:]
        if status[:1] in b"RC" or status[1:2] in b"RC":
            index += 1  # A rename/copy has a second NUL-separated path.
        path = raw_path.decode("utf-8", errors="surrogateescape")
        item = sources.setdefault(path, set())
        if status == b"??":
            item.add("untracked")
            continue
        if status[:1] not in (b" ", b"?"):
            item.add("staged")
        if status[1:2] not in (b" ", b"?"):
            item.add("unstaged")
    return sources


def _is_example(path: PurePosixPath) -> bool:
    lowered = path.name.lower()
    return (
        lowered.startswith("test_")
        or "example" in lowered
        or "sample" in lowered
        or "template" in lowered
        or lowered in {".env.example", ".env.sample", ".env.template"}
        or any(marker in lowered for marker in _EXAMPLE_MARKERS)
        or lowered.endswith((".example", ".sample", ".template"))
        or any(part.lower() in {"examples", "example", "samples"} for part in path.parts)
    )


def _is_test_or_doc(path: PurePosixPath) -> bool:
    parts = {part.lower() for part in path.parts[:-1]}
    name = path.name.lower()
    return bool(
        parts.intersection({"doc", "docs", "documentation", "test", "tests", "fixtures"})
        or name.startswith("test_")
        or name.endswith(("_test.py", ".md", ".rst"))
        or "fixture" in name
        or "example" in name
        or "sample" in name
    )


def path_rules(path_text: str) -> list[str]:
    """Return path-only rejections; examples and disposable fixtures are exempt."""
    path = PurePosixPath(path_text)
    name = path.name.lower()
    parts = tuple(part.lower() for part in path.parts)
    example = _is_example(path)
    fixture = _is_test_or_doc(path)

    # This operational location is always forbidden, including an empty file.
    if len(parts) >= 2 and parts[-2:] == ("config", "image-api-key"):
        return ["forbidden-operational-key-path"]

    rules: list[str] = []
    if name == "router.env" and not example and not fixture:
        rules.append("router-environment-file")
    if _ENV_NAME_RE.match(name) and not example and not fixture:
        rules.append("real-environment-file")
    if not example and not fixture:
        if name == "image-api-key":
            rules.append("image-api-key-file")
        if _GENERIC_NAME_RE.search(name) and not (
            name.startswith("check_secret_") and name.endswith(".py")
        ):
            rules.append("secret-credential-token-file")
        if _PRIVATE_KEY_NAME_RE.search(name):
            rules.append("private-key-file")
    return rules


def _read_index_blob(root: Path, object_id: str) -> bytes | None:
    size = _run_git(root, "cat-file", "-s", object_id)
    if size.returncode:
        raise RuntimeError(_error_message("git cat-file -s", size))
    try:
        if int(size.stdout.strip()) > MAX_CONTENT_BYTES:
            return None
    except ValueError as exc:
        raise RuntimeError("git returned an invalid blob size") from exc
    result = _run_git(root, "cat-file", "blob", object_id)
    if result.returncode:
        raise RuntimeError(_error_message("git cat-file blob", result))
    return result.stdout


def _binary_is_metadata_only(data: bytes) -> bool:
    """Accept only a conservative PNG allowlist with all metadata scanned.

    Unknown ancillary chunks (including eXIf/private chunks) fail closed. PNG
    keyword/NUL framing is removed before applying the ordinary text rules.
    """
    if not data.startswith(b"\x89PNG\r\n\x1a\n"):
        return False
    # Pixel data and standardized non-text rendering metadata carry no strings.
    allowed = {
        b"IHDR", b"PLTE", b"IDAT", b"IEND", b"tRNS", b"cHRM", b"gAMA",
        b"iCCP", b"sBIT", b"sRGB", b"bKGD", b"hIST", b"pHYs", b"sPLT",
        b"tIME", b"acTL", b"fcTL", b"fdAT",
    }
    offset = 8
    seen_end = False
    saw_header = False
    while offset + 12 <= len(data):
        size = struct.unpack(">I", data[offset:offset + 4])[0]
        kind = data[offset + 4:offset + 8]
        end = offset + 12 + size
        if end > len(data):
            return False
        payload = data[offset + 8:offset + 8 + size]
        if kind == b"IHDR":
            saw_header = size == 13
        elif kind in {b"tEXt", b"zTXt", b"iTXt"}:
            try:
                if kind == b"tEXt":
                    keyword, separator, text = payload.partition(b"\0")
                    if not separator or not keyword:
                        return False
                elif kind == b"zTXt":
                    keyword, compressed = payload.split(b"\0", 1)
                    if not keyword or len(compressed) < 2 or compressed[0] != 0:
                        return False
                    text = zlib.decompress(compressed[1:])
                else:
                    keyword, separator, remainder = payload.partition(b"\0")
                    if not separator or not keyword or len(remainder) < 4:
                        return False
                    compression, method = remainder[0], remainder[1]
                    if method != 0 or compression not in {0, 1}:
                        return False
                    # Skip compressed/keyword metadata, language and translated
                    # keyword before reaching the actual UTF-8/Latin-1 text.
                    rest = remainder[2:]
                    _language, first, rest = rest.partition(b"\0")
                    _translated, second, text = rest.partition(b"\0")
                    if not first or not second:
                        return False
                    if compression:
                        text = zlib.decompress(text)
            except (ValueError, zlib.error):
                return False
            # tEXt/zTXt are Latin-1 by specification; iTXt is UTF-8.
            normalized = text.decode("latin-1").encode("utf-8") if kind != b"iTXt" else text
            if kind == b"iTXt":
                try:
                    normalized.decode("utf-8")
                except UnicodeDecodeError:
                    return False
            if content_rules(normalized, "metadata.txt"):
                return False
        elif kind not in allowed or kind.startswith(b"prVt") or kind.startswith(b"caNv"):
            return False
        offset = end
        if kind == b"IEND":
            seen_end = True
            break
    return seen_end and saw_header and offset == len(data)


def _read_worktree(root: Path, path: str) -> bytes | None:
    candidate = root.joinpath(*PurePosixPath(path).parts)
    try:
        if not candidate.is_file() or candidate.is_symlink():
            return None
        if candidate.stat().st_size > MAX_CONTENT_BYTES:
            return None
        with candidate.open("rb") as handle:
            return handle.read(MAX_CONTENT_BYTES + 1)
    except OSError as exc:
        raise RuntimeError(f"cannot read worktree file {path}: {exc.strerror}") from exc


def _clean_scalar(raw: str) -> str:
    value = raw.strip().strip("\"'")
    lowered = value.lower()
    if (
        lowered.endswith(("_file", "_path", "_dir", "_directory", "_env", "_name"))
        or lowered.startswith(("config.", "settings.", "self.", "os.environ"))
        or not value
        or lowered in _PLACEHOLDER_VALUES
        or set(value) <= {"*", "x", "X", "-", "_", ".", "<", ">"}
        or (value.startswith("${") and value.endswith("}"))
        or (value.startswith("<") and value.endswith(">"))
        or "example" in lowered
        or "placeholder" in lowered
        or "redacted" in lowered
        or "your-" in lowered
        or "replace" in lowered
        or lowered.startswith(("<", "/path/to/", "$(cat ", "f\"", "f'"))
        or re.search(r"[.$\w]\w*\([^)]*\)\s*(?:\.[A-Za-z_]\w*)*$", value)
        or lowered.startswith(("dummy", "fake", "test-", "sample-"))
    ):
        return ""
    return value


def content_rules(data: bytes | None, path_text: str = "") -> list[str]:
    """Scan one text file; never return matched secret material."""
    if data is None or b"\0" in data:
        return []
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return []
    if not text.strip():
        return []
    fixture = _is_test_or_doc(PurePosixPath(path_text))
    if any(marker in text for marker in _PRIVATE_KEY_MARKERS) and not (
        fixture and "_PRIVATE_KEY_MARKERS" in text and "split(" in text
    ):
        return ["private-key-content"]
    for match in _ASSIGNMENT_RE.finditer(text):
        value = match.group("quoted") or match.group("bare") or ""
        # Test fixtures legitimately contain synthetic credentials; path rules
        # for real artifacts still apply unless the file is itself a fixture.
        cleaned = _clean_scalar(value)
        if cleaned and not fixture:
            return ["credential-assignment"]
        if cleaned and fixture and not re.search(
            r"(?:synthetic|fixture|not[-_ ]real|dummy|fake|example|placeholder)",
            cleaned,
            re.IGNORECASE,
        ) and not (
            re.fullmatch(r"[A-Za-z0-9_.\-,\[\]()\s'\"]+", cleaned)
            and re.match(
                r"(?:test|sample|fake|dummy|k[0-9]+(?:,k[0-9]+)*$|secret$|"
                r"bytes\(|headers\[|pg_call\[|must-never|same$)",
                cleaned,
                re.IGNORECASE,
            )
        ):
            # Docs/tests are not a blanket hiding place. Only clearly labelled
            # disposable values are tolerated; never print the matched value.
            return ["credential-assignment-in-test-or-doc"]
    return []


def scan(root: Path) -> tuple[list[Finding], int, list[str]]:
    paths = _git_paths(root)
    indexed = _index_entries(root)
    statuses = _status_sources(root)
    findings: list[Finding] = []
    skipped: list[str] = []
    checked = 0

    def add(path: str, source: str, rules: list[str], content: bool) -> None:
        for rule in rules:
            findings.append(
                Finding(
                    path=path,
                    source=source,
                    rule=rule,
                    detail=(
                        "suspicious text content; value omitted"
                        if content
                        else "forbidden secret-artifact path"
                    ),
                )
            )

    for path in paths:
        rules = path_rules(path)
        sources = set(statuses.get(path, ()))
        # A file staged for deletion has no worktree source to read.
        object_entries = indexed.get(path, [])
        if "staged" in sources and not (root / path).exists() and not object_entries:
            sources.discard("unstaged")
        if not sources:
            sources.add("index" if object_entries else "unstaged")
        if "staged" in sources and not object_entries:
            # Should not occur for a normal git index; retain a path finding and
            # avoid accidentally substituting worktree content for staged data.
            add(path, "staged", rules, content=False)
            skipped.append(f"{path}:staged:index-blob-unavailable")
            sources.remove("staged")
        if "index" in sources and not object_entries:
            sources.remove("index")
            sources.add("unstaged")

        for stage, object_id, mode in sorted(object_entries):
            source = "staged" if "staged" in sources else "index"
            if stage:
                source = f"unmerged-stage-{stage}"
            add(path, source, rules, content=False)
            if mode == "160000":
                # A gitlink names a commit in another repository, not a blob in
                # this object database. Its own worktree needs a separate scan.
                skipped.append(f"{path}:{source}:submodule-content-not-scanned")
                continue
            if stage:
                skipped.append(f"{path}:{source}:unmerged-blob")
                continue
            blob = _read_index_blob(root, object_id)
            if blob is None:
                streamed = _run_git(root, "cat-file", "blob", object_id)
                if streamed.returncode:
                    raise RuntimeError(_error_message("git cat-file blob", streamed))
                blob = streamed.stdout
            if _binary_is_metadata_only(blob):
                checked += 1
            elif b"\0" in blob:
                skipped.append(f"{path}:{source}:binary-content-requires-manual-review")
            else:
                try:
                    blob.decode("utf-8")
                except UnicodeDecodeError:
                    skipped.append(f"{path}:{source}:non-utf8-content-requires-manual-review")
                else:
                    checked += 1
                    add(path, source, content_rules(blob, path), content=True)

        worktree_sources = sources.intersection({"unstaged", "untracked"})
        # Also inspect a tracked file with local changes even when it is staged.
        if "unstaged" in statuses.get(path, set()):
            worktree_sources.add("unstaged")
        candidate = root.joinpath(*PurePosixPath(path).parts)
        if object_entries and candidate.is_file() and not candidate.is_symlink():
            # assume-unchanged/skip-worktree deliberately hide status changes.
            # Compare bytes with the stage-0 blob instead of trusting status.
            stage_zero = next((entry for entry in object_entries if entry[0] == 0), None)
            if stage_zero and stage_zero[2] != "160000":
                current = candidate.read_bytes()
                committed = _read_index_blob(root, stage_zero[1])
                if committed is None:
                    committed = _run_git(root, "cat-file", "blob", stage_zero[1]).stdout
                if current != committed:
                    worktree_sources.add("unstaged")
        if worktree_sources:
            data = _read_worktree(root, path)
            source = "untracked" if "untracked" in worktree_sources else "unstaged"
            add(path, source, rules, content=False)
            if data is None:
                candidate = root.joinpath(*PurePosixPath(path).parts)
                if candidate.is_symlink() or not candidate.is_file():
                    skipped.append(f"{path}:{source}:symlink-or-missing-content-not-scanned")
                else:
                    data = candidate.read_bytes()
            if data is not None:
                if _binary_is_metadata_only(data):
                    checked += 1
                elif b"\0" in data:
                    skipped.append(f"{path}:{source}:binary-content-requires-manual-review")
                else:
                    try:
                        data.decode("utf-8")
                    except UnicodeDecodeError:
                        skipped.append(f"{path}:{source}:non-utf8-content-requires-manual-review")
                    else:
                        checked += 1
                        add(path, source, content_rules(data, path), content=True)
    return findings, checked, sorted(set(skipped))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--git-root",
        type=Path,
        default=Path.cwd(),
        help="repository to inspect (default: current directory)",
    )
    parser.add_argument("--json", action="store_true", help="emit a JSON report")
    args = parser.parse_args(argv)
    root = args.git_root.expanduser().absolute()
    try:
        resolved = _run_git(root, "rev-parse", "--show-toplevel")
        if resolved.returncode:
            raise RuntimeError(_error_message("not a git repository", resolved))
        root = Path(resolved.stdout.decode().strip())
        findings, checked, skipped = scan(root)
    except (OSError, RuntimeError) as exc:
        print(f"secret-artifact gate error: {exc}", file=sys.stderr)
        return 2

    report = {
        "status": "FAIL" if findings or skipped else "PASS",
        "git_root": str(root),
        "files_scanned": checked,
        "findings": [asdict(finding) for finding in findings],
        "skipped": skipped,
        "limits": {
            "max_content_bytes": MAX_CONTENT_BYTES,
            "content": "UTF-8 text and PNG metadata; other binary files fail closed; values never printed",
        },
    }
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        for finding in findings:
            print(
                f"SECRET ARTIFACT: {finding.path} [{finding.source}] "
                f"{finding.rule}: {finding.detail}",
                file=sys.stderr,
            )
        for skipped_item in skipped:
            print(f"UNREVIEWED ARTIFACT: {skipped_item}", file=sys.stderr)
        print(
            f"secret-artifact gate: {report['status']} "
            f"({len(findings)} findings; {len(skipped)} skipped; "
            f"{checked} content snapshots checked)",
            file=sys.stderr if findings or skipped else sys.stdout,
        )
    return int(bool(findings or skipped))


if __name__ == "__main__":
    raise SystemExit(main())
