#!/usr/bin/env python3
"""Collect bounded read-only evidence; this does not prove absolute isolation.

``snapshot`` and ``journal`` never start, stop, reload, enable or disable a
unit. ``compare`` performs no system queries at all. Missing user services are
valid evidence, not a command failure. Reports are JSON and contain no unit
file or journal message bodies. A clean comparison only covers observed fields
in its time window: modify-then-restore and unobserved side effects remain
invisible. OS permissions are the enforcement boundary.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Protocol

FORMAT_VERSION = 1
DEFAULT_CONFIG = (
    Path(__file__).resolve().parents[1] / "config" / "deployment.example.json"
)
FIELDS = (
    "Id",
    "MainPID",
    "ExecMainStartTimestamp",
    "ActiveState",
    "UnitFileState",
    "InvocationID",
)
JOB_WORD_RE = re.compile(
    r"\b(?:start|stop|restart|reload|enable|disable)(?:ing|ed)?\b", re.I
)
STATE_WORD_RE = re.compile(
    r"\b(?:started|starting|stopped|stopping|deactivating|activating|failed|"
    r"succeeded|main process exited|state change|unit is inactive)\b",
    re.I,
)
JOURNAL_UNIT_FIELDS = (
    "UNIT",
    "USER_UNIT",
    "SYSTEMD_USER_UNIT",
    "OBJECT_USER_UNIT",
    "OBJECT_SYSTEMD_USER_UNIT",
    "OBJECT_UNIT",
)


class Runner(Protocol):
    def run(
        self, args: list[str], *, check: bool = False, **kwargs: object
    ) -> subprocess.CompletedProcess[str]: ...


class CommandRunner:
    def run(
        self, args: list[str], *, check: bool = False, **kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            args,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
            **kwargs,
        )


def _utc_now() -> str:
    return dt.datetime.now(dt.UTC).isoformat()


def _write_json(path: Path, report: dict) -> None:
    if path.exists() and path.is_dir():
        raise ValueError(f"report output is a directory: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _read_json(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"JSON report must be an object: {path}")
    return data


def _error_text(result: subprocess.CompletedProcess[str]) -> str:
    return (result.stderr or result.stdout or f"exit {result.returncode}").strip()


def _command(runner: Runner, args: list[str]) -> subprocess.CompletedProcess[str]:
    try:
        return runner.run(args, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return subprocess.CompletedProcess(args, 127, "", str(exc))


def _load_config(path: Path) -> dict:
    data = _read_json(path)
    if not isinstance(data.get("components"), dict):
        raise ValueError("deployment configuration has no components object")
    return data


def _declared_units(config: dict) -> dict[str, list[str]]:
    declared: dict[str, list[str]] = {}
    for component in ("text", "images", "monitor"):
        spec = config["components"].get(component) or {}
        units = list(spec.get("units") or [])
        units.extend(spec.get("operations_units") or [])
        if spec.get("unit"):
            units.append(spec["unit"])
        if len(units) != len(set(units)):
            raise ValueError(f"duplicate configured unit in {component}")
        declared[component] = units
    return declared


def _unit_listing(runner: Runner) -> tuple[list[dict], list[str]]:
    """Return available unit metadata; both user-manager queries are read-only."""
    entries: list[dict] = []
    errors: list[str] = []
    for kind, command in (
        ("unit_file", "list-unit-files"),
        ("loaded_unit", "list-units"),
    ):
        args = [
            "systemctl",
            "--user",
            command,
            "--all",
            "--full",
            "--no-legend",
            "--no-pager",
            "--plain",
        ]
        result = _command(runner, args)
        if result.returncode:
            errors.append(f"{command}: {_error_text(result)}")
            continue
        for raw_line in result.stdout.splitlines():
            columns = raw_line.split()
            if len(columns) < 2:
                continue
            if kind == "unit_file":
                name, state = columns[:2]
                if "." not in name:
                    continue
                entries.append({"name": name, "unit_file_state": state})
            else:
                name, active = columns[0], columns[2] if len(columns) > 2 else "unknown"
                if "." not in name:
                    continue
                entries.append({"name": name, "active_state": active})
    if not entries and errors:
        # Preserve an empty unit set for a missing service, but record that the
        # discovery itself was inconclusive. It is not evidence of no service.
        return [], errors
    return entries, errors


def _instance_name(template: str, instance: str) -> str:
    prefix, suffix = template.split("@", 1)
    return f"{prefix}@{instance}{suffix}"


def _expand_units(
    declared: dict[str, list[str]], listing: list[dict]
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    available = {entry["name"] for entry in listing}
    expanded: dict[str, list[str]] = {}
    template_instances: dict[str, list[str]] = {}
    for component, units in declared.items():
        selected: set[str] = set()
        for name in units:
            if "@." not in name:
                selected.add(name)
                continue
            prefix, suffix = name.split("@", 1)
            marker = prefix + "@"
            instances = sorted(
                unit[len(marker) : -len(suffix)] if suffix else unit[len(marker) :]
                for unit in available
                if unit.startswith(marker)
                and unit.endswith(suffix)
                and unit != name
                and len(unit) > len(marker) + len(suffix)
            )
            template_instances[name] = instances
            selected.update(_instance_name(name, instance) for instance in instances)
        expanded[component] = sorted(selected)
    return expanded, template_instances


def _property_map(text: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for line in text.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            result[key] = value
    return result


def _file_snapshot(path: Path) -> dict:
    """Hash regular-file content and preserve symlink targets, never contents."""
    record: dict[str, object] = {"path": str(path)}
    try:
        if path.is_symlink():
            target = os.readlink(path)
            record["type"] = "symlink"
            record["link_target"] = target
            if path.is_file():
                record["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
            else:
                record["sha256"] = None
            return record
        if path.is_file():
            record["type"] = "file"
            record["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
            return record
        if path.exists():
            record["type"] = "other"
            record["sha256"] = None
            return record
    except OSError as exc:
        record.update({"type": "unreadable", "error": exc.strerror or str(exc)})
        return record
    record.update({"type": "missing", "sha256": None})
    return record


def _production_root(path: Path) -> dict:
    try:
        exists = path.exists() or path.is_symlink()
        if not exists:
            return {"path": str(path), "exists": False, "type": "missing"}
        if path.is_symlink():
            return {
                "path": str(path),
                "exists": True,
                "type": "symlink",
                "link_target": os.readlink(path),
            }
        if path.is_dir():
            return {"path": str(path), "exists": True, "type": "directory"}
        return {"path": str(path), "exists": True, "type": "other"}
    except OSError as exc:
        return {
            "path": str(path),
            "exists": None,
            "type": "unreadable",
            "error": exc.strerror or str(exc),
        }


def collect_snapshot(
    config_path: Path = DEFAULT_CONFIG,
    *,
    runner: Runner | None = None,
    production_root: Path | None = None,
    unit_dir: Path | None = None,
) -> dict:
    runner = runner or CommandRunner()
    config = _load_config(config_path)
    root = Path(production_root or config.get("root") or "/home/pc/services/freerouter")
    units_path = unit_dir or Path.home() / ".config" / "systemd" / "user"
    declared = _declared_units(config)
    listing, errors = _unit_listing(runner)
    expanded, templates = _expand_units(declared, listing)
    unit_records: dict[str, dict] = {}
    unit_files: dict[str, dict] = {}
    for names in expanded.values():
        for name in names:
            if name in unit_records:
                continue
            args = ["systemctl", "--user", "show", name, "--no-pager"]
            args.extend(f"--property={field}" for field in FIELDS)
            result = _command(runner, args)
            properties: dict[str, str | None] = {field: None for field in FIELDS}
            query_error = None
            if result.returncode:
                query_error = _error_text(result)
            else:
                properties.update(_property_map(result.stdout))
                if properties["Id"] != name:
                    query_error = f"systemctl Id did not match requested unit {name}"
                missing = [field for field in FIELDS if properties[field] is None]
                if missing and query_error is None:
                    query_error = "systemctl response omitted required properties: " + ",".join(missing)
            unit_records[name] = {
                "properties": properties,
                "query_ok": result.returncode == 0 and query_error is None,
                "query_error": query_error,
            }
            unit_files[name] = _file_snapshot(units_path / name)

    current_links: dict[str, dict] = {}
    for component, spec in config["components"].items():
        link = spec.get("current_link")
        if link:
            current_links[component] = _file_snapshot(root / link)
            current_links[component]["relative_path"] = link
    return {
        "format": "freerouter-isolation-snapshot",
        "format_version": FORMAT_VERSION,
        "captured_at": _utc_now(),
        "mode": "read-only",
        "config_path": str(config_path),
        "config_sha256": hashlib.sha256(config_path.read_bytes()).hexdigest(),
        "production_root": _production_root(root),
        "unit_dir": str(units_path),
        "declared_units": declared,
        "expanded_units": expanded,
        "template_instances": templates,
        "units": unit_records,
        "unit_files": unit_files,
        "current_links": current_links,
        "discovery_errors": errors,
        "coverage": {
            "components": ["text", "images", "monitor"],
            "properties": list(FIELDS),
            "unit_files": "live user-manager directory, regular content hashes and symlink targets",
            "current_links": "configured production-root current links",
        },
        "limitations": [
            "A snapshot is not proof by itself; compare two snapshots taken around the operation.",
            "Template expansion reflects systemctl listings at capture time; an inactive, unloaded template instance may be absent.",
            "Missing or unavailable user-manager queries are recorded, not treated as healthy services.",
            "Only configured live unit files and current links are covered; no production mutation is attempted.",
        ],
    }


def _compare_dicts(
    before: dict, after: dict, prefix: str, changes: list[dict]
) -> None:
    for key in sorted(set(before) | set(after)):
        if key not in before:
            changes.append({"kind": "added", "path": f"{prefix}/{key}", "after": after[key]})
        elif key not in after:
            changes.append({"kind": "removed", "path": f"{prefix}/{key}", "before": before[key]})
        elif before[key] != after[key]:
            changes.append(
                {
                    "kind": "changed",
                    "path": f"{prefix}/{key}",
                    "before": before[key],
                    "after": after[key],
                }
            )


def compare_snapshots(before: dict, after: dict) -> dict:
    changes: list[dict] = []
    before_units = before.get("units") if isinstance(before.get("units"), dict) else {}
    after_units = after.get("units") if isinstance(after.get("units"), dict) else {}
    for name in sorted(set(before_units) | set(after_units)):
        old = before_units.get(name)
        new = after_units.get(name)
        if old is None:
            changes.append({"kind": "unit_added", "unit": name, "after": new})
        elif new is None:
            changes.append({"kind": "unit_removed", "unit": name, "before": old})
        elif old != new:
            changes.append({"kind": "unit_changed", "unit": name, "before": old, "after": new})
    for section in ("unit_files", "current_links"):
        old_section = before.get(section) if isinstance(before.get(section), dict) else {}
        new_section = after.get(section) if isinstance(after.get(section), dict) else {}
        _compare_dicts(old_section, new_section, section, changes)
    if before.get("production_root") != after.get("production_root"):
        changes.append(
            {
                "kind": "production_root_changed",
                "before": before.get("production_root"),
                "after": after.get("production_root"),
            }
        )
    required_sections = (
        "format_version", "captured_at", "mode", "config_path", "config_sha256",
        "unit_dir", "declared_units", "expanded_units", "units", "unit_files",
        "current_links", "production_root", "discovery_errors", "coverage", "limitations",
    )
    for side, snapshot in (("before", before), ("after", after)):
        if not isinstance(snapshot, dict):
            changes.append({"kind": "invalid_snapshot", "side": side})
            continue
        missing_sections = [field for field in required_sections if field not in snapshot]
        if missing_sections:
            changes.append({
                "kind": "incomplete_snapshot", "side": side,
                "missing": missing_sections,
            })
        if snapshot.get("format_version") != FORMAT_VERSION or snapshot.get("mode") != "read-only":
            changes.append({
                "kind": "invalid_snapshot_contract", "side": side,
                "format_version": snapshot.get("format_version"), "mode": snapshot.get("mode"),
            })
        expected_types = {
            "units": dict, "unit_files": dict, "current_links": dict,
            "declared_units": dict, "expanded_units": dict, "coverage": dict,
            "limitations": list, "discovery_errors": list, "production_root": dict,
        }
        invalid_types = [
            field for field, expected in expected_types.items()
            if not isinstance(snapshot.get(field), expected)
        ]
        for section in ("units", "unit_files", "current_links"):
            records = snapshot.get(section)
            if isinstance(records, dict):
                invalid_types.extend(
                    f"{section}.{name}" for name, record in records.items()
                    if not isinstance(record, dict)
                )
        if invalid_types:
            changes.append({"kind": "invalid_snapshot_sections", "side": side, "fields": invalid_types})
        if not isinstance(snapshot.get("captured_at"), str) or not snapshot.get("captured_at"):
            changes.append({"kind": "invalid_snapshot_timestamp", "side": side})
        if snapshot.get("discovery_errors"):
            changes.append(
                {
                    "kind": "inconclusive_discovery",
                    "side": side,
                    "errors": snapshot.get("discovery_errors"),
                }
            )
        if snapshot.get("format") != "freerouter-isolation-snapshot":
            changes.append({"kind": "invalid_snapshot", "side": side})
        for unit, record in (snapshot.get("units") or {}).items() if isinstance(snapshot.get("units"), dict) else ():
            if not isinstance(record, dict):
                continue
            properties = record.get("properties") or {}
            missing = [field for field in FIELDS if properties.get(field) is None]
            if missing:
                changes.append({
                    "kind": "inconclusive_unit_properties", "side": side,
                    "unit": unit, "missing": missing,
                })
            if not record.get("query_ok"):
                changes.append(
                    {
                        "kind": "inconclusive_unit_query",
                        "side": side,
                        "unit": unit,
                        "error": record.get("query_error"),
                    }
                )
        for section in ("unit_files", "current_links"):
            records = snapshot.get(section) if isinstance(snapshot.get(section), dict) else {}
            for name, record in records.items():
                if not isinstance(record, dict):
                    continue
                if (
                    record.get("type") in {"unreadable", "other"}
                    or record.get("type") == "file" and not record.get("sha256")
                    or record.get("type") == "symlink" and record.get("link_target") is None
                ):
                    changes.append(
                        {
                            "kind": "inconclusive_file_snapshot",
                            "side": side,
                            "path": record.get("path", name),
                            "error": record.get("error"),
                        }
                    )
        if isinstance(snapshot.get("production_root"), dict) and snapshot.get("production_root", {}).get("type") in {"unreadable", "other"}:
            changes.append(
                {
                    "kind": "inconclusive_production_root",
                    "side": side,
                    "error": snapshot.get("production_root", {}).get("error"),
                }
            )
    for field in ("config_path", "config_sha256", "unit_dir", "declared_units", "expanded_units"):
        if before.get(field) != after.get(field):
            changes.append({
                "kind": "evidence_scope_changed", "field": field,
                "before": before.get(field), "after": after.get(field),
            })
    return {
        "format": "freerouter-isolation-comparison",
        "format_version": FORMAT_VERSION,
        "created_at": _utc_now(),
        "status": "FAIL" if changes else "PASS",
        "pass": not changes,
        "changes": changes,
        "scope": {
            "before": before.get("captured_at"),
            "after": after.get("captured_at"),
            "units": sorted(set(before_units) | set(after_units)),
        },
        "limitations": [
            "PASS means no difference in captured unit identity, state metadata, unit-file hashes, symlinks, current links and production-root presence.",
            "Unobserved processes, filesystem changes outside the snapshot scope, and changes between snapshots followed by restoration are not excluded.",
            "Journal evidence has separate retention, clock, field and service-scope limitations; absence of records is not proof of isolation.",
        ],
    }


def _entry_unit_names(entry: dict, configured_units: set[str]) -> set[str]:
    names: set[str] = set()
    for field in JOURNAL_UNIT_FIELDS:
        value = entry.get(field)
        if isinstance(value, str) and value in configured_units:
            names.add(value)
    # Message fallback only recognizes exact configured unit names with clear
    # non-word boundaries. Arbitrary text containing "nim" is never a match.
    message = entry.get("MESSAGE")
    if isinstance(message, str):
        for name in configured_units:
            # Include the final dot of '.service' in the word boundary rather
            # than consuming the sentence-ending dot after a unit name.
            if re.search(
                rf"(?<![\w@-]){re.escape(name)}(?![\w@-]|\.[\w@-])",
                message,
            ):
                names.add(name)
    return names


def journal_records(entries: list[dict], units: set[str]) -> list[dict]:
    selected: list[dict] = []
    for entry in entries:
        names = _entry_unit_names(entry, units)
        message = entry.get("MESSAGE")
        message_text = message if isinstance(message, str) else ""
        # Unit fields establish manager activity; free-text messages additionally
        # require state/job language so an unrelated log line is not a job event.
        if not names:
            continue
        state_or_job = bool(
            JOB_WORD_RE.search(message_text) or STATE_WORD_RE.search(message_text)
        )
        has_unit_field = any(
            entry.get(field) in names for field in JOURNAL_UNIT_FIELDS
        )
        if not has_unit_field and not state_or_job:
            continue
        selected.append(
            {
                "realtime_timestamp": entry.get("__REALTIME_TIMESTAMP"),
                "monotonic_timestamp": entry.get("__MONOTONIC_TIMESTAMP"),
                "cursor": entry.get("__CURSOR"),
                "units": sorted(names),
                "comm": entry.get("_COMM"),
                "systemd_job_type": entry.get("JOB_TYPE"),
                "systemd_job_result": entry.get("JOB_RESULT"),
                "state_or_job_language": state_or_job,
                "message_sha256": hashlib.sha256(message_text.encode()).hexdigest(),
            }
        )
    return selected


def collect_journal(
    config_path: Path,
    since: str,
    *,
    runner: Runner | None = None,
    production_root: Path | None = None,
) -> dict:
    runner = runner or CommandRunner()
    config = _load_config(config_path)
    declared = _declared_units(config)
    # Journal matching uses both configured names and the actual snapshot unit
    # names if supplied by the caller through the config's unit lists. Template
    # instances are discovered using read-only list commands here as well.
    listing, discovery_errors = _unit_listing(runner)
    expanded, _ = _expand_units(declared, listing)
    units = {unit for names in expanded.values() for unit in names}
    args = [
        "journalctl",
        "--user",
        "--since",
        since,
        "--output=json",
        "--no-pager",
        "--all",
        "_COMM=systemd",
    ]
    result = _command(runner, args)
    errors = list(discovery_errors)
    entries: list[dict] = []
    parse_errors = 0
    if result.returncode:
        errors.append(f"journalctl: {_error_text(result)}")
    else:
        for line in result.stdout.splitlines():
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
                if isinstance(entry, dict):
                    entries.append(entry)
                else:
                    parse_errors += 1
            except json.JSONDecodeError:
                parse_errors += 1
    if parse_errors:
        errors.append(f"journal JSON lines skipped: {parse_errors}")
    records = journal_records(entries, units)
    root = str(production_root or config.get("root") or "/home/pc/services/freerouter")
    return {
        "format": "freerouter-isolation-journal",
        "format_version": FORMAT_VERSION,
        "created_at": _utc_now(),
        "mode": "read-only",
        "status": "INCONCLUSIVE" if errors else ("FAIL" if records else "NO_MATCHING_RECORDS"),
        "since": since,
        "production_root": root,
        "configured_units": sorted(units),
        "query": args,
        "journal_lines": len(entries),
        "matching_state_or_job_records": records,
        "errors": errors,
        "coverage": "user-manager journal, _COMM=systemd, exact configured/expanded unit names since the requested time",
        "limitations": [
            "NO_MATCHING_RECORDS is not proof that no production change occurred.",
            "Journal retention, rotation, clock interpretation, user-manager availability and systemd field completeness limit coverage.",
            "Only service state/job evidence is summarized; raw message text is omitted and no filesystem or unit mutation is performed.",
        ],
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    def common(subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
        subparser.add_argument("--production-root", type=Path)
        subparser.add_argument("--systemctl", help=argparse.SUPPRESS)
        subparser.add_argument("--journalctl", help=argparse.SUPPRESS)

    snapshot = commands.add_parser("snapshot", help="capture one read-only JSON snapshot")
    common(snapshot)
    snapshot.add_argument("--output", type=Path, required=True)
    snapshot.add_argument("--unit-dir", type=Path, help="fixture/live unit directory")

    compare = commands.add_parser("compare", help="compare two snapshots without system queries")
    compare.add_argument("--before", type=Path, required=True)
    compare.add_argument("--after", type=Path, required=True)
    compare.add_argument("--output", type=Path, required=True)
    compare.add_argument(
        "--journal-since",
        help="also capture journal evidence since this ISO timestamp",
    )
    compare.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    compare.add_argument("--production-root", type=Path)
    compare.add_argument("--systemctl", help=argparse.SUPPRESS)
    compare.add_argument("--journalctl", help=argparse.SUPPRESS)
    compare.add_argument("--journal-output", type=Path)

    journal = commands.add_parser("journal", help="capture read-only journal evidence")
    common(journal)
    journal.add_argument("--since", required=True, help="journalctl timestamp, preferably ISO-8601")
    journal.add_argument("--output", type=Path, required=True)
    return parser


def _runner(args: argparse.Namespace) -> Runner:
    """Test runners are explicit executable substitutions, never shell snippets."""
    if not args.systemctl and not args.journalctl:
        return CommandRunner()
    systemctl = args.systemctl or "systemctl"
    journalctl = args.journalctl or "journalctl"

    class ExecutableRunner:
        def run(self, argv: list[str], *, check: bool = False, **kwargs: object):
            replaced = list(argv)
            if replaced[0] == "systemctl":
                replaced[0] = systemctl
            elif replaced[0] == "journalctl":
                replaced[0] = journalctl
            return CommandRunner().run(replaced, check=check, **kwargs)

    return ExecutableRunner()


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "snapshot":
            report = collect_snapshot(
                args.config,
                runner=_runner(args),
                production_root=args.production_root,
                unit_dir=args.unit_dir,
            )
            _write_json(args.output, report)
            print(json.dumps({"status": "PASS", "output": str(args.output)}))
            return 0
        if args.command == "journal":
            report = collect_journal(
                args.config,
                args.since,
                runner=_runner(args),
                production_root=args.production_root,
            )
            _write_json(args.output, report)
            print(json.dumps({"status": report["status"], "output": str(args.output)}))
            if report["status"] == "INCONCLUSIVE":
                return 2
            return int(bool(report["matching_state_or_job_records"]))
        before = _read_json(args.before)
        after = _read_json(args.after)
        report = compare_snapshots(before, after)
        _write_json(args.output, report)
        if args.journal_since:
            journal_output = args.journal_output or args.output.with_name(
                args.output.stem + ".journal.json"
            )
            journal = collect_journal(
                args.config,
                args.journal_since,
                runner=_runner(args),
                production_root=args.production_root,
            )
            _write_json(journal_output, journal)
            report["journal_output"] = str(journal_output)
            report["journal_status"] = journal["status"]
            if journal["status"] == "FAIL":
                report["status"] = "FAIL"
                report["pass"] = False
            elif journal["status"] == "INCONCLUSIVE" and report["pass"]:
                report["status"] = "INCONCLUSIVE"
                report["pass"] = False
            _write_json(args.output, report)
        print(json.dumps({"status": report["status"], "output": str(args.output)}))
        return int(not report["pass"])
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as exc:
        print(f"isolation evidence error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
