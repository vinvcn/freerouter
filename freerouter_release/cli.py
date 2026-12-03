"""Command-line interface for release construction and transactional deployment."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

from freerouter_release.build import ReleaseBuilder
from freerouter_release.config import DeploymentConfig, parse_components
from freerouter_release.locking import write_lock
from freerouter_release.observe import Observer
from freerouter_release.operations import ReleaseManager
from freerouter_release.verify import Verifier


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(
        prog="freerouter-release",
        description="Immutable FreeRouter releases; every deployment defaults to dry-run.",
    )
    subparsers = result.add_subparsers(dest="command", required=True)
    build = subparsers.add_parser("build", help="archive a commit and create SHA256SUMS")
    build.add_argument("--ref", required=True, help="commit-ish; never reads the worktree")
    build.add_argument("--output-root", type=Path)
    build.add_argument("--skip-venv", action="store_true", help="offline/CI source-only build")
    status = subparsers.add_parser("status", help="read-only systemd, HTTP and listener status")
    _root(status)
    render = subparsers.add_parser("render", help="render units into the release staging root")
    _release(render)
    _components(render)
    _root(render)
    deploy = subparsers.add_parser("deploy", help="switch independent component pointers")
    _release(deploy)
    _components(deploy)
    _root(deploy)
    _apply(deploy)
    _install(deploy)
    verify = subparsers.add_parser("verify", help="integrity, ports, drift and read-only health")
    _release(verify)
    _root(verify)
    rollback = subparsers.add_parser("rollback", help="restore a release without deleting data")
    rollback.add_argument("--to", required=True, dest="release_id")
    _components(rollback)
    _root(rollback)
    _apply(rollback)
    _install(rollback)
    lock = subparsers.add_parser("lock", help="pin direct requirements from a clean runtime venv")
    lock.add_argument("--output", type=Path, default=Path("requirements.lock"))
    lock.add_argument("--repository", type=Path, default=Path.cwd())
    return result


def _root(command: argparse.ArgumentParser) -> None:
    command.add_argument("--root", type=Path, help="deployment root (defaults to frozen config)")


def _release(command: argparse.ArgumentParser) -> None:
    command.add_argument("release_id")


def _components(command: argparse.ArgumentParser) -> None:
    command.add_argument("--components", required=True, type=parse_components)


def _apply(command: argparse.ArgumentParser) -> None:
    mode = command.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="print the plan (default)")
    mode.add_argument("--apply", action="store_true", help="perform the recorded transaction")


def _install(command: argparse.ArgumentParser) -> None:
    command.add_argument(
        "--install-units",
        action="store_true",
        help="with --apply, install rendered units and preserve prior active/enabled state",
    )


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        if args.command == "build":
            result = ReleaseBuilder(Path.cwd()).build(
                args.ref, output_root=args.output_root, skip_venv=args.skip_venv
            )
        elif args.command == "lock":
            result = write_lock(args.repository, args.output)
        else:
            config = DeploymentConfig.load(args.root)
            if args.command == "status":
                result = Observer(config).status()
            elif args.command == "render":
                from freerouter_release.units import UnitRenderer

                result = UnitRenderer(config).render(args.release_id, args.components)
            elif args.command == "deploy":
                result = ReleaseManager(config).deploy(
                    args.release_id,
                    args.components,
                    apply=args.apply,
                    install_units=args.install_units,
                )
            elif args.command == "rollback":
                result = ReleaseManager(config).rollback(
                    args.release_id,
                    args.components,
                    apply=args.apply,
                    install_units=args.install_units,
                )
            elif args.command == "verify":
                result = Verifier(config).verify(args.release_id)
            else:
                raise AssertionError(args.command)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if not isinstance(result, dict) or result.get("ok", True) else 1
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"freerouter-release: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
