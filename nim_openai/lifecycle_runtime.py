"""Resource adapters for the Playground model lifecycle controller.

A runtime owns processes and browser tabs only. Policy (desired state,
retries, health classification) lives in ``nim_openai.lifecycle``.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from .failures import Failure, classify_failure
from .models import PlaygroundModel
from .probe import probe_headers
from .tabs import (
    close_model_tabs_sync,
    ensure_model_tab_sync,
    model_tab_health_sync,
)




@dataclass(frozen=True)
class NodeSpec:
    id: str
    label: str
    chrome_instance: str
    cdp_port: int
    proxy: str
    headless: bool = False
    chrome_profile: str | None = None
    nebula_pause: bool = True
    # A present legacy list is an allow-list; absent means every Playground.
    nebula_pause_models: tuple[str, ...] | None = None

    def pauses_nebula(self, public_id: str) -> bool:
        if not self.nebula_pause:
            return False
        if self.nebula_pause_models is not None:
            return public_id in self.nebula_pause_models
        return True


@dataclass(frozen=True)
class ModelSpec:
    public_id: str
    instance_slug: str
    label: str
    page_url: str
    page_url_substr: str
    ports: dict[str, int]
    instance_style: str = "node_model"
    initial_enabled: bool = False

    def as_model(self) -> PlaygroundModel:
        from .models import model_by_public_id

        registered = model_by_public_id(self.public_id)
        if registered is not None:
            return registered
        return PlaygroundModel(
            public_id=self.public_id,
            instance_slug=self.instance_slug,
            label=self.label,
            page_url=self.page_url,
            page_url_substr=self.page_url_substr,
            buildapi_url="",
            function_id="",
            upstream_model=self.public_id.removeprefix("playground/"),
        )


@dataclass(frozen=True)
class LifecycleConfig:
    data_root: Path
    runtime_root: Path
    repo_root: Path
    runtime: str
    nodes: tuple[NodeSpec, ...]
    models: tuple[ModelSpec, ...]
    router_url: str = "http://127.0.0.1:8011"
    control_host: str = "127.0.0.1"
    control_port: int = 8012
    poll_interval_s: float = 5.0
    settle_s: float = 60.0
    drain_timeout_s: float = 120.0
    validation_timeout_s: float = 150.0
    retry_delays_s: tuple[float, ...] = (300.0, 900.0, 1800.0)
    # Upstream overload is not a broken node. A short soft cooldown replaces
    # the repair backoff, and the node never accumulates repair attempts, so
    # it can never end up blocked waiting for a manual retry.
    capacity_retry_delays_s: tuple[float, ...] = (30.0, 60.0, 120.0)
    systemd_unit_dir: str = "~/.config/systemd/user"
    # Unified releases pin dynamic units to the selected current symlink. A
    # missing optional value preserves the legacy local-development behavior.
    unit_release_root: Path | None = None
    unit_logs_root: Path | None = None
    unit_python: Path | None = None

    @property
    def state_dir(self) -> Path:
        return self.data_root / "lifecycle"

    @property
    def instances_dir(self) -> Path:
        return self.runtime_root / "instances"

    @property
    def node_map(self) -> dict[str, NodeSpec]:
        return {node.id: node for node in self.nodes}

    def node(self, node_id: str) -> NodeSpec:
        try:
            return self.node_map[node_id]
        except KeyError as exc:
            raise KeyError(f"unknown lifecycle node: {node_id}") from exc

    def instance_name(self, model: ModelSpec, node: NodeSpec) -> str:
        if model.instance_style == "retained":
            return f"{model.instance_slug}-{node.id}"
        return f"{node.id}__{model.instance_slug}"

    def instance_dir(self, model: ModelSpec, node: NodeSpec) -> Path:
        return self.instances_dir / self.instance_name(model, node)

    def node_dir(self, node: NodeSpec) -> Path:
        return self.instances_dir / node.chrome_instance

    def chrome_profile(self, node: NodeSpec) -> Path:
        if node.chrome_profile:
            return Path(node.chrome_profile).expanduser()
        return self.node_dir(node) / "chrome-profile"

    def ws_file(self, node: NodeSpec) -> Path:
        return self.node_dir(node) / "ph-chrome.ws"

    def pages_file(self, node: NodeSpec) -> Path:
        return self.node_dir(node) / "playground-models.json"

    def env_for(self, model: ModelSpec, node: NodeSpec) -> dict[str, str]:
        instance = self.instance_name(model, node)
        instance_dir = self.instance_dir(model, node)
        return {
            "NIM_INSTANCE": instance,
            "NIM_INSTANCE_DIR": str(instance_dir),
            "NIM_PORT": str(model.ports[node.id]),
            "NIM_PUBLIC_MODEL": model.public_id,
            "NIM_NODE_LABEL": node.label,
            "NIM_PH_PROXY": node.proxy,
            "NIM_CDP_WS_FILE": str(self.ws_file(node)),
            "NIM_CHROME_INSTANCE": node.chrome_instance,
            "NIM_PH_CHROME_PORT": str(node.cdp_port),
            "NIM_TAB_LABEL": f"{model.public_id} | {node.label}",
            "NIM_PLAYGROUND_PAGES_FILE": str(self.pages_file(node)),
            "NIM_ALLOW_UNVERIFIED_MODEL": "1",
            "NIM_LIFECYCLE_MANAGED": "1",
        }


class LifecycleFailure(RuntimeError):
    def __init__(self, failure: Failure) -> None:
        super().__init__(failure.detail)
        self.failure = failure


class BaseRuntime:
    def __init__(self, config: LifecycleConfig) -> None:
        self.config = config

    # -- files ---------------------------------------------------------
    def write_env(self, model: ModelSpec, node: NodeSpec) -> Path:
        target = self.config.instance_dir(model, node) / "env"
        target.parent.mkdir(parents=True, exist_ok=True)
        values: dict[str, str] = {}
        try:
            for line in target.read_text(encoding="utf-8").splitlines():
                key, separator, value = line.partition("=")
                if separator and key and not key.startswith("#"):
                    values[key.strip()] = value.strip()
        except OSError:
            pass
        values.update(self.config.env_for(model, node))
        if not values.get("NIM_MONITOR_PROBE_KEY"):
            values["NIM_MONITOR_PROBE_KEY"] = secrets.token_hex(32)
        body = "".join(
            f"{key}={value}\n" for key, value in sorted(values.items())
        )
        tmp = target.with_name(
            f".{target.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        tmp.write_text(body, encoding="utf-8")
        tmp.chmod(0o600)
        os.replace(tmp, target)
        return target

    def probe_key(self, model: ModelSpec, node: NodeSpec) -> str | None:
        try:
            lines = self.config.instance_dir(model, node).joinpath(
                "env"
            ).read_text(encoding="utf-8").splitlines()
        except OSError:
            return None
        for line in lines:
            key, separator, value = line.partition("=")
            if separator and key.strip() == "NIM_MONITOR_PROBE_KEY":
                return value.strip() or None
        return None

    def write_node_pages(self, node: NodeSpec, models: list[ModelSpec]) -> None:
        target = self.config.pages_file(node)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(
            f".{target.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        tmp.write_text(
            json.dumps(
                {
                    "version": 1,
                    "managed": True,
                    "models": [m.public_id for m in models],
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, target)

    def read_ws(self, node: NodeSpec) -> str | None:
        try:
            value = self.config.ws_file(node).read_text(encoding="utf-8").strip()
        except OSError:
            return None
        return value or None

    # -- wrapper observation ------------------------------------------
    def _port_open(self, port: int) -> bool:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1.5):
                return True
        except OSError:
            return False

    def wrapper_url(self, model: ModelSpec, node: NodeSpec) -> str:
        return f"http://127.0.0.1:{model.ports[node.id]}"

    def wrapper_health(self, model: ModelSpec, node: NodeSpec) -> dict[str, Any]:
        try:
            with httpx.Client(trust_env=False, timeout=3.0) as client:
                response = client.get(self.wrapper_url(model, node) + "/health")
            payload = response.json()
            return payload if isinstance(payload, dict) else {"ok": False}
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}

    def wrapper_metrics(self, model: ModelSpec, node: NodeSpec) -> dict[str, Any]:
        try:
            with httpx.Client(trust_env=False, timeout=3.0) as client:
                response = client.get(self.wrapper_url(model, node) + "/metrics")
            payload = response.json()
            return payload if isinstance(payload, dict) else {}
        except Exception:
            return {}

    def active_requests(self, model: ModelSpec, node: NodeSpec) -> int | None:
        metrics = self.wrapper_metrics(model, node)
        if metrics.get("ok") is not True:
            return None
        if "active_requests" in metrics:
            return max(0, int(metrics.get("active_requests") or 0))
        return max(0, int(metrics.get("active_streams") or 0))

    def validate_wrapper(self, model: ModelSpec, node: NodeSpec) -> dict[str, Any]:
        url = self.wrapper_url(model, node) + "/v1/chat/completions"
        body = {
            "model": model.public_id,
            "stream": True,
            "max_tokens": 8,
            "messages": [{"role": "user", "content": "Reply exactly OK."}],
            "stream_options": {"include_usage": True},
        }
        started = time.monotonic()
        seen_token = False
        done = False
        text_parts: list[str] = []
        probe_key = self.probe_key(model, node)
        if not probe_key:
            raise LifecycleFailure(
                classify_failure(
                    None,
                    "wrapper env has no NIM_MONITOR_PROBE_KEY; cannot isolate "
                    "validation traffic",
                    stage="validation",
                ),
            )
        headers = probe_headers(
            probe_key,
            secrets.token_hex(8),
            timeout=self.config.validation_timeout_s,
        )
        try:
            timeout = httpx.Timeout(
                self.config.validation_timeout_s,
                connect=min(15.0, self.config.validation_timeout_s),
            )
            with httpx.Client(trust_env=False, timeout=timeout) as client:
                with client.stream(
                    "POST", url, json=body, headers=headers,
                ) as response:
                    if response.status_code >= 400:
                        raw = response.read().decode("utf-8", errors="replace")
                        raise LifecycleFailure(
                            classify_failure(
                                response.status_code, raw, stage="validation",
                            ),
                        )
                    for line in response.iter_lines():
                        if not line.startswith("data:"):
                            continue
                        payload = line[5:].strip()
                        if not payload:
                            continue
                        if payload == "[DONE]":
                            done = True
                            break
                        try:
                            data = json.loads(payload)
                        except ValueError:
                            continue
                        if not isinstance(data, dict):
                            continue
                        if data.get("error"):
                            text_parts.append(json.dumps(data["error"]))
                            continue
                        for choice in data.get("choices") or []:
                            delta = choice.get("delta") or {}
                            if (
                                delta.get("content")
                                or delta.get("reasoning_content")
                                or delta.get("tool_calls")
                            ):
                                seen_token = True
        except LifecycleFailure:
            raise
        except Exception as exc:
            raise LifecycleFailure(
                classify_failure(
                    None, f"{type(exc).__name__}: {exc}", stage="validation",
                ),
            ) from exc
        if text_parts:
            raise LifecycleFailure(
                classify_failure(None, " ".join(text_parts), stage="validation"),
            )
        if not seen_token or not done:
            missing = []
            if not seen_token:
                missing.append("no token")
            if not done:
                missing.append("no [DONE]")
            raise LifecycleFailure(
                classify_failure(
                    None, f"incomplete validation stream: {', '.join(missing)}",
                    stage="validation",
                ),
            )
        return {"ok": True, "elapsed_s": round(time.monotonic() - started, 3)}

    # -- browser -------------------------------------------------------
    def node_chrome_ready(self, node: NodeSpec) -> bool:
        if not self.read_ws(node) or not self._port_open(node.cdp_port):
            return False
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{node.cdp_port}/json/version",
                timeout=2,
            ) as response:
                payload = json.load(response)
            return bool(payload.get("webSocketDebuggerUrl"))
        except (OSError, ValueError):
            return False

    def ensure_model_tab(
        self, model: ModelSpec, node: NodeSpec, *, fresh: bool = False,
    ) -> dict[str, Any]:
        ws = self.read_ws(node)
        if not ws:
            raise RuntimeError("node Chrome WebSocket endpoint is missing")
        return ensure_model_tab_sync(
            ws, model.as_model(), node.label, fresh=fresh,
            nebula_paused=node.pauses_nebula(model.public_id),
        )

    def close_model_tabs(self, model: ModelSpec, node: NodeSpec) -> int:
        ws = self.read_ws(node)
        if not ws:
            return 0
        return close_model_tabs_sync(ws, model.as_model())

    def model_tab_health(self, model: ModelSpec, node: NodeSpec) -> dict[str, Any]:
        ws = self.read_ws(node)
        if not ws:
            return {"ok": False, "error": "CDP endpoint missing"}
        return model_tab_health_sync(ws, model.as_model())

    # -- interface -----------------------------------------------------
    def start_node_chrome(
        self, node: NodeSpec, models: list[ModelSpec],
    ) -> None:
        raise NotImplementedError

    def stop_node_chrome(self, node: NodeSpec) -> None:
        raise NotImplementedError

    def start_wrapper(self, model: ModelSpec, node: NodeSpec) -> None:
        raise NotImplementedError

    def stop_wrapper(self, model: ModelSpec, node: NodeSpec) -> None:
        raise NotImplementedError

    def stop_global_if_idle(self) -> None:
        """Release stack-wide resources only after every node is idle."""
        return None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return False
    # A killed child stays visible until reaped; that is not a live process.
    return stat.rsplit(")", 1)[-1].strip().split(" ", 1)[0] != "Z"


def _reap(pid: int) -> None:
    try:
        os.waitpid(pid, os.WNOHANG)
    except (ChildProcessError, OSError):
        pass


def _terminate_group(pid: int, timeout_s: float = 15.0) -> None:
    try:
        os.killpg(pid, signal.SIGTERM)
    except ProcessLookupError:
        _reap(pid)
        return
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            _reap(pid)
            return
        time.sleep(0.25)
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and _pid_alive(pid):
        time.sleep(0.1)
    _reap(pid)


class LocalRuntime(BaseRuntime):
    """Run Chrome and wrappers as processes owned by a private runtime root."""

    def _pid_file(self, key: str) -> Path:
        path = self.config.runtime_root / "lifecycle-pids" / f"{key}.pid"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def _proc_group(self, pid: int) -> tuple[str, int] | None:
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        except OSError:
            return None
        fields = stat.rsplit(")", 1)[-1].strip().split()
        if len(fields) < 20:
            return None
        try:
            return fields[0], int(fields[19])
        except (ValueError, IndexError):
            return None

    def _read_pid(self, key: str) -> int | None:
        path = self._pid_file(key)
        try:
            raw = path.read_text(encoding="utf-8").strip()
        except OSError:
            return None
        try:
            record = json.loads(raw)
            pid = int(record["pid"])
            expected = str(record["starttime"])
        except (ValueError, TypeError, KeyError):
            # Legacy/plain pid files cannot be tied to a process instance.
            path.unlink(missing_ok=True)
            return None
        current = self._proc_group(pid)
        if current is None:
            path.unlink(missing_ok=True)
            return None
        state, starttime = current
        if state == "Z" or str(starttime) != expected:
            path.unlink(missing_ok=True)
            return None
        try:
            if os.getpgid(pid) != pid:
                path.unlink(missing_ok=True)
                return None
        except OSError:
            return None
        return pid

    def _write_pid(self, key: str, pid: int) -> None:
        current = self._proc_group(pid)
        if current is None:
            raise RuntimeError(f"cannot identify child process {pid}")
        self._pid_file(key).write_text(
            json.dumps({
                "pid": pid,
                "starttime": current[1],
                "pgid": os.getpgid(pid),
            }) + "\n",
            encoding="utf-8",
        )

    def _clear_pid(self, key: str) -> None:
        self._pid_file(key).unlink(missing_ok=True)

    def _wait_health(self, model: ModelSpec, node: NodeSpec, timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        last: dict[str, Any] = {}
        while time.monotonic() < deadline:
            last = self.wrapper_health(model, node)
            if last.get("ok") is True:
                return
            time.sleep(0.5)
        raise RuntimeError(
            f"wrapper did not become healthy: {model.public_id}@{node.id}: {last}"
        )

    def start_wrapper(self, model: ModelSpec, node: NodeSpec) -> None:
        instance = self.config.instance_name(model, node)
        if self.wrapper_health(model, node).get("ok") is True:
            return
        pid = self._read_pid(instance)
        if pid:
            _terminate_group(pid, 10)
            self._clear_pid(instance)
        env_path = self.write_env(model, node)
        ws = self.read_ws(node)
        if not ws:
            raise RuntimeError("node Chrome WebSocket endpoint is missing")
        log_path = self.config.instance_dir(model, node) / "wrapper.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        env = os.environ.copy()
        for line in env_path.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            env[key] = value
        cmd = [
            sys.executable,
            "-m",
            "nim_openai",
            "--backend",
            "playground",
            "--host",
            "127.0.0.1",
            "--port",
            str(model.ports[node.id]),
            "--max-concurrency",
            "2",
            "--proxy",
            node.proxy,
            "--cdp-transport",
            "ws",
            "--cdp-ws",
            ws,
            "--public-model",
            model.public_id,
        ]
        with log_path.open("ab") as log:
            process = subprocess.Popen(
                cmd,
                cwd=self.config.repo_root,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self._write_pid(instance, process.pid)
        self._wait_health(model, node, 90)

    def stop_wrapper(self, model: ModelSpec, node: NodeSpec) -> None:
        instance = self.config.instance_name(model, node)
        pid = self._read_pid(instance)
        if pid:
            _terminate_group(pid)
            self._clear_pid(instance)
        elif self.wrapper_health(model, node).get("ok") is True:
            raise RuntimeError(
                f"refusing to stop unowned wrapper {instance}: pid file missing"
            )

    def start_node_chrome(
        self, node: NodeSpec, models: list[ModelSpec],
    ) -> None:
        self.write_node_pages(node, models)
        if self.node_chrome_ready(node):
            return
        key = f"chrome-{node.id}"
        pid = self._read_pid(key)
        if pid:
            if self.node_chrome_ready(node):
                return
            _terminate_group(pid, 10)
            self._clear_pid(key)
        node_dir = self.config.node_dir(node)
        profile = self.config.chrome_profile(node)
        node_dir.mkdir(parents=True, exist_ok=True)
        env = os.environ.copy()
        env.update(
            {
                "NIM_INSTANCE": node.chrome_instance,
                "NIM_INSTANCE_DIR": str(node_dir),
                "NIM_PH_CHROME_PROFILE": str(profile),
                "NIM_PH_CHROME_PORT": str(node.cdp_port),
                "NIM_PH_PROXY": node.proxy,
                "NIM_NODE_LABEL": node.label,
                "NIM_INSTANCE_LABEL": node.chrome_instance,
                "NIM_CHROME_HEADLESS": "1" if node.headless else "0",
                "NIM_PLAYGROUND_PAGES_FILE": str(self.config.pages_file(node)),
                "NIM_NEBULA_PAUSE": "1" if node.nebula_pause else "0",
                "NIM_NEBULA_PAUSE_PAGES": (
                    ",".join(node.nebula_pause_models)
                    if node.nebula_pause_models is not None else ""
                ),
            }
        )
        log_path = node_dir / "chrome-ph.log"
        with log_path.open("ab") as log:
            process = subprocess.Popen(
                [sys.executable, str(self.config.repo_root / "scripts" / "ph_chrome.py"), "serve"],
                cwd=self.config.repo_root,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self._write_pid(key, process.pid)
        deadline = time.monotonic() + 75
        while time.monotonic() < deadline:
            if self.node_chrome_ready(node):
                return
            if process.poll() is not None:
                raise RuntimeError(
                    f"node Chrome exited before ready: {node.id}; see {log_path}"
                )
            time.sleep(0.5)
        raise RuntimeError(f"node Chrome did not become ready: {node.id}")

    def stop_node_chrome(self, node: NodeSpec) -> None:
        key = f"chrome-{node.id}"
        pid = self._read_pid(key)
        if pid:
            _terminate_group(pid, 20)
            self._clear_pid(key)
        try:
            self.config.ws_file(node).unlink(missing_ok=True)
        except OSError:
            pass


class SystemdRuntime(BaseRuntime):
    """Drive the installed user units without touching any other model."""

    def write_node_env(self, node: NodeSpec) -> Path:
        """Initialize the Chrome unit env before its first systemd start."""
        target = self.config.node_dir(node) / "env"
        target.parent.mkdir(parents=True, exist_ok=True)
        values: dict[str, str] = {}
        try:
            for line in target.read_text(encoding="utf-8").splitlines():
                key, separator, value = line.partition("=")
                if separator and key and not key.startswith("#"):
                    values[key.strip()] = value.strip()
        except OSError:
            pass
        display = values.get("NIM_DISPLAY", ":99")
        xauthority = values.get(
            "NIM_XAUTHORITY",
            str(self.config.data_root / "xvfb" / "Xauthority"),
        )
        values.update({
            "NIM_INSTANCE": node.chrome_instance,
            "NIM_INSTANCE_DIR": str(self.config.node_dir(node)),
            "NIM_INSTANCE_LABEL": node.chrome_instance,
            "NIM_PH_CHROME_PROFILE": str(self.config.chrome_profile(node)),
            "NIM_PH_CHROME_PORT": str(node.cdp_port),
            "NIM_PH_PROXY": node.proxy,
            "NIM_NODE_LABEL": node.label,
            "NIM_CHROME_HEADLESS": "1" if node.headless else "0",
            "NIM_DISPLAY": display,
            "NIM_XAUTHORITY": xauthority,
            "NIM_PLAYGROUND_PAGES_FILE": str(self.config.pages_file(node)),
            "NIM_NEBULA_PAUSE": "1" if node.nebula_pause else "0",
            "NIM_NEBULA_PAUSE_PAGES": (
                ",".join(node.nebula_pause_models)
                if node.nebula_pause_models is not None else ""
            ),
        })
        body = "".join(f"{key}={value}\n" for key, value in sorted(values.items()))
        tmp = target.with_name(f".env.{os.getpid()}.tmp")
        tmp.write_text(body, encoding="utf-8")
        tmp.chmod(0o600)
        os.replace(tmp, target)
        return target

    def _run(self, args: list[str], *, timeout: float = 120.0) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            args,
            text=True,
            capture_output=True,
            timeout=timeout,
            check=False,
        )

    def _active(self, unit: str) -> bool:
        result = self._run(
            ["systemctl", "--user", "is-active", unit], timeout=15,
        )
        return result.stdout.strip() == "active"

    def _escape(self, value: str) -> str:
        result = self._run(["systemd-escape", "--mangle", value], timeout=15)
        if result.returncode != 0:
            raise RuntimeError(result.stderr.strip() or "systemd-escape failed")
        return result.stdout.strip()

    def _wrapper_unit(self, model: ModelSpec, node: NodeSpec) -> str:
        instance = self.config.instance_name(model, node)
        if model.instance_style == "retained":
            return f"nim-openai@{instance}.service"
        return f"nim-playground@{self._escape(instance).removesuffix('.service')}.service"

    def _chrome_unit(self, node: NodeSpec) -> str:
        return f"nim-ph-chrome@{node.chrome_instance}.service"

    def _ensure_playground_unit(self, model: ModelSpec, node: NodeSpec) -> None:
        if model.instance_style == "retained":
            return
        unit = self._wrapper_unit(model, node)
        unit_dir = Path(self.config.systemd_unit_dir).expanduser()
        unit_path = unit_dir / unit
        if unit_path.exists():
            return
        template = self.config.repo_root / "systemd" / "nim-playground@.service"
        body = template.read_text(encoding="utf-8")
        body = body.replace("__CHROME_INSTANCE__", node.chrome_instance)
        body = body.replace(
            "__INSTANCE_DIR__", str(self.config.instance_dir(model, node)),
        )
        if self.config.unit_release_root is not None:
            body = body.replace("__RELEASE__", str(self.config.unit_release_root))
            body = body.replace("__RUNTIME__", str(self.config.runtime_root))
            body = body.replace(
                "__PYTHON__",
                str(self.config.unit_python or self.config.unit_release_root / ".venv/bin/python"),
            )
            body = body.replace(
                "__LOGS__",
                str(self.config.unit_logs_root or self.config.runtime_root / "logs"),
            )
        unresolved = re.findall(r"__[A-Z][A-Z0-9_]*__", body)
        if unresolved:
            raise RuntimeError(
                "dynamic playground unit has unresolved placeholders: "
                + ", ".join(sorted(set(unresolved)))
            )
        unit_dir.mkdir(parents=True, exist_ok=True)
        unit_path.write_text(body, encoding="utf-8")
        self._run(["systemctl", "--user", "daemon-reload"], timeout=30)

    def start_node_chrome(
        self, node: NodeSpec, models: list[ModelSpec],
    ) -> None:
        self.write_node_env(node)
        self.write_node_pages(node, models)
        unit = self._chrome_unit(node)
        active = self._active(unit)
        if active and self.node_chrome_ready(node):
            return
        command = "restart" if active else "start"
        result = self._run(["systemctl", "--user", command, unit])
        if result.returncode != 0:
            raise RuntimeError(result.stderr.strip() or f"failed to {command} {unit}")
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if self.node_chrome_ready(node):
                return
            time.sleep(0.5)
        raise RuntimeError(f"{unit} did not write a usable CDP endpoint")

    def stop_node_chrome(self, node: NodeSpec) -> None:
        unit = self._chrome_unit(node)
        if self._active(unit):
            result = self._run(["systemctl", "--user", "stop", unit])
            if result.returncode != 0:
                raise RuntimeError(result.stderr.strip() or f"failed to stop {unit}")

    def start_wrapper(self, model: ModelSpec, node: NodeSpec) -> None:
        self.write_env(model, node)
        self._ensure_playground_unit(model, node)
        unit = self._wrapper_unit(model, node)
        active = self._active(unit)
        if active and self.wrapper_health(model, node).get("ok") is True:
            return
        if active:
            command = ["restart", unit]
        else:
            command = ["enable", "--now", unit]
        result = self._run(
            ["systemctl", "--user", *command], timeout=150,
        )
        if result.returncode != 0:
            self._run(["systemctl", "--user", "reset-failed", unit], timeout=15)
            raise RuntimeError(
                result.stderr.strip() or f"failed to {command[0]} {unit}"
            )
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if self.wrapper_health(model, node).get("ok") is True:
                return
            time.sleep(0.5)
        raise RuntimeError(f"{unit} did not become healthy")

    def stop_wrapper(self, model: ModelSpec, node: NodeSpec) -> None:
        unit = self._wrapper_unit(model, node)
        result = self._run(
            ["systemctl", "--user", "disable", "--now", unit], timeout=60,
        )
        if self._active(unit):
            raise RuntimeError(
                result.stderr.strip() or f"{unit} is still active after stop"
            )

    def stop_global_if_idle(self) -> None:
        active = self._run(
            [
                "systemctl", "--user", "list-units", "--type=service",
                "--state=active", "--no-legend", "nim-ph-chrome@*",
            ],
            timeout=20,
        )
        if active.returncode != 0 or active.stdout.strip():
            return
        if self._run(
            ["systemctl", "--user", "is-active", "nim-xvfb.service"],
            timeout=15,
        ).stdout.strip() == "active":
            self._run(
                ["systemctl", "--user", "stop", "nim-xvfb.service"],
                timeout=30,
            )


def build_runtime(config: LifecycleConfig) -> BaseRuntime:
    if config.runtime == "local":
        return LocalRuntime(config)
    if config.runtime == "systemd":
        return SystemdRuntime(config)
    raise ValueError(f"unknown lifecycle runtime: {config.runtime}")


def _read_json_file(path: Path) -> Any:
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def load_config(path: str | Path) -> LifecycleConfig:
    raw = _read_json_file(Path(path).expanduser())
    if not isinstance(raw, dict):
        raise ValueError("lifecycle config must be a JSON object")
    nodes = tuple(
        NodeSpec(
            id=str(item["id"]),
            label=str(item["label"]),
            chrome_instance=str(item["chrome_instance"]),
            cdp_port=int(item["cdp_port"]),
            proxy=str(item["proxy"]),
            headless=bool(item.get("headless", False)),
            chrome_profile=item.get("chrome_profile"),
            nebula_pause=item.get("nebula_pause", True) is not False,
            nebula_pause_models=(
                tuple(str(model) for model in item["nebula_pause_models"])
                if item.get("nebula_pause_models") is not None else None
            ),
        )
        for item in raw.get("nodes") or []
    )
    models = tuple(
        ModelSpec(
            public_id=str(item["public_id"]),
            instance_slug=str(item["instance_slug"]),
            label=str(item.get("label") or item["public_id"]),
            page_url=str(item["page_url"]),
            page_url_substr=str(item["page_url_substr"]),
            ports={str(k): int(v) for k, v in (item.get("ports") or {}).items()},
            instance_style=str(item.get("instance_style") or "node_model"),
            initial_enabled=bool(item.get("initial_enabled", False)),
        )
        for item in raw.get("models") or []
    )
    if not nodes:
        raise ValueError("lifecycle config must declare at least one node")
    node_ids = {node.id for node in nodes}
    if len(node_ids) != len(nodes):
        raise ValueError("lifecycle node ids must be unique")
    for field in ("chrome_instance", "cdp_port", "proxy"):
        values = [getattr(node, field) for node in nodes]
        if len(set(values)) != len(values):
            raise ValueError(f"lifecycle node {field} values must be unique")
    model_ports: set[int] = set()
    for model in models:
        if set(model.ports) != node_ids:
            raise ValueError(
                f"{model.public_id}: ports must cover exactly {sorted(node_ids)}"
            )
        if len(set(model.ports.values())) != len(nodes):
            raise ValueError(f"{model.public_id}: node ports must be unique")
        overlap = model_ports.intersection(model.ports.values())
        if overlap:
            raise ValueError(f"model ports overlap: {sorted(overlap)}")
        model_ports.update(model.ports.values())
    listeners: dict[int, str] = {}
    for node in nodes:
        proxy = urllib.parse.urlsplit(node.proxy)
        if (
            proxy.scheme not in {"http", "https", "socks5", "socks5h"}
            or proxy.hostname not in {"127.0.0.1", "localhost", "::1"}
            or proxy.path or proxy.query or proxy.fragment
            or proxy.username or proxy.password
        ):
            raise ValueError(f"proxy for {node.id} must be a loopback URL without a path")
        try:
            proxy_port = proxy.port
        except ValueError as exc:
            raise ValueError(f"invalid proxy URL for {node.id}") from exc
        if proxy_port is None:
            raise ValueError(f"proxy URL for {node.id} must include a port")
        for kind, port in (("CDP", node.cdp_port), ("proxy", proxy_port)):
            if port in listeners:
                raise ValueError(f"listening port {port} is shared by multiple resources")
            listeners[port] = f"{node.id} {kind}"
    for model in models:
        for node_id, port in model.ports.items():
            if port in listeners:
                raise ValueError(f"listening port {port} is shared by multiple resources")
            listeners[port] = f"{model.public_id} {node_id}"
    service_ports = {"lifecycle control": raw.get("control_port") or 8012}
    try:
        router_port = urllib.parse.urlsplit(
            str(raw.get("router_url") or "http://127.0.0.1:8011"),
        ).port
    except ValueError as exc:
        raise ValueError("invalid router URL") from exc
    if router_port is not None:
        service_ports["router"] = router_port
    for service, raw_port in service_ports.items():
        port = int(raw_port)
        if port in listeners:
            raise ValueError(f"listening port {port} is shared with {service}")
    data_root = Path(
        str(raw.get("data_root") or "~/.local/share/nim-openai")
    ).expanduser()
    runtime_root = Path(
        str(raw.get("runtime_root") or data_root)
    ).expanduser()
    repo_root = Path(
        str(raw.get("repo_root") or Path(__file__).resolve().parents[1])
    ).expanduser()
    retry = raw.get("retry_delays_s") or [300, 900, 1800]
    return LifecycleConfig(
        data_root=data_root,
        runtime_root=runtime_root,
        repo_root=repo_root,
        runtime=str(raw.get("runtime") or "systemd"),
        nodes=nodes,
        models=models,
        router_url=str(raw.get("router_url") or "http://127.0.0.1:8011"),
        control_host=str(raw.get("control_host") or "127.0.0.1"),
        control_port=int(raw.get("control_port") or 8012),
        poll_interval_s=float(raw.get("poll_interval_s") or 5),
        settle_s=float(raw.get("settle_s") or 60),
        drain_timeout_s=float(raw.get("drain_timeout_s") or 120),
        validation_timeout_s=float(raw.get("validation_timeout_s") or 150),
        retry_delays_s=tuple(float(value) for value in retry),
        systemd_unit_dir=str(
            raw.get("systemd_unit_dir") or "~/.config/systemd/user"
        ),
        unit_release_root=(
            Path(str(raw["unit_release_root"])).expanduser()
            if raw.get("unit_release_root")
            else None
        ),
        unit_logs_root=(
            Path(str(raw["unit_logs_root"])).expanduser()
            if raw.get("unit_logs_root")
            else None
        ),
        unit_python=(
            Path(str(raw["unit_python"])).expanduser()
            if raw.get("unit_python")
            else None
        ),
    )


def http_json(
    url: str, *, method: str = "GET", payload: dict[str, Any] | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["content-type"] = "application/json"
    request = urllib.request.Request(
        url, data=data, headers=headers, method=method,
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        body = response.read().decode("utf-8")
    parsed = json.loads(body) if body else {}
    return parsed if isinstance(parsed, dict) else {}
