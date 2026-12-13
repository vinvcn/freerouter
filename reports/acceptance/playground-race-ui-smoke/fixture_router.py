#!/usr/bin/env python3
"""Synthetic local router fixture for the dashboard race/smoke acceptance.

This is NOT production data. It is a minimal OpenAI-compatible SSE server
with fake race counters, used only to exercise the dashboard controls and
smoke job without touching real wrappers or the router.

Run:
    python3 reports/acceptance/playground-race-ui-smoke/fixture_router.py

It listens on 127.0.0.1:18011 (override with FIXTURE_ROUTER_PORT).
The accounting simplifies router lane placement: for N=3 it charges one
attempt to each of three distinct real-shaped node names per request.
"""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("FIXTURE_ROUTER_PORT", "18011"))
KIMI = "playground/moonshotai/kimi-k3.1-pro"
GLM = "playground/z-ai/glm-5-3-flash"
NIM = "nim/z-ai/glm-5.3-flash"
KIMI_NODES = (
    "kimi-k3.1-pro-ph01",
    "kimi-k3.1-pro-hk01",
    "kimi-k3.1-pro-jp01",
)
GLM_NODES = ("glm-5-3-flash-ph01",)

SYNTHETIC_NOTE = (
    "Synthetic local fixture. Lane-per-node accounting is simplified; "
    "not a production observation."
)

LOCK = threading.Lock()
STATE = {
    "settings": {
        "version": 1,
        "persistent": False,
        "models": {
            KIMI: {
                "enabled": False, "lanes": 2,
                "admission": "degraded", "scope": "canary",
            },
            GLM: {
                "enabled": False, "lanes": 4,
                "admission": "degraded", "scope": "canary",
            },
        },
    },
    "race": {
        model: {
            "requests": 0, "attempts": 0, "winners": 0, "losers": 0,
            "nodes": {name: {"attempts": 0, "wins": 0} for name in nodes},
        }
        for model, nodes in ((KIMI, KIMI_NODES), (GLM, GLM_NODES))
    },
    "requests": 0,
    "reject_settings": False,
    "slow": False,
}


def _nodes_payload(model: str) -> dict:
    return {
        name: {
            "attempts_total": node["attempts"],
            "wins_total": node["wins"],
        }
        for name, node in STATE["race"][model]["nodes"].items()
    }


def metrics_payload() -> dict:
    with LOCK:
        race_models = {
            model: {
                "requests_total": race["requests"],
                "attempts_total": race["attempts"],
                "winner_selected_total": race["winners"],
                "losers_cancelled_total": race["losers"],
                "nodes": _nodes_payload(model),
            }
            for model, race in STATE["race"].items()
        }
        requests = STATE["requests"]
    return {
        "uptime_s": time.time(),
        "routing": {
            "prompt_tokens_total": requests * 7,
            "completion_tokens_total": requests * 12,
            "cached_tokens_total": 0,
            "routes_total": requests,
            "overflow_routes": 0,
            "playground_race": {"models": race_models},
            "nim": {
                "configured": True,
                "accounts": 1,
                "models": [NIM],
                "routes_total": 0,
                "models_state": {
                    NIM: {"accounts": {"account-1": {
                        "inflight": 0,
                        "routes_total": 0,
                        "requests_total": 0,
                        "errors_total": 0,
                        "prompt_tokens_total": 0,
                        "completion_tokens_total": 0,
                        "cached_tokens_total": 0,
                        "ttft_ms_total": 0,
                        "ttft_samples_total": 0,
                        "rate_limit_state": "available",
                    }}},
                },
            },
            "opencode_go": {"configured": False},
        },
    }


def _record_race(model: str, canary: bool) -> None:
    """Charge one attempt per distinct node; count one winner.

    The real router places one lane per distinct node and degrades N to the
    available node count. This fixture only models the N=3 happy path and
    leaves other lane counts approximate; see SYNTHETIC_NOTE.
    """
    entry = STATE["settings"]["models"].get(model)
    race = STATE["race"].get(model)
    if entry is None or race is None or not entry["enabled"]:
        return
    if entry["scope"] != "all" and not canary:
        return
    names = list(race["nodes"])
    lanes = entry["lanes"]
    race["requests"] += 1
    race["attempts"] += lanes
    for name in names[:min(lanes, len(names))]:
        race["nodes"][name]["attempts"] += 1
    race["winners"] += 1
    winner = names[race["winners"] % len(names)]
    race["nodes"][winner]["wins"] += 1


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args) -> None:
        pass

    def _json(self, payload: dict, status: int = 200) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _event(self, payload: dict) -> None:
        self.wfile.write(b"data: " + json.dumps(payload).encode() + b"\n\n")
        self.wfile.flush()

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/metrics":
            return self._json(metrics_payload())
        if self.path == "/control/playground-race/settings":
            with LOCK:
                return self._json(STATE["settings"])
        if self.path.startswith("/usage-events"):
            return self._json({
                "ok": True, "events": [], "first_seq": 0, "seq": 0,
                "generation": "fixture",
            })
        if self.path == "/health":
            return self._json({"ok": True})
        self.send_error(404)

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("content-length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        if self.path == "/fixture/reject":
            with LOCK:
                STATE["reject_settings"] = json.loads(raw).get("reject", False)
            return self._json({"ok": True})
        if self.path == "/fixture/slow":
            with LOCK:
                STATE["slow"] = json.loads(raw).get("slow", False)
            return self._json({"ok": True})
        if self.path == "/fixture/contaminate":
            payload = json.loads(raw)
            model = payload.get("model", KIMI)
            with LOCK:
                _record_race(model, canary=True)
            return self._json({
                "ok": True, "synthetic": True, "race": STATE["race"][model],
            })
        if self.path == "/control/playground-race/settings":
            payload = json.loads(raw)
            with LOCK:
                if STATE["reject_settings"]:
                    return self._json(
                        {"error": {
                            "message": "SYNTHETIC fixture rejects this settings change",
                            "type": "invalid_request_error",
                            "code": "invalid_settings",
                        }},
                        400,
                    )
                if payload.get("action") == "guard_disable":
                    return self._json(
                        {"error": {
                            "message": (
                                "guard_disable was removed; disable racing "
                                "manually with set_model"
                            ),
                            "type": "invalid_request_error",
                            "code": "action_removed",
                        }},
                        400,
                    )
                if payload.get("action") != "set_model":
                    return self._json(
                        {"error": {"message": "action must be set_model"}}, 400,
                    )
                entry = STATE["settings"]["models"].get(payload.get("model"))
                if entry is None:
                    return self._json({"error": {"message": "unknown model"}}, 404)
                entry.update({
                    "enabled": bool(payload["enabled"]),
                    "lanes": int(payload["lanes"]),
                    "admission": payload.get("admission", "degraded"),
                    "scope": payload.get("scope", "canary"),
                })
                return self._json(STATE["settings"])
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        payload = json.loads(raw)
        model = payload.get("model")
        canary = self.headers.get("x-nim-race-canary") == "1"
        include_usage = bool(
            (payload.get("stream_options") or {}).get("include_usage")
        )
        with LOCK:
            STATE["requests"] += 1
            slow = STATE["slow"]
            _record_race(str(model), canary)
        try:
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.send_header("cache-control", "no-cache")
            self.send_header("connection", "close")
            self.end_headers()
            self._event({"choices": [{"index": 0, "delta": {"role": "assistant"}}]})
            tokens = 300 if slow else 12
            for index in range(tokens):
                time.sleep(0.02)
                self._event({"choices": [{
                    "index": 0, "delta": {"content": f"t{index}"},
                    "finish_reason": "stop" if index == tokens - 1 else None,
                }]})
            if not slow:
                if include_usage:
                    self._event({"choices": [], "usage": {
                        "prompt_tokens": 7, "completion_tokens": tokens,
                        "total_tokens": 7 + tokens,
                    }})
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass


def main() -> None:
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"SYNTHETIC fixture router on 127.0.0.1:{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
