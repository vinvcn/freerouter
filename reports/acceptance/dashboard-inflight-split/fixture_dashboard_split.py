#!/usr/bin/env python3
"""Synthetic dashboard split acceptance fixture (local-only, no production)."""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROUTER_PORT = 18011
WRAPPER_PORTS = ((18101, "kimi-k3.1-pro-ph01", 3),
                 (18102, "kimi-k3.1-pro-hk01", 2),
                 (18103, "kimi-k3.1-pro-jp01", 2))
KIMI = "playground/moonshotai/kimi-k3.1-pro"
NIM = "nim/z-ai/glm-5.3-flash"
LOCK = threading.Lock()
STATE = {
    "active_races": 2,
    "active_lanes": 6,
    "requests": 0,
    "winners": 0,
    "slow": False,
}

SETTINGS = {
    "version": 1, "persistent": False,
    "models": {
        KIMI: {
            "enabled": True, "lanes": 3,
            "admission": "degraded", "scope": "canary",
            "disabled_by_guard": False,
            "guard_disabled_reason": None,
            "guard_disabled_at": None,
        },
    },
}


def router_metrics() -> dict:
    with LOCK:
        active_races = STATE["active_races"]
        active_lanes = STATE["active_lanes"]
        requests = STATE["requests"]
        winners = STATE["winners"]
    return {
        "uptime_s": time.time(),
        "routing": {
            "prompt_tokens_total": requests * 7,
            "completion_tokens_total": requests * 12,
            "cached_tokens_total": 0,
            "routes_total": requests,
            "overflow_routes": 0,
            "queued_now": 0,
            "wrapper_queue_totals": {"queued": 0, "in_use": 7},
            "playground_race": {
                "requests_total": requests,
                "active_races": active_races,
                "active_lanes": active_lanes,
                "attempts_total": requests * 3,
                "winner_selected_total": winners,
                "models": {
                    KIMI: {
                        "requests_total": requests,
                        "active_races": active_races,
                        "active_lanes": active_lanes,
                        "attempts_total": requests * 3,
                        "winner_selected_total": winners,
                        "nodes": {
                            "kimi-k3.1-pro-ph01": {"attempts_total": requests, "wins_total": winners},
                            "kimi-k3.1-pro-hk01": {"attempts_total": requests, "wins_total": 0},
                            "kimi-k3.1-pro-jp01": {"attempts_total": requests, "wins_total": 0},
                        },
                    },
                },
            },
            "nim": {
                "configured": True,
                "accounts": 1,
                "models": [NIM],
                "models_state": {
                    NIM: {"accounts": {"account-1": {
                        "inflight": 1,
                        "requests_total": 3,
                        "errors_total": 0,
                        "prompt_tokens_total": 21,
                        "completion_tokens_total": 9,
                        "cached_tokens_total": 0,
                        "ttft_ms_total": 300,
                        "ttft_samples_total": 1,
                        "rate_limit_state": "available",
                    }}},
                },
            },
            "opencode_go": {"configured": False},
        },
    }


class RouterHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args) -> None:
        pass

    def _json(self, payload: dict, status: int = 200) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.send_header("cache-control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _event(self, payload: dict) -> None:
        self.wfile.write(b"data: " + json.dumps(payload).encode() + b"\n\n")
        self.wfile.flush()

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/metrics":
            return self._json(router_metrics())
        if self.path == "/control/playground-race/settings":
            return self._json(SETTINGS)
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
        if self.path == "/fixture/slow":
            with LOCK:
                STATE["slow"] = json.loads(raw).get("slow", False)
            return self._json({"ok": True})
        if self.path == "/control/playground-race/settings":
            payload = json.loads(raw)
            with LOCK:
                entry = SETTINGS["models"][payload["model"]]
                entry.update({
                    "enabled": bool(payload["enabled"]),
                    "lanes": int(payload["lanes"]),
                    "admission": payload.get("admission", "degraded"),
                    "scope": payload.get("scope", "canary"),
                })
            return self._json(SETTINGS)
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        payload = json.loads(raw)
        with LOCK:
            STATE["requests"] += 1
            STATE["winners"] += 1
            STATE["active_races"] += 1
            STATE["active_lanes"] += 3
            slow = STATE["slow"]
        try:
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.send_header("cache-control", "no-cache")
            self.send_header("connection", "close")
            self.end_headers()
            self._event({"choices": [{"index": 0, "delta": {"role": "assistant"}}]})
            tokens = 300 if slow else 12
            for index in range(tokens):
                time.sleep(0.02 if slow else 0.04)
                self._event({"choices": [{
                    "index": 0, "delta": {"content": f"t{index}"},
                    "finish_reason": "stop" if index == tokens - 1 else None,
                }]})
            if (payload.get("stream_options") or {}).get("include_usage"):
                self._event({"choices": [], "usage": {
                    "prompt_tokens": 7, "completion_tokens": tokens,
                    "total_tokens": 7 + tokens,
                }})
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            with LOCK:
                STATE["active_races"] = max(0, STATE["active_races"] - 1)
                STATE["active_lanes"] = max(0, STATE["active_lanes"] - 3)


class WrapperHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    active_streams = 0
    node = ""

    def log_message(self, *args) -> None:
        pass

    def _json(self, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/metrics":
            return self._json({
                "ok": True,
                "active_streams": self.active_streams,
                "uptime_s": time.time(),
                "requests_total": 4,
                "errors_total": 0,
                "prompt_tokens_total": 28,
                "completion_tokens_total": 12,
                "ttft_ms_total": 200,
                "ttft_samples_total": 1,
                "windows": {
                    "tps_1s": 0, "tps_10s": 0, "tps_60s": 0,
                    "req_10s": 0, "err_10s": 0,
                },
            })
        if self.path == "/health":
            return self._json({
                "ok": True, "backend": "playground", "model": KIMI,
                "queue": {
                    "max_concurrency": 4,
                    "in_use": self.active_streams,
                    "free": max(0, 4 - self.active_streams),
                    "queued": 0,
                },
            })
        self.send_error(404)


def serve(port: int, handler) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", port), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


def main() -> None:
    serve(ROUTER_PORT, RouterHandler)
    for port, node, streams in WRAPPER_PORTS:
        handler = type(
            f"Wrapper{port}", (WrapperHandler,),
            {"active_streams": streams, "node": node},
        )
        serve(port, handler)
    print(
        "SYNTHETIC split fixture: router 18011, wrappers 18101-18103",
        flush=True,
    )
    threading.Event().wait()


if __name__ == "__main__":
    main()
