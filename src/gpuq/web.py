# SPDX-License-Identifier: MIT
"""Optional read-only HTTP view of the queue.

``gpuq web`` serves the same versioned snapshot that panels poll, as an
HTML page that refreshes itself and as JSON. It uses only the standard
library, never writes to the queue, and binds to the loopback address
unless the configuration or the command line says otherwise. Put a real
web server in front of it if it must face an untrusted network.
"""
import datetime as dt
import html
import json
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import snapshot
from .store import Store

DEFAULTS = {"bind": "127.0.0.1", "port": 8787, "refresh_seconds": 10}

STYLE = """
body { font: 14px/1.4 system-ui, sans-serif; margin: 1.5rem; color: #222; background: #fafafa; }
h1 { font-size: 1.3rem; margin: 0 0 .25rem; }
h2 { font-size: 1.05rem; margin: 1.25rem 0 .4rem; }
table { border-collapse: collapse; width: 100%; background: #fff; }
th, td { border: 1px solid #ddd; padding: .35rem .5rem; text-align: left; vertical-align: top; }
th { background: #f0f0f0; }
.muted { color: #666; }
.idle { color: #2a7; } .busy { color: #c60; } .stale { color: #a00; }
.desc { max-width: 40rem; overflow-wrap: anywhere; }
"""


def settings(config, bind=None, port=None):
    """Merge the optional ``web`` block of the configuration with overrides."""
    block = dict(DEFAULTS)
    block.update(config.get("web") or {})
    if bind is not None:
        block["bind"] = bind
    if port is not None:
        block["port"] = port
    return block


def validate(block):
    if not isinstance(block, dict):
        raise ValueError("web must be an object")
    unknown = set(block) - set(DEFAULTS)
    if unknown:
        raise ValueError("web: unknown keys " + ", ".join(sorted(unknown)))
    bind = block.get("bind", DEFAULTS["bind"])
    if not isinstance(bind, str) or not bind.strip():
        raise ValueError("web.bind must be a host name or address")
    port = block.get("port", DEFAULTS["port"])
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        raise ValueError("web.port must be an integer between 1 and 65535")
    refresh = block.get("refresh_seconds", DEFAULTS["refresh_seconds"])
    if isinstance(refresh, bool) or not isinstance(refresh, (int, float)) or refresh < 1:
        raise ValueError("web.refresh_seconds must be at least 1")


def _duration(seconds):
    seconds = int(max(0, seconds))
    hours, rest = divmod(seconds, 3600)
    minutes = rest // 60
    return f"{hours}h {minutes:02d}m" if hours else f"{minutes} min"


def _clock(text):
    """Trim an ISO timestamp to a readable UTC form."""
    if not text:
        return "pending"
    try:
        return dt.datetime.fromisoformat(text).strftime("%Y-%m-%d %H:%M UTC")
    except ValueError:
        return html.escape(str(text))


def _job_cells(job):
    state = job["state"]
    if job.get("priority") == "low":
        state += " (low)"
    if job.get("preempt_requested"):
        state += " yielding"
    if job.get("cancel_requested"):
        state += " cancelling"
    return [
        html.escape(job["username"]),
        html.escape(job["experiment_id"]),
        '<span class="desc">' + html.escape(job.get("description") or "") + "</span>",
        _clock(job.get("started_at")),
        _clock(job.get("expected_end")) + ' <span class="muted">(' + _duration(job["remaining_seconds"]) + " left)</span>",
        html.escape(state),
        '<code>' + html.escape(job["run_id"]) + "</code>",
    ]


def _telemetry(sample):
    """One line of device statistics from the latest gputop sample."""
    if not sample:
        return '<p class="muted">No telemetry sample yet.</p>'
    stats = sample.get("stats") or {}
    parts = []
    util = stats.get("utilization")
    if isinstance(util, (int, float)):
        parts.append(f"GPU {util:.0f}%")
    used, total = stats.get("memory_used"), stats.get("memory_total")
    if isinstance(used, (int, float)):
        text = f"memory {used / 1024:.1f}"
        if isinstance(total, (int, float)) and total > 0:
            text += f" / {total / 1024:.0f}"
        parts.append(text + " GiB")
    power = stats.get("power")
    if isinstance(power, (int, float)):
        parts.append(f"power {power:.0f} W")
    temperature = stats.get("temperature")
    if isinstance(temperature, (int, float)):
        parts.append(f"{temperature:.0f} C")
    device = (sample.get("device") or {}).get("name")
    age = sample.get("age_seconds")
    note = f"sampled {age:.0f} s ago" if isinstance(age, (int, float)) else "sample age unknown"
    if sample.get("stale"):
        note += ", stale"
    body = html.escape(", ".join(parts) if parts else "no device statistics in the sample")
    lead = html.escape(str(device)) + ": " if device else ""
    cls = "stale" if sample.get("stale") else "muted"
    return f'<p>{lead}{body} <span class="{cls}">({note})</span></p>'


def render(view, refresh_seconds):
    """Render the snapshot view as a self-refreshing HTML page."""
    host = html.escape(view["host"])
    head = ["<!doctype html>", '<html lang="en"><head><meta charset="utf-8">',
            f'<meta http-equiv="refresh" content="{int(refresh_seconds)}">',
            f"<title>gpuq {host}</title><style>{STYLE}</style></head><body>",
            f"<h1>gpuq on {host}</h1>",
            f'<p class="muted">Generated {_clock(view["generated_at"])}; this page refreshes every '
            f'{int(refresh_seconds)} s. <a href="snapshot.json">JSON</a></p>']
    body = []
    for slot in view["resources"]:
        name = html.escape(slot["name"])
        active = slot["active"]
        label = '<span class="busy">busy</span>' if active else '<span class="idle">idle</span>'
        body.append(f"<h2>{name} {label}</h2>")
        body.append(_telemetry(slot.get("telemetry")))
        rows = []
        if active:
            rows.append("<tr><td>running</td>" + "".join(f"<td>{cell}</td>" for cell in _job_cells(active)) + "</tr>")
        for job in slot["queue"]:
            rows.append(f"<tr><td>{job['position']}</td>" + "".join(f"<td>{cell}</td>" for cell in _job_cells(job)) + "</tr>")
        if rows:
            body.append("<table><tr><th>#</th><th>user</th><th>experiment</th><th>description</th>"
                        "<th>started</th><th>expected end</th><th>state</th><th>run</th></tr>"
                        + "".join(rows) + "</table>")
        else:
            body.append('<p class="muted">No reservations.</p>')
    tail = ["<p class=\"muted\">Read-only view of the queue. Submit, cancel and estimate with the "
            "<code>gpuq</code> command on the host.</p></body></html>"]
    return "\n".join(head + body + tail)


class Handler(BaseHTTPRequestHandler):
    server_version = "gpuq-web"
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):  # noqa: A002 - signature fixed by the base class
        if self.server.verbose:
            super().log_message(format, *args)

    def _send(self, status, body, content_type):
        payload = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/healthz":
            self._send(HTTPStatus.OK, "ok\n", "text/plain; charset=utf-8")
            return
        if path not in ("/", "/index.html", "/snapshot.json"):
            self._send(HTTPStatus.NOT_FOUND, "not found\n", "text/plain; charset=utf-8")
            return
        try:
            view = self.server.view()
        except Exception as error:  # the page must say why instead of dying
            self._send(HTTPStatus.SERVICE_UNAVAILABLE, "queue unavailable: " + str(error) + "\n",
                       "text/plain; charset=utf-8")
            return
        if path == "/snapshot.json":
            self._send(HTTPStatus.OK, json.dumps(view, indent=2) + "\n", "application/json")
        else:
            self._send(HTTPStatus.OK, render(view, self.server.refresh_seconds), "text/html; charset=utf-8")


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, config, refresh_seconds, verbose=False):
        super().__init__(address, Handler)
        self.config = config
        self.refresh_seconds = refresh_seconds
        self.verbose = verbose
        self._lock = threading.Lock()
        self._cache = (0.0, None)

    def view(self):
        """Build the snapshot, at most once per second across all clients."""
        with self._lock:
            stamp, cached = self._cache
            now = dt.datetime.now(dt.timezone.utc).timestamp()
            if cached is None or now - stamp > 1.0:
                cached = snapshot.build(self.config, Store(self.config["database"]).jobs())
                self._cache = (now, cached)
            return cached


def serve(config, bind=None, port=None, verbose=False):
    block = settings(config, bind, port)
    validate(block)
    server = Server((block["bind"], block["port"]), config, block["refresh_seconds"], verbose)
    print(f"gpuq web: serving {config['host']} on http://{block['bind']}:{block['port']}/", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0
