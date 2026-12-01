#!/usr/bin/env python3
"""Exercise the Go proxy with a local HTTP origin and two real processes."""

import argparse
import contextlib
import email.utils
import hashlib
import http.client
import json
from pathlib import Path
import select
import signal
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


START = datetime(2026, 6, 14, 10, tzinfo=timezone.utc)
BLOB = bytes(range(256)) * 8192


class Fixture:
    def __init__(self):
        self.now = START
        self.lock = threading.Lock()
        self.visits = []

    def set_time(self, seconds):
        with self.lock:
            self.now = START + timedelta(seconds=seconds)


class Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        language = self.headers.get("Accept-Language", "")
        conditional = self.headers.get("If-None-Match", "")
        span = self.headers.get("Range", "")
        if self.path == "/blob":
            data = BLOB
            headers = {}
        else:
            data = {"en": b"VaryDock ENG\n", "fr": b"VaryDock FRA\n"}[language]
            headers = {"Vary": "Accept-Language"}
        tag = '"' + hashlib.sha256(data).hexdigest()[:12] + '"'
        with self.server.state.lock:
            now = self.server.state.now
            self.server.state.visits.append(
                [self.command, self.path, language, conditional, span]
            )
        headers.update({"Date": email.utils.format_datetime(now, usegmt=True),
                        "ETag": tag, "Cache-Control": "public, max-age=30",
                        "Content-Type": "application/octet-stream"})
        status = 200
        if conditional == tag:
            status, data = 304, b""
        elif self.path == "/blob" and span == "bytes=16-31":
            status = 206
            data = data[16:32]
            headers["Content-Range"] = f"bytes 16-31/{len(BLOB)}"
        self.send_response_only(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)


def call(endpoint, method, path, headers=None, data=None):
    host, port = endpoint.rsplit(":", 1)
    connection = http.client.HTTPConnection(host, int(port), timeout=8)
    try:
        if data is not None:
            data = json.dumps(data).encode("utf-8")
            headers = {"Content-Type": "application/json"}
        connection.request(method, path, body=data, headers=headers or {})
        result = connection.getresponse()
        return result.status, {k.lower(): v for k, v in result.getheaders()}, result.read()
    finally:
        connection.close()


def check(endpoint, method, target, code, outcome, body, headers=None):
    status, response, actual = call(endpoint, method, target, headers)
    assert (status, response.get("x-varydock-cache"), actual) == (code, outcome, body), (
        status, response, actual[:80],
    )
    fact = {
        "method": method, "target": target, "status": status, "outcome": outcome,
        "length": len(actual), "sha256": hashlib.sha256(actual).hexdigest(),
    }
    for name in ("age", "cache-status", "content-range", "etag", "vary"):
        if name in response:
            fact[name] = response[name]
    print(json.dumps(fact, sort_keys=True), flush=True)
    return response


@contextlib.contextmanager
def proxy(binary, state, origin, out, phase, clock):
    command = [
        str(binary), "serve", "-origin", origin, "-cache-dir", str(state),
        "-listen", "127.0.0.1:0", "-admin", "127.0.0.1:0", "-controls",
        "-clock", clock.isoformat(),
    ]
    with (out / f"proxy-{phase}.stderr").open("wb") as stderr:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=stderr)
        try:
            if not select.select([process.stdout], [], [], 10)[0]:
                raise RuntimeError("proxy did not report listeners")
            line = process.stdout.readline()
            (out / f"proxy-{phase}.ready.json").write_bytes(line)
            yield json.loads(line)
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                process.wait(timeout=12)
            process.stdout.close()
            if process.returncode != 0:
                raise RuntimeError(f"proxy exited {process.returncode}")


def command(binary, out, output, *args):
    action = [str(binary), *args]
    print(json.dumps({"command": action, "file": output}), flush=True)
    with (out / output).open("wb") as handle:
        subprocess.run(action, stdout=handle, check=True)


def kill_after_persist(binary, state, origin, out, target, clock):
    """Pause a publication after its manifest is durable, then SIGKILL the
    proxy so the request event is never journaled."""
    failure = {"point": "after-manifest", "action": "pause", "kind": "publish", "target": target}
    argv = [
        str(binary), "serve", "-origin", origin, "-cache-dir", str(state),
        "-listen", "127.0.0.1:0", "-admin", "127.0.0.1:0", "-controls",
        "-clock", clock.isoformat(),
    ]
    with (out / "proxy-crash.stderr").open("wb") as stderr:
        process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=stderr)
        try:
            if not select.select([process.stdout], [], [], 10)[0]:
                raise RuntimeError("proxy did not report listeners")
            line = process.stdout.readline()
            (out / "proxy-crash.ready.json").write_bytes(line)
            addresses = json.loads(line)
            web, admin = addresses["proxy"], addresses["admin"]
            assert call(admin, "POST", "/v1/fault", data=failure)[0] == 202
            interrupted = {}

            def request():
                try:
                    call(web, "GET", target, headers={"Accept-Language": "en"})
                except Exception as exc:  # the kill resets the paused exchange
                    interrupted["error"] = type(exc).__name__

            thread = threading.Thread(target=request, daemon=True)
            thread.start()
            for _ in range(200):
                _, _, fact = call(admin, "GET", "/v1/fault")
                if json.loads(fact).get("reached"):
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError("publication did not reach the pause")
            process.send_signal(signal.SIGKILL)
            process.wait(timeout=12)
            thread.join(timeout=5)
            assert "error" in interrupted, "the paused response was delivered"
            print(json.dumps({"killed": target, "client": interrupted["error"]}), flush=True)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=12)
            process.stdout.close()


def run(binary, out):
    state = out / "state-v1"
    en = {"Accept-Language": "en"}
    fr = {"Accept-Language": "fr"}
    stateful = Fixture()
    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        server.state = stateful
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        origin = f"http://127.0.0.1:{server.server_port}"
        try:
            with proxy(binary, state, origin, out, "write", START) as addresses:
                web, admin = addresses["proxy"], addresses["admin"]
                welcome = check(web, "GET", "/welcome", 200, "MISS", b"VaryDock ENG\n", en)
                check(web, "GET", "/welcome", 200, "MISS", b"VaryDock FRA\n", fr)
                check(web, "HEAD", "/welcome", 200, "HIT", b"", fr)
                check(web, "GET", "/welcome", 304, "HIT", b"",
                      {**en, "If-None-Match": welcome["etag"]})
                check(web, "GET", "/blob", 200, "MISS", BLOB)
                check(web, "GET", "/blob", 206, "BYPASS", BLOB[16:32], {"Range": "bytes=16-31"})

                stateful.set_time(35)
                assert call(admin, "POST", "/v1/clock", data={"advance_seconds": 35})[0] == 200
                failure = {"point": "before-manifest", "action": "fail", "kind": "refresh", "target": "/welcome"}
                assert call(admin, "POST", "/v1/fault", data=failure)[0] == 202
                check(web, "GET", "/welcome", 502, "ERROR", b"cache could not confirm the new metadata\n", en)
                _, _, fact = call(admin, "GET", "/v1/fault")
                (out / "fault.json").write_bytes(fact)
                fault = json.loads(fact)
                assert fault["reached"]["revision"] == 3 and not fault["paused"]
                check(web, "GET", "/welcome", 200, "REVALIDATED", b"VaryDock ENG\n", en)

            command(binary, out, "inspect-write.json", "inspect", "-cache-dir", str(state), "-objects")
            command(binary, out, "audit-write.json", "audit", "-cache-dir", str(state))
            saved = out / "checkpoint-v1"
            command(binary, out, "checkpoint.json", "checkpoint", "-cache-dir", str(state), "-out", str(saved))
            command(binary, out, "diff-write.json", "diff", "-from", str(saved), "-to", str(state))
            assert json.loads((out / "diff-write.json").read_bytes())["resources"] == []

            with proxy(binary, state, origin, out, "read", START + timedelta(seconds=37)) as addresses:
                web = addresses["proxy"]
                response = check(web, "GET", "/welcome", 200, "HIT", b"VaryDock ENG\n", en)
                assert response["age"] == "2"
                check(web, "GET", "/welcome", 200, "REVALIDATED", b"VaryDock FRA\n", fr)
                _, _, active = call(addresses["admin"], "GET", "/v1/status")
                (out / "status-read.json").write_bytes(active)

            # Persist a publication, then kill the proxy before the request
            # log can record the delivery.
            stateful.set_time(40)
            kill_after_persist(binary, state, origin, out, "/crash", START + timedelta(seconds=40))

            with proxy(binary, state, origin, out, "reopen", START + timedelta(seconds=41)) as addresses:
                web = addresses["proxy"]
                # The persisted commit answers even though its delivery was
                # never logged.
                response = check(web, "GET", "/crash", 200, "HIT", b"VaryDock ENG\n", en)
                assert response["age"] == "1"

            command(binary, out, "audit-crash.json", "audit", "-cache-dir", str(state))
            crash_audit = json.loads((out / "audit-crash.json").read_bytes())
            undelivered = crash_audit["undelivered_commits"]
            assert [c["resource"]["target"] for c in undelivered] == ["/crash"], undelivered
            assert undelivered[0]["revision"] == 1, undelivered
            assert crash_audit["delivered_commits"] == 2, crash_audit
        finally:
            server.shutdown()
            thread.join(timeout=5)

    (out / "origin-requests.json").write_text(json.dumps(stateful.visits, indent=2) + "\n")
    assert len(stateful.visits) == 8
    assert [v[3] != "" for v in stateful.visits] == [False] * 4 + [True] * 3 + [False]
    command(binary, out, "inspect-read.json", "inspect", "-cache-dir", str(state), "-objects")
    command(binary, out, "audit-read.json", "audit", "-cache-dir", str(state))
    command(binary, out, "inventory-read.json", "inventory", "-cache-dir", str(state), "-disk",
            "-at", (START + timedelta(seconds=37)).isoformat())
    command(binary, out, "report-read.json", "report", "-cache-dir", str(state))
    command(binary, out, "replay-read.jsonl", "replay", "-cache-dir", str(state), "-target", "/welcome")
    print("demo passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    run(args.binary.resolve(strict=True), args.out.resolve(strict=True))
