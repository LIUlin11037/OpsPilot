"""Isolated upstream with one controllable listener and a stable neighboring listener."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from time import sleep


MODE_PATH = Path("/tmp/opspilot-v26-mode")
OBSERVED_PATH = Path("/tmp/opspilot-v26-observed")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        behavior = self.server.behavior
        if behavior == "slow":
            sleep(1.5)
        self.send_response(503 if behavior == "upstream_503" else 200)
        self.send_header("X-OpsPilot-Upstream", behavior)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format, *args):
        pass


def open_fixture(port):
    server = ThreadingHTTPServer(("", port), Handler)
    server.behavior = "healthy"
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    return server


def main():
    neighbor = open_fixture(9001)
    target = open_fixture(9000)
    active = "healthy"
    OBSERVED_PATH.write_text(active, encoding="ascii")
    try:
        while True:
            wanted = MODE_PATH.read_text(encoding="ascii").strip() if MODE_PATH.exists() else "healthy"
            if wanted != active:
                if wanted == "refused":
                    target.shutdown()
                    target.server_close()
                    target = None
                else:
                    if target is None:
                        target = open_fixture(9000)
                    target.behavior = wanted
                active = wanted
                OBSERVED_PATH.write_text(active, encoding="ascii")
            sleep(0.05)
    finally:
        for server in (target, neighbor):
            if server is not None:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    main()
