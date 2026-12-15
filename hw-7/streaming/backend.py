import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .common import EventLog
from .rules import DecisionRules


class BackendServer(ThreadingHTTPServer):
    def __init__(self):
        self.rules = DecisionRules()
        self.delay = float(os.environ.get("INFERENCE_DELAY", "1.2"))
        self.events = EventLog("backend")
        super().__init__(("0.0.0.0", 8080), BackendHandler)


class BackendHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def respond(self, status, result):
        body = json.dumps(result, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()

        try:
            self.wfile.write(body)
        except BrokenPipeError:
            self.server.events.write("client_disconnected")

    def do_GET(self):
        self.respond(200, {"status": "ready"})

    def do_POST(self):
        row = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        started = time.monotonic()
        result = self.server.rules.predict(row["name"], row["description"])
        time.sleep(self.server.delay)
        self.server.events.write(
            "predicted", vacancy_id=row["vacancy_id"], seconds=time.monotonic() - started, **result
        )
        self.respond(200, result)
