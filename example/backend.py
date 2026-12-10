import json
import os
import socket
from http.server import BaseHTTPRequestHandler, HTTPServer


class BackendHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({
            "service": "bottle-backend",
            "host": socket.gethostname(),
            "pid": os.getpid(),
            "message": "hello from backend!",
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9001), BackendHandler).serve_forever()
