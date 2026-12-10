import json
import socket
import struct
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

DNS_HOST = "127.0.0.1"
DNS_PORT = 1053
BACKEND_DOMAIN = "backend.default.svc.bottle"


def resolve_bottle_dns(domain: str) -> str:
    qname = b"".join(bytes([len(p)]) + p.encode() for p in domain.strip(".").split(".")) + b"\x00"
    header = struct.pack("!HHHHHH", 0x1234, 0x0100, 1, 0, 0, 0)
    query = header + qname + struct.pack("!HH", 1, 1)

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(2.0)
        s.sendto(query, (DNS_HOST, DNS_PORT))
        resp, _ = s.recvfrom(512)

    ancount = struct.unpack("!H", resp[6:8])[0]
    if ancount < 1:
        raise RuntimeError(f"DNS lookup failed for {domain}")
    return socket.inet_ntoa(resp[-4:])


class FrontendHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            backend_vip = resolve_bottle_dns(BACKEND_DOMAIN)
            with urllib.request.urlopen(f"http://{backend_vip}/", timeout=2.0) as r:
                backend_data = json.loads(r.read().decode())
            payload = {
                "service": "bottle-frontend",
                "resolved_domain": BACKEND_DOMAIN,
                "backend_vip": backend_vip,
                "backend_response": backend_data,
            }
            code = 200
        except Exception as exc:
            payload = {"service": "bottle-frontend", "error": str(exc)}
            code = 502

        body = (json.dumps(payload, indent=2) + "\n").encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8081), FrontendHandler).serve_forever()
