"""Tiny fake OpenAI-compatible endpoint (stdlib only). Prints its port."""
import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        turns = sum(1 for m in body["messages"] if m["role"] == "assistant")
        if turns == 0:
            msg = {"role": "assistant", "content": None,
                   "tool_calls": [{"id": "c1", "type": "function",
                                   "function": {"name": "lookup", "arguments": "{\"q\":\"42\"}"}}]}
        else:
            msg = {"role": "assistant", "content": "The answer is 42."}
        out = json.dumps({"id": "chatcmpl-live-%s" % self.server.server_port,
                          "choices": [{"index": 0, "message": msg}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *a):
        pass


srv = HTTPServer(("127.0.0.1", 0), Handler)
print(srv.server_port, flush=True)
srv.serve_forever()
