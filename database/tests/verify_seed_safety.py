# Tests the real PowerShell loader against an isolated HTTP stub, never the user's database.
import copy
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import threading
import unittest

class SeedSafetyTest(unittest.TestCase):
    def test_reruns_preserve_existing_records(self):
        stored = {}
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_): pass
            def respond(self, status, data):
                encoded = json.dumps(data).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)
            def do_GET(self):
                self.respond(200, stored[self.path]) if self.path in stored else self.respond(404, {"error": "not_found"})
            def do_PUT(self):
                if self.path in stored:
                    self.respond(409, {"error":"conflict"});return
                doc=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                stored[self.path]=doc
                self.respond(201, {"ok":True,"id":doc["_id"],"rev":"1-test"})
        server=ThreadingHTTPServer(("127.0.0.1",0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        script=Path(__file__).resolve().parents[1]/"seed-analytics.ps1"
        command=["powershell","-NoProfile","-ExecutionPolicy","Bypass","-File",str(script),
                 "-DatabaseUrl",f"http://127.0.0.1:{server.server_port}"]
        try:
            first=subprocess.run(command,capture_output=True,text=True,timeout=90)
            self.assertEqual(first.returncode,0,first.stderr)
            self.assertEqual(len(stored),277)
            key="/exceptions/SEED-ANALYTICS-V1-EXC-037"
            stored[key]["notes"]="User-edited resolution must survive"
            before=copy.deepcopy(stored)
            second=subprocess.run(command,capture_output=True,text=True,timeout=90)
            self.assertEqual(second.returncode,0,second.stderr)
            self.assertEqual(stored,before)
        finally:
            server.shutdown();server.server_close()
if __name__ == "__main__": unittest.main()
