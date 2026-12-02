#!/usr/bin/env python3
"""Optional local server to enable bundled example profiles."""
import http.server
import socketserver
import webbrowser
from pathlib import Path
import os

os.chdir(Path(__file__).resolve().parent)
PORT = 8080
print(f"P2Place Experiment Lab: http://localhost:{PORT}")
print("Press Ctrl+C to stop")
with socketserver.TCPServer(("127.0.0.1", PORT), http.server.SimpleHTTPRequestHandler) as server:
    webbrowser.open(f"http://localhost:{PORT}")
    server.serve_forever()
