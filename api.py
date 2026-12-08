"""Read-only HTTP service for diagnostics and carbon-intensity windows."""
import json
import os
import sqlite3
import sys
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from analytics import best_window, diagnostics


def handler(path):
    class Handler(BaseHTTPRequestHandler):
        def respond(self, status, payload):
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            url = urlsplit(self.path)
            if url.path == '/healthz':
                return self.respond(200, {'status': 'alive'})
            if url.path not in ('/readyz', '/diagnostics', '/window'):
                return self.respond(404, {'error': 'Route not found'})
            if url.path == '/window':
                query = parse_qs(url.query, keep_blank_values=True)
                try:
                    slots = int(query.get('slots', ['4'])[0])
                    if not 1 <= slots <= 48:
                        raise ValueError
                    mode = query.get('mode', ['actual'])[0]
                    if mode not in ('actual', 'forecast'):
                        raise ValueError
                except ValueError:
                    return self.respond(400, {'error': 'Use 1–48 slots and actual or forecast mode'})
            try:
                with closing(sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True)) as db:
                    if url.path == '/window':
                        rows = db.execute('SELECT starts, ends, forecast, actual FROM intervals ORDER BY starts')
                        window = best_window(rows, slots, mode)
                        return self.respond(200, {'window': window})
                    result = diagnostics(db)
                    if url.path == '/readyz':
                        age = result['seconds_since_ingestion']
                        ready = age is not None and age <= 300
                        return self.respond(200 if ready else 503, {'status': 'ready' if ready else 'stale',
                                                                    'seconds_since_ingestion': age})
                    return self.respond(200, result)
            except sqlite3.Error:
                return self.respond(503, {'error': 'Readings database unavailable'})
    return Handler


if __name__ == '__main__':
    port = int(os.getenv('PORT', '8080'))
    address = os.getenv('BIND', '127.0.0.1')
    with ThreadingHTTPServer((address, port), handler(sys.argv[1])) as server:
        server.serve_forever()
