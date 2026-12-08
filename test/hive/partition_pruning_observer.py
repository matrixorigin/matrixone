"""Read-only passive loopback S3 proxy; never records authorization or query strings."""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit

@contextmanager
def observe_reads(endpoint):
    backend = urlsplit(endpoint)
    assert backend.scheme == 'http' and backend.hostname == '127.0.0.1'
    events = []
    class Observer(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass
        def do_GET(self):
            target = urlsplit(self.path)
            query = parse_qs(target.query)
            event = {'start_ns':time.time_ns(), 'method':self.command,
                     'path':unquote(target.path), 'prefix':query.get('prefix',[None])[0],
                     'range':self.headers.get('Range')}
            upstream = http.client.HTTPConnection(backend.hostname, backend.port, timeout=30)
            try:
                upstream.request(self.command,self.path,headers=dict(self.headers.items()))
                response = upstream.getresponse()
                event['status']=response.status
                self.send_response_only(response.status)
                for k,v in response.getheaders():
                    if k.lower() not in ('connection','transfer-encoding'):
                        self.send_header(k,v)
                self.send_header('Connection','close'); self.end_headers()
                body = response.read() if self.command != 'HEAD' else b''
                event['bytes']=len(body)
                self.wfile.write(body)
            finally:
                event['end_ns']=time.time_ns(); events.append(event); upstream.close()
        do_HEAD = do_GET
    server=ThreadingHTTPServer(('127.0.0.1',0),Observer)
    thread=threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}', events
    finally:
        server.shutdown(); server.server_close(); thread.join()
