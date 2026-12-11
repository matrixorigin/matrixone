"""Read-only passive loopback S3 proxy; never records authorization or query strings."""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit

@contextmanager
def observe_reads(endpoint, list_delay=0, before_request=None):
    backend = urlsplit(endpoint)
    assert backend.scheme == 'http' and backend.hostname == '127.0.0.1'
    events = []
    lock = threading.Lock()
    inflight = 0
    class Observer(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass
        def do_GET(self):
            nonlocal inflight
            target = urlsplit(self.path)
            query = parse_qs(target.query)
            event = {'start_ns':time.time_ns(), 'method':self.command,
                     'path':unquote(target.path), 'prefix':query.get('prefix',[None])[0],
                     'range':self.headers.get('Range')}
            if before_request is not None:
                before_request(event)
            is_list = event['prefix'] is not None
            if is_list:
                with lock:
                    inflight += 1
                    event['list_inflight'] = inflight
                if list_delay:
                    time.sleep(list_delay)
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
            except (BrokenPipeError, ConnectionResetError):
                event['consumer_disconnected'] = True
            finally:
                event['end_ns']=time.time_ns()
                with lock:
                    events.append(event)
                    if is_list:
                        inflight -= 1
                upstream.close()
        do_HEAD = do_GET
    class Server(ThreadingHTTPServer):
        request_queue_size = 64
    server=Server(('127.0.0.1',0),Observer)
    thread=threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}', events
    finally:
        server.shutdown(); server.server_close(); thread.join()
