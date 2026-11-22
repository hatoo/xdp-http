#!/usr/bin/env python3
"""Deterministic local fixture for smoke.sh; never used by the generator."""
import socket
import socketserver
import struct
import time


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(10)
        try:
            while True:
                line = self.rfile.readline(16384)
                if not line:
                    return
                path = line.split()[1]
                while self.rfile.readline(16384) not in (b'\r\n', b''):
                    pass
                if path == b'/stall':
                    time.sleep(3)
                    return
                if path == b'/reset':
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                               struct.pack('ii', 1, 0))
                    return
                if path == b'/truncated':
                    self.wfile.write(b'HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort')
                    return
                if path == b'/close':
                    self.wfile.write(b'HTTP/1.0 200 OK\r\n\r\nhello')
                    return
                if path == b'/chunked':
                    self.wfile.write(b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n'
                                     b'5\r\nhello\r\n0\r\nX-Test: yes\r\n\r\n')
                else:
                    self.wfile.write(b'HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello')
        except (OSError, IndexError):
            pass


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


with Server(('198.18.0.2', 8080), Handler) as server:
    server.serve_forever()
