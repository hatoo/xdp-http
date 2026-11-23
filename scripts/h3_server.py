#!/usr/bin/env python3
"""Independent HTTP/3 test server. Test-only dependency: aioquic."""
import argparse
import asyncio
import datetime
import ipaddress
import tempfile
from functools import partial
from pathlib import Path
from h3_batch import TransmitBatch, serve_batched
from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import DataReceived, HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ProtocolNegotiated
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID


class Server(QuicConnectionProtocol):
    def __init__(self, *args, transmit_batch=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.transmit_batch = transmit_batch
        self.http = None
        self.request_checks = {}

    def transmit(self):
        if self.transmit_batch is None or not self.transmit_batch.defer(self):
            super().transmit()

    def quic_event_received(self, event):
        if isinstance(event, ProtocolNegotiated):
            self.http = H3Connection(self._quic)
        if self.http is None:
            return
        for event in self.http.handle_event(event):
            if isinstance(event, HeadersReceived) and dict(event.headers).get(b':path') == b'/check-request':
                values = [value for name, value in event.headers if name == b'x-write-check']
                self.request_checks[event.stream_id] = values == [b'0123456789abcdef' * 64]
            if isinstance(event, (HeadersReceived, DataReceived)) and event.stream_id in self.request_checks:
                sid = event.stream_id
                if isinstance(event, DataReceived) and event.data:
                    self.request_checks[sid] = False
                if event.stream_ended:
                    status = b'200' if self.request_checks.pop(sid) else b'400'
                    self.http.send_headers(sid, [(b':status', status), (b'content-length', b'13')])
                    self.http.send_data(sid, b'x' * 13, end_stream=True)
                continue
            if not isinstance(event, HeadersReceived):
                continue
            sid = event.stream_id
            path = dict(event.headers).get(b':path', b'/')
            if path == b'/stall':
                continue
            if path == b'/reset':
                self._quic.reset_stream(sid, 0x10c)
                continue
            size = 2 * 1024 * 1024 if path == b'/large' else 13
            if path == b'/interim':
                # aioquic 1.3 treats a second HEADERS as trailers; emit the
                # valid informational HEADERS directly (QPACK static :status 103).
                self._quic.send_stream_data(sid, b'\x01\x03\x00\x00\xd8')
            self.http.send_headers(sid, [(b':status', b'200'), (b'content-length', str(size).encode())])
            if path == b'/truncated':
                self.http.send_data(sid, b'short', end_stream=True)
            else:
                self.http.send_data(sid, b'x' * size, end_stream=path != b'/trailers')
                if path == b'/trailers':
                    self.http.send_headers(sid, [(b'x-finished', b'yes')], end_stream=True)
        self.transmit()


def certificate(directory):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'localhost')])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName('localhost'),
                x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]), critical=False)
            .sign(key, hashes.SHA256()))
    cert_path, key_path = Path(directory) / 'cert.pem', Path(directory) / 'key.pem'
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM,
                        serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return cert_path, key_path


async def main(args):
    with tempfile.TemporaryDirectory(prefix='xdp-http-h3-') as directory:
        cert, key = certificate(directory)
        config = QuicConfiguration(is_client=False, alpn_protocols=['h3'],
                                   max_data=args.max_data, max_stream_data=args.max_stream_data)
        config.load_cert_chain(cert, key)
        if args.receive_mode == 'batched':
            batch = TransmitBatch()
            server = await serve_batched(args.host, args.port, configuration=config,
                create_protocol=partial(Server, transmit_batch=batch), batch=batch)
        else:
            server = await serve(args.host, args.port, configuration=config, create_protocol=Server)
        port = server._transport.get_extra_info('sockname')[1]
        print(port, flush=True)
        if args.ready_file:
            Path(args.ready_file).write_text(str(port))
        try:
            await asyncio.Future()
        finally:
            server.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='198.18.0.2')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--ready-file')
    parser.add_argument('--max-data', type=int, default=4 << 20)
    parser.add_argument('--max-stream-data', type=int, default=1 << 20)
    parser.add_argument('--receive-mode', choices=('asyncio', 'batched'), default='batched',
                        help='original asyncio receive path or bounded 16-datagram batches')
    asyncio.run(main(parser.parse_args()))
