"""Bounded receive batches for the independent H3 fixture (Linux selector loop).

Keep asyncio's datagram sender, including its write readiness/error handling.
Only the receive callback changes: read a bounded number of ready datagrams,
then flush each touched QUIC connection once. No packets are concatenated and
no receive queue or delayed flush survives the callback.
"""
import asyncio
from contextlib import contextmanager


class TransmitBatch:
    def __init__(self):
        self._pending = None

    def defer(self, protocol):
        if self._pending is None:
            return False
        self._pending[protocol] = None
        return True

    @contextmanager
    def receive(self):
        if self._pending is not None:
            raise RuntimeError('nested receive batch')
        self._pending = {}
        try:
            yield
        finally:
            pending, self._pending = self._pending, None
            errors = []
            for protocol in pending:
                try:
                    protocol.transmit()
                except Exception as exc:
                    # One broken connection must not strand other connections'
                    # output or timers. Report every error after flushing them.
                    errors.append(exc)
            if errors:
                raise ExceptionGroup('H3 batch flush failed', errors)


class BatchedReceiver(asyncio.DatagramProtocol):
    MAX_BATCH = 16

    def __init__(self, protocol, batch):
        self._protocol = protocol
        self._batch = batch
        self._loop = asyncio.get_running_loop()
        self._transport = None
        self._socket = None

    def connection_made(self, transport):
        self._transport = transport
        # Public transport APIs keep send-side buffering and errors identical to
        # the original endpoint. The duplicate owns only the receive reader;
        # pausing asyncio's reader avoids competing reads on the same socket.
        transport.pause_reading()

    def start(self):
        # Run setup from the awaiting caller, so a failed reader registration
        # propagates instead of merely being logged by an asyncio callback.
        try:
            self._socket = self._transport.get_extra_info('socket').dup()
            self._socket.setblocking(False)
            self._loop.add_reader(self._socket.fileno(), self._read_ready)
            self._protocol.connection_made(self)
        except BaseException:
            self.close()
            raise

    def _read_ready(self):
        with self._batch.receive():
            for _ in range(self.MAX_BATCH):
                if self.is_closing():
                    break
                try:
                    data, addr = self._socket.recvfrom(65536)
                except (BlockingIOError, InterruptedError):
                    break
                except OSError as exc:
                    self.error_received(exc)
                    break
                self._protocol.datagram_received(data, addr)

    def datagram_received(self, data, addr):
        # Also preserve any callback already queued before pause_reading().
        with self._batch.receive():
            self._protocol.datagram_received(data, addr)

    def sendto(self, data, addr=None):
        self._transport.sendto(data, addr)

    def get_extra_info(self, name, default=None):
        return self._transport.get_extra_info(name, default)

    def is_closing(self):
        return self._socket is None or self._transport.is_closing()

    def _stop_reading(self):
        if self._socket is not None:
            self._loop.remove_reader(self._socket.fileno())
            self._socket.close()
            self._socket = None

    def close(self):
        self._stop_reading()
        self._transport.close()

    def error_received(self, exc):
        self._protocol.error_received(exc)

    def connection_lost(self, exc):
        self._stop_reading()
        self._protocol.connection_lost(exc)


async def serve_batched(host, port, *, configuration, create_protocol, batch):
    # Use the same independent connection-ID routing, retry/version negotiation,
    # handshake, ACK/loss recovery and per-connection timers as aioquic.serve.
    from aioquic.asyncio.server import QuicServer

    server = QuicServer(configuration=configuration, create_protocol=create_protocol)
    receiver = BatchedReceiver(server, batch)
    await asyncio.get_running_loop().create_datagram_endpoint(
        lambda: receiver, local_addr=(host, port))
    receiver.start()
    return server
