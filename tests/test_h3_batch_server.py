"""Receive/flush contracts for the independent aioquic fixture."""
import asyncio
from collections import deque
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from h3_batch import BatchedReceiver, TransmitBatch
from h3_server import Server


class PendingConnection:
    def __init__(self, batch, name, events):
        self.batch, self.name, self.events = batch, name, events

    def transmit(self):
        if not self.batch.defer(self):
            self.events.append(('flush', self.name))


class ReceiverTests(unittest.TestCase):
    def setUp(self):
        self.loop = Mock()
        self.batch = TransmitBatch()
        self.protocol = Mock()
        self.transport = Mock()
        self.transport.is_closing.return_value = False
        self.sock = self.transport.get_extra_info.return_value.dup.return_value
        self.sock.fileno.return_value = 17
        self.queue = deque()
        self.receives = 0

        def recvfrom(capacity):
            self.assertEqual(capacity, 65536)
            self.receives += 1
            value = self.queue.popleft() if self.queue else BlockingIOError()
            if isinstance(value, BaseException):
                raise value
            return value

        self.sock.recvfrom.side_effect = recvfrom
        with patch('asyncio.get_running_loop', return_value=self.loop):
            self.receiver = BatchedReceiver(self.protocol, self.batch)
        self.receiver.connection_made(self.transport)
        self.receiver.start()

    def test_setup_pauses_original_reader_and_owns_duplicate(self):
        self.transport.pause_reading.assert_called_once_with()
        self.sock.setblocking.assert_called_once_with(False)
        self.loop.add_reader.assert_called_once_with(17, self.receiver._read_ready)
        self.protocol.connection_made.assert_called_once_with(self.receiver)

    def test_order_addresses_and_one_flush_per_touched_connection(self):
        events = []
        conns = {name: PendingConnection(self.batch, name, events) for name in ('a', 'b')}
        packets = [(b'first', 'a'), (b'other', 'b'), (b'', 'a'), (b'last', 'a')]
        self.queue.extend(packets)

        def receive(data, addr):
            events.append(('receive', data, addr))
            conns[addr].transmit()
            conns[addr].transmit()  # app callback plus protocol's final transmit

        self.protocol.datagram_received.side_effect = receive
        self.receiver._read_ready()
        self.assertEqual(events, [('receive', *p) for p in packets] +
                         [('flush', 'a'), ('flush', 'b')])
        conns['a'].transmit()
        self.assertEqual(events[-1], ('flush', 'a'))

    def test_batch_bound_leaves_remaining_packets_for_next_callback(self):
        packets = [(bytes([i]), ('127.0.0.1', 1000 + i)) for i in range(33)]
        self.queue.extend(packets)
        self.receiver._read_ready()
        self.assertEqual(self.receives, 16)
        self.assertEqual(len(self.queue), 17)
        self.receiver._read_ready()
        self.assertEqual(self.receives, 32)
        self.receiver._read_ready()
        self.assertEqual([c.args for c in self.protocol.datagram_received.call_args_list], packets)
        self.assertFalse(self.queue)

    def test_eagain_interrupt_and_socket_error_flush_prior_input(self):
        for error in (BlockingIOError(), InterruptedError(), OSError('receive failed')):
            with self.subTest(error=type(error)):
                self.protocol.reset_mock()
                events = []
                conn = PendingConnection(self.batch, 'a', events)
                self.protocol.datagram_received.side_effect = lambda *_: conn.transmit()
                self.queue.extend([(b'packet', 'peer'), error])
                self.receiver._read_ready()
                self.assertEqual(events, [('flush', 'a')])
                if type(error) is OSError:
                    self.protocol.error_received.assert_called_once_with(error)
                else:
                    self.protocol.error_received.assert_not_called()

    def test_receive_exception_flushes_then_propagates_without_stranding_batch(self):
        events = []
        conn = PendingConnection(self.batch, 'a', events)

        def fail(*_):
            conn.transmit()
            raise ValueError('protocol failed')

        self.protocol.datagram_received.side_effect = fail
        self.queue.extend([(b'bad', 'peer'), (b'next', 'peer')])
        with self.assertRaisesRegex(ValueError, 'protocol failed'):
            self.receiver._read_ready()
        self.assertEqual(events, [('flush', 'a')])
        self.protocol.datagram_received.side_effect = lambda *_: conn.transmit()
        self.receiver._read_ready()
        self.assertEqual(events, [('flush', 'a'), ('flush', 'a')])

    def test_flush_failure_does_not_skip_other_connections_or_leak_pending(self):
        broken = Mock()
        broken.transmit.side_effect = ValueError('flush failed')
        good = Mock()
        with self.assertRaises(ExceptionGroup) as raised:
            with self.batch.receive():
                self.batch.defer(broken)
                self.batch.defer(good)
        self.assertEqual(len(raised.exception.exceptions), 1)
        good.transmit.assert_called_once_with()
        self.assertFalse(self.batch.defer(good))
        with self.batch.receive():
            self.batch.defer(good)
        self.assertEqual(good.transmit.call_count, 2)

    def test_nested_batch_rejected_without_losing_outer_flush(self):
        conn = Mock()
        with self.assertRaisesRegex(RuntimeError, 'nested'):
            with self.batch.receive():
                self.batch.defer(conn)
                with self.batch.receive():
                    self.fail('nested batch accepted')
        conn.transmit.assert_called_once_with()

    def test_output_delegation_and_error_callback(self):
        for data, addr in [(b'one', ('127.0.0.1', 1)), (b'two', ('::1', 2, 0, 0))]:
            self.receiver.sendto(data, addr)
            self.transport.sendto.assert_called_with(data, addr)
        marker = object()
        self.receiver.get_extra_info('unknown', marker)
        self.transport.get_extra_info.assert_called_with('unknown', marker)
        error = OSError('send failed')
        self.receiver.error_received(error)
        self.protocol.error_received.assert_called_once_with(error)

    def test_close_and_connection_lost_release_reader_once(self):
        self.receiver.close()
        self.receiver.close()
        self.receiver.connection_lost(None)
        self.loop.remove_reader.assert_called_once_with(17)
        self.sock.close.assert_called_once_with()
        self.assertTrue(self.receiver.is_closing())
        self.receiver._read_ready()
        self.assertEqual(self.receives, 0)
        self.protocol.connection_lost.assert_called_once_with(None)

    def test_connection_lost_without_close_cleans_up(self):
        error = OSError('transport failed')
        self.receiver.connection_lost(error)
        self.loop.remove_reader.assert_called_once_with(17)
        self.sock.close.assert_called_once_with()
        self.protocol.connection_lost.assert_called_once_with(error)

    def test_registration_failure_propagates_and_releases_socket(self):
        self.receiver.close()
        self.loop.add_reader.side_effect = RuntimeError('reader failed')
        with patch('asyncio.get_running_loop', return_value=self.loop):
            receiver = BatchedReceiver(self.protocol, self.batch)
        receiver.connection_made(self.transport)
        with self.assertRaisesRegex(RuntimeError, 'reader failed'):
            receiver.start()
        self.assertTrue(receiver.is_closing())
        self.assertEqual(self.sock.close.call_count, 2)

    def test_prequeued_callback_is_forwarded_and_flushed(self):
        events = []
        conn = PendingConnection(self.batch, 'a', events)
        self.protocol.datagram_received.side_effect = lambda *_: conn.transmit()
        self.receiver.datagram_received(b'queued', 'peer')
        self.protocol.datagram_received.assert_called_once_with(b'queued', 'peer')
        self.assertEqual(events, [('flush', 'a')])


class AioquicTimerTests(unittest.IsolatedAsyncioTestCase):
    async def test_batch_uses_original_transmit_and_rearms_real_timer(self):
        loop = asyncio.get_running_loop()
        batch = TransmitBatch()
        quic = Mock()
        quic.next_event.return_value = None
        outgoing = [(b'one', ('127.0.0.1', 1)), (b'two', ('127.0.0.1', 2))]
        quic.datagrams_to_send.return_value = outgoing
        quic.get_timer.return_value = loop.time() + 3600
        server = Server(quic, transmit_batch=batch)
        transport = Mock()
        server.connection_made(transport)
        with batch.receive():
            server.datagram_received(b'first', ('127.0.0.1', 3))
            server.datagram_received(b'second', ('127.0.0.1', 4))
            server.transmit()
            quic.datagrams_to_send.assert_not_called()
            self.assertIsNone(server._timer)
        self.assertEqual(quic.receive_datagram.call_count, 2)
        quic.datagrams_to_send.assert_called_once()
        self.assertEqual([c.args for c in transport.sendto.call_args_list], outgoing)
        timer = server._timer
        self.assertIsNotNone(timer)
        self.assertEqual(timer.when(), quic.get_timer.return_value)
        quic.get_timer.return_value = None
        server.transmit()
        self.assertTrue(timer.cancelled())
        self.assertIsNone(server._timer)

    async def test_connect_timer_and_close_transmit_immediately_outside_receive(self):
        loop = asyncio.get_running_loop()
        quic = Mock()
        quic.next_event.return_value = None
        quic.datagrams_to_send.return_value = [(b'packet', ('127.0.0.1', 1))]
        quic.get_timer.return_value = None
        server = Server(quic, transmit_batch=TransmitBatch())
        transport = Mock()
        server.connection_made(transport)
        server.connect(('127.0.0.1', 1))
        self.assertEqual(transport.sendto.call_count, 1)
        server._timer_at = loop.time()
        server._handle_timer()
        quic.handle_timer.assert_called_once()
        self.assertEqual(transport.sendto.call_count, 2)
        server.close()
        quic.close.assert_called_once()
        self.assertEqual(transport.sendto.call_count, 3)

    async def test_rollback_path_never_defers(self):
        quic = Mock()
        quic.datagrams_to_send.return_value = []
        quic.get_timer.return_value = None
        server = Server(quic)
        with TransmitBatch().receive():
            server.transmit()
            quic.datagrams_to_send.assert_called_once()


class RealSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_ipv4_and_ipv6_exact_datagrams_and_destinations(self):
        loop = asyncio.get_running_loop()
        for family, host in [(socket.AF_INET, '127.0.0.1'), (socket.AF_INET6, '::1')]:
            with self.subTest(host=host):
                received = []

                class Echo(asyncio.DatagramProtocol):
                    def connection_made(self, transport):
                        self.transport = transport

                    def datagram_received(self, data, addr):
                        received.append((data, addr))
                        self.transport.sendto(data, addr)

                protocol = Echo()
                receiver = BatchedReceiver(protocol, TransmitBatch())
                await loop.create_datagram_endpoint(lambda: receiver,
                    local_addr=(host, 0), family=family)
                receiver.start()
                client = socket.socket(family, socket.SOCK_DGRAM)
                client.bind((host, 0))
                client.setblocking(False)
                address = receiver.get_extra_info('sockname')
                try:
                    packets = [bytes([i]) * (1 + i) for i in range(33)]
                    for data in packets:
                        await loop.sock_sendto(client, data, address)
                    replies = [await asyncio.wait_for(loop.sock_recvfrom(client, 65536), 2)
                               for _ in packets]
                    self.assertEqual(replies, [(data, address) for data in packets])
                    self.assertEqual(received, [(data, client.getsockname()) for data in packets])
                finally:
                    client.close()
                    receiver.close()
                await asyncio.sleep(0)  # deliver connection_lost before loop cleanup


if __name__ == '__main__':
    unittest.main()
