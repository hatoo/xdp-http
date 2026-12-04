"""Raw HPACK fault injection, independently framed by hyperframe (test only)."""
import hpack
from functools import lru_cache
from hyperframe.frame import ContinuationFrame, DataFrame, HeadersFrame


BODY = b'hello world!!'
BAD_CODES = {
    'eos': bytes.fromhex('ffffffff'),
    'padding': bytes.fromhex('18'),  # 'a' followed by zero padding
    'overlong': bytes.fromhex('1fff'),  # 'a' followed by eleven ones
    'truncated': bytes.fromhex('fe'),  # incomplete non-EOS code
}
HUFFMAN_BAD_PATHS = tuple(
    f'/huffman-{case}-{field}{suffix}'
    for case in BAD_CODES for field in ('name', 'value')
    for suffix in ('', '-continuation')
) + ('/huffman-trailer',)
HUFFMAN_GOOD_PATHS = (
    '/huffman-valid', '/huffman-raw', '/huffman-static', '/huffman-large',
)
HUFFMAN_PATHS = HUFFMAN_BAD_PATHS + HUFFMAN_GOOD_PATHS + ('/huffman-mixed',)


def integer(n, prefix, first=0):
    mask = (1 << prefix) - 1
    out = bytearray([first | min(n, mask)])
    if n >= mask:
        n -= mask
        while n >= 128:
            out.append((n & 127) | 128)
            n >>= 7
        out.append(n)
    return bytes(out)


def string(value, huffman=False):
    return integer(len(value), 7, 0x80 if huffman else 0) + value


def field_block(path, sid=1):
    """No dynamic references; each valid block also works after table size zero."""
    if path == '/huffman-mixed':
        path = '/huffman-valid' if sid == 1 else '/huffman-eos-value'
    return constant_field_block(path)


@lru_cache(maxsize=len(HUFFMAN_PATHS))
def constant_field_block(path):
    # Python's Huffman encoder repeatedly shifts a large integer. Cache these
    # fixed, table-zero blocks across stream IDs so fixture CPU work cannot
    # starve the two-worker large-header smoke case before any response is sent.
    prefix = b'\x20\x88\x0f\x0d\x02' + b'13'
    if path in HUFFMAN_GOOD_PATHS:
        if path == '/huffman-static':
            return prefix + b'\xb6'  # static server: ""
        encoder = hpack.Encoder()
        encoder.header_table_size = 0
        value = '0123456789abcdef' * (1600 if path == '/huffman-large' else 2)
        return encoder.encode([(':status', '200'), ('content-length', '13'),
                               ('x-fixture', value)], huffman=path != '/huffman-raw')
    if path == '/huffman-trailer':
        return b'\x00' + string(b'x-finished') + string(BAD_CODES['eos'], True)
    case, name_or_value = path.removeprefix('/huffman-').removesuffix('-continuation').split('-')
    bad = BAD_CODES[case]
    if name_or_value == 'name':
        return prefix + b'\x00' + string(bad, True) + string(b'ok')
    return prefix + b'\x0f\x27' + string(bad, True)  # indexed server name


# Warm the expensive block before the server accepts concurrent connections.
constant_field_block('/huffman-large')


def response_wire(path, sid):
    block = field_block(path, sid)
    output = bytearray()
    if path == '/huffman-trailer':
        initial = HeadersFrame(sid, data=b'\x20\x88\x0f\x0d\x0213')
        initial.flags.add('END_HEADERS')
        output.extend(initial.serialize())
        output.extend(DataFrame(sid, data=BODY).serialize())
    fragments = [block]
    if path.endswith('-continuation'):
        fragments = [block[:5], block[5:]]
    elif len(block) > 16384:
        fragments = [block[i:i + 16384] for i in range(0, len(block), 16384)]
    for i, fragment in enumerate(fragments):
        frame = (HeadersFrame if i == 0 else ContinuationFrame)(sid, data=fragment)
        if i == 0 and path == '/huffman-trailer':
            frame.flags.add('END_STREAM')
        if i + 1 == len(fragments):
            frame.flags.add('END_HEADERS')
        output.extend(frame.serialize())
    if path != '/huffman-trailer':
        body = DataFrame(sid, data=BODY)
        body.flags.add('END_STREAM')
        output.extend(body.serialize())
    return bytes(output)


def huffman_response(conn, sid, path):
    if path not in HUFFMAN_PATHS:
        return None
    before = conn.data_to_send()
    # Let hyper-h2 account for the exact DATA bytes and stream lifecycle, then
    # replace only this response's serialization with the deliberately raw wire.
    conn.send_headers(sid, [(':status', '200'), ('content-length', '13')])
    conn.send_data(sid, BODY, end_stream=True)
    conn.data_to_send()
    return before + response_wire(path, sid)
