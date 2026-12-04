"""Independent QPACK fixtures adapted from hatoo/shb C493 (MIT; see src/http3/LICENSE-shb).

python-hpack validates strings independently of pylsqpack's field-section decoder.
Constant inputs are checked and cached before serving; this is not a speed fixture.
"""
from functools import lru_cache
import hpack
from hpack.huffman import HuffmanEncoder
from hpack.huffman_constants import REQUEST_CODES, REQUEST_CODES_LENGTH
from hpack.huffman_table import decode_huffman
import pylsqpack
from aioquic.buffer import encode_uint_var


def frame(kind, payload):
    return encode_uint_var(kind) + encode_uint_var(len(payload)) + payload


ENCODER = HuffmanEncoder(REQUEST_CODES, REQUEST_CODES_LENGTH)
INVALID = {'eos': bytes.fromhex('ffffffff'), 'zero-padding': bytes.fromhex('18'),
           'excess-padding': bytes.fromhex('1fff'), 'truncated': bytes.fromhex('ff')}


def integer(value, bits, mask):
    maximum = (1 << bits) - 1
    if value < maximum:
        return bytes([mask | value])
    out = bytearray([mask | maximum])
    value -= maximum
    while value >= 128:
        out.append((value & 127) | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def string(value, bits=7, mask=0, huffman=False):
    return integer(len(value), bits, mask | ((1 << bits) if huffman else 0)) + value


def field(name, value, *, name_huffman=False, value_huffman=False):
    if isinstance(name, int):
        return integer(name, 4, 0x50) + string(value, huffman=value_huffman)
    return string(name, 3, 0x20, name_huffman) + string(value, huffman=value_huffman)


def section(extra=b'', status=True):
    return b'\0\0' + (b'\xd9\x54\x0213' if status else b'') + extra


def decode(wire):
    instructions, fields = pylsqpack.Decoder(0, 0).feed_header(0, wire)
    if instructions:
        raise AssertionError('unexpected dynamic QPACK instructions')
    return fields


@lru_cache(maxsize=1)
def cases():
    out = {}
    body = frame(0, b'hello world!!')

    def add(name, extra, valid=True, *, trailers=False, interim=False, **options):
        block = section(extra, not trailers)
        if valid:
            decode(block)
        else:
            try:
                decode(block)
            except pylsqpack.DecompressionFailed:
                pass
            else:
                raise AssertionError(f'independent QPACK accepted {name}')
        wire = frame(1, block) + body
        if trailers:
            wire = frame(1, section()) + body + frame(1, block)
        if interim:
            early = b'\0\0\xd8' + extra
            try:
                decode(early)
            except pylsqpack.DecompressionFailed:
                assert not valid
            else:
                assert valid
            wire = frame(1, early) + frame(1, section()) + body
        out[name] = dict(wire=wire, status=200 if valid else None, method='GET',
                         parallel=4, fragmented=False, mixed=False, reset=False,
                         section=block.hex(), oracle_valid=valid) | options

    add('static', b'')
    add('raw', field(b'x-ignored', b'opaque'))
    for name, plain in [('small', b'www.example.com'), ('long', b'abcdefghij'*4096),
                        ('empty', b''), ('byte-aligned', b'&'), ('seven-pad', b'ea:')]:
        encoded = ENCODER.encode(plain)
        assert decode_huffman(encoded) == plain
        extra = field(6, encoded, value_huffman=True)  # static : server
        add('valid-'+name, extra)
    encoded_name = ENCODER.encode(b'x-ignored')
    encoded_value = ENCODER.encode(b'opaque')
    add('valid-literal', field(encoded_name, encoded_value, name_huffman=True, value_huffman=True))
    add('valid-trailers', field(encoded_name, encoded_value, name_huffman=True, value_huffman=True), trailers=True, fragmented=True)
    add('valid-fragmented', field(6, ENCODER.encode(b'a'*8192), value_huffman=True), fragmented=True)

    for label, bad in INVALID.items():
        try:
            decode_huffman(bad)
        except hpack.exceptions.HPACKDecodingError:
            pass
        else:
            raise AssertionError(f'independent Huffman accepted {label}')
        add('indexed-'+label, field(6, bad, value_huffman=True), False)
        add('literal-value-'+label, field(b'x-ignored', bad, value_huffman=True), False)
        add('literal-name-'+label, field(bad, b'opaque', name_huffman=True), False)
    bad_value = field(6, INVALID['eos'], value_huffman=True)
    add('invalid-trailers', bad_value, False, trailers=True)
    add('invalid-interim', bad_value, False, interim=True)
    # A QPACK error closes the connection. One live request ensures its full
    # fragmented wire/FIN is emitted before rejection cancels sibling sends.
    add('invalid-fragmented', field(6, ENCODER.encode(b'a'*8192)+INVALID['eos'], value_huffman=True), False, fragmented=True, parallel=1)
    add('mixed', field(6, encoded_value, value_huffman=True), mixed=True, parallel=1,
        mixed_wire=out['indexed-eos']['wire'])
    add('reset', field(6, encoded_value, value_huffman=True), reset=True)
    out['reset']['status'] = None
    add('partial-body', field(6, encoded_value, value_huffman=True))
    out['partial-body']['wire'] = out['partial-body']['wire'][:-3]
    out['partial-body']['status'] = None
    add('drain', field(6, encoded_value, value_huffman=True), delay=1.1)
    add('stall', b'')
    out['stall']['status'] = None
    return out


BASELINE_CASES = ('static', 'raw', 'valid-small', 'valid-literal',
                  *(f'{kind}-{bad}' for kind in ('indexed', 'literal-value', 'literal-name') for bad in INVALID),
                  'invalid-trailers', 'invalid-interim', 'invalid-fragmented')
