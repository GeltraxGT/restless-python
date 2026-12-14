import struct
import unittest

from restless_client._ws import OP_PING, OP_TEXT, decode_frame_header, encode_frame


def unmask(frame: bytes) -> bytes:
    fin, opcode, length, mask, hlen = decode_frame_header(frame)
    payload = frame[hlen:hlen + length]
    return bytes(b ^ mask[i % 4] for i, b in enumerate(payload))


class TestFrameCodec(unittest.TestCase):
    def test_small_masked_text(self):
        frame = encode_frame(OP_TEXT, b"hello", mask_key=b"\x01\x02\x03\x04")
        self.assertEqual(frame[0], 0x81)
        self.assertTrue(frame[1] & 0x80)  # client frames are masked
        self.assertEqual(unmask(frame), b"hello")

    def test_length_tiers(self):
        for n, marker in [(125, 125), (126, 126), (65535, 126), (65536, 127)]:
            with self.subTest(n=n):
                frame = encode_frame(OP_TEXT, b"x" * n)
                self.assertEqual(frame[1] & 0x7F, marker)
                fin, opcode, length, mask, hlen = decode_frame_header(frame)
                self.assertEqual((fin, opcode, length), (True, OP_TEXT, n))
                self.assertEqual(len(frame), hlen + n)

    def test_fragment_header(self):
        frame = encode_frame(OP_TEXT, b"part", fin=False)
        self.assertFalse(decode_frame_header(frame)[0])

    def test_unmasked_server_frame_header(self):
        payload = b'{"type":"pong","t":1}'
        frame = bytes([0x81, len(payload)]) + payload
        fin, opcode, length, mask, hlen = decode_frame_header(frame)
        self.assertEqual((fin, length, mask, hlen), (True, len(payload), None, 2))

    def test_extended_length_server_frame(self):
        frame = bytes([0x81, 126]) + struct.pack(">H", 300) + b"x" * 300
        self.assertEqual(decode_frame_header(frame)[2], 300)

    def test_incomplete_header_needs_more(self):
        self.assertIsNone(decode_frame_header(b"\x81"))
        self.assertIsNone(decode_frame_header(bytes([0x81, 126, 0x01])))

    def test_ping_opcode(self):
        self.assertEqual(encode_frame(OP_PING, b"hi")[0], 0x89)


if __name__ == "__main__":
    unittest.main()
