"""Remote bridge: digest of a bound local value equals sha256(encode(value)) and has no transport budget."""
import hashlib
import unittest

from veriloggym._runtime.integrations.remote.bridge import canonical_sha256
from veriloggym.remote import MAX_REPLY, RemoteGymError, encode


class CanonicalDigestTests(unittest.TestCase):
    def test_same_bytes_as_encode(self):
        value = {'instances': {'b': {'synthesis': {'registered': 'x'}}, 'a': {'s': {'content': 'é\n' * 50, 'n': 1.5}}},
                 'source_sha256': '0' * 64}
        self.assertEqual(canonical_sha256(value), hashlib.sha256(encode(value)).hexdigest())

    def test_value_over_the_transport_budget(self):
        big = {'instances': {f'i{n}': {'synthesis': {'content': 'x' * 6000, 'sha256': '0' * 64}}
                             for n in range(MAX_REPLY // 5000)}}
        with self.assertRaises(RemoteGymError):
            encode(big)
        self.assertEqual(len(canonical_sha256(big)), 64)


if __name__ == '__main__':
    unittest.main()
