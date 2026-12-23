import sys
import unittest

sys.path.insert(0, "/app")
from limiter import TokenBucket


class TestTokenBucket(unittest.TestCase):
    def test_partial_refill_honors_rate(self) -> None:
        now = [0.0]
        bucket = TokenBucket(capacity=3.0, rate=2.0, clock=lambda: now[0])
        self.assertTrue(bucket.allow(3.0))
        now[0] = 0.5
        self.assertTrue(bucket.allow(1.0))
        self.assertFalse(bucket.allow(0.1))

    def test_refill_clamps_to_capacity(self) -> None:
        now = [0.0]
        bucket = TokenBucket(capacity=3.0, rate=2.0, clock=lambda: now[0])
        self.assertTrue(bucket.allow(3.0))
        now[0] = 100.0
        self.assertTrue(bucket.allow(3.0))
        self.assertFalse(bucket.allow(0.1))

    def test_denied_request_preserves_tokens(self) -> None:
        now = [0.0]
        bucket = TokenBucket(capacity=2.0, rate=1.0, clock=lambda: now[0])
        self.assertTrue(bucket.allow(1.5))
        self.assertFalse(bucket.allow(1.0))
        self.assertTrue(bucket.allow(0.5))

    def test_negative_cost_raises(self) -> None:
        bucket = TokenBucket(capacity=2.0, rate=1.0, clock=lambda: 0.0)
        with self.assertRaises(ValueError):
            bucket.allow(-1.0)


if __name__ == "__main__":
    unittest.main()
