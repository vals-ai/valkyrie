import unittest

from limiter import TokenBucket


class TestBasic(unittest.TestCase):
    def test_burst_and_deny(self) -> None:
        now = [0.0]
        bucket = TokenBucket(capacity=2.0, rate=1.0, clock=lambda: now[0])
        self.assertTrue(bucket.allow(1.0))
        self.assertTrue(bucket.allow(1.0))
        self.assertFalse(bucket.allow(1.0))


if __name__ == "__main__":
    unittest.main()
