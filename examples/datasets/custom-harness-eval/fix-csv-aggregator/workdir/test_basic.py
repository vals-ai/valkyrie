import tempfile
import unittest
from pathlib import Path

from aggregator import aggregate_revenue


class TestBasic(unittest.TestCase):
    def test_simple_csv(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "sales.csv"
            csv_path.write_text("region,amount\nwest,10.50\neast,4.25\nwest,2.00\n", encoding="utf-8")
            self.assertEqual(aggregate_revenue(csv_path), {"east": 4.25, "west": 12.5})


if __name__ == "__main__":
    unittest.main()
