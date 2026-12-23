import importlib.util
import tempfile
import unittest
from pathlib import Path
from typing import Any


def load_aggregator() -> Any:
    spec = importlib.util.spec_from_file_location("aggregator", "/app/aggregator.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestAggregator(unittest.TestCase):
    def test_whitespace_invalid_and_sorting(self) -> None:
        module = load_aggregator()
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "sales.csv"
            csv_path.write_text(
                "region,amount\n west , 10.125 \n east , 5.1 \n , 99.0 \nwest, bad\nwest,\neast, 0.05\n",
                encoding="utf-8",
            )
            result = module.aggregate_revenue(csv_path)
            self.assertEqual(list(result.keys()), ["east", "west"])
            self.assertEqual(result, {"east": 5.15, "west": 10.12})


if __name__ == "__main__":
    unittest.main()
