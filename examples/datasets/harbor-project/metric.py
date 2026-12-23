import argparse
import json
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("-i", "--input", required=True, type=Path)
    parser.add_argument("-o", "--output", required=True, type=Path)
    args = parser.parse_args()

    rewards: list[float] = []
    for line in args.input.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        if isinstance(item, dict) and isinstance(item.get("reward"), (int, float)):
            rewards.append(float(item["reward"]))
        else:
            rewards.append(0.0)

    mean = sum(rewards) / len(rewards) if rewards else 0.0
    args.output.write_text(json.dumps({"mean": round(mean, 4)}, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
