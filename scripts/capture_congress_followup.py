"""Check one direct congressional article and one bill during the daily official follow-up."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from colombia_forecasting_desk.congress_followup import capture_congress_followup  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--article-url", required=True, help="Direct Senate or House press link")
    parser.add_argument("--senate", default="", help="Senate bill number, N/YYYY")
    parser.add_argument("--house", default="", help="House bill number, N/YYYY")
    parser.add_argument(
        "--check-house", action="store_true",
        help="Also check the House when other evidence conflicts with a complete Senate record.",
    )
    parser.add_argument("--legislature", help="Legislature to search, e.g. 2026-2027. Defaults to current.")
    parser.add_argument("--output-dir", required=True, type=Path, help="New directory under the run's sources/")
    args = parser.parse_args(argv)
    try:
        with httpx.Client(timeout=20) as client:
            report = capture_congress_followup(
                args.output_dir, article_url=args.article_url, senate=args.senate,
                house=args.house, legislature=args.legislature, client=client,
                check_house=args.check_house,
            )
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 2 if report["notices"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
