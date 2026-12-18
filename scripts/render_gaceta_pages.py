"""Inspect additional pages of a captured Gaceta without making a new request."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from colombia_forecasting_desk.gaceta_review import render_pages  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pdf", type=Path, required=True)
    parser.add_argument("--pages", type=int, nargs="+", required=True)
    args = parser.parse_args()
    try:
        result = render_pages(args.pdf, tuple(args.pages))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    for name in result["images"]:
        print(args.pdf.with_name(name))


if __name__ == "__main__":
    main()
