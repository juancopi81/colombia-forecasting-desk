"""Capture official point estimates, audit their files, or rebuild their separate report."""
from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
import sys

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from colombia_forecasting_desk.banrep_tls import banrep_ssl_context  # noqa: E402
from colombia_forecasting_desk.forecast_families import BOGOTA  # noqa: E402
from colombia_forecasting_desk.institutional_evidence import (  # noqa: E402
    capture, capture_run_cpi, check_source, source_urls, verify_archive,
)
from colombia_forecasting_desk.institutional_scorecard import write_institutional_scorecard  # noqa: E402


def intake(root: Path, args: argparse.Namespace) -> None:
    if args.kind == "ipm" and not (args.url and args.published):
        raise ValueError("IPM requires --url and --published from the dated official report")
    if args.kind != "ipm" and (args.published or args.file):
        raise ValueError("Only an IPM workbook accepts --published or --file")
    urls = [args.url] if args.url else source_urls(args.kind, args.period)
    for url in urls:
        check_source(args.kind, args.period, url)
        modified = None
        if args.file:
            data = args.file.read_bytes()
        else:
            verify = banrep_ssl_context() if url.startswith("https://suameca.") else True
            response = httpx.get(url, timeout=30, verify=verify)
            if response.status_code == 404 and url != urls[-1]:
                continue
            response.raise_for_status()
            data = response.content
            modified = response.headers.get("last-modified")
        entry = capture(root, args.kind, args.period, url, data,
                        published=args.published, last_modified=modified)
        print(entry["kind"], entry["period"], entry["values"])
        return


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("verify", help="Rehash and reparse every archived source file")
    commands.add_parser("from-run", help="Import quarter-end CPI from a verified family release").add_argument("date")
    build = commands.add_parser("build", help="Rebuild only the institutional scorecard offline")
    build.add_argument("--date", default=datetime.now(BOGOTA).date().isoformat())
    add = commands.add_parser("capture", help="Append a dated official release by edition or reference month")
    add.add_argument("kind", choices=("ipm", "eme", "ipc"))
    add.add_argument("period", metavar="YYYY-MM")
    add.add_argument("--url", help="Official workbook URL")
    add.add_argument("--published", help="IPM publication date, YYYY-MM-DD")
    add.add_argument("--file", type=Path, help="Local copy of the official IPM workbook")
    args = parser.parse_args(argv)
    root = args.repo_root
    try:
        if args.command == "capture":
            intake(root, args)
        elif args.command == "from-run":
            print("Quarter-end CPI imports", capture_run_cpi(root, args.date))
        elif args.command == "verify":
            print("Verified archived sources", verify_archive(root))
        else:
            card = write_institutional_scorecard(root, as_of=args.date)
            print(root / "forecasts/institutional_scorecard.md")
            print(f"{card['scored']} scored, {card['pending']} pending")
            for notice in card["notices"]:
                print(notice)
    except (ValueError, OSError, httpx.HTTPError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
