"""
Scraper for CNB (Czech National Bank) daily exchange rates.

Source: https://www.cnb.cz/cs/financni-trhy/devizovy-trh/kurzy-devizoveho-trhu/
Data is published as pipe-separated text, one full year per URL. It normally comes in Czech
("Datum" header, decimal commas), but CNB has also served the English variant from the same URL
("Date" header, decimal points).
Currencies change over the years (pre-Euro legacy currencies, etc.) and even mid-year
in the early 1990s — the parser handles re-headers within a single year's data.

Output: data/cnb/YYYY.csv — one file per year, decimal points, ISO dates.

A year file is only replaced by data that still holds every column, date and value it already has.
The script exits with status 1 if any requested year could not be downloaded, parsed or written.

Usage:
    python scrape_cnb.py --year 2024
    python scrape_cnb.py --from 1991 --to 2026
    python scrape_cnb.py --current           # re-download current year (cron entry point)

Dependencies: requests
    pip install requests
"""

import argparse
import csv
import logging
import re
import sys
from datetime import datetime
from pathlib import Path

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

BASE_URL = "https://www.cnb.cz/cs/financni-trhy/devizovy-trh/kurzy-devizoveho-trhu/kurzy-devizoveho-trhu/rok.txt"
DATA_DIR = Path(__file__).parent / "data" / "cnb"
# CNB data starts in 1991 — rok=1990 silently returns the current year.
EARLIEST_YEAR = 1991
# First field of a header line: Czech and English.
HEADER_LABELS = ("Datum", "Date")
CURRENCY_COLUMN = re.compile(r"\d+ [A-Z]{3}")  # e.g. "1 EUR", "100 JPY"
RATE = re.compile(r"\d+(\.\d+)?")


class UnusableData(ValueError):
    """The response cannot become a year file without losing or corrupting data."""


def download_year(year: int | None = None) -> str | None:
    """Download one year of CNB exchange rate data. None = current year."""
    params = {"rok": year} if year else {}
    try:
        resp = requests.get(BASE_URL, params=params, timeout=30)
        resp.raise_for_status()
        return resp.text
    except requests.RequestException as e:
        log.error("Failed to download year %s: %s", year, e)
        return None


def parse_cnb_text(raw: str) -> tuple[list[str], list[dict]]:
    """Parse CNB pipe-separated text into rows.

    Returns (all_columns_sorted, rows) where each row is a dict mapping
    column name to value. Handles mid-year header changes by merging all
    columns seen across the year.

    Decimal commas are converted to decimal points.
    Dates are converted from DD.MM.YYYY to YYYY-MM-DD.

    Raises UnusableData on any line it does not understand: skipping one could
    drop a header, and the rows after it would land in the wrong columns.
    """
    all_columns: set[str] = set()
    rows: list[dict] = []
    current_header: list[str] = []
    seen_dates: set[str] = set()

    for line in raw.strip().split("\n"):
        line = line.strip()
        if not line:
            continue

        label, *fields = line.split("|")

        if label in HEADER_LABELS:
            # Header line — update current column mapping.
            # Format: "Datum|1 AUD|1 EUR|100 JPY|..."
            if not all(CURRENCY_COLUMN.fullmatch(col) for col in fields) or len(set(fields)) != len(fields):
                raise UnusableData(f"bad header: {line[:80]!r}")
            current_header = fields
            all_columns.update(fields)
            continue

        # Convert DD.MM.YYYY → YYYY-MM-DD
        try:
            date_str = datetime.strptime(label, "%d.%m.%Y").strftime("%Y-%m-%d")
        except ValueError:
            raise UnusableData(f"unrecognised line: {line[:80]!r}") from None

        if not current_header or len(fields) != len(current_header):
            raise UnusableData(f"{date_str}: {len(fields)} values for {len(current_header)} currencies")
        if date_str in seen_dates:
            raise UnusableData(f"{date_str} appears twice")
        seen_dates.add(date_str)

        row = {"date": date_str}
        for col, val in zip(current_header, fields):
            # Decimal comma → decimal point
            value = val.replace(",", ".")
            if value and not RATE.fullmatch(value):
                raise UnusableData(f"{date_str} {col}: bad value {val!r}")
            row[col] = value
        rows.append(row)

    sorted_cols = sorted(all_columns)
    return sorted_cols, rows


def check_nothing_lost(filepath: Path, columns: list[str], rows: list[dict]) -> None:
    """Raise UnusableData if the new data lacks anything the existing file has."""
    if not filepath.exists():
        return
    with open(filepath, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        old_columns = reader.fieldnames or []
        old_rows = list(reader)

    lost_columns = sorted(set(old_columns) - set(columns) - {"date"})
    new_rows = {row["date"]: row for row in rows}
    lost_dates = [old["date"] for old in old_rows if old["date"] not in new_rows]
    lost_values = [
        f"{old['date']} {col}"
        for old in old_rows
        if old["date"] in new_rows
        for col, val in old.items()
        if col != "date" and val and not new_rows[old["date"]].get(col)
    ]

    for what, lost in (("columns", lost_columns), ("dates", lost_dates), ("values", lost_values)):
        if lost:
            raise UnusableData(
                f"{filepath.name} would lose {len(lost)} {what}, e.g. {', '.join(lost[:3])}. "
                "If CNB really removed them, delete the file and run again."
            )


def write_csv(year: int, columns: list[str], rows: list[dict]) -> Path:
    """Write parsed rows to data/cnb/YYYY.csv, unless that would lose data."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    filepath = DATA_DIR / f"{year}.csv"
    check_nothing_lost(filepath, columns, rows)

    fieldnames = ["date"] + columns
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            # Fill missing columns with empty string
            out = {col: row.get(col, "") for col in fieldnames}
            writer.writerow(out)

    return filepath


def scrape_year(year: int | None = None) -> bool:
    """Scrape one year. None = current year. Returns True on success."""
    label = year or "current"
    log.info("Downloading CNB data for %s", label)

    raw = download_year(year)
    if raw is None:
        return False

    try:
        columns, rows = parse_cnb_text(raw)
        if not columns or not rows:
            raise UnusableData(f"{len(rows)} rows, {len(columns)} currencies")
        # Infer the actual year from the dates: CNB answers an unknown year with the current one.
        years = {int(row["date"][:4]) for row in rows}
        if len(years) != 1 or (year is not None and years != {year}):
            raise UnusableData(f"got data for {sorted(years)}")
        filepath = write_csv(years.pop(), columns, rows)
    except UnusableData as e:
        log.error("Not writing CNB data for %s: %s", label, e)
        return False

    log.info("  %s: %d rows, %d currencies → %s", label, len(rows), len(columns), filepath)
    return True


def scrape_range(start: int, end: int) -> bool:
    """Scrape a range of years. Returns True if every one succeeded."""
    ok = 0
    for year in range(start, end + 1):
        if scrape_year(year):
            ok += 1
    total = end - start + 1
    log.info("Done. %d/%d years scraped.", ok, total)
    return ok == total


def main() -> None:
    parser = argparse.ArgumentParser(description="Scrape CNB exchange rates")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--year", type=int, help="Scrape a single year")
    group.add_argument("--current", action="store_true", help="Re-download current year")
    group.add_argument("--from", dest="from_year", type=int, help="Start year")
    parser.add_argument("--to", dest="to_year", type=int, help="End year")

    args = parser.parse_args()

    if args.year is not None:
        ok = scrape_year(args.year)
    elif args.current:
        ok = scrape_year(None)
    else:
        end = args.to_year or datetime.now().year
        ok = scrape_range(args.from_year, end)

    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
