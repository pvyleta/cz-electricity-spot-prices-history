"""
Scraper for OTE-CR Czech electricity day-ahead spot prices.

Resolution strategy per date:
  >= 2025-01-01  try 15min XLSX (available from 2025-10-01), fall back to 1h XLSX,
                 then to the JSON chart-data API (hourly prices only)
  <  2025-01-01  hit the JSON chart-data API directly (same source, no XLSX needed,
                 works back to 2002)

A day that a file lacks, or has the wrong number of rows for, is fetched again,
so a later run fills what an earlier one missed.

Output: data/ote/1h/YYYY.csv and data/ote/15min/YYYY.csv, in date order

Usage:
    python scrape_ote.py --date 2026-04-08
    python scrape_ote.py --from 2015-01-01 --to 2024-12-31
    python scrape_ote.py --yesterday
    python scrape_ote.py --recent 30          # cron entry point

Dependencies:
    pip install -r requirements.txt
"""

import argparse
import csv
import io
import logging
import sys

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import openpyxl
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

BASE_URL = "https://www.ote-cr.cz/pubweb/attachments/01"
DATA_DIR = Path(__file__).parent / "data" / "ote"

# Row 22 = header, row 23 = blank, row 24 = first data — true for both XLSX formats.
DATA_START_ROW = 24

PRAGUE = ZoneInfo("Europe/Prague")
# First delivery day traded in 15-minute periods.
FIFTEEN_MIN_FROM = date(2025, 10, 1)


def hours_in_day(d: date) -> int:
    """Delivery hours in a Czech calendar day: 23 or 25 when the clocks change, else 24."""
    start, end = (datetime.combine(x, time(), PRAGUE) for x in (d, d + timedelta(days=1)))
    return round((end.timestamp() - start.timestamp()) / 3600)


def clock_hours(d: date) -> list[str]:
    """The clock hour of each delivery hour of a day, named as in OTE's 15min XLSX.

    "02" is skipped in spring and appears as "02a" and "02b" in autumn.
    """
    midnight = datetime.combine(d, time(), PRAGUE).astimezone(timezone.utc)
    hours = [f"{(midnight + timedelta(hours=i)).astimezone(PRAGUE).hour:02d}" for i in range(hours_in_day(d))]
    for i in range(1, len(hours)):
        if hours[i] == hours[i - 1]:
            hours[i - 1] += "a"
            hours[i] += "b"
    return hours


def hour_row(d: date, hour: str, price) -> dict:
    """The hourly CSV row for a clock hour: "02", or "02a" / "02b" for the repeated one."""
    time_to = f"{hour[:2]}b:00" if hour.endswith("a") else f"{int(hour[:2]) + 1:02d}:00"
    return {"date": d.isoformat(), "time_from": f"{hour}:00", "time_to": time_to, "price_eur_mwh": price}


def xlsx_url_15min(d: date) -> str:
    return f"{BASE_URL}/{d.year}/month{d.month:02d}/day{d.day:02d}/DT_15MIN_{d.day:02d}_{d.month:02d}_{d.year}_CZ.xlsx"


def xlsx_url_1h(d: date) -> str:
    return f"{BASE_URL}/{d.year}/month{d.month:02d}/day{d.day:02d}/DT_{d.day:02d}_{d.month:02d}_{d.year}_CZ.xlsx"


def download_xlsx(url: str) -> bytes | None:
    """Return raw XLSX bytes, or None on 404 / network error."""
    try:
        resp = requests.get(url, timeout=30)
        if resp.status_code == 200 and len(resp.content) > 500:
            return resp.content
        return None
    except requests.RequestException as e:
        log.warning("Request failed for %s: %s", url, e)
        return None


def parse_15min_xlsx(data: bytes, d: date) -> tuple[list[dict], list[dict]]:
    """Parse the 15min XLSX. Returns (rows_15min, rows_1h).

    The file embeds both resolutions: col C = 15min price, col L = 1h price.
    Extracting both here avoids a second download for the 1h CSV.
    """
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    ws = wb.active

    rows_15min = []
    rows_1h = []
    seen_hours: set[str] = set()  # col L repeats the same 1h price for each slot in the hour

    for row in ws.iter_rows(min_row=DATA_START_ROW, values_only=True):
        period_num = row[0]
        if period_num is None or not isinstance(period_num, (int, float)):
            break  # "Celkem" summary row signals end of data

        time_interval = row[1]  # "HH:MM-HH:MM"
        price_15min = row[2]    # col C — 15min price EUR/MWh
        price_1h = row[11]      # col L — 1h price EUR/MWh

        time_from, time_to = time_interval.split("-")
        rows_15min.append({"date": d.isoformat(), "time_from": time_from,
                           "time_to": time_to, "price_eur_mwh": price_15min})

        # "02", or "02a" / "02b" on the autumn day that runs through 02:00 twice.
        hour = time_from.split(":")[0]
        if price_1h is not None and hour not in seen_hours:
            seen_hours.add(hour)
            rows_1h.append(hour_row(d, hour, price_1h))

    wb.close()
    return rows_15min, rows_1h


def parse_1h_xlsx(data: bytes, d: date) -> list[dict]:
    """Parse the 1h-only XLSX (2025-01-01 – 2025-09-30). Col A = hour (1-24), col B = price."""
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    ws = wb.active

    rows = []
    for row in ws.iter_rows(min_row=DATA_START_ROW, values_only=True):
        hour_num = row[0]
        if hour_num is None or not isinstance(hour_num, (int, float)):
            break

        hour = int(hour_num)
        price = row[1]  # EUR/MWh

        rows.append({
            "date": d.isoformat(),
            "time_from": f"{hour - 1:02d}:00",
            "time_to": f"{hour:02d}:00" if hour < 24 else "24:00",
            "price_eur_mwh": price,
        })

    wb.close()
    return rows


JSON_API = "https://www.ote-cr.cz/cs/kratkodobe-trhy/elektrina/denni-trh/@@chart-data"
CSV_HEADER = ["date", "time_from", "time_to", "price_eur_mwh"]


def scrape_day_json(d: date) -> list[dict]:
    """Fetch 1h prices from OTE's chart-data JSON API.

    Same endpoint the website uses for its charts; available back to 2002.
    The response has multiple dataLine objects; useY2=False identifies the price series.
    """
    params = {"report_date": d.isoformat(), "time_resolution": "PT60M"}
    try:
        resp = requests.get(JSON_API, params=params, timeout=30)
        if resp.status_code != 200:
            return []
        payload = resp.json()
    except Exception as e:
        log.warning("JSON API failed for %s: %s", d, e)
        return []

    price_line = next(
        (dl for dl in payload["data"]["dataLine"] if not dl.get("useY2", True)),
        None,
    )
    if not price_line:
        log.warning("No price dataLine in JSON response for %s", d)
        return []

    # The API numbers the delivery hours 1, 2, 3, ... From the 15min era on, name them by
    # the clock as the XLSX does. Older days keep the plain numbering of the existing history.
    hours = clock_hours(d) if d >= FIFTEEN_MIN_FROM else None
    rows = []
    for pt in price_line["point"]:
        number = int(pt["x"])
        price = float(pt["y"])  # whole prices arrive as integers
        if hours:
            rows.append(hour_row(d, hours[number - 1], price))
        else:
            rows.append({
                "date": d.isoformat(),
                "time_from": f"{number - 1:02d}:00",
                "time_to": f"{number:02d}:00" if number < 24 else "24:00",
                "price_eur_mwh": price,
            })
    return rows


def write_day(filepath: Path, d: date, rows: list[dict]) -> None:
    """Put one day's rows into a CSV in date order, replacing any it has for that day.

    Rows of other days are copied byte for byte, so a diff shows only the day that changed.
    """
    filepath.parent.mkdir(parents=True, exist_ok=True)
    lines = filepath.read_bytes().splitlines(keepends=True) if filepath.exists() else []
    header = lines[0] if lines else (",".join(CSV_HEADER) + "\r\n").encode()
    key = d.isoformat().encode()
    before = [line for line in lines[1:] if line[:10] < key]
    after = [line for line in lines[1:] if line[:10] > key]

    # The files mix LF and CRLF line ends: do as the row above does.
    eol = "\r\n" if (before or [header])[-1].endswith(b"\r\n") else "\n"
    new = io.StringIO()
    csv.DictWriter(new, fieldnames=CSV_HEADER, lineterminator=eol).writerows(rows)

    filepath.write_bytes(b"".join([header, *before, new.getvalue().encode(), *after]))


def count_rows(filepath: Path, d: date) -> int:
    """Number of rows the CSV has for this date."""
    if not filepath.exists():
        return 0
    with open(filepath, "r", newline="", encoding="utf-8") as f:
        return sum(row["date"] == d.isoformat() for row in csv.DictReader(f))


# XLSX files are only published on pubweb from 2025 onwards.
# For earlier dates, skip straight to the JSON API to avoid wasted requests.
XLSX_AVAILABLE_FROM = date(2025, 1, 1)


def fetch_day(d: date) -> tuple[list[dict], list[dict]]:
    """Download one day. Returns (rows_15min, rows_1h), empty where no source answers."""
    if d >= XLSX_AVAILABLE_FROM:
        # 15min XLSX (available from 2025-10-01) embeds both resolutions.
        data = download_xlsx(xlsx_url_15min(d))
        if data:
            return parse_15min_xlsx(data, d)

        # 1h-only XLSX covers 2025-01-01 – 2025-09-30.
        data = download_xlsx(xlsx_url_1h(d))
        if data:
            return [], parse_1h_xlsx(data, d)

    # Pre-2025 dates have no XLSX on pubweb; JSON API covers everything back to 2002.
    return [], scrape_day_json(d)


def scrape_day(d: date) -> bool:
    """Fetch whatever the CSV files lack for one day. Returns True if rows were written."""
    # Rows each file should have for this day.
    expected = {"1h": hours_in_day(d)}
    if d >= FIFTEEN_MIN_FROM:
        expected["15min"] = 4 * expected["1h"]

    paths = {res: DATA_DIR / res / f"{d.year}.csv" for res in expected}
    missing = [res for res in expected if count_rows(paths[res], d) != expected[res]]
    if not missing:
        log.debug("Already scraped %s, skipping", d)
        return False

    rows_15min, rows_1h = fetch_day(d)
    written = False
    for res in missing:
        rows = rows_1h if res == "1h" else rows_15min
        # Leave a part-published day out: a later run asks for it again.
        if len(rows) != expected[res] or any(row["price_eur_mwh"] is None for row in rows):
            log.warning("%s: %s data incomplete (%d of %d rows, or empty prices)", d, res, len(rows), expected[res])
            continue
        write_day(paths[res], d, rows)
        log.info("%s: wrote %d %s rows", d, len(rows), res)
        written = True
    return written


def scrape_range(start: date, end: date) -> int:
    """Scrape all days in [start, end] inclusive. Returns the number of days that failed."""
    total_days = (end - start).days + 1
    scraped = 0
    skipped = 0
    failed = 0

    d = start
    while d <= end:
        try:
            if scrape_day(d):
                scraped += 1
            else:
                skipped += 1
        except Exception:
            log.exception("Failed to scrape %s", d)
            failed += 1
        d += timedelta(days=1)

    log.info(
        "Done. %d days total, %d scraped, %d skipped, %d failed",
        total_days, scraped, skipped, failed,
    )
    return failed


def parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def main() -> None:
    parser = argparse.ArgumentParser(description="Scrape CZ electricity spot prices from OTE-CR")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date", type=parse_date, help="Scrape a single date (YYYY-MM-DD)")
    group.add_argument("--yesterday", action="store_true", help="Scrape yesterday's data")
    group.add_argument("--recent", type=int, metavar="DAYS", help="Fill what is missing in the DAYS days up to yesterday")
    group.add_argument("--from", dest="from_date", type=parse_date, help="Start of date range (YYYY-MM-DD)")
    parser.add_argument("--to", dest="to_date", type=parse_date, help="End of date range (YYYY-MM-DD), defaults to today")
    parser.add_argument("--verbose", "-v", action="store_true", help="Enable debug logging")

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if args.date:
        start = end = args.date
    elif args.from_date:
        start, end = args.from_date, args.to_date or date.today()
    else:  # --yesterday or --recent
        end = date.today() - timedelta(days=1)
        start = end if args.yesterday else end - timedelta(days=args.recent - 1)

    # A failed day must still turn the daily job red.
    if scrape_range(start, end):
        sys.exit(1)


if __name__ == "__main__":
    main()
