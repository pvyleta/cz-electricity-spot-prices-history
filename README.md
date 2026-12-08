# Czech electricity spot prices: historical data (OTE day-ahead market)

[![Daily scrape](https://github.com/pvyleta/cz-electricity-spot-prices-history/actions/workflows/scrape.yml/badge.svg)](https://github.com/pvyleta/cz-electricity-spot-prices-history/actions/workflows/scrape.yml)

Historical **electricity spot prices for the Czech Republic (Czechia)** from the day-ahead market run by
[OTE, a.s.](https://www.ote-cr.cz/en), as plain **CSV files**, updated automatically every day. Hourly prices from
2015, 15-minute prices from October 2025, plus Czech National Bank (ČNB) exchange rates to convert EUR to CZK.

No API key, no registration, no scraping on your side: download the files or load them straight from GitHub.

Useful for judging spot tariffs, sizing home batteries and solar panels, planning heat pump or EV charging, home
automation, backtesting and research.

> **Česky:** Historie **spotových cen elektřiny** v ČR z denního trhu OTE ve formátu CSV: hodinové ceny od roku 2015,
> čtvrthodinové od 1. 10. 2025 a kurzy ČNB pro přepočet na koruny. Data se automaticky aktualizují každý den. Hodí se
> pro posouzení spotového tarifu, návrh baterie a fotovoltaiky, řízení tepelného čerpadla nebo nabíjení elektromobilu.

## What is in here

| Data | Files | Resolution | From | Unit |
|---|---|---|---|---|
| Day-ahead electricity price | [`data/ote/1h/`](data/ote/1h)`YYYY.csv` | 1 hour | 2015-01-01 | EUR/MWh |
| Day-ahead electricity price | [`data/ote/15min/`](data/ote/15min)`YYYY.csv` | 15 minutes | 2025-10-01 | EUR/MWh |
| ČNB exchange rates | [`data/cnb/`](data/cnb)`YYYY.csv` | business days | 1991-01-01 | CZK |

A GitHub Action runs daily at 14:00 UTC. It adds the **previous day's** electricity prices, fills any day still missing
from the last 30, and refreshes the current year's exchange rates.

## Get the data

- **Everything at once:**
  [download the ZIP](https://github.com/pvyleta/cz-electricity-spot-prices-history/archive/refs/heads/master.zip) or
  `git clone --depth 1 https://github.com/pvyleta/cz-electricity-spot-prices-history.git`
- **One file by URL:**
  `https://raw.githubusercontent.com/pvyleta/cz-electricity-spot-prices-history/master/data/ote/1h/2025.csv`

## File format

All files are UTF-8 CSV with a header row, a comma as the field separator and a point as the decimal separator. Excel
with Czech regional settings expects different separators, so import the files with an English locale.

### Electricity prices

```csv
date,time_from,time_to,price_eur_mwh
2026-01-01,00:00,01:00,111.55
2026-01-01,01:00,02:00,115.77
```

- `date` is the delivery day. `time_from` and `time_to` are Czech local time (CET/CEST), and `24:00` means the end of
  the day.
- `price_eur_mwh` is the day-ahead price in EUR per MWh, without VAT, distribution charges or supplier fees. It can be
  negative.
- From 2025-10-01 the market trades in 15-minute periods. The hourly value is then the average of the four
  quarter-hour prices.

### Exchange rates

One row per ČNB publication day, one column per currency. A column named `1 EUR` or `100 JPY` holds the price in CZK of
that many units. The set of currencies changes over the years, and `1 EUR` starts in 1999. Weekends and holidays have
no row: use the last earlier rate.

## Example: hourly prices in CZK/kWh with pandas

```python
import pandas as pd

BASE = "https://raw.githubusercontent.com/pvyleta/cz-electricity-spot-prices-history/master/data"
YEARS = range(2015, 2027)  # extend as new years are added

prices = pd.concat(
    (pd.read_csv(f"{BASE}/ote/1h/{y}.csv", na_values="SN", parse_dates=["date"]) for y in YEARS),
    ignore_index=True,
)
rates = pd.concat(
    # Start a year early: 1 January has no rate of its own.
    (pd.read_csv(f"{BASE}/cnb/{y}.csv", usecols=["date", "1 EUR"], parse_dates=["date"])
     for y in range(YEARS.start - 1, YEARS.stop)),
    ignore_index=True,
)

# Each delivery day gets the latest rate published on or before it.
prices = prices.sort_values("date", kind="stable")  # stable: keeps the order of rows within a day
df = pd.merge_asof(prices, rates.rename(columns={"1 EUR": "czk_per_eur"}), on="date")
df["price_czk_kwh"] = df["price_eur_mwh"] * df["czk_per_eur"] / 1000

# Unambiguous timestamps, also on clock-change days: count the rows from local midnight.
midnight = df["date"].dt.tz_localize("Europe/Prague").dt.tz_convert("UTC")
df["start_utc"] = midnight + pd.to_timedelta(df.groupby("date").cumcount(), unit="h")

print(df.tail())
```

Your supplier or contract may convert to CZK with a different rate, so check that before using the result for billing.

## Things to know before you use the data

**Hours without a price.** On 2025-07-04 from 12:00 to 24:00 the price is `SN` (*stav nouze*, state of emergency). OTE
publishes it that way. Treat it as a missing value, as `na_values="SN"` does above.

**No missing days** (checked on 2026-12-08, up to 2026-12-07). Every day has all its rows: 24 hourly or 96
quarter-hourly, and 23/92 or 25/100 on clock-change days. The files are in date order.

**Clock-change days** have 23 or 25 hours, and their time labels are not consistent across the years:

- Up to spring 2025, rows are numbered one after another. In spring the labels end at `22:00–23:00`, and from the third
  row on they are one hour behind the clock. In autumn there is an extra last row `24:00–24:00`, and from the fourth row
  on the labels are one hour ahead of the clock.
- From autumn 2025 the labels follow the clock. In spring the 02:00 hour is skipped. In autumn it comes twice, marked
  `02a` and `02b`: the hourly rows are `02a:00–02b:00` and `02b:00–03:00`, and the 15-minute rows run from `02a:00` to
  `02b:45`.

The row order within a day is the delivery order, which is why the example above counts rows instead of reading the
labels.

## Run the scrapers yourself

Python 3.10 or newer:

```bash
pip install -r requirements.txt

python scrape_ote.py --recent 30                          # what the daily job does
python scrape_ote.py --yesterday                          # yesterday only
python scrape_ote.py --date 2026-04-08                    # one day
python scrape_ote.py --from 2015-01-01 --to 2015-12-31    # a range

python scrape_cnb.py --current                            # this year's exchange rates
python scrape_cnb.py --from 1991 --to 2025                # whole years
```

`scrape_ote.py` fetches only what is missing: it skips a day when every file that covers it has all its rows. It puts
new rows in date order.

## Sources and disclaimer

- Electricity prices: [OTE, a.s.](https://www.ote-cr.cz/en), the Czech electricity and gas market operator.
- Exchange rates: [Czech National Bank](https://www.cnb.cz/en/financial-markets/foreign-exchange-market/central-bank-exchange-rate-fixing/central-bank-exchange-rate-fixing/).

This is an unofficial, personal project, not affiliated with or endorsed by OTE or ČNB. The data may contain errors and
comes with no warranty: verify anything that matters against the original source. The data remains subject to its
publishers' terms, including [OTE's terms of use](https://www.ote-cr.cz/en/documentation/term-of-use).

Found a mistake or a gap? [Open an issue](https://github.com/pvyleta/cz-electricity-spot-prices-history/issues).
