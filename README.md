# Economic indicators

Automated, keyless collection of KONE-relevant economic indicators for the
Power BI report *Economic Indicators* (KONE FP&A).

## How it runs
- GitHub Actions (`.github/workflows/update-indicators.yml`) runs twice a day
  (05:30 and 16:30 UTC) and on demand (Actions > Update economic indicators > Run workflow).
- `fetch_indicators.py` downloads every indicator in parallel straight from the
  publisher, then commits the CSVs in `data/`.
- Power BI reads the CSVs from this repository; the Power BI dataset needs its own
  scheduled refresh to show new data.

## Output files (`data/`)
| File | Content |
|---|---|
| `leading_annual.csv` | Annual indicators (World Bank WDI, IMF WEO incl. forecasts) |
| `leading_periodic.csv` | Monthly / quarterly indicators (quarter = last month of quarter) |
| `freshness.csv` | One row per indicator: status, rows, countries, latest period, months behind |
| `fetch_log.txt` | Log of the latest run |

## Sources (all public; only FRED needs a free API key)
| Source | Indicators | Typical lag |
|---|---|---|
| Eurostat | Building permits (total / residential / non-residential), construction production, construction / industrial / consumer confidence, ESI, industrial production, unemployment, house prices, construction cost | 0-2 months |
| OECD | Composite Leading Indicator, business confidence, consumer confidence (incl. China, India, US) | ~1 month |
| FRED | US housing starts, building permits, construction spending, 10-year yield, PPI iron & steel; copper, aluminium, iron ore, Brent prices. Uses the official API with the repository secret `FRED_API_KEY` (free key: fred.stlouisfed.org > My Account > API Keys); the keyless CSV link returns HTTP 403 to GitHub runners since 2026-12-19 | 1-2 months |
| ECB | Main refinancing rate (monthly, forward-filled) | current |
| IMF WEO | GDP growth, inflation, debt, current account, unemployment (with forecasts) | twice a year |
| World Bank WDI | Annual macro indicators | annual |
| World Bank GEM | CPI, industrial production, trade, retail sales, reserves | 3-4 months (World Bank publication lag) |
| DBnomics | ISM Manufacturing PMI (US) - no free direct source; currently not updated by the source | stale |

## Reliability
- Every request retries with back-off.
- If a source fails or returns nothing, the previous data for that indicator is kept
  (status `KEPT_PREVIOUS`), so an outage never wipes data.
- After committing, the workflow runs `python fetch_indicators.py --check`: it writes a
  freshness table to the run summary and fails the run (GitHub e-mails the owner) if a
  required indicator failed. `STALE` (older than the expected lag) is a warning only.

## Add or remove an indicator
Edit the `INDICATORS` list in `fetch_indicators.py` (one line per indicator), then run
`pip install -r requirements.txt` and `python fetch_indicators.py` locally to test.
