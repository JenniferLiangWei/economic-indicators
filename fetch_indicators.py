#!/usr/bin/env python3
# =============================================================================
# fetch_indicators.py  (v3 - direct sources, parallel, self-healing)
# Leading-economic-indicator fetcher for the KONE FP&A dashboard.
#
# All sources are public and keyless, queried DIRECTLY at the publisher
# (no third-party mirror), so monthly data is as fresh as the publisher allows:
#   worldbank      World Bank WDI (annual)
#   worldbank_gem  World Bank Global Economic Monitor (monthly, ~3-4 month lag)
#   imf            IMF World Economic Outlook via DataMapper API (annual + forecasts)
#   eurostat       Eurostat dissemination API (monthly / quarterly, ~1-2 month lag)
#   oecd           OECD SDMX API (monthly, ~1 month lag)
#   fred           FRED official API (secret FRED_API_KEY; keyless CSV fallback)
#   ecb            ECB Data Portal API (policy rate, forward-filled monthly)
#   dbnomics       DBnomics mirror - only for series with no direct free source
#
# Safety:
#   * every request retries with back-off;
#   * if an indicator fails or returns 0 rows, the previous rows for that
#     indicator are KEPT (data is never wiped by a temporary outage);
#   * data/freshness.csv shows status + latest period for every indicator;
#   * `python fetch_indicators.py --check` fails the workflow on errors so
#     GitHub e-mails the repository owner.
#
# Output (schema unchanged for Power BI):
#   data/leading_annual.csv  data/leading_periodic.csv  data/fetch_log.txt
#   data/freshness.csv (new)
#
# To add/remove an indicator: edit the INDICATORS list. One row each.
# =============================================================================

import csv, io, os, sys, threading, time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.parse import quote
import requests

OUT_DIR = "data"
ANNUAL_CSV = os.path.join(OUT_DIR, "leading_annual.csv")
PERIODIC_CSV = os.path.join(OUT_DIR, "leading_periodic.csv")
FRESHNESS_CSV = os.path.join(OUT_DIR, "freshness.csv")
LOG_TXT = os.path.join(OUT_DIR, "fetch_log.txt")
START_YEAR = 2015
NOW = datetime.now(timezone.utc)

COUNTRIES_ISO3 = [
    "DEU","CYP","BGR","ROU","SRB","MKD","MNE","HUN","ISR","CZE","POL","LVA",
    "LTU","EST","FIN","SWE","NOR","DNK","ISL","BEL","FRA","GBR","IRL","NLD",
    "ITA","USA","CAN","MEX","AUS","MYS","SGP","THA","VNM","IDN","PHL","IND",
    "TUR","ARE","SAU","OMN","QAT","KWT","BHR","KAZ","KEN","UGA","MAR","EGY",
    "ZAF","TUN","CHN","HKG","TWN","MAC","RUS","NZL",
]
WB_REGIONS = ["WLD","CEB","EMU","EAS","ECA","SSF","MNA","LCN","SAS"]
WB_GEM_REGIONS = ["WLD","EMU","EAP","ECA","LAC","MNA","SSA"]

ISO3_TO_ISO2 = {
    "DEU":"DE","CYP":"CY","BGR":"BG","ROU":"RO","SRB":"RS","MKD":"MK","MNE":"ME",
    "HUN":"HU","ISR":"IL","CZE":"CZ","POL":"PL","LVA":"LV","LTU":"LT","EST":"EE",
    "FIN":"FI","SWE":"SE","NOR":"NO","DNK":"DK","ISL":"IS","BEL":"BE","FRA":"FR",
    "GBR":"UK","IRL":"IE","NLD":"NL","ITA":"IT","USA":"US","CAN":"CA","MEX":"MX",
    "AUS":"AU","MYS":"MY","SGP":"SG","THA":"TH","VNM":"VN","IDN":"ID","PHL":"PH",
    "IND":"IN","TUR":"TR","ARE":"AE","SAU":"SA","OMN":"OM","QAT":"QA","KWT":"KW",
    "BHR":"BH","KAZ":"KZ","KEN":"KE","UGA":"UG","MAR":"MA","EGY":"EG","ZAF":"ZA",
    "TUN":"TN","CHN":"CN","HKG":"HK","TWN":"TW","MAC":"MO","RUS":"RU","NZL":"NZ",
}
ISO2_TO_ISO3 = {v: k for k, v in ISO3_TO_ISO2.items()}
ISO2_TO_ISO3["GB"] = "GBR"

# Canonical full name for every ISO3 (the single name used across ALL sources)
CANON_NAME = {
    "DEU":"Germany","CYP":"Cyprus","BGR":"Bulgaria","ROU":"Romania","SRB":"Serbia",
    "MKD":"North Macedonia","MNE":"Montenegro","HUN":"Hungary","ISR":"Israel",
    "CZE":"Czechia","POL":"Poland","LVA":"Latvia","LTU":"Lithuania","EST":"Estonia",
    "FIN":"Finland","SWE":"Sweden","NOR":"Norway","DNK":"Denmark","ISL":"Iceland",
    "BEL":"Belgium","FRA":"France","GBR":"United Kingdom","IRL":"Ireland",
    "NLD":"Netherlands","ITA":"Italy","USA":"United States","CAN":"Canada",
    "MEX":"Mexico","AUS":"Australia","MYS":"Malaysia","SGP":"Singapore",
    "THA":"Thailand","VNM":"Vietnam","IDN":"Indonesia","PHL":"Philippines",
    "IND":"India","TUR":"Türkiye","ARE":"United Arab Emirates","SAU":"Saudi Arabia",
    "OMN":"Oman","QAT":"Qatar","KWT":"Kuwait","BHR":"Bahrain","KAZ":"Kazakhstan",
    "KEN":"Kenya","UGA":"Uganda","MAR":"Morocco","EGY":"Egypt","ZAF":"South Africa",
    "TUN":"Tunisia","CHN":"China","HKG":"Hong Kong","TWN":"Taiwan","MAC":"Macao",
    "RUS":"Russia","NZL":"New Zealand",
}

# Aggregates kept from sources that publish them (code -> display name)
EUROSTAT_AGGREGATES = {"EA20":"Euro area","EU27_2020":"European Union"}
OECD_AGGREGATES = {"OECD":"OECD total","G20":"G20","G7":"G7","EA20":"Euro area","OECDE":"OECD Europe"}


def canon_country(code):
    """Map any ISO2 or ISO3 code to (canonical ISO3, canonical name), else None."""
    if not code:
        return None
    c = str(code).upper()
    iso3 = c if c in CANON_NAME else ISO2_TO_ISO3.get(c)
    if iso3:
        return iso3, CANON_NAME[iso3]
    return None


# ============================ INDICATOR CATALOG ==============================
# "max_lag" = months behind today after which the indicator is flagged STALE.
# "optional": True = a failure is reported as a warning, not a workflow error.
ESTAT = "https://ec.europa.eu/eurostat/databrowser/view/{}/default/table"
INDICATORS = [
    # --- World Bank WDI (annual) ---
    {"backend":"worldbank","freq":"annual","name":"GDP growth (annual %)","wb_code":"NY.GDP.MKTP.KD.ZG"},
    {"backend":"worldbank","freq":"annual","name":"Inflation, consumer prices (annual %)","wb_code":"FP.CPI.TOTL.ZG"},
    {"backend":"worldbank","freq":"annual","name":"Real interest rate (%)","wb_code":"FR.INR.RINR"},
    {"backend":"worldbank","freq":"annual","name":"Lending interest rate (%)","wb_code":"FR.INR.LEND"},
    {"backend":"worldbank","freq":"annual","name":"Inflation, GDP deflator (annual %)","wb_code":"NY.GDP.DEFL.KD.ZG"},
    {"backend":"worldbank","freq":"annual","name":"Exports of goods and services (% of GDP)","wb_code":"NE.EXP.GNFS.ZS"},
    {"backend":"worldbank","freq":"annual","name":"Urban population (% of total)","wb_code":"SP.URB.TOTL.IN.ZS"},
    {"backend":"worldbank","freq":"annual","name":"Manufacturing, value added (annual % growth)","wb_code":"NV.IND.MANF.KD.ZG"},
    {"backend":"worldbank","freq":"annual","name":"Manufacturing, value added (% of GDP)","wb_code":"NV.IND.MANF.ZS"},
    {"backend":"worldbank","freq":"annual","name":"Gross capital formation (% of GDP)","wb_code":"NE.GDI.TOTL.ZS"},
    {"backend":"worldbank","freq":"annual","name":"Domestic credit to private sector (% of GDP)","wb_code":"FS.AST.PRVT.GD.ZS"},
    {"backend":"worldbank","freq":"annual","name":"Logistics Performance Index, overall","wb_code":"LP.LPI.OVRL.XQ"},

    # --- IMF World Economic Outlook (annual, includes forecasts) ---
    {"backend":"imf","freq":"annual","name":"Real GDP growth (IMF WEO)","imf_code":"NGDP_RPCH"},
    {"backend":"imf","freq":"annual","name":"Inflation, avg consumer prices (IMF WEO)","imf_code":"PCPIPCH"},
    {"backend":"imf","freq":"annual","name":"Government gross debt (% of GDP, IMF WEO)","imf_code":"GGXWDG_NGDP"},
    {"backend":"imf","freq":"annual","name":"Current account balance (% of GDP, IMF WEO)","imf_code":"BCA_NGDPD"},
    {"backend":"imf","freq":"annual","name":"Unemployment rate (IMF WEO)","imf_code":"LUR"},

    # --- Eurostat direct (construction & sentiment, Europe) ---
    {"backend":"eurostat","freq":"monthly","name":"Building permits (m2 floor area, SA)","dataset":"sts_cobp_m",
     "filters":{"indic_bt":"BPRM_SQM","cpa2_1":"CPA_F41001_41002","s_adj":"SCA","unit":"I21"},"max_lag":5},
    {"backend":"eurostat","freq":"monthly","name":"Building permits, residential (m2 floor area, SA)","dataset":"sts_cobp_m",
     "filters":{"indic_bt":"BPRM_SQM","cpa2_1":"CPA_F41001","s_adj":"SCA","unit":"I21"},"max_lag":5},
    {"backend":"eurostat","freq":"monthly","name":"Building permits, non-residential (m2 floor area, SA)","dataset":"sts_cobp_m",
     "filters":{"indic_bt":"BPRM_SQM","cpa2_1":"CPA_F41002","s_adj":"SCA","unit":"I21"},"max_lag":5},
    {"backend":"eurostat","freq":"monthly","name":"Construction production index","dataset":"sts_copr_m",
     "filters":{"indic_bt":"PRD","nace_r2":"F","s_adj":"SCA","unit":"I21"},"max_lag":4},
    {"backend":"eurostat","freq":"monthly","name":"Construction confidence indicator","dataset":"ei_bssi_m_r2",
     "filters":{"indic":"BS-CCI-BAL","s_adj":"SA"},"max_lag":2},
    {"backend":"eurostat","freq":"monthly","name":"Economic Sentiment Indicator (ESI)","dataset":"ei_bssi_m_r2",
     "filters":{"indic":"BS-ESI-I","s_adj":"SA"},"max_lag":2},
    {"backend":"eurostat","freq":"monthly","name":"Industrial confidence indicator","dataset":"ei_bssi_m_r2",
     "filters":{"indic":"BS-ICI-BAL","s_adj":"SA"},"max_lag":2},
    {"backend":"eurostat","freq":"monthly","name":"Consumer confidence indicator","dataset":"ei_bssi_m_r2",
     "filters":{"indic":"BS-CSMCI-BAL","s_adj":"SA"},"max_lag":2},
    {"backend":"eurostat","freq":"monthly","name":"Industrial production index (EU, SA)","dataset":"sts_inpr_m",
     "filters":{"indic_bt":"PRD","nace_r2":"B-D","s_adj":"SCA","unit":"I21"},"max_lag":4},
    {"backend":"eurostat","freq":"monthly","name":"Unemployment rate (monthly, SA)","dataset":"une_rt_m",
     "filters":{"s_adj":"SA","age":"TOTAL","sex":"T","unit":"PC_ACT"},"max_lag":4},
    {"backend":"eurostat","freq":"quarterly","name":"House price index","dataset":"prc_hpi_q",
     "filters":{"purchase":"TOTAL","unit":"I15_Q"},"max_lag":8},
    {"backend":"eurostat","freq":"quarterly","name":"Construction cost index (new residential)","dataset":"sts_copi_q",
     "filters":{"indic_bt":"COST","cpa2_1":"CPA_F41001_X_410014","s_adj":"NSA","unit":"I21"},"max_lag":7},

    # --- OECD direct (global incl. China / India / Asia) ---
    {"backend":"oecd","freq":"monthly","name":"OECD Composite Leading Indicator (CLI)",
     "flow":"OECD.SDD.STES,DSD_STES@DF_CLI,","key":".M.LI...AA...H","max_lag":3},
    {"backend":"oecd","freq":"monthly","name":"Business confidence indicator (OECD)",
     "flow":"OECD.SDD.STES,DSD_STES@DF_CLI,","key":".M.BCICP...AA...H","max_lag":3},
    {"backend":"oecd","freq":"monthly","name":"Consumer confidence indicator (OECD)",
     "flow":"OECD.SDD.STES,DSD_STES@DF_CLI,","key":".M.CCICP...AA...H","max_lag":3},

    # --- FRED: US construction & rates ---
    {"backend":"fred","freq":"monthly","name":"US housing starts (thousand units, SAAR)","fred_id":"HOUST","country":"USA","max_lag":3},
    {"backend":"fred","freq":"monthly","name":"US building permits (thousand units, SAAR)","fred_id":"PERMIT","country":"USA","max_lag":3},
    {"backend":"fred","freq":"monthly","name":"US construction spending (USD millions, SAAR)","fred_id":"TTLCONS","country":"USA","max_lag":4},
    {"backend":"fred","freq":"monthly","name":"US 10-year Treasury yield (%)","fred_id":"GS10","country":"USA","max_lag":2},
    {"backend":"fred","freq":"monthly","name":"US PPI iron and steel (index 1982=100)","fred_id":"WPU101","country":"USA","max_lag":3},
    # --- FRED (IMF primary commodity prices): KONE material-cost drivers ---
    {"backend":"fred","freq":"monthly","name":"Copper price (USD per tonne)","fred_id":"PCOPPUSDM","country":"WLD","max_lag":4},
    {"backend":"fred","freq":"monthly","name":"Aluminium price (USD per tonne)","fred_id":"PALUMUSDM","country":"WLD","max_lag":4},
    {"backend":"fred","freq":"monthly","name":"Iron ore price (USD per dry tonne)","fred_id":"PIORECRUSDM","country":"WLD","max_lag":4},
    {"backend":"fred","freq":"monthly","name":"Brent crude oil price (USD per barrel)","fred_id":"POILBREUSDM","country":"WLD","max_lag":4},

    # --- ECB direct ---
    {"backend":"ecb","freq":"monthly","name":"ECB main refinancing rate","key":"FM/B.U2.EUR.4F.KR.MRR_FR.LEV","max_lag":1},

    # --- DBnomics mirror (no free direct source) ---
    {"backend":"dbnomics","freq":"monthly","name":"ISM Manufacturing PMI (US)","provider":"ISM","dataset":"pmi",
     "mask":"pm","country":"USA","max_lag":3,"optional":True},

    # --- World Bank GEM (monthly; World Bank publishes with ~3-4 month lag) ---
    {"backend":"worldbank_gem","freq":"monthly","name":"CPI inflation, % YoY","wb_code":"CPTOTSAXNZGY"},
    {"backend":"worldbank_gem","freq":"monthly","name":"Industrial Production Index","wb_code":"IPTOTNSKD"},
    {"backend":"worldbank_gem","freq":"monthly","name":"Merchandise Exports (USD, NSA)","wb_code":"DXGSRMRCHNSCD"},
    {"backend":"worldbank_gem","freq":"monthly","name":"Merchandise Imports (USD, NSA)","wb_code":"DMGSRMRCHNSCD"},
    {"backend":"worldbank_gem","freq":"monthly","name":"Retail Sales Volume Index (SA)","wb_code":"RETSALESSA"},
    {"backend":"worldbank_gem","freq":"monthly","name":"Real Effective Exchange Rate Index","wb_code":"REER","optional":True},
    {"backend":"worldbank_gem","freq":"monthly","name":"Terms of Trade Index","wb_code":"TOT"},
    {"backend":"worldbank_gem","freq":"monthly","name":"Total International Reserves (USD millions)","wb_code":"TOTRESV"},
]
DEFAULT_MAX_LAG = {"worldbank_gem": 6}
SOURCE_LABEL = {"worldbank":"World Bank WDI","worldbank_gem":"World Bank GEM","imf":"IMF WEO",
                "eurostat":"Eurostat","oecd":"OECD","fred":"FRED","ecb":"ECB","dbnomics":"DBnomics"}
# =============================================================================

ANNUAL_FIELDS   = ["Country Code","Country Name","Indicator Code","Indicator Name","Year","Value"]
PERIODIC_FIELDS = ["Country","Country Name","Indicator Code","Indicator Name",
                   "Date","Year","Month","Calendar Date","Month-Year","Value"]
FRESHNESS_FIELDS = ["Indicator Name","Source","Frequency","Status","Rows","Countries",
                    "Latest Period","Months Behind","Max Expected Lag (months)","Message","Checked At (UTC)"]
MONTH_ABBR = {1:"Jan",2:"Feb",3:"Mar",4:"Apr",5:"May",6:"Jun",7:"Jul",8:"Aug",9:"Sep",10:"Oct",11:"Nov",12:"Dec"}

_log_lock = threading.Lock()
LOG = []
def log(m):
    with _log_lock:
        print(m, flush=True); LOG.append(m)

_tls = threading.local()
def _session():
    s = getattr(_tls, "s", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"User-Agent":"KONE-FPA-indicator-fetch/3.0"})
        _tls.s = s
    return s

class FetchError(Exception):
    pass

def http_get(url, headers=None, attempts=4, timeout=(10, 60)):
    """GET with retries and back-off; raises FetchError after the last attempt."""
    last = "no response"
    for i in range(attempts):
        try:
            r = _session().get(url, headers=headers, timeout=timeout)
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
            if r.status_code in (400, 401, 403, 404):
                break
        except requests.exceptions.RequestException as ex:
            last = type(ex).__name__ + ": " + str(ex)[:140]
        if i < attempts - 1:
            time.sleep(min(3 * 2 ** i, 20))
    raise FetchError(f"{last} ({url[:140]})")

def parse_period(per):
    """'2026-10' / '2026M10' / '2026-Q2' / '2026' / '2026-09-16' -> (year, month)."""
    p = str(per).strip()
    try:
        if "Q" in p:
            return int(p[:4]), {1:3, 2:6, 3:9, 4:12}[int(p.split("Q")[-1])]
        if "M" in p:
            return int(p[:4]), int(p.split("M")[-1])
        if "-" in p:
            parts = p.split("-")
            return int(parts[0]), int(parts[1])
        return int(p[:4]), 12
    except (ValueError, KeyError, IndexError):
        return None, None

def to_float(v):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if f != f else f  # drop NaN

# Each fetcher returns a list of points: (country_code, country_name, indicator_code, year, month, value)

def _wb_rows(ind, source_qs, regions, monthly):
    code = ind["wb_code"]
    codes = ";".join(COUNTRIES_ISO3 + regions)
    date = f"{START_YEAR}M01:{NOW.year}M12" if monthly else f"{START_YEAR}:{NOW.year}"
    pts, page, pages = [], 1, 1
    while page <= pages:
        url = (f"https://api.worldbank.org/v2/country/{codes}/indicator/{code}"
               f"?date={date}{source_qs}&format=json&per_page=20000&page={page}")
        j = http_get(url, timeout=(10, 90), attempts=5).json()
        if not (isinstance(j, list) and len(j) > 1 and isinstance(j[1], list)):
            msg = j[0].get("message") if isinstance(j, list) and j and isinstance(j[0], dict) else j
            raise FetchError(f"unexpected World Bank response: {str(msg)[:160]}")
        pages = j[0].get("pages", 1)
        for e in j[1]:
            v = to_float(e.get("value"))
            if v is None:
                continue
            if monthly:
                raw = e.get("date", "")
                if "M" not in raw:
                    continue
                y, m = parse_period(raw)
            else:
                y, m = parse_period(e.get("date"))[0], None
            if y is None or y < START_YEAR:
                continue
            canon = canon_country(e["country"]["id"])
            cc, cn = canon if canon else (e["country"]["id"], e["country"]["value"])
            pts.append((cc, cn, code, y, m, v))
        page += 1
    return pts

def fetch_worldbank(ind):
    return _wb_rows(ind, "", WB_REGIONS, monthly=False)

def fetch_worldbank_gem(ind):
    return _wb_rows(ind, "&source=15", WB_GEM_REGIONS, monthly=True)

def fetch_imf(ind):
    code = ind["imf_code"]
    j = http_get(f"https://www.imf.org/external/datamapper/api/v1/{code}").json()
    by_country = (j.get("values") or {}).get(code) or {}
    pts = []
    for iso3, series in by_country.items():
        canon = canon_country(iso3)
        if not canon or iso3 not in CANON_NAME:
            continue
        for year, val in series.items():
            v = to_float(val)
            if v is None or not str(year).isdigit() or int(year) < START_YEAR:
                continue
            pts.append((canon[0], canon[1], f"IMF.WEO.{code}", int(year), None, v))
    return pts

def fetch_eurostat(ind):
    ds, filters = ind["dataset"], ind["filters"]
    since = f"{START_YEAR}-Q1" if ind["freq"] == "quarterly" else f"{START_YEAR}-01"
    qs = "&".join(f"{k}={quote(v)}" for k, v in filters.items())
    url = (f"https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/{ds}"
           f"?format=JSON&lang=EN&sinceTimePeriod={since}&{qs}")
    j = http_get(url).json()
    ids, sizes, values = j.get("id", []), j.get("size", []), j.get("value", {})
    if not ids or not values:
        return []
    rev = {d: {pos: code for code, pos in j["dimension"][d]["category"]["index"].items()} for d in ids}
    strides = [1] * len(sizes)
    for k in range(len(sizes) - 2, -1, -1):
        strides[k] = strides[k + 1] * sizes[k + 1]
    gi, ti = ids.index("geo"), ids.index("time")
    icode = f"ESTAT.{ds}." + ".".join(filters.values())
    pts = []
    for flat, val in values.items():
        v = to_float(val)
        if v is None:
            continue
        flat = int(flat)
        geo = rev["geo"][(flat // strides[gi]) % sizes[gi]]
        per = rev["time"][(flat // strides[ti]) % sizes[ti]]
        if geo in EUROSTAT_AGGREGATES:
            cc, cn = geo, EUROSTAT_AGGREGATES[geo]
        else:
            canon = canon_country(geo)
            if not canon:
                continue
            cc, cn = canon
        y, m = parse_period(per)
        if y is None or y < START_YEAR:
            continue
        pts.append((cc, cn, icode, y, m, v))
    return pts

def fetch_oecd(ind):
    url = (f"https://sdmx.oecd.org/public/rest/data/{ind['flow']}/{ind['key']}"
           f"?startPeriod={START_YEAR}-01&dimensionAtObservation=AllDimensions")
    r = http_get(url, headers={"Accept":"application/vnd.sdmx.data+csv; charset=utf-8"}, timeout=(10, 120))
    icode = "OECD." + ind["flow"].split(",")[1] + "." + ind["key"].strip(".")
    pts = []
    for row in csv.DictReader(io.StringIO(r.text)):
        area, v = row.get("REF_AREA"), to_float(row.get("OBS_VALUE"))
        if v is None:
            continue
        if area in OECD_AGGREGATES:
            cc, cn = area, OECD_AGGREGATES[area]
        else:
            canon = canon_country(area)
            if not canon:
                continue
            cc, cn = canon
        y, m = parse_period(row.get("TIME_PERIOD"))
        if y is None or y < START_YEAR:
            continue
        pts.append((cc, cn, icode, y, m, v))
    return pts

def _country_label(code):
    return canon_country(code) or (code, {"WLD":"World"}.get(code, code))

def fetch_fred(ind):
    sid = ind["fred_id"]
    cc, cn = _country_label(ind["country"])
    key = os.environ.get("FRED_API_KEY", "").strip()
    if key:
        # Official API (keyless fredgraph.csv returns HTTP 403 to CI runners since 2026-12-19).
        url = ("https://api.stlouisfed.org/fred/series/observations"
               f"?series_id={sid}&observation_start={START_YEAR}-01-01&file_type=json&api_key={key}")
        try:
            obs = http_get(url).json().get("observations", [])
        except FetchError as ex:
            raise FetchError(str(ex).replace(key, "***")) from None
        rows = ([o.get("date"), o.get("value")] for o in obs)
    else:
        r = http_get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={sid}&cosd={START_YEAR}-01-01")
        rows = csv.reader(io.StringIO(r.text))
        next(rows, None)
    pts = []
    for row in rows:
        if len(row) < 2:
            continue
        v = to_float(row[1])
        y, m = parse_period(row[0])
        if v is None or y is None or y < START_YEAR:
            continue
        pts.append((cc, cn, f"FRED.{sid}", y, m, v))
    return pts

def fetch_ecb(ind):
    """Policy rate (published on change dates) -> month-end level, forward-filled to today."""
    r = http_get(f"https://data-api.ecb.europa.eu/service/data/{ind['key']}?format=csvdata")
    changes = []
    for row in csv.DictReader(io.StringIO(r.text)):
        v = to_float(row.get("OBS_VALUE"))
        if v is not None and row.get("TIME_PERIOD"):
            changes.append((row["TIME_PERIOD"], v))
    changes.sort()
    if not changes:
        return []
    monthly, cur, i = [], None, 0
    y, m = START_YEAR, 1
    while (y, m) <= (NOW.year, NOW.month):
        month_end = f"{y:04d}-{m:02d}-31"
        while i < len(changes) and changes[i][0] <= month_end:
            cur = changes[i][1]; i += 1
        if cur is not None:
            monthly.append(("U2", "Euro area", "ECB." + ind["key"].replace("/", "."), y, m, cur))
        m += 1
        if m > 12:
            y, m = y + 1, 1
    return monthly

def fetch_dbnomics(ind):
    url = (f"https://api.db.nomics.world/v22/series/{ind['provider']}/{ind['dataset']}/"
           f"{quote(ind['mask'], safe='+.')}?observations=1")
    j = http_get(url, attempts=3, timeout=(10, 60)).json()
    docs = ((j or {}).get("series") or {}).get("docs") or []
    cc, cn = _country_label(ind["country"])
    pts = []
    for doc in docs[:1]:
        for per, val in zip(doc.get("period", []), doc.get("value", [])):
            v = to_float(val)
            y, m = parse_period(per)
            if v is None or y is None or y < START_YEAR:
                continue
            pts.append((cc, cn, doc.get("series_code", ind["mask"]), y, m, v))
    return pts

FETCHERS = {"worldbank":fetch_worldbank, "worldbank_gem":fetch_worldbank_gem, "imf":fetch_imf,
            "eurostat":fetch_eurostat, "oecd":fetch_oecd, "fred":fetch_fred, "ecb":fetch_ecb,
            "dbnomics":fetch_dbnomics}

# ------------------------------ output helpers -------------------------------
def periodic_row(cc, cn, icode, iname, y, m, v):
    return {"Country":cc,"Country Name":cn,"Indicator Code":icode,"Indicator Name":iname,
            "Date":f"{y}M{m:02d}","Year":str(y),"Month":MONTH_ABBR[m],
            "Calendar Date":f"01.{m:02d}.{y}","Month-Year":f"{MONTH_ABBR[m]}'{str(y)[-2:]}","Value":v}

def annual_row(cc, cn, icode, iname, y, v):
    return {"Country Code":cc,"Country Name":cn,"Indicator Code":icode,"Indicator Name":iname,
            "Year":str(y),"Value":v}

def load_previous(path):
    prev = defaultdict(list)
    if os.path.exists(path):
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                prev[row.get("Indicator Name", "")].append(row)
    return prev

def months_behind(y, m):
    return (NOW.year * 12 + NOW.month) - (y * 12 + m)

def latest_of_rows(rows, annual):
    best = None
    for r in rows:
        if annual:
            k = (int(r["Year"]), 12)
        else:
            k = parse_period(r["Date"])
        if k[0] is not None and (best is None or k > best):
            best = k
    return best

def run_one(ind):
    t0 = time.time()
    try:
        pts = FETCHERS[ind["backend"]](ind)
        return ind, pts, None, time.time() - t0
    except Exception as ex:  # one bad source must never stop the others
        return ind, [], f"{type(ex).__name__}: {ex}", time.time() - t0

def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    log(f"Run started {NOW.isoformat().replace('+00:00', 'Z')}  (v3, {len(INDICATORS)} indicators)")
    prev_annual, prev_periodic = load_previous(ANNUAL_CSV), load_previous(PERIODIC_CSV)

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(run_one, INDICATORS))

    annual_rows, periodic_rows, fresh = [], [], []
    checked = NOW.strftime("%Y-%m-%d %H:%M")
    for ind, pts, err, secs in results:
        name, freq, annual = ind["name"], ind["freq"], ind["freq"] == "annual"
        source = SOURCE_LABEL[ind["backend"]]
        if pts:
            seen, rows = set(), []
            for cc, cn, icode, y, m, v in pts:
                key = (cc, y, m)
                if key in seen:
                    continue
                seen.add(key)
                rows.append(annual_row(cc, cn, icode, name, y, v) if annual
                            else periodic_row(cc, cn, icode, name, y, m, v))
            status, msg = "OK", ""
        else:
            rows = (prev_annual if annual else prev_periodic).get(name, [])
            status = "KEPT_PREVIOUS" if rows else "FAILED"
            msg = err or "source returned 0 rows"
        (annual_rows if annual else periodic_rows).extend(rows)

        latest = latest_of_rows(rows, annual)
        countries = len({r.get("Country Code") or r.get("Country") for r in rows})
        lag_txt, behind = "", ""
        max_lag = ind.get("max_lag", DEFAULT_MAX_LAG.get(ind["backend"]))
        if latest and not annual:
            behind = months_behind(*latest)
            if status == "OK" and max_lag is not None and behind > max_lag:
                status, msg = "STALE", f"latest is {behind} months old (expected <= {max_lag})"
        if latest:
            lag_txt = str(latest[0]) if annual else f"{latest[0]}M{latest[1]:02d}"
        if status in ("FAILED", "KEPT_PREVIOUS") and ind.get("optional"):
            msg = "(optional) " + msg
        fresh.append({"Indicator Name":name,"Source":source,"Frequency":freq,"Status":status,
                      "Rows":len(rows),"Countries":countries,"Latest Period":lag_txt or "-",
                      "Months Behind":behind,"Max Expected Lag (months)":"" if annual else (max_lag or ""),
                      "Message":msg,"Checked At (UTC)":checked})
        log(f"[{source}] {name}: {status} {len(rows)} rows, {countries} countries, "
            f"latest {lag_txt or '-'} ({secs:.1f}s){'  ' + msg if msg else ''}")

    with open(ANNUAL_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=ANNUAL_FIELDS); w.writeheader(); w.writerows(annual_rows)
    with open(PERIODIC_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=PERIODIC_FIELDS); w.writeheader(); w.writerows(periodic_rows)
    with open(FRESHNESS_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FRESHNESS_FIELDS); w.writeheader(); w.writerows(fresh)
    log(f"DONE  annual={len(annual_rows)} rows  periodic={len(periodic_rows)} rows  "
        f"in {(datetime.now(timezone.utc) - NOW).total_seconds():.0f}s")
    with open(LOG_TXT, "w", encoding="utf-8") as f:
        f.write("\n".join(LOG) + "\n")

def check():
    """Write a GitHub job summary and exit 1 if any required indicator failed."""
    with open(FRESHNESS_CSV, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    optional = {i["name"] for i in INDICATORS if i.get("optional")}
    errors = [r for r in rows if r["Status"] in ("FAILED", "KEPT_PREVIOUS") and r["Indicator Name"] not in optional]
    warns = [r for r in rows if r not in errors and r["Status"] != "OK"]
    lines = ["## Economic indicators - data freshness", "",
             f"OK: {sum(r['Status'] == 'OK' for r in rows)} / {len(rows)}  |  "
             f"errors: {len(errors)}  |  warnings: {len(warns)}", "",
             "| Indicator | Source | Status | Latest | Months behind | Message |",
             "|---|---|---|---|---|---|"]
    for r in rows:
        lines.append(f"| {r['Indicator Name']} | {r['Source']} | {r['Status']} | {r['Latest Period']} | "
                     f"{r['Months Behind']} | {r['Message'].replace('|', '/')} |")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    else:
        print("\n".join(lines))
    for r in warns:
        print(f"::warning title={r['Indicator Name']}::{r['Status']} {r['Message']}")
    for r in errors:
        print(f"::error title={r['Indicator Name']}::{r['Status']} {r['Message']}")
    return 1 if errors else 0

if __name__ == "__main__":
    if "--check" in sys.argv:
        sys.exit(check())
    main()
