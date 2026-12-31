#!/usr/bin/env python3
"""Market scanner data fetcher — free sources only, no API keys.

Runs in GitHub Actions every 5 minutes and writes data.json:
- Yahoo Finance chart API: prices + 1y daily OHLCV for the whole universe.
- SEC EDGAR (no key, declared User-Agent): filings, insider Form 4 list,
  and XBRL financials/ratios for US-listed watchlist companies.
- Google News RSS: dated headlines with source, tagged M&A / institutional /
  analysts / earnings / insider by keyword. Headlines + links only.

Anything a free source does not return is left out; the site shows
"אין נתון" instead of inventing values.
"""
import json
import re
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime

UA = {"User-Agent": "Mozilla/5.0 (compatible; market-scanner/1.0)"}
SEC_UA = {"User-Agent": "market-scanner/1.0 simonmahluf@gmail.com",
          "Accept-Encoding": "gzip"}

# category -> symbols (Yahoo tickers). A symbol may appear in two categories
# (e.g. GC=F in commodities and futures); it is fetched once.
UNIVERSE = {
    "stocks": ["NVDA", "AAPL", "MSFT", "AMZN", "META", "GOOGL", "TSLA",
               "AMD", "AVGO", "LLY", "NVO", "NRG", "GEV", "ETN", "POWL",
               "VRT", "MOD", "NVT", "LITE", "COHR", "CIEN", "AVAV", "KTOS",
               "ONDS"],
    "indices": ["SPY", "QQQ", "DIA", "IWM", "^GSPC", "^IXIC", "^DJI", "^VIX"],
    "otc": ["FNMA", "BYDDY", "BBBXF", "SHERF"],
    "otc_cheap": ["CLNV", "DPLS", "CYDY", "NWBO", "AAWH", "ENZC"],
    "crypto": ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD",
               "ADA-USD"],
    "commodities": ["GC=F", "SI=F", "CL=F", "NG=F", "HG=F", "PL=F"],
    "bonds": ["TLT", "IEF", "HYG", "LQD", "^TNX", "^IRX"],
    "forex": ["EURUSD=X", "USDJPY=X", "GBPUSD=X", "USDILS=X", "AUDUSD=X",
              "USDCAD=X"],
    "futures": ["ES=F", "NQ=F", "YM=F", "RTY=F", "GC=F", "CL=F"],
    "tase": ["LUMI.TA", "POLI.TA", "TEVA.TA", "ESLT.TA", "ICL.TA", "NICE.TA"],
    "europe": ["^STOXX50E", "^GDAXI", "^FTSE", "^FCHI", "SAP.DE", "SIE.DE",
               "ASML", "AZN", "SHEL"],
}
ALL_SYMBOLS = sorted({s for syms in UNIVERSE.values() for s in syms})
# US-listed names that get SEC research + news.
SEC_SYMBOLS = [s for s in UNIVERSE["stocks"]] + ["SPY", "QQQ"]
NEWS_SYMBOLS = UNIVERSE["stocks"][:14] + ["BTC-USD", "SPY", "QQQ"]


def get_json(url, headers=UA, timeout=25):
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            import gzip
            raw = gzip.decompress(raw)
        return json.loads(raw.decode("utf-8", "replace"))


def rnd(x, nd=4):
    return None if x is None else round(float(x), nd)


def fetch_yahoo(sym):
    url = ("https://query1.finance.yahoo.com/v8/finance/chart/"
           + urllib.parse.quote(sym)
           + "?range=1y&interval=1d&includePrePost=true")
    j = get_json(url)
    res = j["chart"]["result"][0]
    q = res["indicators"]["quote"][0]
    m = res["meta"]
    ts = res.get("timestamp") or []
    idx = [i for i, v in enumerate(q["close"]) if v is not None]
    closes = [q["close"][i] for i in idx]
    price = m.get("regularMarketPrice") or (closes[-1] if closes else None)
    prev = closes[-2] if len(closes) > 1 else m.get("previousClose")
    # If the last bar is today's partial bar, prev close is the bar before it;
    # Yahoo meta chartPreviousClose is the close before the range, so prefer
    # the second-to-last bar when price differs from last close only slightly.
    return {
        "price": rnd(price, 6),
        "prev": rnd(prev, 6),
        "time": (m.get("regularMarketTime") or 0) * 1000,
        "cur": m.get("currency") or "",
        "name": m.get("longName") or m.get("shortName") or sym,
        "exchange": m.get("fullExchangeName") or m.get("exchangeName") or "",
        "hi52": rnd(m.get("fiftyTwoWeekHigh"), 4),
        "lo52": rnd(m.get("fiftyTwoWeekLow"), 4),
        "t": [int(ts[i]) for i in idx],
        "o": [rnd(q["open"][i], 4) for i in idx],
        "h": [rnd(q["high"][i], 4) for i in idx],
        "l": [rnd(q["low"][i], 4) for i in idx],
        "c": [rnd(v, 4) for v in closes],
        "v": [int(q["volume"][i] or 0) for i in idx],
    }


# ---------------- SEC EDGAR ----------------

CONCEPTS = {
    "revenue": ["RevenueFromContractWithCustomerExcludingAssessedTax",
                "Revenues", "SalesRevenueNet"],
    "net_income": ["NetIncomeLoss"],
    "gross_profit": ["GrossProfit"],
    "operating_income": ["OperatingIncomeLoss"],
    "assets": ["Assets"],
    "liabilities": ["Liabilities"],
    "equity": ["StockholdersEquity"],
    "cash": ["CashAndCashEquivalentsAtCarryingValue"],
    "long_term_debt": ["LongTermDebtNoncurrent", "LongTermDebt"],
    "eps_diluted": ["EarningsPerShareDiluted"],
    "assets_current": ["AssetsCurrent"],
    "liabilities_current": ["LiabilitiesCurrent"],
}


def latest_fact(facts, names):
    """Latest annual (10-K/FY) and latest quarterly value for a concept."""
    for name in names:
        node = facts.get(name)
        if not node:
            continue
        units = node.get("units", {})
        series = units.get("USD") or units.get("USD/shares") or \
            next(iter(units.values()), [])
        annual = [x for x in series
                  if x.get("form") in ("10-K", "20-F") and x.get("fp") == "FY"]
        quarterly = [x for x in series if x.get("form") in ("10-Q", "6-K")]
        pick = lambda xs: max(xs, key=lambda x: x.get("end", "")) if xs else None
        a, q = pick(annual), pick(quarterly)
        if a or q:
            return {
                "annual": ({"val": a["val"], "end": a.get("end"),
                            "fy": a.get("fy")} if a else None),
                "quarter": ({"val": q["val"], "end": q.get("end"),
                             "fp": q.get("fp"), "fy": q.get("fy")}
                            if q else None),
            }
    return None


def fetch_sec(cik_map):
    research = {}
    def _one(sym):
        return sym, _fetch_sec_one(sym, cik_map)
    with ThreadPoolExecutor(max_workers=6) as ex:
        for sym, entry in ex.map(_one, SEC_SYMBOLS):
            if entry:
                research[sym] = entry
    return research


def _fetch_sec_one(sym, cik_map):
    if True:
        cik = cik_map.get(sym)
        if not cik:
            return None
        entry = {"cik": cik}
        try:
            sub = get_json(
                f"https://data.sec.gov/submissions/CIK{cik:010d}.json",
                headers=SEC_UA)
            entry["company"] = sub.get("name")
            entry["sic"] = sub.get("sicDescription")
            recent = sub.get("filings", {}).get("recent", {})
            forms = recent.get("form", [])
            dates = recent.get("filingDate", [])
            accs = recent.get("accessionNumber", [])
            docs = recent.get("primaryDocument", [])
            filings, insider = [], []
            for form, date, acc, doc in zip(forms, dates, accs, docs):
                url = (f"https://www.sec.gov/Archives/edgar/data/{cik}/"
                       f"{acc.replace('-', '')}/{doc}")
                item = {"form": form, "date": date, "url": url}
                if form in ("10-K", "10-Q", "8-K", "20-F", "6-K") \
                        and len(filings) < 10:
                    filings.append(item)
                if form == "4" and len(insider) < 8:
                    insider.append(item)
                if len(filings) >= 10 and len(insider) >= 8:
                    break
            entry["filings"] = filings
            entry["insider"] = insider
        except Exception as e:
            print("SEC submissions", sym, e)
        try:
            facts_doc = get_json(
                "https://data.sec.gov/api/xbrl/companyfacts/"
                f"CIK{cik:010d}.json", headers=SEC_UA, timeout=40)
            facts = facts_doc.get("facts", {}).get("us-gaap", {})
            fin = {}
            for key, names in CONCEPTS.items():
                val = latest_fact(facts, names)
                if val:
                    fin[key] = val
            entry["financials"] = fin
            entry["ratios"] = compute_ratios(fin)
            entry["fundamental_score"] = fundamental_score(fin, entry["ratios"])
        except Exception as e:
            print("SEC facts", sym, e)
        return entry if len(entry) > 1 else None


def _annual(fin, key):
    node = fin.get(key) or {}
    a = node.get("annual") or {}
    return a.get("val")


def compute_ratios(fin):
    rev, ni = _annual(fin, "revenue"), _annual(fin, "net_income")
    gp, oi = _annual(fin, "gross_profit"), _annual(fin, "operating_income")
    assets, liab = _annual(fin, "assets"), _annual(fin, "liabilities")
    equity = _annual(fin, "equity")
    ac, lc = _annual(fin, "assets_current"), _annual(fin, "liabilities_current")
    r = {}
    if rev and ni is not None:
        r["net_margin_pct"] = round(ni / rev * 100, 2)
    if rev and gp is not None:
        r["gross_margin_pct"] = round(gp / rev * 100, 2)
    if rev and oi is not None:
        r["operating_margin_pct"] = round(oi / rev * 100, 2)
    if equity and ni is not None:
        r["roe_pct"] = round(ni / equity * 100, 2)
    if assets and liab is not None:
        r["liabilities_to_assets_pct"] = round(liab / assets * 100, 2)
    if ac and lc:
        r["current_ratio"] = round(ac / lc, 2)
    return r


def fundamental_score(fin, ratios):
    """Transparent 0-100 from reported annuals only; None if too little data."""
    pts, possible = 0, 0
    ni, rev = _annual(fin, "net_income"), _annual(fin, "revenue")
    if ni is not None:
        possible += 25
        pts += 25 if ni > 0 else 0
    nm = ratios.get("net_margin_pct")
    if nm is not None:
        possible += 25
        pts += 25 if nm >= 15 else 18 if nm >= 8 else 10 if nm > 0 else 0
    roe = ratios.get("roe_pct")
    if roe is not None:
        possible += 20
        pts += 20 if roe >= 15 else 13 if roe >= 8 else 6 if roe > 0 else 0
    la = ratios.get("liabilities_to_assets_pct")
    if la is not None:
        possible += 15
        pts += 15 if la <= 50 else 9 if la <= 70 else 3
    cr = ratios.get("current_ratio")
    if cr is not None:
        possible += 15
        pts += 15 if cr >= 1.5 else 9 if cr >= 1 else 3
    if possible < 40:
        return None
    return round(pts / possible * 100)


# ---------------- News (Google News RSS) ----------------

TAG_RULES = [
    ("M&A", r"acquir|merger|takeover|buyout|to buy|deal to"),
    ("מוסדיים", r"institutional|13f|stake|hedge fund|asset management"),
    ("אנליסטים", r"analyst|upgrade|downgrade|price target|rating"),
    ("דוחות", r"earnings|revenue|quarterly results|guidance"),
    ("אינסיידרים", r"insider|form 4|director buys|ceo buys"),
]


def fetch_news():
    items, seen = [], set()
    for sym in NEWS_SYMBOLS:
        query = urllib.parse.quote(f"{sym.replace('-USD', '')} stock")
        url = (f"https://news.google.com/rss/search?q={query}"
               "&hl=en-US&gl=US&ceid=US:en")
        try:
            req = urllib.request.Request(url, headers=UA)
            raw = urllib.request.urlopen(req, timeout=20).read()
            root = ET.fromstring(raw)
            for item in root.iter("item"):
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "").strip()
                pub = item.findtext("pubDate") or ""
                source_el = item.find("source")
                source = source_el.text.strip() if source_el is not None \
                    and source_el.text else "Google News"
                # Google News appends " - Source" to titles; strip it.
                if title.endswith(" - " + source):
                    title = title[: -(len(source) + 3)]
                key = title.lower()
                if not title or key in seen:
                    continue
                seen.add(key)
                try:
                    ts = int(parsedate_to_datetime(pub).timestamp() * 1000)
                except Exception:
                    ts = 0
                tags = [name for name, pat in TAG_RULES
                        if re.search(pat, title, re.I)]
                items.append({"sym": sym, "title": title, "link": link,
                              "source": source, "time": ts, "tags": tags})
                if sum(1 for i in items if i["sym"] == sym) >= 4:
                    break
        except Exception as e:
            print("news", sym, e)
        time.sleep(0.2)
    items.sort(key=lambda x: -x["time"])
    return items[:80]


def main():
    data = {}
    def _y(sym):
        try:
            return sym, fetch_yahoo(sym)
        except Exception as e:
            print("yahoo", sym, e)
            return sym, None
    with ThreadPoolExecutor(max_workers=10) as ex:
        for sym, val in ex.map(_y, ALL_SYMBOLS):
            if val:
                data[sym] = val
    cik_map = {}
    try:
        tickers = get_json("https://www.sec.gov/files/company_tickers.json",
                           headers=SEC_UA)
        for row in tickers.values():
            cik_map[row["ticker"].upper()] = int(row["cik_str"])
    except Exception as e:
        print("sec tickers", e)
    research = fetch_sec(cik_map) if cik_map else {}
    news = fetch_news()
    out = {
        "updated": int(time.time() * 1000),
        "sources": {
            "prices": "Yahoo Finance (עדכון כל 5 דקות דרך GitHub Actions)",
            "research": "SEC EDGAR (דיווחים רשמיים, בלי מפתח)",
            "news": "Google News RSS (כותרות וקישורים למקור)",
            "crypto_live": "Coinbase ציבורי בדפדפן",
        },
        "universe": UNIVERSE,
        "data": data,
        "research": research,
        "news": news,
    }
    with open("data.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print(f"symbols={len(data)} research={len(research)} news={len(news)}")


if __name__ == "__main__":
    main()
