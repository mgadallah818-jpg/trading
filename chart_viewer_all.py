"""
Chart Viewer - All-in-One Edition (Core + Updater + Tkinter Desktop + Streamlit Web)

Usage:
    Desktop UI (default):   python chart_viewer_all.py
    Streamlit Web UI:       streamlit run chart_viewer_all.py
    Windows menu launcher:  run_chart_viewer.bat
    24/7 Headless Updater:  python chart_viewer_all.py --updater [--once] [--full] [--markets Saudi,USA] [--interval 120]
"""

# ============================================================
# 1. VIEWER CORE (DATABASE, DATA, AI, UPDATER LOGIC)
# ============================================================
import os
import re
import sys
import math
import time
import html
import json
import pickle
import queue
import hashlib
import sqlite3
import threading
import traceback
from collections import OrderedDict
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd

import requests
import yfinance as yf
from bs4 import BeautifulSoup

try:
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.metrics import roc_auc_score
    SKLEARN_OK = True
except ImportError:
    SKLEARN_OK = False

try:
    import arabic_reshaper
    from bidi.algorithm import get_display
    ARABIC_OK = True
except ImportError:
    ARABIC_OK = False

try:
    import matplotlib.font_manager as _fm
    _ARABIC_FONT_CANDIDATES = (
        "Noto Naskh Arabic",
        "Noto Sans Arabic",
        "Noto Kufi Arabic",
        "Arial",
        "Tahoma",
        "Segoe UI",
        "DejaVu Sans",
    )
    _available_fonts = {f.name for f in _fm.fontManager.ttflist}
    ARABIC_FONT_FAMILY = next(
        (name for name in _ARABIC_FONT_CANDIDATES if name in _available_fonts),
        None,
    )
except Exception:
    ARABIC_FONT_FAMILY = None


# ============================================================
# SETTINGS
# ============================================================

BASE_DIR = os.path.dirname(
    os.path.abspath(sys.executable if getattr(sys, "frozen", False) else __file__)
)
DB_FILE = os.path.join(BASE_DIR, "chart_viewer.db")

ARGAAM_URL = "https://www.argaam.com/ar/company/companies-prices"
ARGAAM_URL_EN = "https://www.argaam.com/en/company/companies-prices"

NASDAQ_LISTED_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
OTHER_LISTED_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"

US_INCLUDE_ETFS = False

DOW_URL = "https://en.wikipedia.org/wiki/Dow_Jones_Industrial_Average"
SP500_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
NASDAQ100_URL = "https://en.wikipedia.org/wiki/Nasdaq-100"

US_INDEX_LABELS = ("Dow Jones 30", "S&P 500", "Nasdaq 100")

US_ALL_LISTED = False
US_MIN_COMPANIES = 300

PRICE_COLS = ["Open", "High", "Low", "Close"]
ALL_COLS = PRICE_COLS + ["Volume"]

MAX_RETRIES = 3
CANDLES = 150

TIMEFRAMES = ["Daily", "Weekly", "Monthly"]

INTRADAY_TF = "30m"
ALL_TIMEFRAMES = TIMEFRAMES + [INTRADAY_TF]
TF_LETTERS = {"Daily": "D", "Weekly": "W", "Monthly": "M", "30m": "30m"}
TF_LABELS = {"Daily": "Daily", "Weekly": "Weekly", "Monthly": "Monthly", "30m": "30 min"}

FINNHUB_URL = "https://finnhub.io/api/v1"
DEFAULT_FINNHUB_KEY = "dcbppthr01qu5jr6varg"
INTRADAY_BACKFILL_DAYS = 59

QUOTE_WORKERS = 5
QUOTE_BATCH = 100
DOWNLOAD_WORKERS = 4
CACHE_LIMIT = 400
ACTIVE_DAYS = 20
INACTIVE_RECHECK_DAYS = 7

LIVE_BATCH = 100
DEFAULT_LIVE_INTERVAL = 300
DEFAULT_AI_THRESHOLD = 0.55

LINE_COLOR = "darkorange"
SNAP_PIXELS = 50


# ============================================================
# MARKETS
# ============================================================

MARKETS = ["Saudi", "Egypt", "USA", "Metals"]

MARKET_LABELS = {
    "Saudi": "Saudi market",
    "Egypt": "Egyptian market",
    "USA": "US market",
    "Metals": "Gold & Silver",
}

MARKET_FOLDERS = {
    "Saudi": "Saudi Market",
    "Egypt": "Egyptian Market",
    "USA": "US Market",
    "Metals": "Gold and Silver",
}

EGYPT_URL_AR = "https://startamarkets.com/ar/companies"
EGYPT_URL = "https://egksco-online.com/etrade/Sectors.aspx"   # old source, used only as a fallback

METALS = {
    "GC=F": "Gold (futures, USD/oz)",
    "SI=F": "Silver (futures, USD/oz)",
}

INDICES = {
    "Saudi": {
        "^TASI.SR": "TASI - Tadawul All Share Index",
    },
    "USA": {
        "^GSPC": "S&P 500 Index (SPX)",
        "^DJI": "Dow Jones Industrial Average",
        "^IXIC": "Nasdaq Composite",
        "^NDX": "Nasdaq 100",
    },
}

US_MARKET_INDEX = "^GSPC"

SAUDI_FALLBACK = {
    "1010.SR": "Riyad Bank",
    "1020.SR": "Bank AlJazira",
    "1050.SR": "Banque Saudi Fransi",
    "1060.SR": "Saudi Awwal Bank",
    "1080.SR": "Arab National Bank",
    "1111.SR": "Saudi Tadawul Group Holding Co.",
    "1120.SR": "Al Rajhi Banking and Investment Corp.",
    "1140.SR": "Bank Albilad",
    "1150.SR": "Alinma Bank",
    "1180.SR": "The Saudi National Bank",
    "1211.SR": "Saudi Arabian Mining Co. (Ma'aden)",
    "2010.SR": "Saudi Basic Industries Corp. (SABIC)",
    "2020.SR": "SABIC Agri-Nutrients Co.",
    "2082.SR": "ACWA Power Co.",
    "2222.SR": "Saudi Arabian Oil Co. (Saudi Aramco)",
    "2280.SR": "Almarai Co.",
    "2290.SR": "Yanbu National Petrochemical Co.",
    "2350.SR": "Saudi Kayan Petrochemical Co.",
    "2380.SR": "Rabigh Refining and Petrochemical Co.",
    "4001.SR": "Abdullah Al Othaim Markets Co.",
    "4002.SR": "Mouwasat Medical Services Co.",
    "4013.SR": "Dr. Sulaiman Al Habib Medical Services Group",
    "4030.SR": "National Shipping Company of Saudi Arabia (Bahri)",
    "4190.SR": "Jarir Marketing Co.",
    "4200.SR": "Aldrees Petroleum and Transport Services Co.",
    "4280.SR": "Kingdom Holding Co.",
    "5110.SR": "Saudi Electricity Co.",
    "7010.SR": "Saudi Telecom Co. (stc)",
    "7020.SR": "Etihad Etisalat Co. (Mobily)",
    "7030.SR": "Mobile Telecommunications Company Saudi Arabia",
    "7200.SR": "Al Moammar Information Systems Co.",
    "7202.SR": "Arabian Internet and Communications Services Co.",
    "7203.SR": "Elm Co.",
    "8010.SR": "The Company for Cooperative Insurance (Tawuniya)",
    "8210.SR": "Bupa Arabia for Cooperative Insurance Co.",
}

EGYPT_FALLBACK = {
    "COMI.CA": "Commercial International Bank (CIB)",
    "HRHO.CA": "EFG Holding",
    "TMGH.CA": "Talaat Moustafa Group",
    "EAST.CA": "Eastern Company",
    "SWDY.CA": "Elsewedy Electric",
    "ORWE.CA": "Oriental Weavers",
    "ABUK.CA": "Abou Kir Fertilizers",
    "MFPC.CA": "Misr Fertilizers (MOPCO)",
    "ETEL.CA": "Telecom Egypt",
    "PHDC.CA": "Palm Hills Developments",
    "ESRS.CA": "Ezz Steel",
    "FWRY.CA": "Fawry",
    "ORAS.CA": "Orascom Construction",
    "SKPC.CA": "Sidi Kerir Petrochemicals",
    "EFID.CA": "Edita Food Industries",
    "JUFO.CA": "Juhayna Food Industries",
    "EGAL.CA": "Egypt Aluminium",
    "EMFD.CA": "Emaar Misr for Development",
    "HELI.CA": "Heliopolis Housing",
    "AMOC.CA": "Alexandria Mineral Oils",
    "EKHO.CA": "Egyptian Kuwaiti Holding",
    "ISPH.CA": "Ibnsina Pharma",
    "CLHO.CA": "Cleopatra Hospital",
    "ORHD.CA": "Orascom Development Egypt",
    "MNHD.CA": "Madinet Masr",
    "ADIB.CA": "Abu Dhabi Islamic Bank - Egypt",
    "CIEB.CA": "Credit Agricole Egypt",
    "QNBE.CA": "QNB Alahli",
    "FAIT.CA": "Faisal Islamic Bank of Egypt",
    "HDBK.CA": "Housing and Development Bank",
}

US_DOW_FALLBACK = {
    "AAPL": "Apple Inc.",
    "AMGN": "Amgen Inc.",
    "AMZN": "Amazon.com, Inc.",
    "AXP": "American Express Company",
    "BA": "The Boeing Company",
    "CAT": "Caterpillar Inc.",
    "CRM": "Salesforce, Inc.",
    "CSCO": "Cisco Systems, Inc.",
    "CVX": "Chevron Corporation",
    "DIS": "The Walt Disney Company",
    "GS": "The Goldman Sachs Group, Inc.",
    "HD": "The Home Depot, Inc.",
    "HON": "Honeywell International Inc.",
    "IBM": "International Business Machines Corporation",
    "JNJ": "Johnson & Johnson",
    "JPM": "JPMorgan Chase & Co.",
    "KO": "The Coca-Cola Company",
    "MCD": "McDonald's Corporation",
    "MMM": "3M Company",
    "MRK": "Merck & Co., Inc.",
    "MSFT": "Microsoft Corporation",
    "NKE": "NIKE, Inc.",
    "NVDA": "NVIDIA Corporation",
    "PG": "The Procter & Gamble Company",
    "SHW": "The Sherwin-Williams Company",
    "TRV": "The Travelers Companies, Inc.",
    "UNH": "UnitedHealth Group Incorporated",
    "V": "Visa Inc.",
    "VZ": "Verizon Communications Inc.",
    "WMT": "Walmart Inc.",
}


def market_of(symbol):
    """Which market a Yahoo symbol belongs to."""
    if symbol in METALS:
        return "Metals"
    if symbol.endswith(".SR"):
        return "Saudi"
    if symbol.endswith(".CA"):
        return "Egypt"
    return "USA"


def short_symbol(symbol):
    """1010.SR -> 1010   COMI.CA -> COMI   AAPL / GC=F / ^GSPC stay as they are"""
    if symbol.endswith((".SR", ".CA")):
        return symbol[:-3]
    return symbol


ARABIC_CHARS = re.compile(r"[\u0600-\u06FF\u0750-\u077F\uFB50-\uFDFF\uFE70-\uFEFF]")

ARABIC_DIGITS = str.maketrans(
    "\u0660\u0661\u0662\u0663\u0664\u0665\u0666\u0667\u0668\u0669"
    "\u06F0\u06F1\u06F2\u06F3\u06F4\u06F5\u06F6\u06F7\u06F8\u06F9",
    "01234567890123456789"
)


def _reverse_arabic_runs(text):
    def _flip_match(match):
        seg = match.group(0)
        return seg[::-1]
    return re.sub(
        r"[\u0600-\u06FF\u0750-\u077F\uFB50-\uFDFF\uFE70-\uFEFF]"
        r"[\u0600-\u06FF\u0750-\u077F\uFB50-\uFDFF\uFE70-\uFEFF0-9\s\-–—().,،]*",
        _flip_match,
        text,
    )


def _mpl_shapes_arabic():
    """matplotlib 3.11+ joins and orders Arabic itself."""
    try:
        import matplotlib
        return tuple(int(x) for x in matplotlib.__version__.split(".")[:2]) >= (3, 11)
    except Exception:
        return False


MPL_SHAPES_ARABIC = _mpl_shapes_arabic()


def fix_arabic(text):
    if not text or not ARABIC_CHARS.search(text):
        return text

    if MPL_SHAPES_ARABIC:
        return text

    if ARABIC_OK:
        try:
            reshaper = arabic_reshaper.ArabicReshaper(
                configuration={"delete_harakat": False, "support_ligatures": True}
            )
            return get_display(reshaper.reshape(text))
        except Exception:
            try:
                return get_display(arabic_reshaper.reshape(text))
            except Exception:
                pass

    return _reverse_arabic_runs(text)


AGG = {
    "Open": "first",
    "High": "max",
    "Low": "min",
    "Close": "last",
    "Volume": "sum",
}


def is_english_name(name):
    return (
        bool(name)
        and not ARABIC_CHARS.search(name)
        and re.search(r"[A-Za-z]", name) is not None
    )


def english_fallback(market, companies):
    fallback = (
        SAUDI_FALLBACK if market == "Saudi"
        else EGYPT_FALLBACK if market == "Egypt"
        else None
    )
    if not fallback:
        return companies
    return {
        s: (fallback[s] if not is_english_name(n) and s in fallback else n)
        for s, n in companies.items()
    }


def english_name(symbol):
    try:
        info = yf.Ticker(symbol).info or {}
    except Exception:
        return None
    for key in ("longName", "shortName"):
        name = str(info.get(key) or "").strip()
        if is_english_name(name):
            return name
    return None


def inactive_status(last_bar, checked, nodata):
    if not checked:
        return False
    try:
        checked_day = pd.Timestamp(checked)
    except (ValueError, TypeError):
        return False
    if pd.isna(checked_day):
        return False
    if (pd.Timestamp.now().normalize() - checked_day).days > INACTIVE_RECHECK_DAYS:
        return False
    if nodata:
        return True
    if not last_bar:
        return False
    return (checked_day - pd.Timestamp(last_bar)).days > ACTIVE_DAYS


# ============================================================
# DATABASE (SQLite)
# ============================================================

class Database:
    """Small thread-safe wrapper around one SQLite connection."""

    def __init__(self, path):
        self.path = path
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(
            path,
            check_same_thread=False,
            timeout=30
        )
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA temp_store=MEMORY")
        self.conn.execute("PRAGMA cache_size=-65536")
        self.conn.execute("PRAGMA mmap_size=268435456")
        self.create_tables()
        self.migrate_once()

    def create_tables(self):
        with self.lock, self.conn:
            self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS companies (
                symbol TEXT PRIMARY KEY,
                name TEXT,
                updated TEXT
            );

            CREATE TABLE IF NOT EXISTS prices (
                symbol TEXT NOT NULL,
                date TEXT NOT NULL,
                open REAL, high REAL, low REAL, close REAL, volume REAL,
                PRIMARY KEY (symbol, date)
            );

            CREATE TABLE IF NOT EXISTS quotes (
                symbol TEXT NOT NULL,
                ts TEXT NOT NULL,
                price REAL,
                pe REAL,
                PRIMARY KEY (symbol, ts)
            );

            CREATE TABLE IF NOT EXISTS market_returns (
                market TEXT NOT NULL,
                date TEXT NOT NULL,
                ret REAL,
                n INTEGER,
                PRIMARY KEY (market, date)
            );

            CREATE TABLE IF NOT EXISTS models (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                trained TEXT,
                horizon INTEGER,
                n_samples INTEGER,
                metrics TEXT,
                blob BLOB,
                market TEXT DEFAULT 'Saudi'
            );

            CREATE TABLE IF NOT EXISTS predictions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                model_id INTEGER,
                symbol TEXT,
                tf TEXT,
                direction INTEGER,
                bar_date TEXT,
                prob REAL,
                horizon INTEGER,
                logged TEXT,
                fwd REAL,
                hit INTEGER,
                UNIQUE (model_id, symbol, tf, direction, bar_date)
            );

            CREATE TABLE IF NOT EXISTS fund_cache (
                key TEXT PRIMARY KEY,
                ts REAL,
                data BLOB
            );

            CREATE TABLE IF NOT EXISTS company_links (
                symbol TEXT PRIMARY KEY,
                argaam_id INTEGER,
                argaam_market INTEGER,
                starta_url TEXT
            );

            CREATE TABLE IF NOT EXISTS price_rects (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                tf TEXT NOT NULL,
                bar_date TEXT NOT NULL,
                color TEXT NOT NULL,
                opacity REAL NOT NULL,
                UNIQUE (symbol, tf, bar_date)
            );

            CREATE TABLE IF NOT EXISTS drawings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                tf TEXT NOT NULL,
                bar_date TEXT NOT NULL,
                kind TEXT NOT NULL,
                UNIQUE (symbol, tf, bar_date, kind)
            );

            CREATE TABLE IF NOT EXISTS symbol_status (
                symbol TEXT PRIMARY KEY,
                last_bar TEXT,
                checked TEXT,
                nodata INTEGER
            );

            CREATE TABLE IF NOT EXISTS index_members (
                symbol TEXT NOT NULL,
                index_name TEXT NOT NULL,
                PRIMARY KEY (symbol, index_name)
            );

            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            );

            CREATE TABLE IF NOT EXISTS signals (
                symbol TEXT NOT NULL,
                tf TEXT NOT NULL,
                bar_date TEXT,
                price REAL,
                chg REAL,
                buy INTEGER,
                sell INTEGER,
                buy_prob REAL,
                sell_prob REAL,
                updated TEXT,
                PRIMARY KEY (symbol, tf)
            );

            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT,
                market TEXT,
                symbol TEXT,
                tf TEXT,
                kind TEXT,
                bar_date TEXT,
                price REAL,
                prob REAL,
                seen INTEGER DEFAULT 0,
                sent INTEGER DEFAULT 0,
                UNIQUE (symbol, tf, kind, bar_date)
            );

            CREATE TABLE IF NOT EXISTS history_fail (
                symbol TEXT PRIMARY KEY,
                count INTEGER,
                ts TEXT,
                error TEXT
            );

            CREATE TABLE IF NOT EXISTS ai_history (
                symbol TEXT NOT NULL,
                tf TEXT NOT NULL,
                side TEXT NOT NULL,
                bar_date TEXT NOT NULL,
                prob REAL,
                price REAL,
                latest INTEGER,
                first_seen TEXT,
                PRIMARY KEY (symbol, tf, side, bar_date)
            );

            CREATE TABLE IF NOT EXISTS ai_history_state (
                symbol TEXT NOT NULL,
                tf TEXT NOT NULL,
                sig TEXT,
                model_id INTEGER,
                last_bar TEXT,
                PRIMARY KEY (symbol, tf)
            );

            CREATE TABLE IF NOT EXISTS bars30 (
                symbol TEXT NOT NULL,
                ts TEXT NOT NULL,
                open REAL, high REAL, low REAL, close REAL, volume REAL,
                PRIMARY KEY (symbol, ts)
            );
            """)

            columns = [
                row[1]
                for row in self.conn.execute("PRAGMA table_info(models)")
            ]
            if "market" not in columns:
                self.conn.execute(
                    "ALTER TABLE models ADD COLUMN market TEXT DEFAULT 'Saudi'"
                )

            columns = [
                row[1]
                for row in self.conn.execute("PRAGMA table_info(companies)")
            ]
            if "name_en" not in columns:
                self.conn.execute("ALTER TABLE companies ADD COLUMN name_en TEXT")

    def close(self):
        with self.lock:
            try:
                self.conn.close()
            except Exception:
                pass

    # ---------------- companies ----------------

    def save_companies(self, companies):
        now = time.strftime("%Y-%m-%d %H:%M")
        rows = [(s, n, now) for s, n in companies.items()]
        with self.lock, self.conn:
            self.conn.executemany(
                "INSERT INTO companies (symbol, name, updated) VALUES (?,?,?) "
                "ON CONFLICT(symbol) DO UPDATE SET "
                "name = excluded.name, updated = excluded.updated",
                rows
            )

    def load_companies(self, market=None):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, name FROM companies ORDER BY symbol"
            ).fetchall()
        return {
            s: n for s, n in rows
            if market is None or market_of(s) == market
        }

    def replace_companies(self, market, companies, min_ratio=0.7):
        old = self.load_companies(market)
        stale = [s for s in old if s not in companies]
        if old and len(companies) < min_ratio * len(old):
            stale = []
        with self.lock, self.conn:
            self.conn.executemany(
                "DELETE FROM companies WHERE symbol=?",
                [(s,) for s in stale]
            )
        self.save_companies(companies)

    def companies_updated(self, market):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, updated FROM companies"
            ).fetchall()
        stamps = [u for s, u in rows if u and market_of(s) == market]
        return max(stamps) if stamps else None

    def save_members(self, index_name, symbols):
        with self.lock, self.conn:
            self.conn.execute(
                "DELETE FROM index_members WHERE index_name=?",
                (index_name,)
            )
            self.conn.executemany(
                "INSERT OR IGNORE INTO index_members VALUES (?,?)",
                [(s, index_name) for s in symbols]
            )

    def load_members(self, index_name):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol FROM index_members WHERE index_name=?",
                (index_name,)
            ).fetchall()
        return {r[0] for r in rows}

    # ---------------- prices ----------------

    def save_prices(self, symbol, df):
        if df is None or df.empty:
            return
        rows = list(zip(
            [symbol] * len(df),
            df.index.strftime("%Y-%m-%d").tolist(),
            df["Open"].astype(float).tolist(),
            df["High"].astype(float).tolist(),
            df["Low"].astype(float).tolist(),
            df["Close"].astype(float).tolist(),
            df["Volume"].astype(float).tolist(),
        ))
        with self.lock, self.conn:
            self.conn.executemany(
                "INSERT OR REPLACE INTO prices VALUES (?,?,?,?,?,?,?)",
                rows
            )

    def replace_prices(self, symbol, df):
        with self.lock, self.conn:
            self.conn.execute(
                "DELETE FROM prices WHERE symbol=?",
                (symbol,)
            )
        self.save_prices(symbol, df)

    def last_price_date(self, symbol):
        with self.lock:
            row = self.conn.execute(
                "SELECT MAX(date) FROM prices WHERE symbol=?",
                (symbol,)
            ).fetchone()
        return row[0] if row and row[0] else None

    def symbol_price_count(self, symbol):
        with self.lock:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM prices WHERE symbol=?",
                (symbol,)
            ).fetchone()
        return int(row[0]) if row and row[0] else 0

    def load_prices(self, symbol):
        with self.lock:
            rows = self.conn.execute(
                "SELECT date, open, high, low, close, volume "
                "FROM prices WHERE symbol=? ORDER BY date",
                (symbol,)
            ).fetchall()
        if not rows:
            return pd.DataFrame(columns=ALL_COLS)
        df = pd.DataFrame(rows, columns=["date"] + ALL_COLS)
        df.index = pd.to_datetime(df.pop("date"))
        return df

    def reset_status(self, market):
        """Forget 'inactive / no data' marks of a market so every company is tried again."""
        with self.lock:
            symbols = [r[0] for r in self.conn.execute("SELECT symbol FROM symbol_status")]
        symbols = [x for x in symbols if market_of(x) == market]
        with self.lock, self.conn:
            self.conn.executemany("DELETE FROM symbol_status WHERE symbol=?", [(x,) for x in symbols])
            self.conn.executemany("DELETE FROM history_fail WHERE symbol=?", [(x,) for x in symbols])

    def note_history_failure(self, symbol, error):
        """Remember a failed download; returns how many times in a row it failed."""
        with self.lock, self.conn:
            row = self.conn.execute(
                "SELECT count FROM history_fail WHERE symbol=?", (symbol,)
            ).fetchone()
            count = (row[0] if row else 0) + 1
            self.conn.execute(
                "INSERT OR REPLACE INTO history_fail VALUES (?,?,?,?)",
                (symbol, count, time.strftime("%Y-%m-%d %H:%M:%S"), str(error)[:300])
            )
        return count

    def clear_history_failure(self, symbol):
        with self.lock, self.conn:
            self.conn.execute("DELETE FROM history_fail WHERE symbol=?", (symbol,))

    def history_backoff(self, hours=12):
        """Symbols that failed 3+ times recently: retried only every few hours."""
        cutoff = time.strftime(
            "%Y-%m-%d %H:%M:%S", time.localtime(time.time() - hours * 3600))
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol FROM history_fail WHERE count >= 3 AND ts > ?",
                (cutoff,)
            ).fetchall()
        return {r[0] for r in rows}

    def symbols_without_prices(self, market):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol FROM companies c WHERE NOT EXISTS "
                "(SELECT 1 FROM prices p WHERE p.symbol = c.symbol)"
            ).fetchall()
        return [r[0] for r in rows if market_of(r[0]) == market]

    def last_dates_for(self, symbols):
        symbols = list(symbols)
        out = {}
        with self.lock:
            for start in range(0, len(symbols), 500):
                chunk = symbols[start:start + 500]
                marks = ",".join("?" * len(chunk))
                out.update(self.conn.execute(
                    "SELECT symbol, MAX(date) FROM prices WHERE symbol IN "
                    f"({marks}) GROUP BY symbol", chunk
                ).fetchall())
        return out

    def quotes_updated(self, symbols):
        newest = None
        with self.lock:
            for symbol in symbols:
                row = self.conn.execute(
                    "SELECT MAX(ts) FROM quotes WHERE symbol=?",
                    (symbol,)
                ).fetchone()
                if row and row[0] and (newest is None or row[0] > newest):
                    newest = row[0]
        return newest

    def price_rows(self):
        with self.lock:
            return self.conn.execute(
                "SELECT COUNT(*) FROM prices"
            ).fetchone()[0]

    # ---------------- quotes ----------------

    def save_quotes(self, rows):
        if not rows:
            return
        with self.lock, self.conn:
            self.conn.executemany(
                "INSERT OR REPLACE INTO quotes VALUES (?,?,?,?)",
                rows
            )

    def load_latest_quotes(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT q.symbol, q.price, q.pe FROM quotes q "
                "JOIN (SELECT symbol, MAX(ts) AS m FROM quotes GROUP BY symbol) t "
                "ON q.symbol = t.symbol AND q.ts = t.m"
            ).fetchall()
        return {s: (p, pe) for s, p, pe in rows}

    # ---------------- market index ----------------

    @staticmethod
    def _market_where(market):
        if market == "Saudi":
            return "symbol LIKE '%.SR' AND symbol NOT LIKE '^%'"
        if market == "Egypt":
            return "symbol LIKE '%.CA' AND symbol NOT LIKE '^%'"
        return "symbol IN ('GC=F', 'SI=F')"

    def rebuild_market(self, market):
        if market == "USA":
            with self.lock:
                rows = self.conn.execute(
                    "SELECT date, close FROM prices WHERE symbol=? ORDER BY date",
                    (US_MARKET_INDEX,)
                ).fetchall()
            if len(rows) < 3:
                return
            level = pd.Series(
                [r[1] for r in rows],
                index=pd.to_datetime([r[0] for r in rows])
            )
            change = level.pct_change().dropna().clip(-0.11, 0.11)
            out = [
                (market, day.strftime("%Y-%m-%d"), float(r), 1)
                for day, r in change.items()
            ]
        else:
            with self.lock:
                rows = self.conn.execute(
                    "SELECT symbol, date, close FROM prices WHERE "
                    + self._market_where(market)
                ).fetchall()
            if not rows:
                return
            df = pd.DataFrame(rows, columns=["symbol", "date", "close"])
            wide = df.pivot(index="date", columns="symbol", values="close")
            wide.index = pd.to_datetime(wide.index)
            wide = wide.sort_index()
            returns = (wide / wide.shift(1) - 1).clip(-0.11, 0.11)
            minimum = {"Saudi": 20, "Egypt": 10}.get(market, 2)
            count = returns.notna().sum(axis=1)
            median = returns.median(axis=1).where(count >= minimum)
            out = [
                (market, day.strftime("%Y-%m-%d"), float(r), int(n))
                for day, r, n in zip(median.index, median.values, count.values)
                if pd.notna(r)
            ]

        with self.lock, self.conn:
            self.conn.execute(
                "DELETE FROM market_returns WHERE market=?",
                (market,)
            )
            self.conn.executemany(
                "INSERT INTO market_returns VALUES (?,?,?,?)",
                out
            )

    def load_market(self, market):
        with self.lock:
            rows = self.conn.execute(
                "SELECT date, ret FROM market_returns "
                "WHERE market=? ORDER BY date",
                (market,)
            ).fetchall()
        if not rows:
            return None
        return pd.Series(
            [r[1] for r in rows],
            index=pd.to_datetime([r[0] for r in rows])
        )

    # ---------------- chart lines (line tool) ----------------

    def add_line(self, symbol, tf, bar_date, kind):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO drawings (symbol, tf, bar_date, kind) "
                "VALUES (?,?,?,?)",
                (symbol, tf, bar_date, kind)
            )

    def load_lines(self, symbol, tf):
        with self.lock:
            return self.conn.execute(
                "SELECT id, bar_date, kind FROM drawings "
                "WHERE symbol=? AND tf=? ORDER BY id",
                (symbol, tf)
            ).fetchall()

    def delete_line(self, line_id):
        with self.lock, self.conn:
            self.conn.execute("DELETE FROM drawings WHERE id=?", (line_id,))

    def delete_last_line(self, symbol, tf):
        with self.lock, self.conn:
            self.conn.execute(
                "DELETE FROM drawings WHERE id = ("
                "SELECT MAX(id) FROM drawings WHERE symbol=? AND tf=?)",
                (symbol, tf)
            )

    def clear_lines(self, symbol, tf):
        with self.lock, self.conn:
            self.conn.execute(
                "DELETE FROM drawings WHERE symbol=? AND tf=?",
                (symbol, tf)
            )

    # ---------------- company financials cache and external ids ----------------

    def fund_get(self, key, ttl):
        with self.lock:
            row = self.conn.execute("SELECT ts, data FROM fund_cache WHERE key=?", (key,)).fetchone()
        if not row or time.time() - row[0] > ttl:
            return None
        try:
            return pickle.loads(row[1])
        except Exception:
            return None

    def fund_put(self, key, value):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO fund_cache VALUES (?,?,?)",
                (key, time.time(), pickle.dumps(value, protocol=4)))

    def save_links(self, links):
        """links: {symbol: {argaam_id, argaam_market, starta_url}} - only given fields change."""
        with self.lock, self.conn:
            for symbol, fields in links.items():
                self.conn.execute("INSERT OR IGNORE INTO company_links (symbol) VALUES (?)", (symbol,))
                for column in ("argaam_id", "argaam_market", "starta_url"):
                    if fields.get(column) is not None:
                        self.conn.execute(
                            f"UPDATE company_links SET {column}=? WHERE symbol=?", (fields[column], symbol))

    def get_links(self, symbol):
        with self.lock:
            row = self.conn.execute(
                "SELECT argaam_id, argaam_market, starta_url FROM company_links WHERE symbol=?",
                (symbol,)).fetchone()
        return {"argaam_id": row[0], "argaam_market": row[1], "starta_url": row[2]} if row else {}

    # ---------------- price rectangles (candle High-Low box) ----------------

    @staticmethod
    def _rect_opacity(value):
        try:
            return max(0.05, min(1.0, float(value)))
        except (TypeError, ValueError):
            return 0.25

    def add_rect(self, symbol, tf, bar_date, color="#2962ff", opacity=0.25):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO price_rects (symbol, tf, bar_date, color, opacity) "
                "VALUES (?,?,?,?,?) ON CONFLICT(symbol, tf, bar_date) DO UPDATE SET "
                "color=excluded.color, opacity=excluded.opacity",
                (symbol, tf, bar_date, color, self._rect_opacity(opacity))
            )

    def load_rects(self, symbol, tf):
        with self.lock:
            return self.conn.execute(
                "SELECT id, bar_date, color, opacity FROM price_rects "
                "WHERE symbol=? AND tf=? ORDER BY id", (symbol, tf)
            ).fetchall()

    def update_rect(self, rect_id, color=None, opacity=None):
        with self.lock, self.conn:
            if color is not None:
                self.conn.execute(
                    "UPDATE price_rects SET color=? WHERE id=?", (color, rect_id))
            if opacity is not None:
                self.conn.execute(
                    "UPDATE price_rects SET opacity=? WHERE id=?",
                    (self._rect_opacity(opacity), rect_id))

    def update_all_rects(self, symbol, tf, color, opacity):
        with self.lock, self.conn:
            self.conn.execute(
                "UPDATE price_rects SET color=?, opacity=? WHERE symbol=? AND tf=?",
                (color, self._rect_opacity(opacity), symbol, tf))

    def delete_rect(self, rect_id):
        with self.lock, self.conn:
            self.conn.execute("DELETE FROM price_rects WHERE id=?", (rect_id,))

    def delete_last_rect(self, symbol, tf):
        with self.lock, self.conn:
            self.conn.execute(
                "DELETE FROM price_rects WHERE id = (SELECT MAX(id) FROM price_rects "
                "WHERE symbol=? AND tf=?)", (symbol, tf))

    def clear_rects(self, symbol, tf):
        with self.lock, self.conn:
            self.conn.execute(
                "DELETE FROM price_rects WHERE symbol=? AND tf=?", (symbol, tf))

    # ---------------- active / inactive stocks ----------------

    def update_status(self, symbol, df):
        last = None
        if df is not None and not df.empty:
            last = df.index[-1].strftime("%Y-%m-%d")
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO symbol_status VALUES (?,?,?,?)",
                (symbol, last, time.strftime("%Y-%m-%d"), 0 if last else 1)
            )

    @staticmethod
    def _always_active(symbol):
        return symbol.startswith("^") or symbol in METALS

    def is_inactive(self, symbol):
        if self._always_active(symbol):
            return False
        with self.lock:
            row = self.conn.execute(
                "SELECT last_bar, checked, nodata FROM symbol_status "
                "WHERE symbol=?",
                (symbol,)
            ).fetchone()
        return bool(row) and inactive_status(*row)

    def inactive_symbols(self, market):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, last_bar, checked, nodata FROM symbol_status"
            ).fetchall()
        return {
            symbol
            for symbol, last_bar, checked, nodata in rows
            if market_of(symbol) == market
            and not self._always_active(symbol)
            and inactive_status(last_bar, checked, nodata)
        }

    # ---------------- settings / versions ----------------

    def get_setting(self, key, default=None):
        with self.lock:
            row = self.conn.execute(
                "SELECT value FROM settings WHERE key=?", (key,)
            ).fetchone()
        if not row:
            return default
        try:
            value = json.loads(row[0])
        except (ValueError, TypeError):
            return default
        return default if value is None else value

    def set_setting(self, key, value):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO settings VALUES (?,?)",
                (key, json.dumps(value))
            )

    def migrate_once(self):
        if self.get_setting("status_reset_v2", False):
            return
        with self.lock, self.conn:
            self.conn.execute("DELETE FROM symbol_status WHERE nodata=1")
        self.set_setting("status_reset_v2", True)

    def bump_version(self):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO settings VALUES ('data_version', '1') "
                "ON CONFLICT(key) DO UPDATE SET "
                "value = CAST(value AS INTEGER) + 1"
            )

    def data_version(self):
        with self.lock:
            version = self.conn.execute(
                "SELECT value FROM settings WHERE key='data_version'"
            ).fetchone()
            alert = self.conn.execute("SELECT MAX(id) FROM alerts").fetchone()
        return (int(version[0]) if version else 0, alert[0] or 0)

    def selected_us_indices(self):
        chosen = self.get_setting("us_indices", list(US_INDEX_LABELS))
        return [x for x in US_INDEX_LABELS if x in chosen]

    # ---------------- English names / company lists ----------------

    def save_english_names(self, names):
        now = time.strftime("%Y-%m-%d %H:%M")
        rows = [(s, n, now, n) for s, n in names.items()]
        with self.lock, self.conn:
            self.conn.executemany(
                "INSERT INTO companies (symbol, name, updated, name_en) "
                "VALUES (?,?,?,?) "
                "ON CONFLICT(symbol) DO UPDATE SET name_en = excluded.name_en",
                rows
            )

    def load_english_names(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, name_en FROM companies WHERE name_en IS NOT NULL"
            ).fetchall()
        return {s: n for s, n in rows}

    def member_map(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, index_name FROM index_members"
            ).fetchall()
        out = {}
        for symbol, label in rows:
            out.setdefault(symbol, []).append(label)
        return out

    def company_list(self, market):
        companies, _ = stored_company_list(self, market)
        if not companies and market == "Saudi":
            companies = {**INDICES.get(market, {}), **SAUDI_FALLBACK}
        if not companies and market == "Egypt":
            companies = {**INDICES.get(market, {}), **EGYPT_FALLBACK}
        if not companies and market == "USA":
            companies = {**INDICES.get(market, {}), **US_DOW_FALLBACK}
        indices = dict(INDICES.get(market, {}))
        rest = {s: n for s, n in sorted(companies.items()) if s not in indices}
        return {**indices, **rest}

    # ---------------- newest prices ----------------

    def last_dates(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, MAX(date) FROM prices GROUP BY symbol"
            ).fetchall()
        return {s: d for s, d in rows if d}

    def latest_prices(self, days=25):
        cutoff = (
            pd.Timestamp.now().normalize() - pd.Timedelta(days=days)
        ).strftime("%Y-%m-%d")
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, date, close FROM prices "
                "WHERE date >= ? ORDER BY symbol, date",
                (cutoff,)
            ).fetchall()
        out = {}
        for symbol, date, close in rows:
            old = out.get(symbol)
            out[symbol] = (date, close, old[1] if old else None)
        return out

    # ---------------- signals and alerts ----------------

    def save_signals(self, rows):
        if not rows:
            return
        with self.lock, self.conn:
            self.conn.executemany(
                "INSERT OR REPLACE INTO signals VALUES (?,?,?,?,?,?,?,?,?,?)",
                rows
            )

    def load_signals(self, market=None):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, tf, bar_date, price, chg, buy, sell, "
                "buy_prob, sell_prob, updated FROM signals"
            ).fetchall()
        return [r for r in rows if market is None or market_of(r[0]) == market]

    def signal_count(self, market):
        return len({r[0] for r in self.load_signals(market)})

    def add_alerts(self, rows, seen=False):
        added = []
        flag = 1 if seen else 0
        with self.lock, self.conn:
            for r in rows:
                cursor = self.conn.execute(
                    "INSERT OR IGNORE INTO alerts "
                    "(ts, market, symbol, tf, kind, bar_date, price, prob, seen, sent) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?)",
                    tuple(r) + (flag, flag)
                )
                if cursor.rowcount == 1:
                    added.append({
                        "id": cursor.lastrowid,
                        "ts": r[0],
                        "market": r[1],
                        "symbol": r[2],
                        "tf": r[3],
                        "kind": r[4],
                        "bar_date": r[5],
                        "price": r[6],
                        "prob": r[7],
                    })
        return added

    @staticmethod
    def _alert_dict(row):
        keys = ("id", "ts", "market", "symbol", "tf", "kind", "bar_date",
                "price", "prob", "seen", "sent")
        return dict(zip(keys, row))

    def recent_alerts(self, limit=300, market=None, only_unseen=False):
        sql = (
            "SELECT id, ts, market, symbol, tf, kind, bar_date, price, prob, "
            "seen, sent FROM alerts"
        )
        where, args = [], []
        if market:
            where.append("market=?")
            args.append(market)
        if only_unseen:
            where.append("seen=0")
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        with self.lock:
            rows = self.conn.execute(sql, args).fetchall()
        return [self._alert_dict(r) for r in rows]

    def alerts_after(self, last_id):
        with self.lock:
            rows = self.conn.execute(
                "SELECT id, ts, market, symbol, tf, kind, bar_date, price, prob, "
                "seen, sent FROM alerts WHERE id > ? AND seen = 0 ORDER BY id",
                (last_id,)
            ).fetchall()
        return [self._alert_dict(r) for r in rows]

    def mark_alerts_seen(self, ids=None):
        with self.lock, self.conn:
            if ids is None:
                self.conn.execute("UPDATE alerts SET seen=1")
            else:
                self.conn.executemany(
                    "UPDATE alerts SET seen=1 WHERE id=?", [(i,) for i in ids]
                )

    def unseen_count(self, market=None):
        with self.lock:
            if market:
                return self.conn.execute(
                    "SELECT COUNT(*) FROM alerts WHERE seen=0 AND market=?",
                    (market,)
                ).fetchone()[0]
            return self.conn.execute(
                "SELECT COUNT(*) FROM alerts WHERE seen=0"
            ).fetchone()[0]

    def unsent_alerts(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT id, ts, market, symbol, tf, kind, bar_date, price, prob, "
                "seen, sent FROM alerts WHERE sent=0 ORDER BY id"
            ).fetchall()
        return [self._alert_dict(r) for r in rows]

    def mark_alerts_sent(self, ids):
        with self.lock, self.conn:
            self.conn.executemany(
                "UPDATE alerts SET sent=1 WHERE id=?", [(i,) for i in ids]
            )

    # ---------------- intraday (30 minute) bars ----------------

    def save_bars(self, symbol, df):
        if df is None or df.empty:
            return
        rows = list(zip(
            [symbol] * len(df),
            df.index.strftime("%Y-%m-%d %H:%M:%S").tolist(),
            df["Open"].astype(float).tolist(),
            df["High"].astype(float).tolist(),
            df["Low"].astype(float).tolist(),
            df["Close"].astype(float).tolist(),
            df["Volume"].astype(float).tolist(),
        ))
        with self.lock, self.conn:
            self.conn.executemany(
                "INSERT OR REPLACE INTO bars30 VALUES (?,?,?,?,?,?,?)", rows
            )

    def load_bars(self, symbol, days=None):
        sql = (
            "SELECT ts, open, high, low, close, volume FROM bars30 WHERE symbol=?"
        )
        args = [symbol]
        if days:
            sql += " AND ts >= ?"
            args.append(
                (pd.Timestamp.now() - pd.Timedelta(days=days)).strftime("%Y-%m-%d")
            )
        with self.lock:
            rows = self.conn.execute(sql + " ORDER BY ts", args).fetchall()
        if not rows:
            return pd.DataFrame(columns=ALL_COLS)
        df = pd.DataFrame(rows, columns=["ts"] + ALL_COLS)
        df.index = pd.to_datetime(df.pop("ts"))
        return df

    def bars_status(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT symbol, COUNT(*), MAX(ts) FROM bars30 GROUP BY symbol"
            ).fetchall()
        return {s: (n, t) for s, n, t in rows}

    def prune_bars(self, keep_days=400):
        cutoff = (
            pd.Timestamp.now() - pd.Timedelta(days=keep_days)
        ).strftime("%Y-%m-%d")
        with self.lock, self.conn:
            self.conn.execute("DELETE FROM bars30 WHERE ts < ?", (cutoff,))

    # ---------------- AI models ----------------

    def save_model(self, bundle, market):
        blob = pickle.dumps(
            bundle,
            protocol=pickle.HIGHEST_PROTOCOL
        )
        metrics = json.dumps(bundle.get("summary", {}))
        with self.lock, self.conn:
            cursor = self.conn.execute(
                "INSERT INTO models "
                "(trained, horizon, n_samples, metrics, blob, market) "
                "VALUES (?,?,?,?,?,?)",
                (
                    bundle["trained"],
                    bundle["horizon"],
                    bundle.get("n_samples", 0),
                    metrics,
                    blob,
                    market
                )
            )
            model_id = cursor.lastrowid
            self.conn.execute(
                "DELETE FROM models WHERE market=? AND id NOT IN "
                "(SELECT id FROM models WHERE market=? "
                "ORDER BY id DESC LIMIT 5)",
                (market, market)
            )
        return model_id

    def load_latest_model(self, market):
        with self.lock:
            row = self.conn.execute(
                "SELECT id, blob FROM models WHERE market=? "
                "ORDER BY id DESC LIMIT 1",
                (market,)
            ).fetchone()
        if not row:
            return None
        try:
            bundle = pickle.loads(row[1])
            bundle["id"] = row[0]
            bundle["market"] = market
            return bundle
        except Exception:
            traceback.print_exc()
            return None

    def latest_model_id(self, market):
        with self.lock:
            row = self.conn.execute(
                "SELECT MAX(id) FROM models WHERE market=?",
                (market,)
            ).fetchone()
        return row[0] if row and row[0] else None

    # ---------------- prediction log ----------------

    def log_predictions(self, rows):
        if not rows:
            return
        now = time.strftime("%Y-%m-%d %H:%M")
        with self.lock, self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO predictions "
                "(model_id, symbol, tf, direction, bar_date, prob, horizon, logged) "
                "VALUES (?,?,?,?,?,?,?,?)",
                [tuple(r) + (now,) for r in rows]
            )

    def unresolved_predictions(self):
        with self.lock:
            return self.conn.execute(
                "SELECT id, symbol, tf, direction, bar_date, horizon "
                "FROM predictions WHERE hit IS NULL"
            ).fetchall()

    def set_outcomes(self, updates):
        if not updates:
            return
        with self.lock, self.conn:
            self.conn.executemany(
                "UPDATE predictions SET fwd=?, hit=? WHERE id=?",
                updates
            )

    def live_record(self, model_id, threshold):
        if model_id is None:
            return {}, 0
        sql = (
            "SELECT tf, direction, COUNT(*), AVG(hit), AVG(fwd) "
            "FROM predictions WHERE model_id=? AND hit IS NOT NULL {} "
            "GROUP BY tf, direction"
        )
        with self.lock:
            all_rows = self.conn.execute(
                sql.format(""),
                (model_id,)
            ).fetchall()
            kept_rows = self.conn.execute(
                sql.format("AND prob >= ?"),
                (model_id, threshold)
            ).fetchall()
            pending = self.conn.execute(
                "SELECT COUNT(*) FROM predictions "
                "WHERE model_id=? AND hit IS NULL",
                (model_id,)
            ).fetchone()[0]

        out = {}
        for tf, d, n, hit, avg in all_rows:
            out[(tf, d)] = {
                "n_all": n,
                "hit_all": hit * 100,
                "n": 0,
                "hit": 0.0,
                "avg": 0.0,
            }
        for tf, d, n, hit, avg in kept_rows:
            if (tf, d) in out:
                out[(tf, d)].update(
                    n=n,
                    hit=hit * 100,
                    avg=avg * 100
                )
        return out, pending


# ============================================================
# COMPANY LISTS
# ============================================================

ARGAAM_MARKET_PAGES = ("", "/14")   # "" = Tadawul main market, "/14" = Nomu parallel market
SAUDI_NAME_NOTE = re.compile(
    r"\s*(?:الشركات التي لديها خسائر|Companies (?:that have|with) accumulated losses).*$", re.S)


def make_soup(markup):
    """lxml is several times faster than html.parser; fall back when it is missing."""
    try:
        return BeautifulSoup(markup, "lxml")
    except Exception:
        return BeautifulSoup(markup, "html.parser")


ARGAAM_IDS = {}      # filled while the Argaam pages are parsed: SYMBOL -> (company id, market id)
STARTA_URLS = {}     # filled while the Egyptian page is parsed: SYMBOL -> company page url


def _argaam_rows(soup):
    found = {}
    for row in soup.find_all("tr"):
        cells = row.find_all(["td", "th"])
        ticker, ticker_at = None, -1
        for at, cell in enumerate(cells):
            text = cell.get_text(strip=True).translate(ARABIC_DIGITS)
            if re.fullmatch(r"\d{4}", text):
                ticker, ticker_at = text, at
                break
        if ticker is None:
            continue

        name = None
        for link in row.find_all("a"):
            text = link.get_text(" ", strip=True)
            if text and not text.replace(",", "").replace(".", "").isdigit() and len(text) > 1:
                name = text
                break
        if not name:   # the name is plain text in the cell after the ticker
            for cell in cells[ticker_at + 1:ticker_at + 3]:
                text = cell.get_text(" ", strip=True)
                if text and re.search(r"[^\W\d_]", text):
                    name = text
                    break
        if name:
            name = SAUDI_NAME_NOTE.sub("", name).strip()
        if name:
            found[ticker + ".SR"] = name
            for link in row.find_all("a", href=True):
                ids = re.search(r"marketid/(\d+)/companyid/(\d+)", link["href"])
                if ids:
                    ARGAAM_IDS[ticker + ".SR"] = (int(ids.group(2)), int(ids.group(1)))
                    break
    return found


def get_saudi_companies_yahoo():
    """Fallback Saudi company directory (Tadawul + Nomu) via Yahoo Finance Screener API."""
    query = yf.EquityQuery("eq", ["exchange", "SAU"])
    companies = {}
    offset = 0
    page_size = 250
    while offset < 2000:
        result = yf.screen(query, offset=offset, size=page_size)
        quotes = (result or {}).get("quotes") or []
        if not quotes:
            break
        for q in quotes:
            symbol = str(q.get("symbol") or "").strip().upper()
            if not re.fullmatch(r"\d{4}\.SR", symbol):
                continue
            name = (
                q.get("longName")
                or q.get("shortName")
                or q.get("displayName")
                or ""
            )
            name = SAUDI_NAME_NOTE.sub("", str(name)).strip()
            if name:
                companies[symbol] = name
        total = int((result or {}).get("total") or 0)
        offset += len(quotes)
        if len(quotes) < page_size or (total and offset >= total):
            break
    if len(companies) < 50:
        raise ValueError(f"only {len(companies)} Saudi companies found via Yahoo Finance")
    return dict(sorted(companies.items()))


def get_saudi_companies(url=ARGAAM_URL):
    """Main market AND the Nomu parallel market (Argaam primary, Yahoo Screener fallback)."""
    headers = {"User-Agent": "Mozilla/5.0"}
    companies, problems = {}, []
    try:
        for suffix in ARGAAM_MARKET_PAGES:
            try:
                response = requests.get(url + suffix, headers=headers, timeout=20)
                response.raise_for_status()
                companies.update(_argaam_rows(make_soup(response.text)))
            except Exception as error:
                if suffix == "":
                    raise
                problems.append(f"{suffix}: {error}")
        if problems:
            print("[saudi] some market pages could not be read: " + "; ".join(problems), flush=True)
        if len(companies) >= 50:
            return dict(sorted(companies.items()))
        raise ValueError(f"only {len(companies)} Saudi companies found")
    except Exception as argaam_error:
        print(f"[saudi] Argaam unavailable ({argaam_error}) - using Yahoo Finance directory", flush=True)
        return get_saudi_companies_yahoo()


US_JUNK_NAMES = re.compile(
    r"warrant|\brights?\b|preferred|\bnotes?\b|debenture|\bunits?,? each|\bunit\b",
    re.I
)
US_TICKER = re.compile(r"[A-Z]{1,5}(?:[.\-][A-Z])?")


def get_us_listed_companies():
    headers = {"User-Agent": "Mozilla/5.0"}
    companies = {}
    sources = (
        (NASDAQ_LISTED_URL, "Symbol"),
        (OTHER_LISTED_URL, "ACT Symbol"),
    )

    for url, symbol_column in sources:
        response = requests.get(url, headers=headers, timeout=30)
        response.raise_for_status()
        lines = response.text.splitlines()
        if not lines:
            continue
        header = lines[0].split("|")
        index = {name: i for i, name in enumerate(header)}
        if symbol_column not in index or "Security Name" not in index:
            raise ValueError(f"unexpected format of {url}")

        for line in lines[1:]:
            if line.startswith("File Creation Time"):
                continue
            parts = line.split("|")
            if len(parts) < len(header):
                continue
            symbol = parts[index[symbol_column]].strip()
            name = parts[index["Security Name"]].strip()
            if not symbol:
                continue
            if "Test Issue" in index and parts[index["Test Issue"]].strip() == "Y":
                continue
            if (
                not US_INCLUDE_ETFS
                and "ETF" in index
                and parts[index["ETF"]].strip() == "Y"
            ):
                continue
            if not US_TICKER.fullmatch(symbol):
                continue
            if US_JUNK_NAMES.search(name):
                continue
            companies[symbol.replace(".", "-")] = name

    if len(companies) < 500:
        raise ValueError("the US symbol directory looks incomplete")
    return dict(sorted(companies.items()))


def _wiki_constituents(url):
    headers = {"User-Agent": "Mozilla/5.0 (ChartViewer; personal use)"}
    response = requests.get(url, headers=headers, timeout=30)
    response.raise_for_status()
    soup = make_soup(response.text)
    tables = (
        soup.find_all("table", id="constituents")
        or soup.find_all("table", class_="wikitable")
    )
    found = {}

    for table in tables:
        rows = table.find_all("tr")
        if len(rows) < 10:
            continue
        header = [
            c.get_text(" ", strip=True).lower()
            for c in rows[0].find_all(["th", "td"])
        ]
        ticker_col = next(
            (i for i, h in enumerate(header) if h.startswith(("symbol", "ticker"))),
            None
        )
        name_col = next(
            (i for i, h in enumerate(header)
             if h.startswith(("security", "company", "name"))),
            None
        )
        if ticker_col is None:
            continue

        for row in rows[1:]:
            cells = [
                c.get_text(" ", strip=True)
                for c in row.find_all(["td", "th"])
            ]
            if len(cells) <= ticker_col:
                continue
            raw = re.sub(r"\[.*?\]", "", cells[ticker_col]).strip()
            if not raw:
                continue
            ticker = re.split(r"[\s:]+", raw)[-1].upper()
            if not US_TICKER.fullmatch(ticker):
                continue
            name = ""
            if name_col is not None and len(cells) > name_col:
                name = re.sub(r"\[.*?\]", "", cells[name_col]).strip()
            found[ticker.replace(".", "-")] = name or ticker

        if found:
            break

    return found


def get_us_index_members():
    sources = (
        ("S&P 500", SP500_URL),
        ("Dow Jones 30", DOW_URL),
        ("Nasdaq 100", NASDAQ100_URL),
    )
    companies = {}
    members = {}
    errors = []

    for label, url in sources:
        try:
            found = _wiki_constituents(url)
        except Exception as error:
            errors.append(f"{label}: {error}")
            continue
        if not found:
            errors.append(f"{label}: no member table found")
            continue
        members[label] = set(found)
        for symbol, name in found.items():
            companies.setdefault(symbol, name)

    if len(companies) < US_MIN_COMPANIES:
        raise ValueError(
            "the index member lists look incomplete ("
            + "; ".join(errors or ["too few companies"])
            + ")"
        )
    return dict(sorted(companies.items())), members


def get_us_companies():
    if US_ALL_LISTED:
        return get_us_listed_companies()
    return get_us_index_members()[0]


EGYPT_NOT_CODES = {
    "EGP", "USD", "SAR", "EUR", "TOTAL", "SECTOR", "SECTORS", "VOLUME",
    "PRICE", "CHANGE", "HIGH", "LOW", "OPEN", "CLOSE", "LAST", "BUY",
    "SELL", "NAME", "CODE", "VALUE", "MORE", "HOME", "LOGIN", "NEWS",
    "MENU", "BANKS", "ALL",
}
EGYPT_CODE = re.compile(r"^[A-Z]{3,6}(?:\.CA)?$")
EGYPT_LINK_CODE = re.compile(
    r"(?:symbol|code|ticker|sym|stock|reuters)=([A-Za-z]{3,6})",
    re.I
)


def _egypt_rows(soup):
    found = {}
    for row in soup.find_all("tr"):
        cells = [
            c.get_text(" ", strip=True)
            for c in row.find_all(["td", "th"])
        ]
        code = None
        for link in row.find_all("a", href=True):
            match = EGYPT_LINK_CODE.search(link["href"])
            if match and match.group(1).upper() not in EGYPT_NOT_CODES:
                code = match.group(1).upper()
                break
        if code is None:
            for text in cells:
                if EGYPT_CODE.match(text):
                    candidate = text.split(".")[0]
                    if candidate not in EGYPT_NOT_CODES:
                        code = candidate
                        break
        if code is None:
            continue

        name = None
        for link in row.find_all("a"):
            text = link.get_text(" ", strip=True)
            if (
                len(text) > 2
                and text.upper() != code
                and not text.replace(".", "").replace(",", "").isdigit()
            ):
                name = text
                break
        if name is None:
            texts = [
                t for t in cells
                if len(t) > 2
                and t.upper() != code
                and any(ch.isalpha() for ch in t)
            ]
            name = max(texts, key=len) if texts else code
        found[code + ".CA"] = name

    return found


def _egypt_postback_pass(session, soup, headers, found):
    def hidden_fields(page):
        return {
            i.get("name"): i.get("value", "")
            for i in page.find_all("input", type="hidden")
            if i.get("name")
        }

    targets = []
    for link in soup.find_all("a", href=True):
        match = re.search(r"__doPostBack\('([^']+)'", link["href"])
        if match and match.group(1) not in targets:
            targets.append(match.group(1))

    hidden = hidden_fields(soup)
    for target in targets[:60]:
        data = dict(hidden)
        data["__EVENTTARGET"] = target
        data["__EVENTARGUMENT"] = ""
        response = session.post(EGYPT_URL, data=data, headers=headers, timeout=30)
        if not response.ok:
            continue
        page = make_soup(response.text)
        found.update(_egypt_rows(page))
        hidden = hidden_fields(page) or hidden


EGYPT_SYMBOL_HREF = re.compile(r"/symbol/([A-Za-z]{2,6})(?:[-/?#]|$)")


def _startamarkets_rows(soup):
    """{CODE.CA: arabic name} from one page of startamarkets.com/ar/companies."""
    found = {}
    for row in soup.find_all("tr"):
        code, name = None, None
        for link in row.find_all("a", href=True):
            match = EGYPT_SYMBOL_HREF.search(link["href"])
            if not match:
                continue
            candidate = match.group(1).upper()
            text = link.get_text(" ", strip=True)
            code = code or candidate
            if candidate == code and text and text.upper() != code and len(text) > 1:
                name = name or text
        if not code or code in EGYPT_NOT_CODES:
            continue
        if not name:
            continue
        # the same company is also listed in US dollars: tell the two lines apart
        if "USD" in row.get_text(" ", strip=True):
            name = f"{name} (USD)"
        found[code + ".CA"] = name
        for link in row.find_all("a", href=True):
            if EGYPT_SYMBOL_HREF.search(link["href"]):
                STARTA_URLS[code + ".CA"] = link["href"]
                break
    return found


def get_egypt_companies_ar():
    """All EGX companies with their ARABIC names (https://startamarkets.com/ar/companies)."""
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept-Language": "ar,en;q=0.8",
    }
    session = requests.Session()
    response = session.get(EGYPT_URL_AR, headers=headers, timeout=30)
    response.raise_for_status()
    response.encoding = "utf-8"
    soup = make_soup(response.text)
    found = _startamarkets_rows(soup)

    stated = re.search(r"(\d{2,4})\s*شركة", soup.get_text(" ", strip=True))
    total = int(stated.group(1)) if stated else 0
    page = 2
    while total and len(found) < total * 0.9 and page <= 12:
        extra = session.get(EGYPT_URL_AR, params={"page": page}, headers=headers, timeout=30)
        if not extra.ok:
            break
        extra.encoding = "utf-8"
        more = _startamarkets_rows(make_soup(extra.text))
        if not set(more) - set(found):
            break
        found.update(more)
        page += 1

    if len(found) < 20:
        raise ValueError(f"only {len(found)} companies found on {EGYPT_URL_AR}")
    return dict(sorted(found.items()))


def get_egypt_companies():
    try:
        return get_egypt_companies_ar()
    except Exception:
        print("[egypt] startamarkets.com could not be read - using the old source", flush=True)
        traceback.print_exc()
    return get_egypt_companies_legacy()


def get_egypt_companies_legacy():
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept-Language": "en-US,en;q=0.9,ar;q=0.8",
    }
    session = requests.Session()
    response = session.get(EGYPT_URL, headers=headers, timeout=30)
    response.raise_for_status()
    soup = make_soup(response.text)
    found = _egypt_rows(soup)

    if len(found) < 15:
        try:
            _egypt_postback_pass(session, soup, headers, found)
        except Exception:
            traceback.print_exc()

    if len(found) < 5:
        try:
            with open(
                os.path.join(BASE_DIR, "egypt_page_debug.html"),
                "w",
                encoding="utf-8"
            ) as fh:
                fh.write(response.text)
        except OSError:
            pass
        raise ValueError(
            "no company codes found on the Egyptian page "
            "(saved as egypt_page_debug.html)"
        )

    return dict(sorted(found.items()))


# ============================================================
# DATA NORMALIZATION & DOWNLOADS
# ============================================================

def _normalize(df):
    if df is None or df.empty:
        return pd.DataFrame(columns=ALL_COLS)
    df = df.copy()
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = [
            col[0] if isinstance(col, tuple) else col
            for col in df.columns
        ]
    df = df.loc[:, ~df.columns.duplicated()]
    for col in ALL_COLS:
        if col not in df.columns:
            df[col] = np.nan
    df = df[ALL_COLS].copy()
    index = pd.to_datetime(df.index)
    if index.tz is not None:
        index = index.tz_localize(None)
    df.index = index.normalize()
    df = df[~df.index.duplicated(keep="last")].sort_index()
    return df


def clean_dataframe(df):
    if df is None or df.empty:
        return pd.DataFrame(columns=ALL_COLS)
    df = df.copy()
    for col in ALL_COLS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.replace([np.inf, -np.inf], np.nan)
    df["Volume"] = df["Volume"].fillna(0)
    df = df.dropna(subset=PRICE_COLS)
    df = df[(df[PRICE_COLS] > 0).all(axis=1)]
    df = df[df["High"] >= df["Low"]]
    df = df[df["High"] >= df[["Open", "Close"]].max(axis=1) - 1e-9]
    df = df[df["Low"] <= df[["Open", "Close"]].min(axis=1) + 1e-9]
    return df.sort_index()


YF_BLOCK = {"until": 0.0}


def _rate_limited(error):
    text = (type(error).__name__ + " " + str(error)).lower()
    return any(w in text for w in ("too many requests", "rate limit", "ratelimit", "429"))


def _yahoo_wait():
    """All download threads pause together while Yahoo is rate-limiting us."""
    delay = YF_BLOCK["until"] - time.time()
    if delay > 0:
        time.sleep(min(delay, 90))


def _fetch_hourly_daily_fallback(ticker, symbol, start=None):
    """Fallback for Yahoo indices (e.g. ^TASI.SR) whose 1d endpoint returns only 1 bar
    while 1h history carries ~730 trading days."""
    period = "730d"
    if start is not None:
        try:
            days = max(5, (pd.Timestamp.now().normalize() - pd.Timestamp(start)).days + 5)
            if days <= 28:
                period = "1mo"
            elif days <= 85:
                period = "3mo"
        except Exception:
            period = "730d"
    raw_1h = ticker.history(period=period, interval="1h", auto_adjust=False, actions=False)
    if raw_1h is None or raw_1h.empty:
        return pd.DataFrame(columns=ALL_COLS)
    df_1h = raw_1h.copy()
    if isinstance(df_1h.columns, pd.MultiIndex):
        df_1h.columns = [c[0] if isinstance(c, tuple) else c for c in df_1h.columns]
    df_1h = df_1h.loc[:, ~df_1h.columns.duplicated()]
    for col in ALL_COLS:
        if col not in df_1h.columns:
            df_1h[col] = np.nan
    df_1h = df_1h[ALL_COLS].copy()
    idx = pd.to_datetime(df_1h.index)
    if idx.tz is not None:
        tz_name = MARKET_TZ.get(market_of(symbol), "UTC")
        try:
            idx = idx.tz_convert(tz_name).tz_localize(None)
        except Exception:
            idx = idx.tz_localize(None)
    df_1h.index = idx
    df_1h = df_1h[~df_1h.index.duplicated(keep="last")].sort_index()
    for col in ALL_COLS:
        df_1h[col] = pd.to_numeric(df_1h[col], errors="coerce")
    daily = df_1h.resample("1D").agg(AGG).dropna(subset=PRICE_COLS)
    daily = clean_dataframe(_normalize(daily))
    if start is not None and not daily.empty:
        daily = daily[daily.index >= pd.Timestamp(start).normalize()]
    return daily


def fetch_history(symbol, start=None):
    last_error = None
    for attempt in range(1, MAX_RETRIES + 1):
        _yahoo_wait()
        try:
            ticker = yf.Ticker(symbol)
            options = dict(interval="1d", auto_adjust=False, actions=False)
            raw = ticker.history(start=start, **options) if start else ticker.history(period="max", **options)
            df = _normalize(raw)
            if symbol.startswith("^") and ((not start and len(df) < 5) or (start and len(df) <= 1)):
                try:
                    alt = _fetch_hourly_daily_fallback(ticker, symbol, start=start)
                    if len(alt) > len(df):
                        return alt
                except Exception:
                    pass
            if df.empty and not start and attempt < MAX_RETRIES:
                # Yahoo often answers a throttled request with an empty table
                # instead of an error: never treat that as "no history" at once.
                YF_BLOCK["until"] = max(YF_BLOCK["until"], time.time() + 3 * attempt)
                last_error = "empty answer"
                continue
            if not df.empty:
                last_date = df.index[-1]
                if df.loc[last_date, PRICE_COLS].isna().any():
                    recent = _normalize(ticker.history(period="5d", **options))
                    if last_date in recent.index:
                        fresh = recent.loc[last_date]
                        if not fresh[PRICE_COLS].isna().any():
                            df.loc[last_date, ALL_COLS] = fresh[ALL_COLS].values
            return clean_dataframe(df)
        except Exception as exc:
            last_error = exc
            if _rate_limited(exc):
                YF_BLOCK["until"] = max(YF_BLOCK["until"], time.time() + 20 * attempt)
            if attempt < MAX_RETRIES:
                time.sleep(1.5 * attempt)
    raise RuntimeError(f"Could not download {symbol}: {last_error}")


def fetch_histories_batch(symbols, chunk=40):
    """One Yahoo request per `chunk` tickers instead of one per ticker. {symbol: DataFrame}"""
    out = {}
    symbols = list(symbols)
    for i in range(0, len(symbols), chunk):
        part = symbols[i:i + chunk]
        _yahoo_wait()
        try:
            raw = yf.download(
                part, period="max", interval="1d", auto_adjust=False, actions=False,
                group_by="ticker", threads=True, progress=False,
            )
        except Exception as exc:
            if _rate_limited(exc):
                YF_BLOCK["until"] = max(YF_BLOCK["until"], time.time() + 30)
            continue
        if raw is None or raw.empty:
            continue
        for sym in part:
            try:
                if isinstance(raw.columns, pd.MultiIndex):
                    if sym not in raw.columns.get_level_values(0):
                        continue
                    frame = raw[sym]
                else:
                    frame = raw if len(part) == 1 else None
                if frame is None:
                    continue
                cleaned = clean_dataframe(_normalize(frame.dropna(how="all")))
                if sym.startswith("^") and len(cleaned) < 5:
                    continue
                if not cleaned.empty:
                    out[sym] = cleaned
            except Exception:
                continue
    return out


def get_history(db, symbol, prefetched=None):
    last = db.last_price_date(symbol)
    if last is not None and symbol.startswith("^") and db.symbol_price_count(symbol) < 30:
        last = None
    start = None
    if last is not None:
        start = (pd.Timestamp(last) - pd.Timedelta(days=10)).strftime("%Y-%m-%d")

    downloaded = False
    try:
        fresh = None
        if last is None and prefetched and symbol in prefetched:
            fresh = prefetched[symbol]
        if fresh is None:
            fresh = fetch_history(symbol, start=start)
        downloaded = True
        if last is not None and not fresh.empty:
            stored = db.load_prices(symbol)
            overlap = stored.index.intersection(fresh.index)[:-2]
            if len(overlap) >= 2:
                ratio = fresh.loc[overlap, "Close"] / stored.loc[overlap, "Close"]
                if ((ratio - 1).abs() > 0.01).any():
                    full = fetch_history(symbol)
                    db.replace_prices(symbol, full)
                    df = db.load_prices(symbol)
                    db.clear_history_failure(symbol)
                    db.update_status(symbol, df)
                    return df
        db.save_prices(symbol, fresh)
    except Exception as exc:
        db.note_history_failure(symbol, exc)
        if last is None:
            raise

    df = db.load_prices(symbol)
    if downloaded:
        if df.empty:
            # a company is declared inactive only after repeated empty answers
            if db.note_history_failure(symbol, "no data returned") >= 3:
                db.update_status(symbol, df)
        else:
            db.clear_history_failure(symbol)
            db.update_status(symbol, df)
    return df


def _num(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def fetch_quote(symbol):
    price = None
    pe = None
    ticker = yf.Ticker(symbol)
    try:
        info = ticker.info or {}
        price = _num(
            info.get("currentPrice")
            or info.get("regularMarketPrice")
            or info.get("previousClose")
        )
        pe = _num(info.get("trailingPE"))
    except Exception:
        pass

    if price is None:
        try:
            price = _num(ticker.fast_info["lastPrice"])
        except Exception:
            pass
    return price, pe


def fetch_quotes_batch(symbols):
    out = {}
    if not symbols:
        return out
    try:
        raw = yf.download(
            list(symbols),
            period="5d",
            interval="1d",
            auto_adjust=False,
            progress=False,
            group_by="column",
            threads=True
        )
    except Exception:
        return out

    if raw is None or raw.empty:
        return out

    if isinstance(raw.columns, pd.MultiIndex):
        close = raw["Close"]
    else:
        close = raw[["Close"]].rename(columns={"Close": symbols[0]})

    for symbol in close.columns:
        series = close[symbol].dropna()
        if len(series):
            out[str(symbol)] = (float(series.iloc[-1]), None)
    return out


# ============================================================
# BUY / SELL SIGNALS & BACKTESTING
# ============================================================

def stop_signal(df):
    close = df["Close"]
    low = df["Low"]
    return (close > low.shift(1)) & (close.shift(1) < low.shift(2))


def exit_signal(df):
    close = df["Close"]
    high = df["High"]
    return (close < high.shift(1)) & (close.shift(1) > high.shift(2))


def signal_score(data, signal, horizon, direction):
    close = data["Close"]
    forward_move = close.shift(-horizon) / close - 1
    valid = forward_move.notna()
    selected = signal.astype(bool) & valid
    count = int(selected.sum())
    all_moves = forward_move[valid] * direction
    base = float((all_moves > 0).mean() * 100) if len(all_moves) else 0.0

    if count == 0:
        return {"n": 0, "hit": 0.0, "avg": 0.0, "base": base}

    moves = forward_move[selected] * direction
    return {
        "n": count,
        "hit": float((moves > 0).mean() * 100),
        "avg": float(moves.mean() * 100),
        "base": base,
    }


def week_rule(index):
    if len(index) == 0:
        return "W-THU"
    friday_share = float((index.dayofweek == 4).mean())
    return "W-FRI" if friday_share > 0.15 else "W-THU"


def resample_ohlc(df, timeframe):
    if timeframe in ("Daily", INTRADAY_TF):
        return df.copy()
    if df is None or df.empty:
        return pd.DataFrame(columns=ALL_COLS)
    if timeframe == "Weekly":
        rule = week_rule(df.index)
    elif timeframe == "Monthly":
        rule = "ME"
        try:
            return df.resample(rule).agg(AGG).dropna(subset=PRICE_COLS)
        except ValueError:
            rule = "M"
    else:
        return df.copy()

    try:
        return df.resample(rule).agg(AGG).dropna(subset=PRICE_COLS)
    except Exception:
        return pd.DataFrame(columns=ALL_COLS)


def resample_last(series, timeframe):
    if timeframe in ("Daily", INTRADAY_TF):
        return series
    rule = week_rule(series.index) if timeframe == "Weekly" else "ME"
    try:
        return series.resample(rule).last().dropna()
    except ValueError:
        return series.resample("M").last().dropna()


def last_bar_signal(df, timeframe):
    data = resample_ohlc(df, timeframe)
    if len(data) < 3:
        return False
    return bool(stop_signal(data).iloc[-1])


# ============================================================
# AI CONFIGURATION & FEATURES
# ============================================================

BAR_DAYS = {"Daily": 1, "Weekly": 7, "Monthly": 31, "30m": 0.06}
MIN_SAMPLES = 300
FOLD_EDGES = (0.40, 0.55, 0.70, 0.85, 1.00)

FEATURES = [
    "ret1", "ret2", "ret5", "ret10", "ret20", "ret60",
    "body", "upper_wick", "lower_wick", "close_pos",
    "range_atr", "atr_pct", "atr_ratio",
    "rsi", "rsi_slope", "macd_hist", "bb_pos", "stoch_k",
    "dist_sma10", "dist_sma20", "dist_sma50", "sma20_slope",
    "dist_high50", "dist_low50",
    "vol_ratio", "vol_ratio5", "log_turnover",
    "gap", "down_run", "up_run", "dow",
    "buy_gap", "sell_gap", "prev_vs_low2", "prev_vs_high2",
    "mkt_ret1", "mkt_ret5", "mkt_ret20", "mkt_vol20", "rel_ret5",
]


def _pct(series, n):
    return series / series.shift(n) - 1


def market_features(market, timeframe, index):
    cols = ["mkt_ret1", "mkt_ret5", "mkt_ret20", "mkt_vol20"]
    empty = pd.DataFrame(np.nan, index=index, columns=cols)
    if market is None or len(market) < 60:
        return empty
    level = resample_last((1 + market).cumprod(), timeframe)
    if timeframe == INTRADAY_TF:
        level = level.shift(1)
    m = pd.DataFrame(index=level.index)
    m["mkt_ret1"] = _pct(level, 1)
    m["mkt_ret5"] = _pct(level, 5)
    m["mkt_ret20"] = _pct(level, 20)
    m["mkt_vol20"] = _pct(level, 1).rolling(20).std()
    try:
        return m.reindex(index, method="ffill")
    except Exception:
        return empty


def make_features(data, market=None, timeframe="Daily"):
    o = data["Open"]
    h = data["High"]
    l = data["Low"]
    c = data["Close"]
    v = data["Volume"]

    prev_c = c.shift(1)
    candle_range = (h - l).replace(0, np.nan)

    tr = pd.concat(
        [h - l, (h - prev_c).abs(), (l - prev_c).abs()],
        axis=1
    ).max(axis=1)
    atr = tr.rolling(14).mean()

    delta = c.diff()
    gain = delta.clip(lower=0).rolling(14).mean()
    loss = (-delta.clip(upper=0)).rolling(14).mean()
    rs = gain / loss.replace(0, np.nan)
    rsi = 100 - 100 / (1 + rs)
    rsi = rsi.mask((loss == 0) & (gain > 0), 100)
    rsi = rsi.mask((gain == 0) & (loss > 0), 0)

    f = pd.DataFrame(index=data.index)

    for n in (1, 2, 5, 10, 20, 60):
        f[f"ret{n}"] = _pct(c, n)

    f["body"] = (c - o) / candle_range
    f["upper_wick"] = (h - np.maximum(o, c)) / candle_range
    f["lower_wick"] = (np.minimum(o, c) - l) / candle_range
    f["close_pos"] = (c - l) / candle_range

    f["range_atr"] = (h - l) / atr.replace(0, np.nan)
    f["atr_pct"] = atr / c
    f["atr_ratio"] = atr / tr.rolling(50).mean().replace(0, np.nan)

    f["rsi"] = rsi
    f["rsi_slope"] = rsi - rsi.shift(3)

    macd = (
        c.ewm(span=12, adjust=False).mean()
        - c.ewm(span=26, adjust=False).mean()
    )
    f["macd_hist"] = (macd - macd.ewm(span=9, adjust=False).mean()) / c

    ma20 = c.rolling(20).mean()
    sd20 = c.rolling(20).std()
    f["bb_pos"] = (c - ma20) / (2 * sd20.replace(0, np.nan))

    low14 = l.rolling(14).min()
    high14 = h.rolling(14).max()
    f["stoch_k"] = (c - low14) / (high14 - low14).replace(0, np.nan)

    for n in (10, 20, 50):
        f[f"dist_sma{n}"] = c / c.rolling(n).mean() - 1
    f["sma20_slope"] = _pct(ma20, 5)
    f["dist_high50"] = c / h.rolling(50).max() - 1
    f["dist_low50"] = c / l.rolling(50).min() - 1

    avg_volume = v.rolling(20).mean().replace(0, np.nan)
    f["vol_ratio"] = v / avg_volume
    f["vol_ratio5"] = v.rolling(5).mean() / avg_volume
    f["log_turnover"] = np.log1p((v * c).rolling(20).mean())

    f["gap"] = o / prev_c - 1
    down = c < prev_c
    up = c > prev_c
    f["down_run"] = down.astype(int).groupby((~down).cumsum()).cumsum()
    f["up_run"] = up.astype(int).groupby((~up).cumsum()).cumsum()

    if timeframe in ("Daily", INTRADAY_TF):
        f["dow"] = data.index.dayofweek.values.astype(float)
    else:
        f["dow"] = np.nan

    f["buy_gap"] = c / l.shift(1) - 1
    f["sell_gap"] = c / h.shift(1) - 1
    f["prev_vs_low2"] = prev_c / l.shift(2) - 1
    f["prev_vs_high2"] = prev_c / h.shift(2) - 1

    f = pd.concat([f, market_features(market, timeframe, data.index)], axis=1)
    f["rel_ret5"] = f["ret5"] - f["mkt_ret5"]

    return f.replace([np.inf, -np.inf], np.nan)


def forward_label(data, horizon, direction):
    close = data["Close"]
    fwd = (close.shift(-horizon) / close - 1) * direction
    y = (fwd > 0).astype(float).where(fwd.notna())
    return y, fwd


def collect_samples(df, timeframe, horizon, market):
    data = resample_ohlc(df, timeframe)
    out = {}
    if len(data) < 80:
        return out
    features = make_features(data, market, timeframe)[FEATURES]
    for direction, signal_fn in ((+1, stop_signal), (-1, exit_signal)):
        y, fwd = forward_label(data, horizon, direction)
        mask = signal_fn(data) & y.notna()
        if not mask.any():
            continue
        rows = features.loc[mask].copy()
        rows["y"] = y[mask]
        rows["fwd"] = fwd[mask]
        out[direction] = rows
    return out


def _new_model():
    if not SKLEARN_OK:
        raise ImportError("scikit-learn is required for AI training.")
    return HistGradientBoostingClassifier(
        max_depth=3,
        learning_rate=0.05,
        max_iter=200,
        min_samples_leaf=60,
        l2_regularization=2.0,
        random_state=0,
    )


def _fit_model(train):
    columns = [c for c in FEATURES if train[c].nunique() >= 2]
    return _new_model().fit(train[columns], train["y"].astype(int))


def _predict(model, rows):
    return model.predict_proba(rows[list(model.feature_names_in_)])[:, 1]


def train_models(frames, horizon, log=None):
    bundle = {
        "horizon": horizon,
        "features": list(FEATURES),
        "models": {},
        "test": {},
        "summary": {},
        "n_samples": 0,
        "trained": time.strftime("%Y-%m-%d %H:%M"),
    }

    for (timeframe, direction), parts in frames.items():
        if not parts:
            continue
        name = f"{timeframe} {'Buy' if direction > 0 else 'Sell'}"
        data = (
            pd.concat(parts)
            .replace([np.inf, -np.inf], np.nan)
            .dropna(subset=["y", "fwd"])
            .sort_index()
        )
        if len(data) < MIN_SAMPLES:
            continue

        total = len(data)
        edges = [int(total * e) for e in FOLD_EDGES]
        embargo = pd.Timedelta(days=horizon * BAR_DAYS[timeframe] * 1.5)
        probs, ys, fwds, firsts = [], [], [], []

        for k in range(len(edges) - 1):
            if log:
                log(f"AI walk-forward test {name}: part {k + 1}/{len(edges) - 1}")
            low, high = edges[k], edges[k + 1]
            if high <= low:
                continue
            test = data.iloc[low:high]
            train = data[data.index < test.index[0] - embargo]
            if len(train) < MIN_SAMPLES // 2:
                continue
            if train["y"].nunique() < 2:
                continue
            model = _fit_model(train)
            probs.append(_predict(model, test))
            ys.append(test["y"].values.astype(int))
            fwds.append(test["fwd"].values)
            firsts.append(test.index[0])

        if not probs:
            continue

        p = np.concatenate(probs)
        y = np.concatenate(ys)
        fwd = np.concatenate(fwds)
        try:
            auc = float(roc_auc_score(y, p))
        except Exception:
            auc = float("nan")

        if log:
            log(f"AI final model {name}...")

        final = _fit_model(data)
        key = (timeframe, direction)
        bundle["models"][key] = final
        bundle["test"][key] = {
            "p": p,
            "y": y,
            "fwd": fwd,
            "auc": auc,
            "n_train": total,
            "from": str(firsts[0].date()),
            "folds": len(probs),
        }
        bundle["summary"][name] = {
            "signals": total,
            "tested": int(len(y)),
            "auc": None if math.isnan(auc) else round(auc, 4),
        }
        bundle["n_samples"] += total

    if not bundle["models"]:
        raise ValueError("Not enough historical Buy/Sell signals to train the AI model.")
    return bundle


def ai_probs(bundle, data, flags, timeframe, direction, market=None):
    if not bundle:
        return None
    model = bundle.get("models", {}).get((timeframe, direction))
    if model is None:
        return None
    probabilities = pd.Series(np.nan, index=data.index)
    selected = flags[flags.astype(bool)].index
    if len(selected) == 0:
        return probabilities
    columns = bundle.get("features", FEATURES)
    features = make_features(data, market, timeframe).reindex(columns=columns)
    probabilities.loc[selected] = _predict(model, features.loc[selected])
    return probabilities


def ai_report(bundle, key, threshold):
    if not bundle:
        return None
    test = bundle.get("test", {}).get(key)
    if not test:
        return None
    y = test["y"]
    p = test["p"]
    fwd = test["fwd"]
    keep = p >= threshold
    result = {
        "n_all": len(y),
        "hit_all": float(y.mean() * 100),
        "n": int(keep.sum()),
        "hit": 0.0,
        "avg": 0.0,
        "auc": float(test.get("auc", float("nan"))),
    }
    if result["n"]:
        result["hit"] = float(y[keep].mean() * 100)
        result["avg"] = float(fwd[keep].mean() * 100)
    return result


def resolve_predictions(db):
    rows = db.unresolved_predictions()
    if not rows:
        return
    groups = {}
    for pid, symbol, tf, direction, bar_date, horizon in rows:
        groups.setdefault((symbol, tf), []).append((pid, direction, bar_date, horizon))

    updates = []
    for (symbol, tf), items in groups.items():
        data = resample_ohlc(db.load_prices(symbol), tf)
        if data.empty:
            continue
        close = data["Close"]
        for pid, direction, bar_date, horizon in items:
            stamp = pd.Timestamp(bar_date)
            if stamp not in close.index:
                continue
            pos = close.index.get_loc(stamp)
            if pos + horizon >= len(close):
                continue
            fwd = (close.iloc[pos + horizon] / close.iloc[pos] - 1) * direction
            updates.append((float(fwd), int(fwd > 0), pid))
    db.set_outcomes(updates)


# ============================================================
# METASTOCK EXPORT & SHARED HELPERS
# ============================================================

METASTOCK_HEADER = (
    "<TICKER>,<PER>,<DTYYYYMMDD>,<TIME>,<OPEN>,<HIGH>,<LOW>,<CLOSE>,<VOL>,<OPENINT>"
)


def safe_file_name(name, fallback):
    safe = "".join(c for c in name if c not in r'\/:*?"<>|,').strip()
    safe = safe[:100].rstrip(". ")
    return safe or fallback


def write_metastock_file(df, path, ticker, safe_name):
    count = 0
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(METASTOCK_HEADER + "\n")
        for date, o, h, l, c, v in zip(
            df.index,
            df["Open"],
            df["High"],
            df["Low"],
            df["Close"],
            df["Volume"],
        ):
            f.write(
                f"{ticker}  {safe_name},D,{date.strftime('%Y%m%d')},000000,"
                f"{o:.4f},{h:.4f},{l:.4f},{c:.4f},{int(v)},0\n"
            )
            count += 1
    return count


def stored_company_list(db, market):
    companies = db.load_companies(market)
    if market == "USA" and not US_ALL_LISTED:
        members = set()
        for label in db.selected_us_indices():
            members |= db.load_members(label)
        if not members:
            return {}, ""
        companies = {s: n for s, n in companies.items() if s in members}
    if not companies:
        return {}, ""
    return {**INDICES.get(market, {}), **companies}, ""


def load_company_list(db, market):
    note = ""
    members = None
    try:
        if market == "Saudi":
            companies = get_saudi_companies()
            db.save_links({
                sym: {"argaam_id": ids[0], "argaam_market": ids[1]} for sym, ids in ARGAAM_IDS.items()})
        elif market == "Egypt":
            companies = get_egypt_companies()
            db.save_links({sym: {"starta_url": url} for sym, url in STARTA_URLS.items()})
        elif market == "USA":
            if US_ALL_LISTED:
                companies = get_us_listed_companies()
            else:
                companies, members = get_us_index_members()
        else:
            companies = dict(METALS)

        if not companies:
            raise ValueError("empty company list")

        companies = {**INDICES.get(market, {}), **companies}
        db.replace_companies(market, companies, 0.0 if market == "USA" else 0.7)
        for label, symbols in (members or {}).items():
            db.save_members(label, symbols)
    except Exception as error:
        companies, _ = stored_company_list(db, market)
        note = " (offline: saved list)"
        if not companies and market == "Saudi":
            companies = dict(SAUDI_FALLBACK)
            note = " (offline: built-in Tadawul list)"
        if not companies and market == "Egypt":
            companies = dict(EGYPT_FALLBACK)
            note = " (built-in list: the Egyptian page could not be read)"
        if not companies and market == "USA":
            companies = dict(US_DOW_FALLBACK)
            note = " (built-in Dow Jones list: the index pages could not be read)"
        if not companies:
            return {}, "", str(error)
        companies = {**INDICES.get(market, {}), **companies}

    return companies, note, ""


def visible_companies(db, market, companies, hide=True, keep=None):
    if not hide:
        return companies, 0
    try:
        inactive = db.inactive_symbols(market)
    except Exception:
        traceback.print_exc()
        inactive = set()
    hidden = {s for s in companies if s in inactive and s != keep}
    return {s: n for s, n in companies.items() if s not in hidden}, len(hidden)


def export_names(market, items, status=None, db=None):
    names = {}
    if db is not None:
        names = {
            s: n for s, n in db.load_english_names().items()
            if is_english_name(n)
        }
    todo = [s for s, n in items if not is_english_name(names.get(s, n))]
    if todo and market == "Saudi":
        for symbol, name in SAUDI_FALLBACK.items():
            names.setdefault(symbol, name)
        try:
            for symbol, name in get_saudi_companies(ARGAAM_URL_EN).items():
                if is_english_name(name):
                    names.setdefault(symbol, name)
        except Exception:
            traceback.print_exc()
    elif todo and market == "Egypt":
        for symbol, name in EGYPT_FALLBACK.items():
            names.setdefault(symbol, name)

    todo = [s for s, n in items if not is_english_name(names.get(s, n))]
    if todo:
        if status:
            status("Looking up English company names...")
        with ThreadPoolExecutor(max_workers=QUOTE_WORKERS) as executor:
            for symbol, found in zip(todo, executor.map(english_name, todo)):
                if found:
                    names[symbol] = found
    return names


def export_stem(symbol, name, names, used):
    ticker = short_symbol(symbol)
    english = names.get(symbol, name)
    if not is_english_name(english):
        english = ticker
    safe = safe_file_name(english, ticker)
    if safe.lower() in used:
        safe = f"{safe} ({ticker})"
    used.add(safe.lower())
    return ticker, safe


def iter_histories(db, items, workers=DOWNLOAD_WORKERS, stop=None):
    items = list(items)
    # companies without any stored history are downloaded in bulk first (much faster)
    known = db.last_dates_for([s for s, _ in items])
    need = [s for s, _ in items if s not in known]
    prefetched = {}
    if len(need) >= 6 and (stop is None or not stop()):
        try:
            prefetched = fetch_histories_batch(need)
        except Exception:
            traceback.print_exc()

    def fetch(item):
        if stop is not None and stop():
            return "stop", None
        try:
            return "ok", get_history(db, item[0], prefetched)
        except Exception:
            return "error", None

    executor = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = [executor.submit(fetch, item) for item in items]
        for item, future in zip(items, futures):
            state, df = future.result()
            if stop is not None and stop():
                break
            yield item, state, df
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def log_predictions_for(db, ai, market_ret, symbol, df, timeframes, recent=3):
    try:
        if not ai or "id" not in ai:
            return
        rows = []
        for tf in timeframes:
            data = resample_ohlc(df, tf)
            if len(data) < 80:
                continue
            for direction, signal_fn in ((+1, stop_signal), (-1, exit_signal)):
                flags = signal_fn(data).copy()
                flags.iloc[:-recent] = False
                probs = ai_probs(ai, data, flags, tf, direction, market_ret)
                if probs is None:
                    continue
                for stamp, p in probs.dropna().items():
                    rows.append((
                        ai["id"],
                        symbol,
                        tf,
                        direction,
                        stamp.strftime("%Y-%m-%d"),
                        float(p),
                        ai["horizon"]
                    ))
        db.log_predictions(rows)
    except Exception:
        traceback.print_exc()


def update_prices(db, market, items, progress=None, stop=None):
    updated = 0
    failed = 0
    total = len(items)
    for count, ((symbol, name), state, df) in enumerate(
        iter_histories(db, items, stop=stop), start=1
    ):
        if progress:
            progress(count, total, name)
        if state == "ok" and df is not None and not df.empty:
            updated += 1
        else:
            failed += 1
    try:
        db.rebuild_market(market)
        resolve_predictions(db)
    except Exception:
        traceback.print_exc()
    return {"updated": updated, "failed": failed}


def scan_market(db, market, items, hide=True, ai=None, market_ret=None,
                progress=None, stop=None):
    rows = []
    failed = 0
    skipped = 0
    total = len(items)
    for count, (symbol, name) in enumerate(items, start=1):
        if stop is not None and stop():
            break
        if progress:
            progress(count, total, name)
        if hide and db.is_inactive(symbol):
            skipped += 1
            continue
        df = db.load_prices(symbol)
        if df.empty:
            failed += 1
            continue
        try:
            flags = [last_bar_signal(df, tf) for tf in TIMEFRAMES]
            if ai:
                log_predictions_for(db, ai, market_ret, symbol, df, TIMEFRAMES)
            if any(flags):
                rows.append((
                    short_symbol(symbol),
                    name,
                    *["YES" if flag else "" for flag in flags]
                ))
        except Exception:
            failed += 1
    try:
        resolve_predictions(db)
    except Exception:
        traceback.print_exc()
    return rows, failed, skipped


def export_market(db, market, items, folder, hide=True, progress=None,
                  stop=None, status=None):
    os.makedirs(folder, exist_ok=True)
    names = export_names(market, items, status, db)
    saved = nodata = inactive = errors = 0
    used = set()
    total = len(items)

    for count, (symbol, name) in enumerate(items, start=1):
        if stop is not None and stop():
            break
        if progress:
            progress(count, total, name)
        if hide and db.is_inactive(symbol):
            inactive += 1
            continue
        try:
            df = db.load_prices(symbol)
            if df.empty:
                nodata += 1
                continue
            ticker, safe = export_stem(symbol, name, names, used)
            write_metastock_file(
                df,
                os.path.join(folder, safe + ".txt"),
                ticker,
                safe
            )
            saved += 1
        except Exception:
            traceback.print_exc()
            errors += 1

    return {
        "saved": saved,
        "nodata": nodata,
        "inactive": inactive,
        "errors": errors,
        "folder": folder,
    }


def train_market_ai(db, market, items, horizon, progress=None, stop=None,
                    update=False):
    def report(fraction, text):
        if progress:
            progress(min(1.0, max(0.0, fraction)), text)

    def check():
        if stop is not None and stop():
            raise InterruptedError()

    total = max(1, len(items))
    base = 0.0
    span = 0.7

    if update:
        for count, ((symbol, name), state, df) in enumerate(
            iter_histories(db, items, stop=stop), start=1
        ):
            report(0.4 * count / total, f"Updating database {count}/{total}: {name}")
        check()
        base = 0.4
        span = 0.3

    report(base, "Building market index...")
    db.rebuild_market(market)
    market_ret = db.load_market(market)

    frames = {(tf, d): [] for tf in ALL_TIMEFRAMES for d in (+1, -1)}
    for count, (symbol, name) in enumerate(items, start=1):
        check()
        if symbol.startswith("^"):
            continue
        df = db.load_prices(symbol)
        if df is None or df.empty:
            continue
        bars = db.load_bars(symbol)
        for tf in ALL_TIMEFRAMES:
            source = bars if tf == INTRADAY_TF else df
            samples = collect_samples(source, tf, horizon, market_ret)
            for direction, rows in samples.items():
                frames[(tf, direction)].append(rows)
        if count % 5 == 0 or count == total:
            report(
                base + span * count / total,
                f"Building training data {count}/{total}: {name}"
            )

    def log(text):
        check()
        report(base + span + 0.05, text)

    bundle = train_models(frames, horizon, log)
    bundle["market"] = market
    bundle["id"] = db.save_model(bundle, market)
    report(1.0, "Training finished")
    return bundle


def _safe_quote(symbol):
    try:
        return fetch_quote(symbol)
    except Exception:
        return None


def refresh_quotes(db, market, symbols, progress=None, stop=None):
    total = len(symbols)
    stamp = time.strftime("%Y-%m-%d %H:%M")
    saved = []
    done = 0

    if market == "USA":
        for k in range(0, total, QUOTE_BATCH):
            if stop is not None and stop():
                break
            group = symbols[k:k + QUOTE_BATCH]
            prices = fetch_quotes_batch(group)
            for symbol in group:
                done += 1
                result = prices.get(symbol)
                if result is not None:
                    saved.append((symbol, stamp, result[0], result[1]))
            if progress:
                progress(done, total)
    else:
        executor = ThreadPoolExecutor(max_workers=QUOTE_WORKERS)
        try:
            futures = [executor.submit(_safe_quote, s) for s in symbols]
            for symbol, future in zip(symbols, futures):
                if stop is not None and stop():
                    break
                done += 1
                result = future.result()
                if result is not None and result[0] is not None:
                    saved.append((symbol, stamp, result[0], result[1]))
                if progress:
                    progress(done, total)
        finally:
            executor.shutdown(wait=False, cancel_futures=True)

    db.save_quotes(saved)
    return len(saved)


def data_status(db, market, companies):
    symbols = list(companies)
    last = db.last_dates_for(symbols)
    newest = max(last.values()) if last else None
    days_old = None
    if newest:
        days_old = (pd.Timestamp.now().normalize() - pd.Timestamp(newest)).days
    return {
        "companies": len(symbols),
        "with_prices": len(last),
        "newest": newest,
        "days_old": days_old,
        "list_updated": db.companies_updated(market),
        "quotes_updated": db.quotes_updated(symbols),
    }


# ============================================================
# REAL TIME: live bars, signals, alerts and the background Updater
# ============================================================

MARKET_HOURS = {
    "Saudi": ("Asia/Riyadh", (6, 0, 1, 2, 3), (10, 0), (15, 0)),
    "Egypt": ("Africa/Cairo", (6, 0, 1, 2, 3), (10, 0), (14, 30)),
    "USA": ("America/New_York", (0, 1, 2, 3, 4), (9, 30), (16, 0)),
}


def market_is_open(market, now=None, after_minutes=0):
    try:
        from zoneinfo import ZoneInfo
    except ImportError:
        return True

    now = now or datetime.now(timezone.utc)
    try:
        if market == "Metals":
            local = now.astimezone(ZoneInfo("America/New_York"))
            minutes = local.hour * 60 + local.minute
            weekday = local.weekday()
            if weekday == 5:
                return False
            if weekday == 4 and minutes >= 17 * 60:
                return False
            if weekday == 6 and minutes < 18 * 60:
                return False
            return True

        config = MARKET_HOURS.get(market)
        if config is None:
            return True
        zone, days, (open_h, open_m), (close_h, close_m) = config
        local = now.astimezone(ZoneInfo(zone))
    except Exception:
        return True

    if local.weekday() not in days:
        return False
    minutes = local.hour * 60 + local.minute
    return (
        open_h * 60 + open_m
        <= minutes
        <= close_h * 60 + close_m + after_minutes
    )


def market_is_active(market):
    return market_is_open(market, after_minutes=30)


def store_english_names(db, market, companies):
    known = db.load_english_names()
    names = {}
    if market == "Saudi" and any(
        not is_english_name(n) for s, n in companies.items() if not s.startswith("^")
    ):
        try:
            names.update(get_saudi_companies(ARGAAM_URL_EN))
        except Exception:
            traceback.print_exc()

    todo = []
    for symbol, name in companies.items():
        if symbol in names and is_english_name(names[symbol]):
            continue
        if symbol in known and is_english_name(known[symbol]):
            continue
        if is_english_name(name):
            names[symbol] = name
        elif symbol in EGYPT_FALLBACK:
            names[symbol] = EGYPT_FALLBACK[symbol]
        elif symbol in SAUDI_FALLBACK:
            names[symbol] = SAUDI_FALLBACK[symbol]
        else:
            todo.append(symbol)

    if todo and len(todo) <= 400:
        with ThreadPoolExecutor(max_workers=QUOTE_WORKERS) as executor:
            for symbol, found in zip(todo, executor.map(english_name, todo)):
                if found:
                    names[symbol] = found

    if names:
        db.save_english_names(names)


def fetch_recent_bars(symbols):
    out = {}
    if not symbols:
        return out
    try:
        raw = yf.download(
            list(symbols),
            period="5d",
            interval="1d",
            auto_adjust=False,
            progress=False,
            group_by="ticker",
            threads=True
        )
    except Exception:
        return out

    if raw is None or raw.empty:
        return out

    if isinstance(raw.columns, pd.MultiIndex):
        ticker_level = 1 if "Close" in set(raw.columns.get_level_values(0)) else 0
        for symbol in symbols:
            try:
                part = raw.xs(symbol, axis=1, level=ticker_level)
            except KeyError:
                continue
            df = clean_dataframe(_normalize(part))
            if not df.empty:
                out[symbol] = df
    elif len(symbols) == 1:
        df = clean_dataframe(_normalize(raw))
        if not df.empty:
            out[symbols[0]] = df

    return out


def live_update(db, symbols, progress=None, stop=None):
    updated = 0
    total = len(symbols)
    for k in range(0, total, LIVE_BATCH):
        if stop is not None and stop():
            break
        group = symbols[k:k + LIVE_BATCH]
        for symbol, df in fetch_recent_bars(group).items():
            try:
                db.save_prices(symbol, df)
                db.update_status(symbol, df)
                updated += 1
            except Exception:
                traceback.print_exc()
        if progress:
            progress(min(total, k + len(group)), total)
    return updated


MARKET_TZ = {
    "Saudi": "Asia/Riyadh",
    "Egypt": "Africa/Cairo",
    "USA": "America/New_York",
    "Metals": "America/New_York",
}
SESSIONS = {"USA": ((9, 30), (16, 0))}
FINNHUB = {"last_call": 0.0, "blocked_until": 0.0}


class FinnhubBlocked(Exception):
    pass


def normalize_finnhub_key(raw):
    key = (raw or "").strip()
    if len(key) == 40:
        key = key[:20]
    return key


def finnhub_key(db):
    raw = (
        db.get_setting("finnhub_key", "")
        or os.environ.get("FINNHUB_API_KEY", "")
        or DEFAULT_FINNHUB_KEY
    )
    return normalize_finnhub_key(raw)


def finnhub_usable(db):
    return (
        db.get_setting("intraday_source", "auto") != "yahoo"
        and bool(finnhub_key(db))
        and time.time() >= FINNHUB["blocked_until"]
    )


def _finnhub_wait():
    gap = 1.1 - (time.time() - FINNHUB["last_call"])
    if gap > 0:
        time.sleep(gap)
    FINNHUB["last_call"] = time.time()


def local_index(market, index_utc):
    try:
        return index_utc.tz_convert(MARKET_TZ.get(market, "UTC")).tz_localize(None)
    except Exception:
        return index_utc.tz_localize(None)


def clip_session(market, df):
    session = SESSIONS.get(market)
    if session is None or df is None or df.empty:
        return df
    (open_h, open_m), (close_h, close_m) = session
    minutes = df.index.hour * 60 + df.index.minute
    return df[(minutes >= open_h * 60 + open_m) & (minutes < close_h * 60 + close_m)]


def finnhub_candles(key, symbol, start, end, market="USA"):
    _finnhub_wait()
    response = requests.get(
        f"{FINNHUB_URL}/stock/candle",
        params={
            "symbol": symbol.replace("-", "."),
            "resolution": 30,
            "from": int(start.timestamp()),
            "to": int(end.timestamp()),
            "token": key,
        },
        timeout=20
    )

    if response.status_code in (401, 403):
        FINNHUB["blocked_until"] = time.time() + 6 * 3600
        raise FinnhubBlocked(f"HTTP {response.status_code}: {response.text[:150]}")

    if response.status_code == 429:
        FINNHUB["blocked_until"] = time.time() + 65
        raise FinnhubBlocked("rate limit reached - pausing for a minute")

    response.raise_for_status()
    data = response.json()
    if data.get("s") != "ok" or not data.get("t"):
        return None

    df = pd.DataFrame(
        {
            "Open": data["o"],
            "High": data["h"],
            "Low": data["l"],
            "Close": data["c"],
            "Volume": data["v"],
        },
        index=pd.to_datetime(data["t"], unit="s", utc=True)
    )
    df.index = local_index(market, df.index)
    df = clean_dataframe(df[~df.index.duplicated(keep="last")].sort_index())
    return clip_session(market, df)


def finnhub_test(key):
    key = normalize_finnhub_key(key)
    if not key:
        return False, "No API key."
    FINNHUB["blocked_until"] = 0.0
    try:
        now = pd.Timestamp.now(tz="UTC")
        df = finnhub_candles(key, "AAPL", now - pd.Timedelta(days=5), now)
        if df is None or df.empty:
            return True, ("The key works, but Finnhub returned no 30 minute "
                          "candles for AAPL right now (market closed?).")
        return True, (f"The key works: {len(df)} 30 minute candles of AAPL, "
                      f"newest {df.index[-1]:%Y-%m-%d %H:%M}.")
    except FinnhubBlocked as error:
        return False, (f"Finnhub refused the request ({error}). The free plan "
                       "may not include candles - Yahoo Finance is used instead.")
    except Exception as error:
        return False, f"Could not reach Finnhub: {error}"


def _normalize_intraday(df):
    if df is None or df.empty:
        return pd.DataFrame(columns=ALL_COLS)
    df = df.copy()
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = [c[0] if isinstance(c, tuple) else c for c in df.columns]
    df = df.loc[:, ~df.columns.duplicated()]
    for col in ALL_COLS:
        if col not in df.columns:
            df[col] = np.nan
    df = df[ALL_COLS].copy()
    index = pd.to_datetime(df.index)
    if index.tz is not None:
        index = index.tz_localize(None)
    df.index = index
    return df[~df.index.duplicated(keep="last")].sort_index()


def fetch_intraday_yahoo(symbols, period="5d", market=None):
    out = {}
    if not symbols:
        return out
    try:
        raw = yf.download(
            list(symbols),
            period=period,
            interval="30m",
            auto_adjust=False,
            progress=False,
            group_by="ticker",
            threads=True
        )
    except Exception:
        return out

    if raw is None or raw.empty:
        return out

    parts = {}
    if isinstance(raw.columns, pd.MultiIndex):
        level = 1 if "Close" in set(raw.columns.get_level_values(0)) else 0
        for symbol in symbols:
            try:
                parts[symbol] = raw.xs(symbol, axis=1, level=level)
            except KeyError:
                continue
    elif len(symbols) == 1:
        parts[symbols[0]] = raw

    for symbol, part in parts.items():
        df = clean_dataframe(_normalize_intraday(part))
        if market:
            df = clip_session(market, df)
        if not df.empty:
            out[symbol] = df

    return out


def intraday_update(db, market, symbols, force=False, progress=None, stop=None,
                    budget_seconds=240):
    if not symbols:
        return 0
    status = db.bars_status()
    now = pd.Timestamp.now()

    def needs_history(symbol):
        info = status.get(symbol)
        if not info:
            return True
        return (now - pd.Timestamp(info[1])).days > 4

    history = {s for s in symbols if needs_history(s)}
    if not force and not history and not market_is_active(market):
        return 0

    updated = 0
    total = len(symbols)
    done = set()

    if market == "USA" and finnhub_usable(db):
        key = finnhub_key(db)
        members = db.member_map()

        def priority(symbol):
            labels = members.get(symbol, [])
            return (
                0 if "Dow Jones 30" in labels
                else 1 if "Nasdaq 100" in labels else 2
            )

        deadline = time.time() + budget_seconds
        ordered = sorted(
            [s for s in symbols if not s.startswith("^")], key=priority
        )

        for symbol in ordered:
            if (stop is not None and stop()) or time.time() > deadline:
                break
            start = now - pd.Timedelta(
                days=INTRADAY_BACKFILL_DAYS if symbol in history else 4
            )
            try:
                df = finnhub_candles(
                    key, symbol,
                    pd.Timestamp(start, tz="UTC") if start.tzinfo is None else start,
                    pd.Timestamp.now(tz="UTC") + pd.Timedelta(days=1),
                    market
                )
            except FinnhubBlocked as error:
                db.set_setting("finnhub_status", {
                    "ok": False, "message": str(error), "ts": time.time()
                })
                break
            except Exception:
                continue

            if df is not None and not df.empty:
                db.save_bars(symbol, df)
                done.add(symbol)
                updated += 1
                if updated == 1:
                    db.set_setting("finnhub_status", {
                        "ok": True,
                        "message": "Finnhub delivers 30 minute candles",
                        "ts": time.time(),
                    })
            if progress:
                progress(len(done), total)

    rest = [s for s in symbols if s not in done]
    groups = (
        ([s for s in rest if s in history], f"{INTRADAY_BACKFILL_DAYS}d"),
        ([s for s in rest if s not in history], "5d"),
    )

    for group_symbols, period in groups:
        for k in range(0, len(group_symbols), LIVE_BATCH):
            if stop is not None and stop():
                return updated
            group = group_symbols[k:k + LIVE_BATCH]
            for symbol, df in fetch_intraday_yahoo(group, period, market).items():
                db.save_bars(symbol, df)
                done.add(symbol)
                updated += 1
            if progress:
                progress(len(done), total)

    return updated


def bar_stamp(ts, tf):
    return ts.strftime("%Y-%m-%d %H:%M") if tf == INTRADAY_TF else ts.strftime("%Y-%m-%d")


def intraday_status(db, companies):
    status = db.bars_status()
    mine = [status[s] for s in companies if s in status]
    return {
        "with_bars": len(mine),
        "newest": max((t for _, t in mine), default=None),
    }


def load_frame(db, symbol, tf):
    return db.load_bars(symbol) if tf == INTRADAY_TF else db.load_prices(symbol)


SIGNAL_FRESH_DAYS = {"Daily": 10, "Weekly": 21, "Monthly": 62, "30m": 3}


def evaluate_signals(db, market, symbols, ai=None, market_ret=None,
                     ai_threshold=DEFAULT_AI_THRESHOLD, stop=None):
    stored = db.load_signals(market)
    market_baseline = not stored
    known = {r[1] for r in stored}
    stamp = time.strftime("%Y-%m-%d %H:%M:%S")
    today = pd.Timestamp.now().normalize()
    inactive = db.inactive_symbols(market)

    rows = []
    live_alerts = []
    quiet_alerts = []
    judged = 0
    # the first run after AI SELL alerts were introduced only records the
    # sells that already exist, so Telegram is not flooded with old signals
    sell_flag = f"ai_sell_baseline_{market}"
    sell_baseline = not db.get_setting(sell_flag, False)

    for symbol in symbols:
        if stop is not None and stop():
            break
        if symbol in inactive:
            continue
        daily = db.load_prices(symbol)
        bars = db.load_bars(symbol, days=INTRADAY_BACKFILL_DAYS + 10)
        if daily.empty and bars.empty:
            continue
        judged += 1

        for tf in ALL_TIMEFRAMES:
            if tf == INTRADAY_TF:
                data = bars
            elif daily.empty:
                continue
            else:
                data = resample_ohlc(daily, tf)

            if len(data) < 3:
                continue

            bar = data.index[-1]
            bar_text = bar_stamp(bar, tf)
            buy = bool(stop_signal(data).iloc[-1])
            sell = bool(exit_signal(data).iloc[-1])

            price = float(data["Close"].iloc[-1])
            previous = float(data["Close"].iloc[-2])
            change = (price / previous - 1) * 100 if previous else None
            buy_prob = sell_prob = None

            if ai is not None and (buy or sell):
                for direction, flag in ((+1, buy), (-1, sell)):
                    if not flag:
                        continue
                    flags = pd.Series(False, index=data.index)
                    flags.iloc[-1] = True
                    probs = ai_probs(ai, data, flags, tf, direction, market_ret)
                    if probs is not None and np.isfinite(probs.iloc[-1]):
                        if direction > 0:
                            buy_prob = float(probs.iloc[-1])
                        else:
                            sell_prob = float(probs.iloc[-1])

            rows.append((
                symbol, tf, bar_text, price, change,
                int(buy), int(sell), buy_prob, sell_prob, stamp
            ))

            fresh = (today - bar.normalize()).days <= SIGNAL_FRESH_DAYS[tf]
            if buy and fresh:
                target = (
                    quiet_alerts if (market_baseline or tf not in known)
                    else live_alerts
                )
                target.append(
                    (stamp, market, symbol, tf, "BUY", bar_text, price, None)
                )
                if buy_prob is not None and buy_prob >= ai_threshold:
                    target.append(
                        (stamp, market, symbol, tf, "AI_BUY", bar_text, price, buy_prob)
                    )
            if sell and fresh and sell_prob is not None and sell_prob >= ai_threshold:
                target = (
                    quiet_alerts
                    if (market_baseline or sell_baseline or tf not in known)
                    else live_alerts
                )
                target.append(
                    (stamp, market, symbol, tf, "AI_SELL", bar_text, price, sell_prob)
                )

    if stop is None or not stop():
        db.set_setting(sell_flag, True)
    db.save_signals(rows)
    db.add_alerts(quiet_alerts, seen=True)
    new = db.add_alerts(live_alerts, seen=False)
    return judged, new


def signals_table(db, market, companies):
    by_symbol = {}
    for (symbol, tf, bar, price, change, buy, sell,
         buy_prob, sell_prob, updated) in db.load_signals(market):
        by_symbol.setdefault(symbol, {})[tf] = (
            bar, price, change, bool(buy), buy_prob, bool(sell), sell_prob
        )

    letters = [TF_LETTERS[tf] for tf in ALL_TIMEFRAMES]
    columns = (
        ["Symbol", "Ticker", "Company", "Price", "Chg %", "Bar"]
        + [f"Buy {x}" for x in letters]
        + [f"AI {x}" for x in letters]
    )

    data = []
    for symbol, name in companies.items():
        entry = by_symbol.get(symbol)
        if not entry:
            continue
        daily = entry.get("Daily") or next(iter(entry.values()))
        row = {
            "Symbol": symbol,
            "Ticker": short_symbol(symbol),
            "Company": name,
            "Price": daily[1],
            "Chg %": daily[2],
            "Bar": daily[0],
        }
        for tf in ALL_TIMEFRAMES:
            e = entry.get(tf)
            letter = TF_LETTERS[tf]
            row[f"Buy {letter}"] = bool(e and e[3])
            row[f"AI {letter}"] = e[4] if e and e[3] else None
        data.append(row)

    return pd.DataFrame(data, columns=columns)


def latest_ai_signals_table(db, market, companies, ai=None, market_ret=None, min_prob=0.0):
    """Return latest AI Buy / AI Sell signals across all timeframes for each company."""
    by_symbol = {}
    for (symbol, tf, bar, price, change, buy, sell,
         buy_prob, sell_prob, updated) in db.load_signals(market):
        by_symbol.setdefault(symbol, {})[tf] = {
            "bar": bar,
            "price": price,
            "chg": change,
            "buy": bool(buy),
            "sell": bool(sell),
            "buy_prob": buy_prob,
            "sell_prob": sell_prob,
            "updated": updated,
        }

    records = []
    for symbol, name in companies.items():
        tf_map = by_symbol.get(symbol, {})
        daily_df = None
        bars_df = None

        for tf in ALL_TIMEFRAMES:
            info = tf_map.get(tf)
            bar_str = info["bar"] if info else "-"
            price_val = info["price"] if info else None
            chg_val = info["chg"] if info else None
            buy_flag = bool(info and info["buy"])
            sell_flag = bool(info and info["sell"])
            b_prob = info["buy_prob"] if info else None
            s_prob = info["sell_prob"] if info else None

            # On-demand fallback computation if AI model exists and probabilities weren't populated yet
            if ai is not None and ((buy_flag and b_prob is None) or (sell_flag and s_prob is None)):
                if tf == INTRADAY_TF:
                    if bars_df is None:
                        bars_df = db.load_bars(symbol, days=INTRADAY_BACKFILL_DAYS + 10)
                    src = bars_df
                else:
                    if daily_df is None:
                        daily_df = db.load_prices(symbol)
                    src = resample_ohlc(daily_df, tf)

                if src is not None and len(src) >= 3:
                    if price_val is None:
                        price_val = float(src["Close"].iloc[-1])
                    if chg_val is None and len(src) >= 2 and float(src["Close"].iloc[-2]) != 0:
                        chg_val = (float(src["Close"].iloc[-1]) / float(src["Close"].iloc[-2]) - 1.0) * 100.0
                    if bar_str == "-":
                        bar_str = bar_stamp(src.index[-1], tf)

                    for direction, active_flag, cur_prob in (
                        (+1, buy_flag, b_prob),
                        (-1, sell_flag, s_prob),
                    ):
                        if active_flag and cur_prob is None:
                            flags = pd.Series(False, index=src.index)
                            flags.iloc[-1] = True
                            probs = ai_probs(ai, src, flags, tf, direction, market_ret)
                            if probs is not None and np.isfinite(probs.iloc[-1]):
                                if direction > 0:
                                    b_prob = float(probs.iloc[-1])
                                else:
                                    s_prob = float(probs.iloc[-1])

            for side, flag, prob in (
                ("AI BUY", buy_flag, b_prob),
                ("AI SELL", sell_flag, s_prob),
            ):
                if not flag:
                    continue
                if prob is None or not np.isfinite(prob):
                    continue
                if float(prob) < float(min_prob):
                    continue
                records.append({
                    "Symbol": symbol,
                    "Timeframe": tf,
                    "TF_Label": TF_LABELS[tf],
                    "Ticker": short_symbol(symbol),
                    "Company": name,
                    "Signal": side,
                    "AI_Prob": float(prob),
                    "AI %": f"{float(prob) * 100:.0f}%",
                    "Price": f"{price_val:,.2f}" if price_val is not None and np.isfinite(price_val) else "",
                    "Chg %": f"{chg_val:+.2f}%" if chg_val is not None and np.isfinite(chg_val) else "",
                    "Bar": bar_str,
                })

    if not records:
        return pd.DataFrame(columns=[
            "Symbol", "Timeframe", "TF_Label", "Ticker", "Company",
            "Signal", "AI_Prob", "AI %", "Price", "Chg %", "Bar"
        ])

    df_out = pd.DataFrame(records)
    return df_out.sort_values(by=["AI_Prob", "Ticker", "Timeframe"], ascending=[False, True, True]).reset_index(drop=True)


# ============================================================
# LAST AI BUY / SELL SIGNAL HISTORY (ALL MARKETS, ALL TIMEFRAMES)
# ============================================================

def _data_signatures(db, table, column):
    """One grouped query: symbol -> fingerprint of its stored bars."""
    with db.lock:
        rows = db.conn.execute(
            f"SELECT symbol, MAX({column}), close, high, low, COUNT(*) "
            f"FROM {table} GROUP BY symbol"
        ).fetchall()
    return {r[0]: "|".join(str(x) for x in r[1:]) for r in rows}


def _bar_dates(source, data, tf):
    """Real last trading date inside each bar (not the calendar period end)."""
    if tf not in ("Weekly", "Monthly"):
        return data.index
    stamps = pd.Series(source.index, index=source.index)
    if tf == "Weekly":
        real = stamps.resample(week_rule(source.index)).last()
    else:
        try:
            real = stamps.resample("ME").last()
        except ValueError:
            real = stamps.resample("M").last()
    return pd.DatetimeIndex(real.reindex(data.index))


def _signal_frontier(source, tf, ai, market_ret):
    """Keep only signals that can be 'the last one' for some AI % threshold:
    going back in time, each kept signal has a higher probability than all
    newer ones. This makes changing the minimum AI % instant."""
    data = resample_ohlc(source, tf)
    if len(data) < 3:
        return []
    flags = {"BUY": stop_signal(data), "SELL": exit_signal(data)}
    wanted = [
        (side, direction) for side, direction in (("BUY", 1), ("SELL", -1))
        if (tf, direction) in ai.get("models", {}) and flags[side].any()
    ]
    if not wanted:
        return []
    columns = ai.get("features", FEATURES)
    features = make_features(data, market_ret, tf).reindex(columns=columns)
    dates = _bar_dates(source, data, tf)
    close = data["Close"].to_numpy()
    out = []
    for side, direction in wanted:
        positions = np.flatnonzero(flags[side].to_numpy())
        probs = _predict(ai["models"][(tf, direction)], features.iloc[positions])
        best = -1.0
        for pos, prob in zip(positions[::-1], probs[::-1]):
            if np.isfinite(prob) and prob > best:
                best = float(prob)
                out.append((
                    side, bar_stamp(dates[pos], tf), best,
                    float(close[pos]), int(pos == len(data) - 1)
                ))
    return out


def refresh_ai_history(db, markets=MARKETS, progress=None, stop=None):
    """Recompute history only for symbols whose data or AI model changed.
    Returns the markets that have no trained AI model."""
    missing = []
    daily_sig = _data_signatures(db, "prices", "date")
    intraday_sig = _data_signatures(db, "bars30", "ts")
    with db.lock:
        state = {
            (r[0], r[1]): r[2:] for r in db.conn.execute(
                "SELECT symbol, tf, sig, model_id, last_bar FROM ai_history_state"
            )
        }

    for market in markets:
        model_id = db.latest_model_id(market)
        ai = db.load_latest_model(market) if model_id is not None else None
        if ai is None:
            missing.append(market)
            continue
        market_ret = db.load_market(market)
        symbols = list(db.company_list(market))
        total = len(symbols)

        for number, symbol in enumerate(symbols, start=1):
            if stop is not None and stop():
                return missing
            if progress and (number % 10 == 1 or number == total):
                progress(number / max(1, total),
                         f"{MARKET_LABELS[market]}: {number}/{total}")
            daily = bars = None
            for tf in ALL_TIMEFRAMES:
                stored = (intraday_sig if tf == INTRADAY_TF else daily_sig).get(symbol)
                if stored is None:
                    continue
                sig = f"{model_id}|{stored}"
                old = state.get((symbol, tf))
                if old and old[0] == sig:
                    continue
                try:
                    if tf == INTRADAY_TF:
                        if bars is None:
                            bars = db.load_bars(symbol)
                        source = bars
                    else:
                        if daily is None:
                            daily = db.load_prices(symbol)
                        source = daily
                    found = _signal_frontier(source, tf, ai, market_ret)
                    _store_history(db, symbol, tf, found, sig, model_id,
                                   bar_stamp(source.index[-1], tf), old)
                except Exception:
                    traceback.print_exc()
    return missing


def _period_key(bar, tf):
    """Same key for every date inside one bar, so a forming bar keeps its identity."""
    if tf == "Monthly":
        return bar[:7]
    if tf == "Weekly":
        day = pd.Timestamp(bar)
        return str((day + pd.Timedelta(days=(3 - day.dayofweek) % 7)).date())
    return bar


def _store_history(db, symbol, tf, found, sig, model_id, last_bar, old):
    now = time.strftime("%Y-%m-%d %H:%M")
    with db.lock, db.conn:
        seen = {
            (side, _period_key(bar, tf)): first for side, bar, first in db.conn.execute(
                "SELECT side, bar_date, first_seen FROM ai_history "
                "WHERE symbol=? AND tf=?", (symbol, tf)
            )
        }
        rows = []
        for side, bar, prob, price, latest in found:
            identity = (side, _period_key(bar, tf))
            first = seen.get(identity)
            # "Detected" is stamped only for signals that appear while the app
            # is tracking; signals found in old history have no detection time.
            is_new = identity not in seen and old and old[1] == model_id
            if first is None and is_new and bar >= (old[2] or "")[:len(bar)]:
                first = now
            rows.append((symbol, tf, side, bar, prob, price, latest, first))
        db.conn.execute(
            "DELETE FROM ai_history WHERE symbol=? AND tf=?", (symbol, tf))
        db.conn.executemany(
            "INSERT OR REPLACE INTO ai_history VALUES (?,?,?,?,?,?,?,?)", rows)
        db.conn.execute(
            "INSERT OR REPLACE INTO ai_history_state VALUES (?,?,?,?,?)",
            (symbol, tf, sig, model_id, last_bar))


def ai_history_table(db, markets=MARKETS, min_prob=DEFAULT_AI_THRESHOLD,
                     side="All", term="", hide=True):
    """One row per company; per timeframe the newest AI signal >= min_prob."""
    best = {}
    with db.lock:
        rows = db.conn.execute(
            "SELECT symbol, tf, side, bar_date, prob, price, latest, first_seen "
            "FROM ai_history WHERE prob >= ?", (float(min_prob),)
        ).fetchall()
    for row in rows:
        if side != "All" and row[2] != side:
            continue
        key = (row[0], row[1])
        if key not in best or row[3] > best[key][3]:
            best[key] = row

    term = term.strip().lower()
    records = []
    for market in markets:
        companies = db.company_list(market)
        if hide:
            companies, _ = visible_companies(db, market, companies, True)
        for symbol, name in companies.items():
            ticker = short_symbol(symbol)
            if term and term not in ticker.lower() and term not in str(name).lower():
                continue
            record = {"Market": market, "Symbol": symbol,
                      "Ticker": ticker, "Company": name}
            for tf in ALL_TIMEFRAMES:
                label = TF_LABELS[tf]
                hit = best.get((symbol, tf))
                if hit:
                    mark = "\u25b2 BUY" if hit[2] == "BUY" else "\u25bc SELL"
                    star = " *" if hit[6] else ""
                    record[label] = f"{mark} {hit[4] * 100:.0f}%  {hit[3]}{star}"
                    record[f"{label} price"] = round(hit[5], 3)
                    record[f"{label} detected"] = hit[7] or ""
                else:
                    record[label] = record[f"{label} detected"] = ""
                    record[f"{label} price"] = None
            records.append(record)

    columns = ["Market", "Symbol", "Ticker", "Company"]
    for tf in ALL_TIMEFRAMES:
        label = TF_LABELS[tf]
        columns += [label, f"{label} price", f"{label} detected"]
    frame = pd.DataFrame(records, columns=columns)
    if not frame.empty:
        def newest(row):
            stamps = [
                str(row[TF_LABELS[tf]]).replace("*", "").split("%")[-1].strip()
                for tf in ALL_TIMEFRAMES if row[TF_LABELS[tf]]
            ]
            return max(stamps, default="")
        order = frame.apply(newest, axis=1).sort_values(kind="stable", ascending=False).index
        frame = frame.loc[order].reset_index(drop=True)
    return frame


ALERT_LABELS = {"BUY": "Buy", "AI_BUY": "AI Buy", "AI_SELL": "AI Sell"}


def alert_label(kind):
    return ALERT_LABELS.get(kind, str(kind))


def market_snapshot(db, market, hide=True):
    """One row per company: price, change, newest bar and the signals of every timeframe."""
    companies = db.company_list(market)
    if hide:
        companies, _ = visible_companies(db, market, companies, True)
    latest = db.latest_prices()
    signals = {}
    for row in db.load_signals(market):
        signals[(row[0], row[1])] = row
    records = []
    for symbol, name in companies.items():
        info = latest.get(symbol)
        close = info[1] if info else None
        prev = info[2] if info else None
        record = {
            "Market": MARKET_LABELS.get(market, market),
            "Ticker": short_symbol(symbol),
            "Company": name,
            "Last bar": info[0] if info else "",
            "Price": close,
            "Chg %": (close / prev - 1.0) * 100.0 if close and prev else None,
        }
        for tf in ALL_TIMEFRAMES:
            row = signals.get((symbol, tf))
            label = TF_LABELS[tf]
            record[f"{label} buy"] = "Y" if row and row[5] else ""
            record[f"{label} sell"] = "Y" if row and row[6] else ""
            record[f"{label} AI buy %"] = None if not row or row[7] is None else round(row[7] * 100, 1)
            record[f"{label} AI sell %"] = None if not row or row[8] is None else round(row[8] * 100, 1)
        records.append(record)
    return pd.DataFrame(records)


def save_table(frame, path):
    """CSV (UTF-8 with BOM, opens correctly in Excel) or .xlsx by file extension."""
    if str(path).lower().endswith(".xlsx"):
        frame.to_excel(path, index=False)
    else:
        frame.to_csv(path, index=False, encoding="utf-8-sig")


# ============================================================
# COMPANY FINANCIALS: profile, 10+ years of revenue, statements, dividends ...
# ============================================================

FIN_TTL = 6 * 3600
SEC_HEADERS = {"User-Agent": "ChartViewer/1.0 personal research (chartviewer@example.com)"}
BIDI_MARKS = dict.fromkeys(map(ord, "\u200e\u200f\u2066\u2067\u2068\u2069\u202a\u202b\u202c\u202d\u202e"), None)
CURRENCY_OF = {"Saudi": "SAR", "Egypt": "EGP", "USA": "USD", "Metals": "USD"}
ANNUAL_COLUMNS = [
    "Revenue", "Gross profit", "Operating income", "Net income", "EPS", "Dividend per share",
    "Book value per share", "Total assets", "Total liabilities", "Total debt", "Equity",
    "Operating cash flow", "Free cash flow", "Gross margin %", "Net margin %",
]


def clean_text(value):
    return str(value).translate(BIDI_MARKS).strip()


def parse_amount(text):
    """'126.25B', '955.31M', '-5.02B', '1,442.49B', '(6.08)' -> float (None when not a number)."""
    t = clean_text(text).replace(",", "").replace("\xa0", " ")
    if not t or t in ("-", "\u2014", "\u2013", "N/A", "n/a"):
        return None
    negative = t.startswith("(") and t.endswith(")")
    t = t.strip("()")
    match = re.fullmatch(r"(-?\d+(?:\.\d+)?)\s*([KMBT])?", t, re.I)
    if not match:
        return None
    value = float(match.group(1)) * {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}.get(
        (match.group(2) or "").upper(), 1.0)
    return -value if negative else value


def fmt_big(value, decimals=2):
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return "–"
    for unit, div in (("T", 1e12), ("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if abs(value) >= div:
            return f"{value / div:,.{decimals}f}{unit}"
    return f"{value:,.{decimals}f}"


def fmt_pct(value, decimals=1):
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return "–"
    return f"{value:+.{decimals}f}%"


def _empty_annual():
    return pd.DataFrame(columns=ANNUAL_COLUMNS, dtype=float)


# ---------------- Argaam (Saudi Arabia, Nomu): history back to 2008 ----------------

_N = r"(?:\([\d,]+\.\d+\)|-?[\d,]+\.\d+)(?!\d)(?! %)"
_C = r"(?:\([\d,]+\.\d+ %\)|[\d,]+\.\d+ %|-)"
_P = r"(?:\([\d,]+\.\d+ %\)|[\d,]+\.\d+ %|-)"
_Y = r"(?<![\w.])(?<!Q\d )((?:19|20)\d\d)"
ARGAAM_RESULTS = re.compile(rf"{_Y} ({_N}|-) ({_C}) ({_N}|-) ({_C}) ({_N}|-) ({_C})(?= |$)")
ARGAAM_PROFIT = re.compile(rf"{_Y} ({_N}) ({_C}) ({_N}) ({_N}|-) ({_N}) ({_N})(?= |$)")
ARGAAM_MARGINS = re.compile(rf"{_Y} ({_P}) ({_P}) ({_P})(?= |$)")
ARGAAM_PERSHARE = re.compile(rf"{_Y} ({_N}) ({_N}) ({_N}) ({_N})(?= |$)")
ARGAAM_MULTIPLES = re.compile(rf"{_Y} ({_N}) ({_N}) ({_N})(?= (?:19|20)\d\d |$| [A-Za-z])")
ARGAAM_RATIOS = [
    ("Market cap", r"Current Market Cap \(M Riyal\) ([\d,\.]+)", 1e6),
    ("Enterprise value", r"Enterprise Value \(EV\) \(M Riyal\) (-?[\d,\.]+)", 1e6),
    ("Shares outstanding", r"Shares Outstanding \(\(M\)\) ([\d,\.]+)", 1e6),
    ("EPS (TTM)", r"Recurring EPS \( Riyal\) \(TTM\) (-?[\d,\.]+)", 1),
    ("Book value / share", r"Book Value \(BV\) \( Riyal\) (-?[\d,\.]+)", 1),
    ("P/E (TTM)", r"(?<!Recurring )P/E \(TTM\) (-?[\d,\.]+)", 1),
    ("Price / book", r"Price/book (-?[\d,\.]+)", 1),
    ("Dividend yield %", r"Dividend Yield \(%\) \(Last Year\) (-?[\d,\.]+)", 1),
    ("ROA % (TTM)", r"Return on Average Assets \(%\) \(TTM\) (-?[\d,\.]+)", 1),
    ("ROE % (TTM)", r"Return on Average Equity \(%\) \(TTM\) (-?[\d,\.]+)", 1),
    ("EV / EBITDA", r"EV/adj EBITDA (-?[\d,\.]+)", 1),
    ("EV / Revenue", r"EV/Revenues (-?[\d,\.]+)", 1),
]


def _tok(text):
    text = str(text).strip()
    if text in ("", "-"):
        return None
    negative = text.startswith("(") and text.endswith(")")
    text = text.strip("()").replace(",", "").replace("%", "").strip()
    try:
        value = float(text)
    except ValueError:
        return None
    return -value if negative else value


def parse_argaam_report(text):
    """Annual table (rows = years) and key ratios from one Argaam company-report page (million Riyal)."""
    text = re.sub(r"\s+", " ", text)
    rows = {}
    labels = ["Revenues", "Gross income", "Operating income"]
    header = re.search(r"(?<!All )Period ([A-Za-z][A-Za-z &/\-\.\(\)']+?) Change ([A-Za-z][A-Za-z &/\-\.\(\)']+?) Change "
                       r"([A-Za-z][A-Za-z &/\-\.\(\)']+?) Change", text)
    if header:
        labels = [h.strip() for h in header.groups()]

    def put(year, **values):
        rows.setdefault(int(year), {}).update({k: v for k, v in values.items() if v is not None})

    million = 1e6
    for m in ARGAAM_RESULTS.finditer(text):
        a, b, c = _tok(m.group(2)), _tok(m.group(4)), _tok(m.group(6))
        put(m.group(1), **{
            "Revenue": a * million if a is not None else None,
            "Gross profit": b * million if b is not None else None,
            "Operating income": c * million if c is not None else None,
        })
    for m in ARGAAM_PROFIT.finditer(text):
        ni = _tok(m.group(2))
        put(m.group(1), **{"Net income": ni * million if ni is not None else None, "EPS": _tok(m.group(4))})
    for m in ARGAAM_MARGINS.finditer(text):
        put(m.group(1), **{"Gross margin %": _tok(m.group(2)), "Net margin %": _tok(m.group(4))})
    for m in ARGAAM_PERSHARE.finditer(text):
        put(m.group(1), **{"Book value per share": _tok(m.group(5))})

    frame = pd.DataFrame.from_dict(rows, orient="index").sort_index()
    frame.index.name = "Year"
    for column in ANNUAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = np.nan
    frame = frame[ANNUAL_COLUMNS]

    ratios = {}
    for name, pattern, scale in ARGAAM_RATIOS:
        m = re.search(pattern, text)
        if m:
            value = _tok(m.group(1))
            if value is not None:
                ratios[name] = value * scale
    return {"annual": frame, "ratios": ratios, "labels": labels}


def fetch_argaam_company(db, symbol):
    links = db.get_links(symbol)
    company_id = links.get("argaam_id")
    if not company_id:
        return None
    now = pd.Timestamp.now().year
    for year in (now - 1, now - 2, now):
        try:
            response = requests.get(
                f"https://www.argaam.com/en/financial-reports/company-report/{company_id}/{year}/1",
                headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
            if not response.ok:
                continue
            page = make_soup(response.text).get_text(" ", strip=True)
            if "Financial results" not in page:
                continue
            parsed = parse_argaam_report(page)
            if len(parsed["annual"].dropna(how="all")):
                parsed["source"] = "Argaam"
                return parsed
        except requests.RequestException:
            continue
    return None


# ---------------- Starta Markets (Egypt): 20 fiscal years ----------------

STARTA_LABELS = {
    "آخر سعر": "Last price", "نطاق 52 أسبوعاً": "52-week range", "القيمة السوقية": "Market cap",
    "مكرر الربحية": "P/E", "مكرر القيمة الدفترية": "Price / book", "ربحية السهم": "EPS",
    "الإيرادات": "Revenue (latest year)", "صافي الدخل": "Net income (latest year)",
    "العائد على حقوق المساهمين": "ROE %", "القيمة الدفترية للسهم": "Book value / share",
    "بيتا": "Beta", "متوسط 50 يوماً": "50-day average", "متوسط 200 يوم": "200-day average",
    "مؤشر القوة النسبية (RSI)": "RSI (14)",
}
STARTA_PROFILE = {
    "القطاع": "Sector", "السوق": "Market", "رمز السهم": "Ticker", "عملة التداول": "Currency",
    "رقم الأيزين (ISIN)": "ISIN", "سنة التأسيس": "Founded", "عدد الموظفين": "Employees",
    "الموقع الإلكتروني": "Website",
}


def parse_starta_financials(markup):
    soup = make_soup(markup)
    rows = {}
    for tr in soup.find_all("tr"):
        cells = [clean_text(td.get_text(" ", strip=True)) for td in tr.find_all(["td"])]
        if len(cells) < 8:
            continue
        year = re.match(r"(\d{4})", cells[0])
        if not year:
            continue
        rows[int(year.group(1))] = {
            "Revenue": parse_amount(cells[1]), "Net income": parse_amount(cells[2]),
            "EPS": parse_amount(cells[3]), "Free cash flow": parse_amount(cells[4]),
            "Total assets": parse_amount(cells[5]), "Total debt": parse_amount(cells[6]),
            "Dividend per share": parse_amount(cells[7]),
        }
    frame = pd.DataFrame.from_dict(rows, orient="index").sort_index()
    frame.index.name = "Year"
    for column in ANNUAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = np.nan
    return frame[ANNUAL_COLUMNS] if len(frame) else _empty_annual()


def parse_starta_overview(markup):
    lines = [clean_text(x) for x in make_soup(markup).get_text("\n").split("\n")]
    lines = [x for x in lines if x]
    stats, profile = {}, {}
    for at, line in enumerate(lines[:-1]):
        if line in STARTA_LABELS and STARTA_LABELS[line] not in stats:
            stats[STARTA_LABELS[line]] = lines[at + 1]
        elif line in STARTA_PROFILE and STARTA_PROFILE[line] not in profile:
            profile[STARTA_PROFILE[line]] = lines[at + 1]
    return stats, profile


def fetch_starta_company(db, symbol):
    code = symbol.split(".")[0]
    base = db.get_links(symbol).get("starta_url") or f"https://startamarkets.com/ar/symbol/{code}"
    base = base.split("?")[0].rstrip("/")
    headers = {"User-Agent": "Mozilla/5.0", "Accept-Language": "ar,en;q=0.8"}
    out = {"source": "Starta Markets", "stats": {}, "profile": {}, "annual": _empty_annual()}
    try:
        response = requests.get(base + "/financials", headers=headers, timeout=30)
        if response.ok:
            response.encoding = "utf-8"
            out["annual"] = parse_starta_financials(response.text)
    except requests.RequestException:
        pass
    try:
        response = requests.get(base, headers=headers, timeout=30)
        if response.ok:
            response.encoding = "utf-8"
            out["stats"], out["profile"] = parse_starta_overview(response.text)
    except requests.RequestException:
        pass
    if out["annual"].dropna(how="all").empty and not out["stats"]:
        return None
    return out


# ---------------- SEC EDGAR (US): 10+ years from the official filings ----------------

SEC_CONCEPTS = {
    "Revenue": ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax",
                "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueNet",
                "SalesRevenueGoodsNet", "RevenuesNetOfInterestExpense"],
    "Gross profit": ["GrossProfit"],
    "Operating income": ["OperatingIncomeLoss"],
    "Net income": ["NetIncomeLoss", "ProfitLoss"],
    "EPS": ["EarningsPerShareDiluted", "EarningsPerShareBasic"],
    "Dividend per share": ["CommonStockDividendsPerShareDeclared", "CommonStockDividendsPerShareCashPaid"],
    "Total assets": ["Assets"],
    "Total liabilities": ["Liabilities"],
    "Equity": ["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"],
    "Operating cash flow": ["NetCashProvidedByUsedInOperatingActivities"],
    "_capex": ["PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"],
}


def sec_annual_values(facts, tags):
    """{fiscal year end date: value} from 10-K filings; first tag wins, later tags fill gaps."""
    result = {}
    for tag in tags:
        node = facts.get("facts", {}).get("us-gaap", {}).get(tag)
        if not node:
            continue
        best = {}
        for unit_rows in node.get("units", {}).values():
            for entry in unit_rows:
                if not str(entry.get("form", "")).startswith("10-K") or entry.get("fp") != "FY":
                    continue
                end = entry.get("end")
                start = entry.get("start")
                if start:
                    try:
                        days = (pd.Timestamp(end) - pd.Timestamp(start)).days
                    except Exception:
                        continue
                    if not 340 <= days <= 380:
                        continue
                filed = entry.get("filed", "")
                if end not in best or filed > best[end][0]:
                    best[end] = (filed, entry.get("val"))
        for end, (_, value) in best.items():
            result.setdefault(end, value)
    return result


def sec_cik_for(ticker):
    cached = SEC_TICKERS.get("map")
    if cached is None:
        response = requests.get("https://www.sec.gov/files/company_tickers.json", headers=SEC_HEADERS, timeout=30)
        response.raise_for_status()
        cached = {v["ticker"].upper(): int(v["cik_str"]) for v in response.json().values()}
        SEC_TICKERS["map"] = cached
    return cached.get(ticker.upper())


SEC_TICKERS = {}


def build_sec_annual(facts):
    series = {name: sec_annual_values(facts, tags) for name, tags in SEC_CONCEPTS.items()}
    ends = sorted(set().union(*[set(v) for k, v in series.items() if k in ("Revenue", "Net income", "Total assets")]))
    rows = {}
    for end in ends:
        year = int(end[:4]) if int(end[5:7]) > 2 else int(end[:4]) - 1   # Jan/Feb year ends belong to the year before
        row = {name: series[name].get(end) for name in SEC_CONCEPTS if not name.startswith("_")}
        capex = series["_capex"].get(end)
        if row.get("Operating cash flow") is not None and capex is not None:
            row["Free cash flow"] = row["Operating cash flow"] - abs(capex)
        if row.get("Revenue") and row.get("Gross profit") is not None:
            row["Gross margin %"] = row["Gross profit"] / row["Revenue"] * 100
        if row.get("Revenue") and row.get("Net income") is not None:
            row["Net margin %"] = row["Net income"] / row["Revenue"] * 100
        rows[year] = row
    frame = pd.DataFrame.from_dict(rows, orient="index").sort_index()
    frame.index.name = "Year"
    for column in ANNUAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = np.nan
    return frame[ANNUAL_COLUMNS]


def fetch_sec_company(db, symbol):
    ticker = symbol.replace(".", "-")
    cik = sec_cik_for(ticker) or sec_cik_for(symbol)
    if not cik:
        return None
    key = f"sec_facts_{cik}"
    facts = db.fund_get(key, 24 * 3600)
    if facts is None:
        response = requests.get(
            f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json", headers=SEC_HEADERS, timeout=60)
        response.raise_for_status()
        facts = response.json()
        # keep only what is needed (the raw file is several MB)
        keep = {t for tags in SEC_CONCEPTS.values() for t in tags}
        facts = {"facts": {"us-gaap": {t: v for t, v in facts.get("facts", {}).get("us-gaap", {}).items() if t in keep}}}
        db.fund_put(key, facts)
    annual = build_sec_annual(facts)
    return {"source": "SEC EDGAR", "annual": annual} if len(annual.dropna(how="all")) else None


# ---------------- Yahoo Finance (all markets) ----------------

def _frame_to_plain(frame):
    if frame is None or getattr(frame, "empty", True):
        return pd.DataFrame()
    out = frame.copy()
    out.columns = [pd.Timestamp(c).strftime("%Y-%m-%d") if not isinstance(c, str) else c for c in out.columns]
    return out.dropna(how="all")


def fetch_yahoo_company(symbol):
    ticker = yf.Ticker(symbol)
    out = {}

    def grab(name, getter):
        try:
            value = getter()
            out[name] = value
        except Exception:
            out[name] = None

    grab("info", lambda: dict(ticker.info or {}))
    grab("income_annual", lambda: _frame_to_plain(ticker.income_stmt))
    grab("income_quarterly", lambda: _frame_to_plain(ticker.quarterly_income_stmt))
    grab("balance_annual", lambda: _frame_to_plain(ticker.balance_sheet))
    grab("balance_quarterly", lambda: _frame_to_plain(ticker.quarterly_balance_sheet))
    grab("cashflow_annual", lambda: _frame_to_plain(ticker.cashflow))
    grab("cashflow_quarterly", lambda: _frame_to_plain(ticker.quarterly_cashflow))
    grab("dividends", lambda: ticker.dividends)
    grab("splits", lambda: ticker.splits)
    grab("major_holders", lambda: ticker.major_holders)
    grab("institutional_holders", lambda: ticker.institutional_holders)
    grab("recommendations", lambda: ticker.recommendations_summary)
    grab("news", lambda: list(ticker.news or []))
    return out


def yahoo_annual_table(yahoo):
    """Standard annual table from Yahoo's income / balance / cash-flow statements (last ~4 years)."""
    income, balance, cash = (yahoo or {}).get("income_annual"), (yahoo or {}).get("balance_annual"), (yahoo or {}).get("cashflow_annual")
    wanted = [
        (income, "Total Revenue", "Revenue"), (income, "Gross Profit", "Gross profit"),
        (income, "Operating Income", "Operating income"), (income, "Net Income", "Net income"),
        (income, "Diluted EPS", "EPS"), (balance, "Total Assets", "Total assets"),
        (balance, "Total Liabilities Net Minority Interest", "Total liabilities"),
        (balance, "Total Debt", "Total debt"), (balance, "Stockholders Equity", "Equity"),
        (cash, "Operating Cash Flow", "Operating cash flow"), (cash, "Free Cash Flow", "Free cash flow"),
    ]
    rows = {}
    for frame, source_row, name in wanted:
        if frame is None or getattr(frame, "empty", True) or source_row not in frame.index:
            continue
        for column, value in frame.loc[source_row].items():
            try:
                year = int(str(column)[:4]) if int(str(column)[5:7]) > 2 else int(str(column)[:4]) - 1
            except ValueError:
                continue
            if pd.notna(value):
                rows.setdefault(year, {})[name] = float(value)
    frame = pd.DataFrame.from_dict(rows, orient="index").sort_index()
    frame.index.name = "Year"
    for column in ANNUAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = np.nan
    if len(frame):
        with np.errstate(divide="ignore", invalid="ignore"):
            frame["Gross margin %"] = frame["Gross margin %"].fillna(frame["Gross profit"] / frame["Revenue"] * 100)
            frame["Net margin %"] = frame["Net margin %"].fillna(frame["Net income"] / frame["Revenue"] * 100)
    return frame[ANNUAL_COLUMNS] if len(frame) else _empty_annual()


def merge_annual(*frames):
    """Earlier arguments win; later ones only fill years / columns that are missing."""
    out = None
    for frame in frames:
        if frame is None or frame.empty:
            continue
        out = frame.copy() if out is None else out.combine_first(frame)
    if out is None:
        return _empty_annual()
    return out[ANNUAL_COLUMNS].sort_index()


def revenue_table(annual, years=10):
    """Last `years` fiscal years of revenue with growth, net income and margin."""
    if annual is None or annual.empty or annual["Revenue"].dropna().empty:
        return pd.DataFrame(columns=["Year", "Revenue", "YoY %", "Net income", "Net margin %"])
    data = annual[["Revenue", "Net income"]].dropna(subset=["Revenue"]).copy()
    data["YoY %"] = data["Revenue"].pct_change(fill_method=None) * 100
    data["Net margin %"] = data["Net income"] / data["Revenue"] * 100
    data = data.tail(years).reset_index()
    return data[["Year", "Revenue", "YoY %", "Net income", "Net margin %"]]


def revenue_cagr(table):
    revenue = table["Revenue"].dropna()
    if len(revenue) < 2 or revenue.iloc[0] <= 0 or revenue.iloc[-1] <= 0:
        return None
    return ((revenue.iloc[-1] / revenue.iloc[0]) ** (1.0 / (len(revenue) - 1)) - 1) * 100


def get_company_financials(db, symbol, name="", force=False):
    """Everything known about one company. Cached for a few hours."""
    key = f"fin_v1_{symbol}"
    if not force:
        cached = db.fund_get(key, FIN_TTL)
        if cached is not None:
            return cached
    market = market_of(symbol)
    notes, stats, profile = [], {}, {}
    specific = None
    try:
        if market == "Saudi":
            specific = fetch_argaam_company(db, symbol)
        elif market == "Egypt":
            specific = fetch_starta_company(db, symbol)
        elif market == "USA":
            specific = fetch_sec_company(db, symbol)
    except Exception as error:
        notes.append(f"{market} source failed: {error}")
        specific = None

    try:
        yahoo = fetch_yahoo_company(symbol) if market != "Metals" or not symbol.startswith("^") else {}
    except Exception as error:
        notes.append(f"Yahoo failed: {error}")
        yahoo = {}

    yahoo_annual = yahoo_annual_table(yahoo)
    annual = merge_annual(specific["annual"] if specific else None, yahoo_annual)
    sources = []
    if specific and not specific["annual"].dropna(how="all").empty:
        sources.append(specific["source"])
    if not yahoo_annual.empty:
        sources.append("Yahoo Finance")

    info = (yahoo or {}).get("info") or {}
    if specific:
        stats.update(specific.get("ratios") or {})
        stats.update(specific.get("stats") or {})
        profile.update(specific.get("profile") or {})
    profile.setdefault("Sector", info.get("sector") or "")
    profile.setdefault("Industry", info.get("industry") or "")
    profile.setdefault("Website", info.get("website") or "")
    profile.setdefault("Employees", info.get("fullTimeEmployees") or "")
    profile.setdefault("Country", info.get("country") or "")
    profile.setdefault("City", info.get("city") or "")
    profile.setdefault("Exchange", info.get("fullExchangeName") or info.get("exchange") or "")
    profile.setdefault("Currency", info.get("financialCurrency") or info.get("currency") or CURRENCY_OF.get(market, ""))
    summary = info.get("longBusinessSummary") or ""

    for label, field, kind in (
        ("Market cap", "marketCap", "big"), ("Enterprise value", "enterpriseValue", "big"),
        ("P/E (trailing)", "trailingPE", "num"), ("P/E (forward)", "forwardPE", "num"),
        ("Price / book", "priceToBook", "num"), ("Price / sales", "priceToSalesTrailing12Months", "num"),
        ("Dividend yield %", "dividendYield", "pct"), ("Payout ratio %", "payoutRatio", "pct100"),
        ("Beta", "beta", "num"), ("52-week high", "fiftyTwoWeekHigh", "num"), ("52-week low", "fiftyTwoWeekLow", "num"),
        ("EPS (trailing)", "trailingEps", "num"), ("EPS (forward)", "forwardEps", "num"),
        ("Book value / share", "bookValue", "num"), ("ROE %", "returnOnEquity", "pct100"),
        ("ROA %", "returnOnAssets", "pct100"), ("Profit margin %", "profitMargins", "pct100"),
        ("Operating margin %", "operatingMargins", "pct100"), ("Gross margin %", "grossMargins", "pct100"),
        ("Revenue growth %", "revenueGrowth", "pct100"), ("Earnings growth %", "earningsGrowth", "pct100"),
        ("Total revenue (TTM)", "totalRevenue", "big"), ("EBITDA", "ebitda", "big"),
        ("Total cash", "totalCash", "big"), ("Total debt", "totalDebt", "big"),
        ("Operating cash flow", "operatingCashflow", "big"), ("Free cash flow", "freeCashflow", "big"),
        ("Debt / equity", "debtToEquity", "num"), ("Current ratio", "currentRatio", "num"),
        ("Shares outstanding", "sharesOutstanding", "big"), ("Float", "floatShares", "big"),
        ("Insiders hold %", "heldPercentInsiders", "pct100"), ("Institutions hold %", "heldPercentInstitutions", "pct100"),
        ("Analyst target (mean)", "targetMeanPrice", "num"), ("Analyst rating", "recommendationKey", "text"),
        ("Analysts", "numberOfAnalystOpinions", "num"),
    ):
        if label in stats or info.get(field) in (None, ""):
            continue
        value = info[field]
        if kind == "pct":     # Yahoo reports dividendYield either as 0.0123 or 1.23
            value = value * 100 if value < 1 else value
        elif kind == "pct100":
            value = value * 100
        stats[label] = value

    bundle = {
        "symbol": symbol, "name": name or info.get("longName") or symbol, "market": market,
        "currency": profile.get("Currency") or CURRENCY_OF.get(market, ""),
        "annual": annual, "sources": sources, "stats": stats, "profile": profile, "summary": summary,
        "yahoo": {k: v for k, v in (yahoo or {}).items() if k not in ("info",)},
        "notes": notes, "fetched": time.strftime("%Y-%m-%d %H:%M"),
    }
    db.fund_put(key, bundle)
    return bundle


PER_SHARE_ROWS = ("eps", "per share", "dividend per", "book value", "%", "ratio", "margin", "beta", "p/e", "price /")


def format_statement_value(label, value):
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return "–"
    if isinstance(value, str):
        return value
    if any(word in str(label).lower() for word in PER_SHARE_ROWS):
        return f"{value:,.2f}"
    return fmt_big(float(value))


def statement_display(frame):
    """DataFrame (rows = items, columns = periods) -> text cells, ready to show."""
    out = frame.copy().astype(object)
    for label in out.index:
        out.loc[label] = [format_statement_value(label, v) for v in frame.loc[label].tolist()]
    return out


def annual_display(annual):
    """Annual table (rows = years) -> text cells, newest year first."""
    data = annual.dropna(how="all").sort_index(ascending=False)
    shown = pd.DataFrame(index=data.index)
    for column in data.columns:
        if data[column].dropna().empty:
            continue
        shown[column] = [format_statement_value(column, v) for v in data[column].tolist()]
    return shown


def stat_display(label, value):
    if isinstance(value, str):
        return value
    if value is None:
        return "–"
    if abs(value) >= 1e6 and "%" not in label:
        return fmt_big(value)
    return f"{value:,.2f}"


def news_items(bundle):
    items = []
    for entry in bundle["yahoo"].get("news") or []:
        content = entry.get("content") if isinstance(entry, dict) else None
        content = content or entry
        title = content.get("title") or entry.get("title") if isinstance(content, dict) else None
        if not title:
            continue
        link = ((content.get("canonicalUrl") or {}).get("url") if isinstance(content, dict) else None) or entry.get("link", "")
        when = content.get("pubDate") or entry.get("providerPublishTime") or ""
        publisher = ((content.get("provider") or {}).get("displayName") if isinstance(content, dict) else "") or entry.get("publisher", "")
        items.append({"title": title, "link": link, "date": str(when)[:10], "publisher": publisher})
    return items


def financials_workbook(bundle, path_or_buffer):
    """One Excel file with every table of the company."""
    with pd.ExcelWriter(path_or_buffer) as writer:
        pd.DataFrame(
            [{"Item": k, "Value": v} for k, v in {**bundle["profile"], **bundle["stats"]}.items()]
        ).to_excel(writer, sheet_name="Overview", index=False)
        annual = bundle["annual"]
        if not annual.empty:
            annual.to_excel(writer, sheet_name="Annual (all years)")
            revenue_table(annual, 30).to_excel(writer, sheet_name="Revenue", index=False)
        for key, title in (
            ("income_annual", "Income annual"), ("income_quarterly", "Income quarterly"),
            ("balance_annual", "Balance annual"), ("balance_quarterly", "Balance quarterly"),
            ("cashflow_annual", "Cash flow annual"), ("cashflow_quarterly", "Cash flow quarterly"),
        ):
            frame = bundle["yahoo"].get(key)
            if frame is not None and not getattr(frame, "empty", True):
                frame.to_excel(writer, sheet_name=title)
        dividends = bundle["yahoo"].get("dividends")
        if dividends is not None and len(dividends):
            dividends.tz_localize(None).to_frame("Dividend").to_excel(writer, sheet_name="Dividends")


def alert_text(alert, names=None):
    name = (names or {}).get(alert["symbol"], "")
    kind = {"AI_BUY": "AI BUY", "AI_SELL": "AI SELL"}.get(alert["kind"], "BUY")
    icon = {"AI_BUY": "🤖🟢", "AI_SELL": "🤖🔴"}.get(alert["kind"], "🟢")
    ai = (
        f"  AI {alert['prob'] * 100:.0f}%"
        if alert.get("prob") is not None
        else ""
    )
    return (
        f"{icon} {kind}  {short_symbol(alert['symbol'])} {name} "
        f"[{alert['tf']}]  {alert['price']:,.2f}{ai}"
    )


def telegram_credentials(db):
    token = (db.get_setting("telegram_token", "") or os.environ.get("TELEGRAM_BOT_TOKEN", "")).strip()
    chat = str(db.get_setting("telegram_chat", "") or os.environ.get("TELEGRAM_CHAT_ID", "")).strip()
    return token, chat


def _telegram_call(token, method, payload=None, timeout=20):
    """Returns (ok, data_or_error_text)."""
    url = f"https://api.telegram.org/bot{token}/{method}"
    for attempt in range(3):
        try:
            response = requests.post(url, data=payload or {}, timeout=timeout)
            try:
                body = response.json()
            except ValueError:
                body = {}
            if response.status_code == 429:
                wait = int((body.get("parameters") or {}).get("retry_after", 3))
                time.sleep(min(wait, 30))
                continue
            if response.ok and body.get("ok", True):
                return True, body.get("result", body)
            return False, body.get("description") or f"HTTP {response.status_code}"
        except requests.RequestException as exc:
            if attempt == 2:
                return False, f"network error: {exc}"
            time.sleep(2)
    return False, "Telegram is rate-limiting, try again later"


def telegram_check(token):
    """Validates the token. Returns (ok, '@botname' or error text)."""
    ok, data = _telegram_call(token.strip(), "getMe")
    if ok:
        return True, "@" + str(data.get("username", "bot"))
    return False, str(data)


def telegram_find_chats(token):
    """Chats that wrote to the bot (send /start to it first). Returns (ok, [(id, name)] or error)."""
    ok, data = _telegram_call(token.strip(), "getUpdates", {"timeout": 0, "limit": 100})
    if not ok:
        return False, str(data)
    found = {}
    for update in data if isinstance(data, list) else []:
        message = (
            update.get("message") or update.get("channel_post")
            or update.get("edited_message") or (update.get("my_chat_member") or {})
        )
        chat = message.get("chat") if isinstance(message, dict) else None
        if chat and chat.get("id") is not None:
            name = chat.get("title") or " ".join(
                x for x in (chat.get("first_name"), chat.get("last_name")) if x
            ) or chat.get("username") or str(chat["id"])
            found[str(chat["id"])] = name
    return True, list(found.items())


def split_list(text):
    """Recipients typed one per line (or separated by , or ;) -> unique clean list."""
    seen, out = set(), []
    for part in re.split(r"[\n,;]+", str(text or "")):
        part = part.strip()
        if part and part not in seen:
            seen.add(part)
            out.append(part)
    return out


def telegram_chats(db):
    return split_list(telegram_credentials(db)[1])


def telegram_send_many(db, text, html_mode=False):
    """Sends to every chat id. Returns [(chat, ok, error)]."""
    token = telegram_credentials(db)[0]
    chats = telegram_chats(db)
    if not token or not chats:
        return [("(none)", False, "Bot token or chat id is empty")]
    out = []
    for chat in chats:
        payload = {"chat_id": chat, "text": text[:4000], "disable_web_page_preview": "true"}
        if html_mode:
            payload["parse_mode"] = "HTML"
        ok, data = _telegram_call(token, "sendMessage", payload)
        out.append((chat, ok, "" if ok else str(data)))
    return out


def telegram_send(db, text, html_mode=False):
    """Returns (all_ok, error text)."""
    results = telegram_send_many(db, text, html_mode)
    bad = [f"{chat}: {err}" for chat, ok, err in results if not ok]
    return (not bad), "; ".join(bad)


def send_telegram(db, text):
    return telegram_send(db, text)[0]


# ============================================================
# WHATSAPP (Twilio or CallMeBot) AND E-MAIL (SMTP)
# ============================================================

def normalize_phone(number):
    digits = re.sub(r"[^\d+]", "", str(number or ""))
    if digits.startswith("00"):
        digits = "+" + digits[2:]
    if not digits.startswith("+"):
        digits = "+" + digits
    return digits if 9 <= len(digits) <= 16 else ""


def whatsapp_recipients(db):
    """Lines: '+9665xxxxxxx'  or (CallMeBot) '+9665xxxxxxx:apikey'. Returns [(phone, apikey)]."""
    out = []
    for item in split_list(db.get_setting("wa_numbers", "")):
        phone, _, key = item.partition(":")
        phone = normalize_phone(phone)
        if phone:
            out.append((phone, key.strip()))
    return out


def whatsapp_send_many(db, text):
    """Returns [(phone, ok, error)]."""
    provider = db.get_setting("wa_provider", "callmebot")
    recipients = whatsapp_recipients(db)
    if not recipients:
        return [("(none)", False, "No WhatsApp numbers entered")]
    out = []
    if provider == "twilio":
        sid = str(db.get_setting("wa_sid", "")).strip()
        token = str(db.get_setting("wa_token", "")).strip()
        sender = normalize_phone(db.get_setting("wa_from", ""))
        if not (sid and token and sender):
            return [(p, False, "Twilio account SID, auth token and sender number are required")
                    for p, _ in recipients]
        for phone, _ in recipients:
            try:
                response = requests.post(
                    f"https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json",
                    data={"From": f"whatsapp:{sender}", "To": f"whatsapp:{phone}", "Body": text[:1500]},
                    auth=(sid, token), timeout=25,
                )
                if response.status_code in (200, 201):
                    out.append((phone, True, ""))
                else:
                    try:
                        error = response.json().get("message", f"HTTP {response.status_code}")
                    except ValueError:
                        error = f"HTTP {response.status_code}"
                    out.append((phone, False, error))
            except requests.RequestException as exc:
                out.append((phone, False, f"network error: {exc}"))
            time.sleep(1.0)
    else:  # CallMeBot: every number has its own API key
        for phone, key in recipients:
            if not key:
                out.append((phone, False, "API key missing - write the line as +number:apikey"))
                continue
            try:
                response = requests.get(
                    "https://api.callmebot.com/whatsapp.php",
                    params={"phone": phone, "text": text[:1000], "apikey": key}, timeout=25,
                )
                body = re.sub(r"<[^>]+>", " ", response.text).strip()
                ok = response.status_code == 200 and (
                    "queued" in body.lower() or "message sent" in body.lower())
                out.append((phone, ok, "" if ok else (body[:160] or f"HTTP {response.status_code}")))
            except requests.RequestException as exc:
                out.append((phone, False, f"network error: {exc}"))
            time.sleep(1.5)
    return out


def email_send_many(db, subject, body_text, body_html=None):
    """One message to all recipients (they cannot see each other). Returns [(address, ok, error)]."""
    import smtplib
    import ssl
    from email.message import EmailMessage

    recipients = [a for a in split_list(db.get_setting("mail_to", "")) if "@" in a]
    host = str(db.get_setting("smtp_host", "")).strip()
    user = str(db.get_setting("smtp_user", "")).strip()
    password = str(db.get_setting("smtp_password", ""))
    sender = str(db.get_setting("mail_from", "")).strip() or user
    security = str(db.get_setting("smtp_security", "STARTTLS"))
    try:
        port = int(db.get_setting("smtp_port", 587))
    except (TypeError, ValueError):
        port = 587
    if not recipients:
        return [("(none)", False, "No e-mail recipients entered")]
    if not host or not sender:
        return [(r, False, "SMTP server and sender address are required") for r in recipients]

    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = sender
    message["To"] = "Undisclosed recipients <" + sender + ">"
    message.set_content(body_text)
    if body_html:
        message.add_alternative(body_html, subtype="html")
    try:
        context = ssl.create_default_context()
        if security == "SSL":
            server = smtplib.SMTP_SSL(host, port, timeout=30, context=context)
        else:
            server = smtplib.SMTP(host, port, timeout=30)
            if security == "STARTTLS":
                server.starttls(context=context)
        with server:
            if user:
                server.login(user, password)
            refused = server.send_message(message, to_addrs=recipients)
        return [
            (r, r not in refused, "" if r not in refused else str(refused[r]))
            for r in recipients
        ]
    except Exception as exc:  # noqa: BLE001 - every SMTP/network problem is reported to the person
        return [(r, False, f"{type(exc).__name__}: {exc}") for r in recipients]


def telegram_settings(db):
    """Global switches plus, for every timeframe, whether to send and the minimum AI %."""
    def fraction(value, default=0.55):
        try:
            return max(0.0, min(1.0, float(value)))
        except (TypeError, ValueError):
            return default

    default_min = fraction(db.get_setting("telegram_min", 0.55))
    saved = db.get_setting("telegram_tf", {})
    saved = saved if isinstance(saved, dict) else {}
    frames = {}
    for tf in ALL_TIMEFRAMES:
        entry = saved.get(tf) if isinstance(saved.get(tf), dict) else {}
        frames[tf] = {
            "on": bool(entry.get("on", True)),
            "min": fraction(entry.get("min", default_min), default_min),
        }
    return {
        "min": default_min,
        "tfs": frames,
        "telegram_on": bool(db.get_setting("telegram_on", True)),
        "whatsapp_on": bool(db.get_setting("wa_on", False)),
        "email_on": bool(db.get_setting("mail_on", False)),
        "ai_buy": bool(db.get_setting("telegram_ai_buy", True)),
        "ai_sell": bool(db.get_setting("telegram_ai_sell", True)),
        "plain_buy": bool(db.get_setting("telegram_plain_buy", False)),
    }


def save_telegram_frames(db, frames):
    """frames: {tf: (send_bool, minimum_fraction)}"""
    db.set_setting("telegram_tf", {
        tf: {"on": bool(on), "min": max(0.0, min(1.0, float(minimum)))}
        for tf, (on, minimum) in frames.items()
    })


def telegram_alert_block(alert, names=None):
    name = html.escape(str((names or {}).get(alert["symbol"], "")))
    ticker = html.escape(short_symbol(alert["symbol"]))
    sell = alert["kind"] == "AI_SELL"
    ai = alert["kind"] in ("AI_BUY", "AI_SELL")
    icon = "🔴" if sell else "🟢"
    title = "AI SELL" if sell else ("AI BUY" if ai else "BUY")
    lines = [
        f"{icon}{'🤖' if ai else ''} <b>{title}</b> · <b>{ticker}</b> {name}".rstrip(),
        f"Market: {html.escape(MARKET_LABELS.get(alert['market'], str(alert['market'])))}",
        f"Timeframe: {html.escape(TF_LABELS.get(alert['tf'], str(alert['tf'])))}",
        f"Price: {alert['price']:,.2f}",
    ]
    if alert.get("prob") is not None:
        lines.append(f"AI confidence: <b>{alert['prob'] * 100:.0f}%</b>")
    lines.append(f"Signal bar: {html.escape(str(alert['bar_date']))}")
    return "\n".join(lines)


def telegram_alert_line(alert, names=None):
    name = html.escape(str((names or {}).get(alert["symbol"], "")))
    icon = "🔴 SELL" if alert["kind"] == "AI_SELL" else "🟢 BUY"
    prob = f" · {alert['prob'] * 100:.0f}%" if alert.get("prob") is not None else ""
    return (
        f"{icon} <b>{html.escape(short_symbol(alert['symbol']))}</b> {name} · "
        f"{html.escape(TF_LABELS.get(alert['tf'], str(alert['tf'])))} · {alert['price']:,.2f}{prob}"
    )


def plain_alert_block(alert, names=None):
    name = str((names or {}).get(alert["symbol"], ""))
    sell = alert["kind"] == "AI_SELL"
    ai = alert["kind"] in ("AI_BUY", "AI_SELL")
    title = "AI SELL" if sell else ("AI BUY" if ai else "BUY")
    lines = [
        f"{'🔴' if sell else '🟢'} *{title}* - {short_symbol(alert['symbol'])} {name}".rstrip(),
        f"Market: {MARKET_LABELS.get(alert['market'], alert['market'])}",
        f"Timeframe: {TF_LABELS.get(alert['tf'], alert['tf'])}",
        f"Price: {alert['price']:,.2f}",
    ]
    if alert.get("prob") is not None:
        lines.append(f"AI confidence: {alert['prob'] * 100:.0f}%")
    lines.append(f"Signal bar: {alert['bar_date']}")
    return "\n".join(lines)


def plain_alert_line(alert, names=None):
    name = str((names or {}).get(alert["symbol"], ""))
    side = "SELL" if alert["kind"] == "AI_SELL" else "BUY"
    icon = "🔴" if side == "SELL" else "🟢"
    prob = f" | {alert['prob'] * 100:.0f}%" if alert.get("prob") is not None else ""
    return (
        f"{icon} {side} {short_symbol(alert['symbol'])} {name} | "
        f"{TF_LABELS.get(alert['tf'], alert['tf'])} | {alert['price']:,.2f}{prob}"
    )


def _chunks(lines, limit, head=""):
    batch, size = [], len(head)
    for line in lines + [None]:
        if line is None or size + len(line) + 1 > limit:
            if batch:
                yield head + "\n".join(batch)
            batch, size = [], len(head)
        if line is not None:
            batch.append(line)
            size += len(line) + 1


def email_content(chosen, names):
    first = chosen[0]
    if len(chosen) == 1:
        kind = {"AI_BUY": "AI BUY", "AI_SELL": "AI SELL"}.get(first["kind"], "BUY")
        prob = f" · {first['prob'] * 100:.0f}%" if first.get("prob") is not None else ""
        subject = (
            f"{kind} {short_symbol(first['symbol'])} {(names or {}).get(first['symbol'], '')}"
            f" · {TF_LABELS.get(first['tf'], first['tf'])}{prob}"
        ).replace("  ", " ")
    else:
        subject = f"{len(chosen)} new signals (Chart Viewer)"
    text = "\n\n".join(plain_alert_block(a, names).replace("*", "") for a in chosen)
    rows = []
    for a in chosen:
        sell = a["kind"] == "AI_SELL"
        colour = "#dc2626" if sell else "#15803d"
        label = "AI SELL" if sell else ("AI BUY" if a["kind"] == "AI_BUY" else "BUY")
        prob = f"{a['prob'] * 100:.0f}%" if a.get("prob") is not None else "-"
        rows.append(
            "<tr>"
            f"<td style='padding:6px 10px;color:{colour};font-weight:700'>{label}</td>"
            f"<td style='padding:6px 10px'><b>{html.escape(short_symbol(a['symbol']))}</b> "
            f"{html.escape(str((names or {}).get(a['symbol'], '')))}</td>"
            f"<td style='padding:6px 10px'>{html.escape(MARKET_LABELS.get(a['market'], str(a['market'])))}</td>"
            f"<td style='padding:6px 10px'>{html.escape(TF_LABELS.get(a['tf'], str(a['tf'])))}</td>"
            f"<td style='padding:6px 10px;text-align:right'>{a['price']:,.2f}</td>"
            f"<td style='padding:6px 10px;text-align:right'>{prob}</td>"
            f"<td style='padding:6px 10px'>{html.escape(str(a['bar_date']))}</td>"
            "</tr>"
        )
    body = (
        "<div style='font-family:Segoe UI,Arial,sans-serif'>"
        "<h3 style='color:#0b1b33'>Chart Viewer alerts</h3>"
        "<table style='border-collapse:collapse;font-size:14px'>"
        "<tr style='background:#e6edf8'><th style='padding:6px 10px'>Signal</th>"
        "<th style='padding:6px 10px'>Company</th><th style='padding:6px 10px'>Market</th>"
        "<th style='padding:6px 10px'>TF</th><th style='padding:6px 10px'>Price</th>"
        "<th style='padding:6px 10px'>AI</th><th style='padding:6px 10px'>Bar</th></tr>"
        + "".join(rows) + "</table></div>"
    )
    return subject, text, body


def _record_delivery(db, results):
    failed = [f"{ch}: {who}: {err}" for ch, who, ok, err in results if not ok]
    delivered = sum(1 for r in results if r[2])
    db.set_setting("notify_last", {
        "ts": time.strftime("%Y-%m-%d %H:%M:%S"), "ok": delivered, "failed": failed[:10],
    })
    if failed:
        print("[notify] failed -> " + " | ".join(failed[:6]), flush=True)


def select_alerts_for_notification(db, alerts):
    cfg = telegram_settings(db)
    chosen = []
    for alert in alerts:
        kind = alert["kind"]
        prob = alert.get("prob")
        frame = cfg["tfs"].get(alert["tf"], {"on": True, "min": cfg["min"]})
        if not frame["on"]:
            continue
        if kind == "AI_BUY" and cfg["ai_buy"] and prob is not None and prob >= frame["min"]:
            chosen.append(alert)
        elif kind == "AI_SELL" and cfg["ai_sell"] and prob is not None and prob >= frame["min"]:
            chosen.append(alert)
        elif kind == "BUY" and cfg["plain_buy"]:
            chosen.append(alert)
    chosen.sort(key=lambda a: -(a.get("prob") or 0))
    return cfg, chosen


def notify_alerts(db, alerts, names=None):
    """Sends the alerts that match the rules to every enabled channel and recipient."""
    if not alerts:
        return
    cfg, chosen = select_alerts_for_notification(db, alerts)
    if not chosen:
        return

    results = []   # (channel, recipient, ok, error)

    if cfg["telegram_on"] and telegram_credentials(db)[0] and telegram_chats(db):
        if len(chosen) <= 3:
            texts = [telegram_alert_block(a, names) for a in chosen]
        else:
            lines = [telegram_alert_line(a, names) for a in chosen]
            texts = list(_chunks(lines, 3300, f"🤖 <b>{len(chosen)} new signals</b>\n"))
        for text in texts:
            for chat, ok, err in telegram_send_many(db, text, html_mode=True):
                results.append(("Telegram", chat, ok, err))
            if len(texts) > 1:
                time.sleep(1.2)

    if cfg["whatsapp_on"] and whatsapp_recipients(db):
        if len(chosen) <= 3:
            texts = [plain_alert_block(a, names) for a in chosen]
        else:
            lines = [plain_alert_line(a, names) for a in chosen]
            texts = list(_chunks(lines, 900, f"🤖 *{len(chosen)} new signals*\n"))
        for text in texts:
            for phone, ok, err in whatsapp_send_many(db, text):
                results.append(("WhatsApp", phone, ok, err))

    if cfg["email_on"] and split_list(db.get_setting("mail_to", "")):
        subject, text, body = email_content(chosen, names)
        for address, ok, err in email_send_many(db, subject, text, body):
            results.append(("Email", address, ok, err))

    if results:
        _record_delivery(db, results)
    if any(r[2] for r in results):
        db.mark_alerts_sent([a["id"] for a in chosen])


def notify_test(db, channel):
    """channel: Telegram | WhatsApp | Email. Returns [(recipient, ok, error)]."""
    message = "✅ Chart Viewer: test alert"
    if channel == "Telegram":
        return telegram_send_many(db, message)
    if channel == "WhatsApp":
        return whatsapp_send_many(db, message)
    return email_send_many(
        db, "Chart Viewer: test alert",
        "This is a test alert from Chart Viewer.\nYour e-mail notifications work.",
        "<p>This is a test alert from <b>Chart Viewer</b>.<br>Your e-mail notifications work.</p>")


def describe_results(results):
    lines = []
    for who, ok, err in results:
        lines.append(f"{'✅' if ok else '❌'} {who}" + ("" if ok else f" - {err}"))
    return "\n".join(lines)


class Updater:
    def __init__(self, db):
        self.db = db
        self.thread = None
        self.stop_flag = threading.Event()
        self.wake = threading.Event()
        self.owner = f"{os.getpid()}-{id(self)}"
        self.ai_cache = {}
        self.persisted = 0.0
        self.last_fill = {}

        self.state = {
            "busy": False,
            "message": "Not started",
            "market": "",
            "progress": 0.0,
            "cycle": 0,
            "last_ok": None,
            "error": "",
        }

    def interval(self):
        try:
            return max(30, int(self.db.get_setting("live_interval", DEFAULT_LIVE_INTERVAL)))
        except (TypeError, ValueError):
            return DEFAULT_LIVE_INTERVAL

    def enabled_markets(self):
        chosen = self.db.get_setting("markets", list(MARKETS))
        return [m for m in MARKETS if m in chosen]

    def other_running(self):
        owner = self.db.get_setting("updater_owner", None)
        if not owner or owner.get("owner") == self.owner:
            return False
        return time.time() - owner.get("ts", 0) < max(120, 2 * self.interval())

    def heartbeat(self):
        self.db.set_setting(
            "updater_owner", {"owner": self.owner, "ts": time.time()}
        )

    def say(self, message, progress=None, market=None):
        self.state["message"] = message
        if progress is not None:
            self.state["progress"] = progress
        if market is not None:
            self.state["market"] = market
        if time.time() - self.persisted > 1.0:
            self.persisted = time.time()
            try:
                self.db.set_setting("updater_state", self.state)
                self.heartbeat()
            except Exception:
                pass

    def public_state(self):
        alive = bool(self.thread and self.thread.is_alive())
        state = dict(self.state)
        other = self.other_running()
        if other and not alive:
            shared = self.db.get_setting("updater_state", {}) or {}
            state.update(shared)
        state["running"] = alive or other
        state["own"] = alive
        state["interval"] = self.interval()
        return state

    def start(self):
        if self.thread and self.thread.is_alive():
            return True
        if self.other_running():
            return False
        self.stop_flag.clear()
        self.heartbeat()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()
        return True

    def stop(self):
        self.stop_flag.set()
        self.wake.set()

    def request(self, markets=None, mode="live"):
        self.db.set_setting("update_request", {
            "markets": list(markets) if markets else ["*"],
            "mode": mode,
            "ts": time.time(),
        })
        self.wake.set()

    def _wait(self, seconds):
        end = time.time() + seconds
        while time.time() < end and not self.stop_flag.is_set():
            if self.wake.wait(timeout=2):
                self.wake.clear()
                return
            if self.db.get_setting("update_request"):
                return
            self.heartbeat()

    def _loop(self):
        while not self.stop_flag.is_set():
            try:
                self.cycle()
            except Exception as error:
                traceback.print_exc()
                self.state["error"] = str(error)
            self.say("Waiting for the next update", 0.0, "")
            self._wait(self.interval())
        self.say("Stopped", 0.0, "")

    def cycle(self):
        db = self.db
        request = db.get_setting("update_request")
        if request:
            db.set_setting("update_request", None)

        forced = {}
        if request:
            for market in request.get("markets", []):
                forced[market] = request.get("mode", "live")

        enabled = self.enabled_markets()
        self.state["busy"] = True
        changed = False

        for market in MARKETS:
            mode = forced.get(market) or forced.get("*")
            if mode is None:
                if market not in enabled:
                    continue
                if market_is_active(market) or db.signal_count(market) == 0:
                    mode = "auto"
                elif self.history_pending(market):
                    mode = "history"
                else:
                    continue

            if self.stop_flag.is_set():
                break
            if mode == "history":
                self.last_fill[market] = time.time()
            self.update_market(market, mode)
            changed = True

        self.state["busy"] = False
        if changed:
            self.state["cycle"] += 1
            self.state["last_ok"] = time.time()
            db.bump_version()

    def history_pending(self, market):
        """True while a closed market still needs its daily history sync, or
        some companies have no prices at all (checked at most every 10 min)."""
        db = self.db
        if time.time() - self.last_fill.get(market, 0) < 600:
            return False
        today = time.strftime("%Y-%m-%d")
        no_companies = market != "Metals" and not db.load_companies(market)
        daily_due = (
            db.get_setting(f"history_day_{market}", "") != today
            and not market_is_open(market)
        )
        missing = set(db.symbols_without_prices(market)) - db.history_backoff()
        return bool(no_companies or daily_due or missing)

    def _ai(self, market):
        model_id = self.db.latest_model_id(market)
        if model_id is None:
            return None
        cached = self.ai_cache.get(market)
        if cached and cached.get("id") == model_id:
            return cached
        bundle = self.db.load_latest_model(market)
        self.ai_cache[market] = bundle
        return bundle

    def _companies(self, market, force):
        db = self.db
        stamp = db.get_setting(f"companies_ts_{market}", 0)
        have = db.company_list(market)
        saved, _ = stored_company_list(db, market)
        if force or not saved or time.time() - stamp > 12 * 3600:
            companies, note, error = load_company_list(db, market)
            if companies and not error and "offline" not in note and "built-in" not in note:
                db.set_setting(f"companies_ts_{market}", time.time())
                try:
                    store_english_names(db, market, companies)
                except Exception:
                    traceback.print_exc()
            have = db.company_list(market)
        return have

    def update_market(self, market, mode="auto"):
        db = self.db
        label = MARKET_LABELS[market]
        stop = self.stop_flag.is_set

        try:
            self.say(f"{label}: company list", 0.0, market)
            companies = self._companies(market, mode == "full")
            symbols = list(companies)
            if not symbols:
                return

            if mode == "history":
                self.last_fill[market] = time.time()

            if mode != "evaluate":
                today = time.strftime("%Y-%m-%d")
                done_day = db.get_setting(f"history_day_{market}", "")
                history_all = (
                    mode == "full"
                    or done_day == ""
                    or (done_day != today and not market_is_open(market))
                )
                last = db.last_dates_for(symbols)
                if mode == "full":
                    db.reset_status(market)
                backoff = set() if mode == "full" else db.history_backoff()
                targets = [
                    s for s in (symbols if history_all else
                                [x for x in symbols if x not in last])
                    if s not in backoff or mode == "full"
                ]
                if targets:
                    items = [(s, companies[s]) for s in targets]
                    total = len(items)
                    bad = []
                    for count, ((symbol, name), state, df) in enumerate(
                        iter_histories(db, items, stop=stop), start=1
                    ):
                        if state != "ok" or df is None or df.empty:
                            bad.append(short_symbol(symbol))
                        self.say(
                            f"{label}: history {count}/{total}"
                            + (f" ({len(bad)} failed)" if bad else ""),
                            count / total,
                            market
                        )
                    if bad:
                        print(f"[history] {label}: {len(bad)} of {total} without data "
                              f"(will be retried): {', '.join(bad[:25])}"
                              + (" ..." if len(bad) > 25 else ""), flush=True)

                if history_all and not stop():
                    if market == "Metals" or len(symbols) > len(INDICES.get(market, {})):
                        db.set_setting(f"history_day_{market}", today)
                    try:
                        self.say(f"{label}: prices / P/E", 0.0, market)
                        refresh_quotes(db, market, symbols, stop=stop)
                        db.rebuild_market(market)
                        resolve_predictions(db)
                        db.prune_bars()
                    except Exception:
                        traceback.print_exc()
                elif targets and not stop() and db.load_market(market) is None:
                    try:
                        db.rebuild_market(market)
                    except Exception:
                        traceback.print_exc()

                inactive = db.inactive_symbols(market)
                active = [s for s in symbols if s not in inactive]

            if mode not in ("evaluate", "history"):
                self.say(f"{label}: live prices", 0.0, market)
                live_update(
                    db,
                    active,
                    progress=lambda c, t: self.say(
                        f"{label}: live prices {c}/{t}", c / max(1, t), market
                    ),
                    stop=stop
                )

                if db.get_setting("intraday", True):
                    try:
                        self.say(f"{label}: 30 minute bars", 0.0, market)
                        intraday_update(
                            db,
                            market,
                            active,
                            force=mode == "full",
                            progress=lambda c, t: self.say(
                                f"{label}: 30 minute bars {c}/{t}",
                                c / max(1, t),
                                market
                            ),
                            stop=stop,
                            budget_seconds=max(60, int(self.interval() * 0.8)),
                        )
                    except Exception:
                        traceback.print_exc()

            self.say(f"{label}: signals", 0.0, market)
            ai = self._ai(market)
            threshold = float(
                db.get_setting("ai_threshold", DEFAULT_AI_THRESHOLD)
            )
            judged, new = evaluate_signals(
                db, market, symbols, ai, db.load_market(market), threshold,
                stop=stop
            )
            notify_alerts(db, new, companies)
            db.set_setting(f"last_update_{market}", time.time())
            if new:
                self.say(f"{label}: {len(new)} new alert(s)", 1.0, market)

        except Exception as error:
            traceback.print_exc()
            self.state["error"] = f"{label}: {error}"
            self.say(f"{label}: error - {error}", 0.0, market)


# ============================================================
# ACCURACY TEXTS
# ============================================================

def score_lines(df, current_tf, horizon, intraday=None):
    lines = [
        f"Accuracy judged {horizon} bar(s) after each signal.",
        "Format: Signals | Accuracy | Baseline | Average move",
        "Baseline = percentage of all bars moving in the signal direction."
    ]
    for tf in ALL_TIMEFRAMES:
        marker = "▶" if tf == current_tf else " "
        source = intraday if tf == INTRADAY_TF else df
        data = (
            resample_ohlc(source, tf)
            if source is not None and len(source)
            else pd.DataFrame(columns=ALL_COLS)
        )
        if len(data) < 3:
            lines.append(f"{marker} {TF_LABELS[tf]}: Not enough data")
            continue

        parts = []
        for label, signal_fn, direction in (
            ("Buy ▲", stop_signal, +1),
            ("Sell ▼", exit_signal, -1)
        ):
            result = signal_score(data, signal_fn(data), horizon, direction)
            if result["n"] == 0:
                parts.append(f"{label}: No signals to judge")
            else:
                parts.append(
                    f"{label}: {result['n']} signals | "
                    f"{result['hit']:.1f}% "
                    f"({result['base']:.1f}% baseline) | "
                    f"{result['avg']:+.2f}%"
                )
        lines.append(f"{marker} {TF_LABELS[tf]}: " + "     ".join(parts))
    return lines


def ai_lines(db, ai, threshold, horizon):
    lines = [
        f"AI walk-forward test on ALL companies (trained for "
        f"{ai['horizon']} bar(s), min confidence {threshold * 100:.0f}%):",
        "  raw signals -> AI-approved (signals | accuracy | avg move)"
        "   AUC: 0.50 = no skill",
    ]
    if horizon != ai["horizon"]:
        lines.append(
            f"  NOTE: the Horizon ({horizon}) differs from "
            f"the trained horizon ({ai['horizon']}) - train again."
        )

    for tf in ALL_TIMEFRAMES:
        parts = []
        for label, direction in (("Buy ▲", +1), ("Sell ▼", -1)):
            r = ai_report(ai, (tf, direction), threshold)
            if r is None:
                parts.append(f"{label}: not trained")
                continue
            auc = (
                f"AUC {r['auc']:.2f}"
                if np.isfinite(r["auc"])
                else "AUC n/a"
            )
            if r["n"] == 0:
                parts.append(
                    f"{label}: {r['n_all']} | {r['hit_all']:.1f}% "
                    f"-> none pass ({auc})"
                )
            else:
                parts.append(
                    f"{label}: {r['n_all']} | {r['hit_all']:.1f}% "
                    f"-> {r['n']} | {r['hit']:.1f}% | {r['avg']:+.2f}% "
                    f"({auc})"
                )
        lines.append(f"  {tf}: " + "     ".join(parts))

    try:
        live, pending = db.live_record(ai.get("id"), threshold)
    except Exception:
        live, pending = {}, 0

    if live or pending:
        lines.append(
            f"Live record of this model (judged on real prices later; "
            f"{pending} still waiting):"
        )
        for tf in ALL_TIMEFRAMES:
            parts = []
            for label, direction in (("Buy ▲", +1), ("Sell ▼", -1)):
                r = live.get((tf, direction))
                if r is None:
                    continue
                parts.append(
                    f"{label}: {r['n_all']} | {r['hit_all']:.1f}% "
                    f"-> {r['n']} | {r['hit']:.1f}%"
                )
            if parts:
                lines.append(f"  {tf}: " + "     ".join(parts))
    return lines


# ============================================================
# 1B. ELITE PERFORMANCE & SIGNAL ACCURACY ENGINE
# ============================================================

ELITE_FEATURES = [
    "ema_spread_fast",
    "ema_spread_slow",
    "adx14",
    "di_spread",
    "atr_pct_rank",
    "vol_zscore20",
    "vwap_dev",
    "range_expansion",
    "close_strength",
    "trend_regime",
]


class BoundedLRUCache:
    """Thread-safe bounded LRU cache for fast DataFrame and feature lookups."""

    def __init__(self, maxsize=CACHE_LIMIT):
        self.maxsize = max(64, int(maxsize))
        self._data = OrderedDict()
        self._lock = threading.RLock()

    def get(self, key):
        with self._lock:
            if key not in self._data:
                return None
            self._data.move_to_end(key)
            return self._data[key]

    def set(self, key, value):
        with self._lock:
            self._data[key] = value
            self._data.move_to_end(key)
            while len(self._data) > self.maxsize:
                self._data.popitem(last=False)

    def clear(self):
        with self._lock:
            self._data.clear()


_ELITE_FEAT_CACHE = BoundedLRUCache(maxsize=CACHE_LIMIT)


def _df_fingerprint(df, extra=""):
    if df is None or df.empty:
        return f"empty:{extra}"
    last_idx = str(df.index[-1])
    last_close = float(df["Close"].iloc[-1])
    last_vol = float(df["Volume"].iloc[-1])
    raw = f"{len(df)}|{last_idx}|{last_close:.6f}|{last_vol:.2f}|{extra}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def compute_elite_indicators(df):
    if df is None or df.empty or len(df) < 15:
        return pd.DataFrame(index=df.index if df is not None else [], columns=ELITE_FEATURES)

    fp = _df_fingerprint(df, "elite_ind")
    cached = _ELITE_FEAT_CACHE.get(fp)
    if cached is not None:
        return cached

    h = df["High"].astype(float)
    l = df["Low"].astype(float)
    c = df["Close"].astype(float)
    v = df["Volume"].astype(float)

    ema8 = c.ewm(span=8, adjust=False).mean()
    ema21 = c.ewm(span=21, adjust=False).mean()
    ema55 = c.ewm(span=55, adjust=False).mean()

    prev_c = c.shift(1)
    prev_h = h.shift(1)
    prev_l = l.shift(1)

    tr = pd.concat(
        [(h - l), (h - prev_c).abs(), (l - prev_c).abs()],
        axis=1,
    ).max(axis=1)
    atr14 = tr.ewm(alpha=1.0 / 14.0, adjust=False).mean().replace(0, np.nan)

    up_move = h - prev_h
    down_move = prev_l - l
    plus_dm = np.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)

    plus_di = 100.0 * pd.Series(plus_dm, index=df.index).ewm(alpha=1.0 / 14.0, adjust=False).mean() / atr14
    minus_di = 100.0 * pd.Series(minus_dm, index=df.index).ewm(alpha=1.0 / 14.0, adjust=False).mean() / atr14
    di_sum = (plus_di + minus_di).replace(0, np.nan)
    dx = 100.0 * (plus_di - minus_di).abs() / di_sum
    adx14 = dx.ewm(alpha=1.0 / 14.0, adjust=False).mean()

    atr_pct = (atr14 / c.replace(0, np.nan)).dropna()
    atr_rank = pd.Series(np.nan, index=df.index)
    if len(atr_pct) >= 20:
        ranked = atr_pct.rolling(60, min_periods=20).apply(
            lambda arr: float(np.sum(arr <= arr[-1])) / float(len(arr)),
            raw=True,
        )
        atr_rank.loc[ranked.index] = ranked

    vol_mean = v.rolling(20, min_periods=5).mean()
    vol_std = v.rolling(20, min_periods=5).std().replace(0, np.nan)
    vol_z = ((v - vol_mean) / vol_std).clip(-5.0, 8.0)

    typical_price = (h + l + c) / 3.0
    cum_pv = (typical_price * v).rolling(20, min_periods=1).sum()
    cum_v = v.rolling(20, min_periods=1).sum().replace(0, np.nan)
    vwap20 = cum_pv / cum_v

    candle_rng = (h - l).replace(0, np.nan)
    out = pd.DataFrame(index=df.index)
    out["ema_spread_fast"] = (ema8 - ema21) / c.replace(0, np.nan)
    out["ema_spread_slow"] = (ema21 - ema55) / c.replace(0, np.nan)
    out["adx14"] = adx14
    out["di_spread"] = plus_di - minus_di
    out["atr_pct_rank"] = atr_rank
    out["vol_zscore20"] = vol_z
    out["vwap_dev"] = (c - vwap20) / vwap20.replace(0, np.nan)
    out["range_expansion"] = (h - l) / atr14
    out["close_strength"] = (c - l) / candle_rng
    out["trend_regime"] = np.where(
        (c > ema55) & (ema21 > ema55), 1.0,
        np.where((c < ema55) & (ema21 < ema55), -1.0, 0.0),
    )
    out = out.replace([np.inf, -np.inf], np.nan)
    _ELITE_FEAT_CACHE.set(fp, out)
    return out


def elite_signal_quality_score(df, timeframe="Daily"):
    data = resample_ohlc(df, timeframe)
    if data is None or len(data) < 25:
        return {
            "score": 0,
            "grade": "N/A",
            "regime": "Insufficient Data",
            "adx": None,
            "vol_z": None,
            "atr": None,
            "buy_active": False,
            "sell_active": False,
        }

    ind = compute_elite_indicators(data)
    last_idx = data.index[-1]
    adx_val = float(ind.at[last_idx, "adx14"]) if pd.notna(ind.at[last_idx, "adx14"]) else 15.0
    vol_val = float(ind.at[last_idx, "vol_zscore20"]) if pd.notna(ind.at[last_idx, "vol_zscore20"]) else 0.0
    regime_val = float(ind.at[last_idx, "trend_regime"]) if pd.notna(ind.at[last_idx, "trend_regime"]) else 0.0
    vwap_val = float(ind.at[last_idx, "vwap_dev"]) if pd.notna(ind.at[last_idx, "vwap_dev"]) else 0.0

    buy_now = bool(stop_signal(data).iloc[-1])
    sell_now = bool(exit_signal(data).iloc[-1])

    adx_pts = min(35.0, max(0.0, (adx_val - 10.0) * 1.4))
    vol_pts = min(25.0, max(0.0, (vol_val + 1.0) * 6.25))
    trend_pts = (
        20.0
        if (buy_now and regime_val >= 0)
        or (sell_now and regime_val <= 0)
        or (not buy_now and not sell_now and regime_val != 0)
        else 8.0
    )
    vwap_pts = 20.0 if abs(vwap_val) < 0.06 else 10.0

    score = int(round(min(100.0, max(0.0, adx_pts + vol_pts + trend_pts + vwap_pts))))
    grade = "A+" if score >= 80 else ("A" if score >= 65 else ("B" if score >= 45 else "C"))
    regime = "Bullish Trend" if regime_val > 0 else ("Bearish Trend" if regime_val < 0 else "Range / Chop")

    c = data["Close"]
    tr = pd.concat(
        [(data["High"] - data["Low"]), (data["High"] - c.shift(1)).abs(), (data["Low"] - c.shift(1)).abs()],
        axis=1,
    ).max(axis=1)
    atr_val = float(tr.rolling(14, min_periods=3).mean().iloc[-1])

    return {
        "score": score,
        "grade": grade,
        "regime": regime,
        "adx": adx_val,
        "vol_z": vol_val,
        "atr": atr_val,
        "buy_active": buy_now,
        "sell_active": sell_now,
    }


# ============================================================
# 2. HEADLESS UPDATER CLI
# ============================================================
import argparse


def run_updater():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--updater", action="store_true", help="run headless 24/7 updater")
    parser.add_argument("--once", action="store_true", help="update once and exit")
    parser.add_argument("--full", action="store_true", help="with --once: also refresh company lists and all history")
    parser.add_argument("--markets", help="comma separated: " + ",".join(MARKETS))
    parser.add_argument("--interval", type=int, help="seconds between two live updates (default 300)")

    args = parser.parse_args()
    db = Database(DB_FILE)
    markets = None

    if args.markets:
        markets = [m.strip() for m in args.markets.split(",") if m.strip() in MARKETS]
        if not markets:
            parser.error("unknown market")
        db.set_setting("markets", markets)

    if args.interval:
        db.set_setting("live_interval", max(30, args.interval))

    updater = Updater(db)

    if args.once:
        updater.request(markets, "full" if args.full else "live")
        updater.cycle()
        names = db.load_companies()
        print("Update finished.")
        for alert in db.recent_alerts(10, only_unseen=True):
            print(" ", alert_text(alert, names))
        return

    if not updater.start():
        print("Another updater already works for this database.")
        return

    print(f"Updater running - database: {DB_FILE}")
    print("Press Ctrl+C to stop.")

    last = ""
    try:
        while True:
            time.sleep(5)
            message = updater.public_state().get("message", "")
            if message != last:
                last = message
                print(time.strftime("%H:%M:%S"), message)
    except KeyboardInterrupt:
        print("Stopping ...")
        updater.stop()


# ============================================================
# 3. TKINTER DESKTOP INTERFACE
# ============================================================
def run_tkinter():
    import tkinter as tk
    from tkinter import ttk, messagebox, filedialog, colorchooser, simpledialog
    import matplotlib
    matplotlib.use("TkAgg")
    from matplotlib.figure import Figure
    from matplotlib.patches import Rectangle
    from matplotlib.backends.backend_tkagg import (
        FigureCanvasTkAgg,
        NavigationToolbar2Tk,
    )

    try:
        import winsound
    except ImportError:
        winsound = None

    NAVY = "#0b1b33"
    NAVY_LIGHT = "#17294b"
    ACCENT = "#2563eb"
    GOOD = "#15803d"
    BAD = "#dc2626"
    SOFT = "#f6f8fb"
    BG = "#e9eef6"
    LINE = "#d7e0ec"
    TEXT = "#0f172a"
    MUTED = "#64748b"
    ROW_BUY = "#e6f6ec"
    ROW_SELL = "#fdeceb"

    class Toast:
        def __init__(self, root, text, color=GOOD, ms=8000, slot=0):
            self.win = tk.Toplevel(root)
            self.win.overrideredirect(True)
            self.win.attributes("-topmost", True)

            frame = tk.Frame(self.win, bg=color, padx=16, pady=10)
            frame.pack()

            label = tk.Label(
                frame, text=text, bg=color, fg="white",
                font=("Segoe UI", 10, "bold"), justify="left", wraplength=460
            )
            label.pack()

            self.win.update_idletasks()
            w = self.win.winfo_width()
            h = self.win.winfo_height()
            x = root.winfo_screenwidth() - w - 24
            y = root.winfo_screenheight() - h - 70 - slot * (h + 8)
            self.win.geometry(f"+{x}+{y}")

            for widget in (self.win, frame, label):
                widget.bind("<Button-1>", lambda e: self.close())
            self.win.after(ms, self.close)

        def close(self):
            try:
                self.win.destroy()
            except tk.TclError:
                pass

    class ChartViewer:
        TABS = ["Dashboard", "Chart", "Signals", "Alerts", "AI", "Data & Export", "Notifications"]

        def ai_for(self, symbol):
            return self.ai_by_market.get(market_of(symbol))

        def current_symbol(self):
            return self.symbol

        def __init__(self, root):
            self.root = root
            self.root.configure(bg=BG)
            self.root.option_add("*Label.background", "white")
            self.root.option_add("*Label.foreground", TEXT)
            self.root.option_add("*Frame.background", "white")
            self.root.title("Chart Viewer - Live signals")
            self.root.geometry("1600x900")
            self.maximize_window()

            self.db = Database(DB_FILE)
            self.updater = Updater(self.db)
            self.q = queue.Queue()

            self.current_market = "Saudi"
            self.symbol = None
            self.companies_all = {}
            self.companies = {}
            self.latest = {}
            self.frame = pd.DataFrame()
            self.last_symbol = {}
            self.ai_by_market = {}
            self.market_ret = {}
            self.ai_ids = {}

            self.view_state = None
            self.hover_artists = None
            self.hover_key = None

            self.stop_event = threading.Event()
            self.task_thread = None

            self.version = self.db.data_version()
            self.toast_id = self.version[1]
            self.toasts = []
            self.export_dir = os.path.join(BASE_DIR, "exports")

            self.setup_style()
            self.build_variables()
            self.build_header()
            self.build_notebook()
            self.build_statusbar()
            self.bind_keys()

            self.root.protocol("WM_DELETE_WINDOW", self.close_application)
            if self.db.get_setting("auto_update", True):
                self.updater.start()

            self.load_market()
            self.root.after(100, self.process_queue)
            self.root.after(1500, self.poll)

        def maximize_window(self):
            try:
                self.root.state("zoomed")
            except tk.TclError:
                try:
                    self.root.attributes("-zoomed", True)
                except tk.TclError:
                    self.root.geometry(
                        f"{self.root.winfo_screenwidth()}x"
                        f"{self.root.winfo_screenheight()}+0+0"
                    )

        def setup_style(self):
            style = ttk.Style()
            try:
                style.theme_use("clam")
            except tk.TclError:
                pass
            base = ("Segoe UI", 10)
            bold = ("Segoe UI", 10, "bold")
            style.configure(
                ".", font=base, background="white", foreground=TEXT,
                bordercolor=LINE, lightcolor="white", darkcolor="white",
                troughcolor="#e2e8f0", focuscolor="white",
            )
            style.configure("TFrame", background="white")
            style.configure("TLabel", background="white", foreground=TEXT)
            style.configure("TNotebook", background=BG, borderwidth=0, tabmargins=(10, 8, 10, 0))
            style.configure(
                "TNotebook.Tab", padding=(22, 10), font=bold,
                background="#d5deec", foreground=MUTED, borderwidth=0,
            )
            style.map(
                "TNotebook.Tab",
                background=[("selected", "white"), ("active", "#e6edf8")],
                foreground=[("selected", ACCENT), ("active", TEXT)],
            )
            style.configure(
                "Treeview", rowheight=30, font=base, background="white",
                fieldbackground="white", foreground=TEXT, borderwidth=0,
            )
            style.configure(
                "Treeview.Heading", font=bold, background="#e6edf8",
                foreground=NAVY, relief="flat", padding=(8, 8), borderwidth=0,
            )
            style.map("Treeview.Heading", background=[("active", "#d3dff1")])
            style.map(
                "Treeview",
                background=[("selected", ACCENT)],
                foreground=[("selected", "white")],
            )
            style.configure(
                "TButton", padding=(12, 6), background="#e3eaf6", foreground=NAVY,
                borderwidth=0, relief="flat",
            )
            style.map(
                "TButton",
                background=[("active", "#cfdcf1"), ("disabled", "#eef1f6")],
                foreground=[("disabled", "#94a3b8")],
            )
            style.configure(
                "Accent.TButton", font=bold, background=ACCENT, foreground="white",
                padding=(16, 8),
            )
            style.map(
                "Accent.TButton",
                background=[("active", "#1d4ed8"), ("disabled", "#9db9f2")],
                foreground=[("disabled", "white")],
            )
            for name in ("TEntry", "TCombobox", "TSpinbox"):
                style.configure(
                    name, padding=6, fieldbackground="white",
                    bordercolor="#c3cfe0", lightcolor="#c3cfe0", darkcolor="#c3cfe0",
                )
                style.map(name, bordercolor=[("focus", ACCENT)], lightcolor=[("focus", ACCENT)])
            for name in ("TCheckbutton", "TRadiobutton"):
                style.configure(name, background="white", foreground=TEXT)
                style.map(name, background=[("active", "white")])
            style.configure(
                "Seg.Toolbutton", padding=(14, 6), font=bold, background="#e3eaf6",
                foreground=NAVY, borderwidth=0, relief="flat",
            )
            style.map(
                "Seg.Toolbutton",
                background=[("selected", ACCENT), ("active", "#cfdcf1")],
                foreground=[("selected", "white")],
            )
            style.configure(
                "Pen.Toolbutton", padding=(14, 6), font=bold, background="#e3eaf6",
                foreground=NAVY, borderwidth=0, relief="flat",
            )
            style.map(
                "Pen.Toolbutton",
                background=[("selected", "#f59e0b"), ("active", "#cfdcf1")],
                foreground=[("selected", "white")],
            )
            style.configure(
                "Market.Toolbutton", padding=(18, 9), font=bold, background=NAVY_LIGHT,
                foreground="white", borderwidth=0, relief="flat",
            )
            style.map(
                "Market.Toolbutton",
                background=[("selected", ACCENT), ("active", "#22407a")],
                foreground=[("selected", "white"), ("active", "white")],
            )
            style.configure("TLabelframe", background="white", bordercolor=LINE, relief="solid")
            style.configure("TLabelframe.Label", background="white", foreground=NAVY, font=bold)
            style.configure("Card.TLabelframe", background="white")
            style.configure(
                "Card.TLabelframe.Label", font=("Segoe UI", 9), foreground=MUTED, background="white"
            )
            style.configure(
                "Vertical.TScrollbar", background="#c3cfe0", troughcolor="#f1f5f9",
                arrowsize=12, borderwidth=0,
            )
            style.configure(
                "Horizontal.TProgressbar", background=ACCENT, troughcolor="#22385c",
                borderwidth=0, thickness=8,
            )

        def build_variables(self):
            self.market_var = tk.StringVar(value=self.current_market)
            self.tf_var = tk.StringVar(value="Daily")
            self.horizon_var = tk.StringVar(value="5")
            self.conf_var = tk.StringVar(value="40")
            self.ai_on = tk.BooleanVar(value=False)
            self.line_tool = tk.BooleanVar(value=False)
            self.rect_tool = tk.BooleanVar(value=False)
            style = self.db.get_setting("rect_style", {})
            if not isinstance(style, dict):
                style = {}
            self.rect_color = style.get("color", "#2962ff")
            self.rect_opacity_var = tk.StringVar(value=str(int(style.get("opacity", 25))))
            self.hide_inactive = tk.BooleanVar(value=True)
            self.search_var = tk.StringVar()
            self.status_var = tk.StringVar(value="Starting ...")
            self.live_var = tk.StringVar(value="")
            self.score_var = tk.StringVar(value="")
            self.hidden_var = tk.StringVar(value="")

            self.sig_search = tk.StringVar()
            self.sig_buy = tk.BooleanVar(value=True)
            self.sig_ai = tk.BooleanVar(value=False)
            self.sig_min = tk.StringVar(value=str(int(self.ai_threshold() * 100)))

            self.card_vars = {
                name: tk.StringVar(value="0")
                for name in ("companies", "buy", "ai", "alerts")
            }

            self.search_var.trace_add("write", lambda *a: self.refill_company_list())
            self.sig_search.trace_add("write", lambda *a: self.fill_signals_tree())

        def ai_threshold(self):
            try:
                return float(self.db.get_setting("ai_threshold", DEFAULT_AI_THRESHOLD))
            except (TypeError, ValueError):
                return DEFAULT_AI_THRESHOLD

        def bind_keys(self):
            self.root.bind("<Alt-Left>", lambda e: self.navigate(-1))
            self.root.bind("<Alt-Right>", lambda e: self.navigate(1))
            self.root.bind("<Alt-Up>", lambda e: self.navigate_market(-1))
            self.root.bind("<Alt-Down>", lambda e: self.navigate_market(1))
            self.root.bind("<Escape>", lambda e: self.stop_line_tool())
            self.root.bind("<F5>", lambda e: self.update_now())
            for i in range(6):
                self.root.bind(f"<Control-Key-{i + 1}>", lambda e, k=i: self.notebook.select(k))

        def build_header(self):
            bar = tk.Frame(self.root, bg=NAVY)
            bar.pack(fill="x")

            brand = tk.Frame(bar, bg=NAVY)
            brand.pack(side="left", padx=(18, 24), pady=9)
            tk.Label(
                brand, text="📈  Chart Viewer", bg=NAVY, fg="white", font=("Segoe UI", 16, "bold")
            ).pack(anchor="w")
            tk.Label(
                brand, text="LIVE SIGNALS  ·  AI SCANNER", bg=NAVY, fg="#7f93b5",
                font=("Segoe UI", 8, "bold"),
            ).pack(anchor="w")

            self.market_widgets = []
            for key in MARKETS:
                button = ttk.Radiobutton(
                    bar,
                    text=MARKET_LABELS[key],
                    value=key,
                    variable=self.market_var,
                    style="Market.Toolbutton",
                    command=lambda: self.set_market(self.market_var.get()),
                    cursor="hand2",
                )
                button.pack(side="left", padx=2)
                self.market_widgets.append(button)

            def header_button(text, command, bg=NAVY_LIGHT, active=ACCENT):
                return tk.Button(
                    bar, text=text, command=command, bg=bg, fg="white", relief="flat",
                    bd=0, padx=14, pady=8, font=("Segoe UI", 10, "bold"), cursor="hand2",
                    highlightthickness=0, activebackground=active, activeforeground="white",
                )

            self.bell_btn = header_button("🔔 0", lambda: self.notebook.select(3))
            self.bell_btn.pack(side="right", padx=(4, 16))
            header_button("🏢  Financials", self.open_financials).pack(side="right", padx=4)
            header_button("🤖  Last AI signals", self.open_ai_history).pack(side="right", padx=4)
            header_button("⟳  Update now", self.update_now, bg=ACCENT, active="#1d4ed8").pack(
                side="right", padx=4
            )

            self.live_label = tk.Label(
                bar, textvariable=self.live_var, bg=NAVY, fg="#7ee787", font=("Segoe UI", 10, "bold")
            )
            self.live_label.pack(side="right", padx=16)

            tk.Frame(self.root, bg=ACCENT, height=3).pack(fill="x")

        def open_financials(self):
            if getattr(self, "fin_win", None) is not None and self.fin_win.winfo_exists():
                self.fin_win.deiconify()
                self.fin_win.lift()
                return
            from matplotlib.figure import Figure

            win = self.fin_win = tk.Toplevel(self.root)
            win.title("Company financials")
            win.geometry("1500x860")
            win.configure(bg=BG)
            state = {"symbol": None, "bundle": None, "market": self.current_market, "names": {}, "token": 0}

            tk.Label(
                win, text="🏢  Company financials  ·  profile, 10-year revenue, statements, dividends, holders, news",
                bg=NAVY, fg="white", anchor="w", padx=18, pady=12, font=("Segoe UI", 13, "bold"),
            ).pack(fill="x")
            tk.Frame(win, bg=ACCENT, height=3).pack(fill="x")

            body = tk.PanedWindow(win, orient="horizontal", bg=BG, sashwidth=6)
            body.pack(fill="both", expand=True, padx=8, pady=8)

            # ---------------- left: the companies of the chosen market ----------------
            left = tk.Frame(body, bg="white", highlightthickness=1, highlightbackground=LINE)
            body.add(left, minsize=300, width=360)
            top = tk.Frame(left, bg="white")
            top.pack(fill="x", padx=8, pady=8)
            market_var = tk.StringVar(value=MARKET_LABELS[state["market"]])
            market_box = ttk.Combobox(top, textvariable=market_var, state="readonly",
                                      values=[MARKET_LABELS[m] for m in MARKETS])
            market_box.pack(fill="x")
            term_var = tk.StringVar()
            ttk.Entry(top, textvariable=term_var).pack(fill="x", pady=(8, 0))
            count_var = tk.StringVar()
            tk.Label(top, textvariable=count_var, fg=MUTED, anchor="w").pack(fill="x", pady=(4, 0))
            lwrap, ltree = self.make_tree(left, [("ticker", "Ticker"), ("name", "Company")], [80, 240], height=24)
            lwrap.pack(fill="both", expand=True, padx=6, pady=(0, 6))

            def fill_list(*_):
                market = next(m for m in MARKETS if MARKET_LABELS[m] == market_var.get())
                state["market"] = market
                companies = self.db.company_list(market)
                if self.hide_inactive.get():
                    companies, _ = visible_companies(self.db, market, companies, True)
                state["names"] = companies
                term = term_var.get().strip().lower()
                ltree.delete(*ltree.get_children())
                shown = 0
                for symbol, name in sorted(companies.items(), key=lambda kv: (not kv[0].startswith("^"), kv[0])):
                    if term and term not in symbol.lower() and term not in str(name).lower():
                        continue
                    ltree.insert("", "end", iid=symbol, values=(short_symbol(symbol), name))
                    shown += 1
                count_var.set(f"{shown:,} of {len(companies):,} companies - click one to load its financials")

            # ---------------- right: header + tabs ----------------
            right = tk.Frame(body, bg="white", highlightthickness=1, highlightbackground=LINE)
            body.add(right, minsize=700)
            head = tk.Frame(right, bg="white")
            head.pack(fill="x", padx=14, pady=(10, 4))
            title_var = tk.StringVar(value="Select a company on the left")
            sub_var = tk.StringVar(value="")
            tk.Label(head, textvariable=title_var, bg="white", fg=NAVY, anchor="w",
                     font=("Segoe UI", 16, "bold")).pack(side="left")
            export_btn = ttk.Button(head, text="Export Excel", state="disabled")
            refresh_btn = ttk.Button(head, text="⟳ Refresh data", state="disabled")
            export_btn.pack(side="right", padx=4)
            refresh_btn.pack(side="right", padx=4)
            tk.Label(right, textvariable=sub_var, bg="white", fg=MUTED, anchor="w", justify="left",
                     wraplength=900).pack(fill="x", padx=14)
            cards = tk.Frame(right, bg="white")
            cards.pack(fill="x", padx=10, pady=6)
            card_vars = [tk.StringVar(value="–") for _ in range(6)]
            card_titles = ["Market cap", "P/E", "Dividend yield %", "ROE %", "Price / book", "10-year revenue CAGR"]
            for i, (title, var) in enumerate(zip(card_titles, card_vars)):
                card = tk.Frame(cards, bg="white", highlightthickness=1, highlightbackground=LINE)
                card.grid(row=0, column=i, padx=4, sticky="nsew")
                cards.columnconfigure(i, weight=1, uniform="fc")
                tk.Frame(card, bg=ACCENT if i < 5 else GOOD, height=3).pack(fill="x")
                tk.Label(card, text=title.upper(), bg="white", fg=MUTED, font=("Segoe UI", 8, "bold")).pack(
                    anchor="w", padx=8, pady=(6, 0))
                tk.Label(card, textvariable=var, bg="white", fg=NAVY, font=("Segoe UI", 15, "bold")).pack(
                    anchor="w", padx=8, pady=(0, 6))
            status_var = tk.StringVar(value="")
            tk.Label(right, textvariable=status_var, bg="white", fg=MUTED, anchor="w").pack(fill="x", padx=14)

            tabs = ttk.Notebook(right)
            tabs.pack(fill="both", expand=True, padx=8, pady=8)
            panels = {}
            for key, title in (
                ("overview", "Overview"), ("revenue", "Revenue 10Y"), ("income", "Income"),
                ("balance", "Balance"), ("cash", "Cash flow"), ("years", "All years"),
                ("dividends", "Dividends"), ("holders", "Holders"), ("news", "News"),
            ):
                frame = tk.Frame(tabs, bg="white")
                tabs.add(frame, text=f" {title} ")
                panels[key] = frame

            def clear(frame):
                for child in frame.winfo_children():
                    child.destroy()

            def show_table(frame, data, index_name="", note="", widths=None):
                """Read-only table from a DataFrame of strings/numbers inside `frame`."""
                clear(frame)
                if note:
                    tk.Label(frame, text=note, bg="white", fg=MUTED, anchor="w", justify="left",
                             wraplength=900).pack(fill="x", padx=8, pady=(6, 0))
                if data is None or getattr(data, "empty", True):
                    tk.Label(frame, text="No data available for this company.", bg="white", fg=MUTED).pack(
                        padx=12, pady=20, anchor="w")
                    return
                wrap = tk.Frame(frame, bg="white")
                wrap.pack(fill="both", expand=True, padx=6, pady=6)
                columns = [index_name or "Item"] + [str(c) for c in data.columns]
                tree = ttk.Treeview(wrap, columns=columns, show="headings", height=14)
                for at, col in enumerate(columns):
                    tree.heading(col, text=col)
                    tree.column(col, width=(260 if at == 0 else (widths or 120)), minwidth=60,
                                anchor="w" if at == 0 else "e")
                tree.tag_configure("odd", background="#f5f8fd")
                for at, (label, row) in enumerate(data.iterrows()):
                    tree.insert("", "end", values=[label] + [("" if pd.isna(v) else v) if not isinstance(v, str) else v for v in row.tolist()],
                                tags=("odd",) if at % 2 else ())
                vbar = ttk.Scrollbar(wrap, orient="vertical", command=tree.yview)
                hbar = ttk.Scrollbar(wrap, orient="horizontal", command=tree.xview)
                tree.configure(yscrollcommand=vbar.set, xscrollcommand=hbar.set)
                tree.grid(row=0, column=0, sticky="nsew")
                vbar.grid(row=0, column=1, sticky="ns")
                hbar.grid(row=1, column=0, sticky="ew")
                wrap.rowconfigure(0, weight=1)
                wrap.columnconfigure(0, weight=1)

            def statement_tab(frame, bundle, annual_key, quarterly_key):
                clear(frame)
                bar = tk.Frame(frame, bg="white")
                bar.pack(fill="x", padx=8, pady=(6, 0))
                mode = tk.StringVar(value="Annual")
                holder = tk.Frame(frame, bg="white")
                holder.pack(fill="both", expand=True)

                def draw(*_):
                    key = annual_key if mode.get() == "Annual" else quarterly_key
                    frame_data = bundle["yahoo"].get(key)
                    if frame_data is None or getattr(frame_data, "empty", True):
                        show_table(holder, None)
                    else:
                        show_table(holder, statement_display(frame_data), "Item",
                                   "Source: Yahoo Finance. Amounts in " + (bundle["currency"] or "reporting currency") + ".")
                ttk.Radiobutton(bar, text="Annual", value="Annual", variable=mode, command=draw,
                                style="Seg.Toolbutton").pack(side="left", padx=2)
                ttk.Radiobutton(bar, text="Quarterly", value="Quarterly", variable=mode, command=draw,
                                style="Seg.Toolbutton").pack(side="left", padx=2)
                draw()

            def draw_revenue(bundle):
                frame = panels["revenue"]
                clear(frame)
                table = revenue_table(bundle["annual"], 10)
                if table.empty:
                    tk.Label(frame, text="No revenue history found for this company.", bg="white",
                             fg=MUTED).pack(padx=12, pady=20, anchor="w")
                    return
                cagr = revenue_cagr(table)
                card_vars[5].set(fmt_pct(cagr) if cagr is not None else "–")
                years = len(table)
                summary = (
                    f"{years} fiscal years ({int(table['Year'].iloc[0])}–{int(table['Year'].iloc[-1])}) · "
                    f"latest revenue {fmt_big(table['Revenue'].iloc[-1])} {bundle['currency']} · "
                    f"total change {fmt_pct((table['Revenue'].iloc[-1] / table['Revenue'].iloc[0] - 1) * 100) if table['Revenue'].iloc[0] else '–'} · "
                    f"source: {', '.join(bundle['sources']) or '–'}"
                )
                if years < 10:
                    summary += f"  (only {years} years are available from the sources for this company)"
                tk.Label(frame, text=summary, bg="white", fg=NAVY, anchor="w", justify="left", wraplength=900,
                         font=("Segoe UI", 10, "bold")).pack(fill="x", padx=10, pady=(8, 2))

                fig = Figure(figsize=(8.6, 3.6), dpi=100, facecolor="white")
                ax = fig.add_subplot(111)
                x = np.arange(len(table))
                bars = ax.bar(x - 0.18, table["Revenue"], width=0.36, color=ACCENT, label="Revenue", zorder=3)
                net = table["Net income"].fillna(0.0)
                ax.bar(x + 0.18, net, width=0.36, color="#16a34a", label="Net income", zorder=3)
                for rect, value in zip(bars, table["Revenue"]):
                    ax.text(rect.get_x() + rect.get_width() / 2, rect.get_height(), fmt_big(value, 1),
                            ha="center", va="bottom", fontsize=8, color=NAVY, fontweight="bold")
                ax.set_xticks(x)
                ax.set_xticklabels([str(int(y)) for y in table["Year"]], fontsize=9)
                ax.yaxis.set_major_formatter(lambda v, _p: fmt_big(v, 0))
                ax.grid(axis="y", color="#e5eaf2", zorder=0)
                for edge in ("top", "right"):
                    ax.spines[edge].set_visible(False)
                ax.tick_params(colors=MUTED)
                ax2 = ax.twinx()
                ax2.plot(x - 0.18, table["YoY %"], color="#f59e0b", marker="o", linewidth=2, label="Revenue growth %", zorder=5)
                ax2.axhline(0, color="#94a3b8", linewidth=0.8)
                ax2.yaxis.set_major_formatter(lambda v, _p: f"{v:.0f}%")
                ax2.tick_params(colors=MUTED)
                for edge in ("top",):
                    ax2.spines[edge].set_visible(False)
                handles = [bars, ax.patches[len(table)], ax2.lines[0]]
                ax.legend(handles, ["Revenue", "Net income", "Revenue growth %"], loc="upper left", frameon=False, fontsize=9)
                ax.set_title(f"Total revenue - last {years} fiscal years ({bundle['currency']})", loc="left",
                             fontsize=12, fontweight="bold", color=NAVY)
                fig.tight_layout()
                canvas = FigureCanvasTkAgg(fig, master=frame)
                canvas.get_tk_widget().pack(fill="x", padx=8)
                canvas.draw()

                shown = pd.DataFrame({
                    "Revenue": [fmt_big(v) for v in table["Revenue"]],
                    "Growth": [fmt_pct(v) for v in table["YoY %"]],
                    "Net income": [fmt_big(v) for v in table["Net income"]],
                    "Net margin": [fmt_pct(v).replace("+", "") for v in table["Net margin %"]],
                }, index=[str(int(y)) for y in table["Year"]]).iloc[::-1]
                lower = tk.Frame(frame, bg="white")
                lower.pack(fill="both", expand=True)
                show_table(lower, shown, "Fiscal year")

            def draw_overview(bundle):
                frame = panels["overview"]
                clear(frame)
                rows = [(k, stat_display(k, v)) for k, v in bundle["stats"].items()]
                prof = [(k, str(v)) for k, v in bundle["profile"].items() if v not in ("", None)]
                data = pd.DataFrame({"Value": [v for _, v in rows]}, index=[k for k, _ in rows])
                holder = tk.Frame(frame, bg="white")
                holder.pack(fill="both", expand=True)
                show_table(holder, data, "Key figures")
                if prof or bundle["summary"]:
                    info = tk.Text(frame, height=8, wrap="word", font=("Segoe UI", 10), relief="flat", bg="#f8fafc")
                    info.pack(fill="x", padx=10, pady=(0, 10))
                    info.insert("end", "   ·   ".join(f"{k}: {v}" for k, v in prof) + "\n\n" + (bundle["summary"] or ""))
                    info.configure(state="disabled")

            def draw_dividends(bundle):
                frame = panels["dividends"]
                clear(frame)
                annual = bundle["annual"]
                top_part = tk.Frame(frame, bg="white")
                top_part.pack(fill="x")
                if "Dividend per share" in annual and annual["Dividend per share"].notna().any():
                    dps = annual["Dividend per share"].dropna().sort_index(ascending=False)
                    show_table(top_part, pd.DataFrame({"Dividend per share": [f"{v:,.2f}" for v in dps]},
                                                      index=[str(int(y)) for y in dps.index]), "Fiscal year",
                               "Dividend per share by fiscal year")
                dividends = bundle["yahoo"].get("dividends")
                bottom = tk.Frame(frame, bg="white")
                bottom.pack(fill="both", expand=True)
                if dividends is not None and len(dividends):
                    d = dividends.copy()
                    d.index = [pd.Timestamp(i).strftime("%Y-%m-%d") for i in d.index]
                    show_table(bottom, pd.DataFrame({"Amount": [f"{v:,.4f}" for v in d.iloc[::-1]]}, index=d.index[::-1]),
                               "Ex-dividend date", "Payments (Yahoo Finance)")
                splits = bundle["yahoo"].get("splits")
                if splits is not None and len(splits):
                    sp = pd.DataFrame({"Ratio": [f"{v:g} : 1" for v in splits]},
                                      index=[pd.Timestamp(i).strftime("%Y-%m-%d") for i in splits.index])
                    tk.Label(frame, text="Stock splits: " + ", ".join(f"{i} ({r})" for i, r in zip(sp.index, sp["Ratio"])),
                             bg="white", fg=NAVY, anchor="w", wraplength=900).pack(fill="x", padx=10, pady=6)

            def draw_holders(bundle):
                frame = panels["holders"]
                clear(frame)
                for title, key in (("Major holders", "major_holders"), ("Top institutional holders", "institutional_holders"),
                                   ("Analyst recommendations", "recommendations")):
                    data = bundle["yahoo"].get(key)
                    holder = tk.Frame(frame, bg="white")
                    holder.pack(fill="both", expand=True)
                    if data is None or getattr(data, "empty", True):
                        show_table(holder, None, "", title)
                        continue
                    data = data.copy()
                    if key == "major_holders":
                        data = data.reset_index()
                        data.index = data.iloc[:, 0].astype(str)
                        data = data.iloc[:, 1:]
                    else:
                        data = data.reset_index(drop=True)
                        data.index = data.index + 1
                    show_table(holder, data.astype(object).where(data.notna(), ""), "", title, widths=140)

            def draw_news(bundle):
                frame = panels["news"]
                clear(frame)
                items = news_items(bundle)
                if not items:
                    tk.Label(frame, text="No news found.", bg="white", fg=MUTED).pack(padx=12, pady=20, anchor="w")
                    return
                wrap, tree = self.make_tree(frame, [("date", "Date"), ("pub", "Publisher"), ("title", "Headline")],
                                            [90, 160, 900], height=16)
                wrap.pack(fill="both", expand=True, padx=8, pady=8)
                for at, item in enumerate(items):
                    tree.insert("", "end", iid=str(at), values=(item["date"], item["publisher"], item["title"]))
                tk.Label(frame, text="Double-click a headline to open it in the browser", bg="white", fg=MUTED).pack(
                    anchor="w", padx=10, pady=(0, 6))

                def open_item(_e):
                    chosen = tree.selection()
                    if chosen and items[int(chosen[0])]["link"]:
                        import webbrowser
                        webbrowser.open(items[int(chosen[0])]["link"])
                tree.bind("<Double-1>", open_item)

            def render(bundle):
                state["bundle"] = bundle
                title_var.set(f"{short_symbol(bundle['symbol'])}  ·  {bundle['name']}")
                prof = bundle["profile"]
                sub_var.set("  ·  ".join(str(v) for v in (prof.get("Sector"), prof.get("Industry"), prof.get("Exchange"),
                                                         bundle["currency"]) if v))
                stats = bundle["stats"]
                for i, key in enumerate(card_titles[:5]):
                    alt = {"P/E": ("P/E", "P/E (TTM)", "P/E (trailing)"), "Market cap": ("Market cap",),
                           "Dividend yield %": ("Dividend yield %",), "ROE %": ("ROE %", "ROE % (TTM)"),
                           "Price / book": ("Price / book",)}[key]
                    value = next((stats[k] for k in alt if k in stats), None)
                    card_vars[i].set("–" if value is None else stat_display(key, value))
                card_vars[5].set("–")
                status_var.set(f"Sources: {', '.join(bundle['sources']) or 'none found'}  ·  updated {bundle['fetched']}"
                               + ("  ·  " + "; ".join(bundle["notes"]) if bundle["notes"] else ""))
                draw_overview(bundle)
                draw_revenue(bundle)
                statement_tab(panels["income"], bundle, "income_annual", "income_quarterly")
                statement_tab(panels["balance"], bundle, "balance_annual", "balance_quarterly")
                statement_tab(panels["cash"], bundle, "cashflow_annual", "cashflow_quarterly")
                show_table(panels["years"], annual_display(bundle["annual"]), "Fiscal year",
                           "Every fiscal year found, newest first (" + ", ".join(bundle["sources"]) + "). "
                           "Amounts in " + (bundle["currency"] or "reporting currency") + ".", widths=130)
                draw_dividends(bundle)
                draw_holders(bundle)
                draw_news(bundle)
                export_btn.configure(state="normal")
                refresh_btn.configure(state="normal")

            def load(symbol, force=False):
                state["symbol"] = symbol
                state["token"] += 1
                token = state["token"]
                title_var.set(f"{short_symbol(symbol)}  ·  {state['names'].get(symbol, '')}")
                status_var.set("Loading financial data ... (the first load of a company takes a few seconds)")
                export_btn.configure(state="disabled")
                refresh_btn.configure(state="disabled")

                def work():
                    try:
                        bundle = get_company_financials(self.db, symbol, state["names"].get(symbol, ""), force=force)
                    except Exception as error:
                        traceback.print_exc()
                        message = f"Could not load: {error}"
                        self.q.put(lambda: token == state["token"] and status_var.set(message))
                        return
                    self.q.put(lambda: token == state["token"] and win.winfo_exists() and render(bundle))

                threading.Thread(target=work, daemon=True).start()

            def export_excel():
                bundle = state["bundle"]
                if not bundle:
                    return
                path = filedialog.asksaveasfilename(
                    parent=win, defaultextension=".xlsx", filetypes=[("Excel workbook", "*.xlsx")],
                    initialfile=f"{short_symbol(bundle['symbol'])}_financials_{time.strftime('%Y%m%d')}.xlsx")
                if path:
                    try:
                        financials_workbook(bundle, path)
                        status_var.set(f"Saved {path}")
                    except Exception as error:
                        messagebox.showerror("Export", str(error), parent=win)

            export_btn.configure(command=export_excel)
            refresh_btn.configure(command=lambda: state["symbol"] and load(state["symbol"], force=True))
            ltree.bind("<<TreeviewSelect>>", lambda _e: ltree.selection() and load(ltree.selection()[0]))
            market_box.bind("<<ComboboxSelected>>", fill_list)
            term_var.trace_add("write", fill_list)
            fill_list()
            current = self.symbol
            if current and market_of(current) == state["market"] and ltree.exists(current):
                ltree.selection_set(current)
                ltree.see(current)

        def open_ai_history(self):
            if getattr(self, "hist_win", None) is not None and self.hist_win.winfo_exists():
                self.hist_win.deiconify()
                self.hist_win.lift()
                return

            win = self.hist_win = tk.Toplevel(self.root)
            win.title("Last AI Buy / Sell signal - all markets, all timeframes")
            win.geometry("1400x760")
            win.configure(bg=BG)
            tk.Label(
                win, text="🤖  Last AI Buy / Sell signal  ·  every company, every timeframe",
                bg=NAVY, fg="white", anchor="w", padx=18, pady=12,
                font=("Segoe UI", 13, "bold"),
            ).pack(fill="x")
            tk.Frame(win, bg=ACCENT, height=3).pack(fill="x")
            stop = threading.Event()
            running = [False]
            data = [pd.DataFrame()]

            bar = tk.Frame(win, bg=SOFT)
            bar.pack(fill="x")
            market_var = tk.StringVar(value="All markets")
            side_var = tk.StringVar(value="All")
            min_var = tk.StringVar(value=str(int(round(self.ai_threshold() * 100))))
            term_var = tk.StringVar()
            info = tk.StringVar(value="")
            detail = tk.StringVar(value="Select a row for details. Double-click opens its chart.")

            def label(text):
                tk.Label(bar, text=text, bg=SOFT).pack(side="left", padx=(10, 3), pady=8)

            label("Market")
            market_box = ttk.Combobox(bar, textvariable=market_var, state="readonly",
                                      width=12, values=["All markets"] + MARKETS)
            market_box.pack(side="left")
            label("Signal")
            side_box = ttk.Combobox(bar, textvariable=side_var, state="readonly",
                                    width=6, values=["All", "BUY", "SELL"])
            side_box.pack(side="left")
            label("min AI %")
            spin = ttk.Spinbox(bar, from_=0, to=100, increment=5, width=5, textvariable=min_var)
            spin.pack(side="left")
            label("Search")
            ttk.Entry(bar, textvariable=term_var, width=22).pack(side="left")

            columns = [("market", "Market"), ("ticker", "Ticker"), ("name", "Company")] + [
                (f"t{i}", TF_LABELS[tf]) for i, tf in enumerate(ALL_TIMEFRAMES)
            ]
            tk.Label(
                win,
                text="  Green row = newest signal is BUY   ·   Red row = newest signal is SELL",
                bg=BG, fg=MUTED, anchor="w", font=("Segoe UI", 9),
            ).pack(fill="x", side="bottom")
            tk.Label(win, textvariable=detail, anchor="w", justify="left", bg="#e8eef8").pack(
                fill="x", side="bottom")
            tk.Label(win, textvariable=info, anchor="w", fg="#5f6b7a").pack(
                fill="x", side="bottom", padx=8)
            wrap, tree = self.make_tree(win, columns, [70, 75, 230] + [235] * len(ALL_TIMEFRAMES))
            wrap.pack(fill="both", expand=True, padx=8, pady=8)

            def fill(*_):
                try:
                    minimum = float(min_var.get()) / 100.0
                except ValueError:
                    return
                chosen = MARKETS if market_var.get() == "All markets" else [market_var.get()]
                data[0] = ai_history_table(
                    self.db, chosen, minimum, side_var.get(), term_var.get(),
                    self.hide_inactive.get())
                tree.delete(*tree.get_children())

                def newest(row):
                    best = ("", "")
                    for tf in ALL_TIMEFRAMES:
                        text = row[TF_LABELS[tf]]
                        if text:
                            stamp = text.replace("*", "").split("%")[-1].strip()
                            if stamp > best[0]:
                                best = (stamp, text)
                    return best

                records = sorted(
                    data[0].to_dict("records"), key=lambda r: newest(r)[0], reverse=True)
                for row in records:
                    text = newest(row)[1]
                    tag = ("rowbuy",) if text.startswith("\u25b2") else (
                        ("rowsell",) if text.startswith("\u25bc") else ())
                    tree.insert("", "end", iid=row["Symbol"], tags=tag, values=[
                        row["Market"], row["Ticker"], row["Company"]
                    ] + [row[TF_LABELS[tf]] for tf in ALL_TIMEFRAMES])
                detail.set(f"{len(data[0]):,} companies.  Date = bar on which the signal appeared "
                           "(30 min includes the time).  * = newest bar, can still change.")

            def sort_by(col):
                reverse = tree._sort_state = not getattr(tree, "_sort_state", False)

                def key(item):
                    text = tree.set(item, col)
                    if col.startswith("t"):
                        parts = text.replace("*", "").split("%")
                        return parts[-1].strip()
                    return text.lower()

                order = sorted(tree.get_children(), key=key,
                               reverse=reverse if col.startswith("t") else not reverse)
                for index, item in enumerate(order):
                    tree.move(item, "", index)
                ChartViewer.restripe(tree)

            for col, _title in columns:
                tree.heading(col, command=lambda c=col: sort_by(c))

            def show_detail(_event=None):
                selected = tree.selection()
                if not selected:
                    return
                found = data[0][data[0]["Symbol"] == selected[0]]
                if found.empty:
                    return
                row = found.iloc[0]
                lines = [f"{row['Ticker']}  {row['Company']}"]
                for tf in ALL_TIMEFRAMES:
                    name = TF_LABELS[tf]
                    if row[name]:
                        seen = row[f"{name} detected"] or "found in history"
                        lines.append(f"{name}: {row[name]}   price {row[name + ' price']:,}"
                                     f"   detected: {seen}")
                    else:
                        lines.append(f"{name}: no signal")
                detail.set("\n".join(lines))

            def finished(missing):
                running[0] = False
                if not win.winfo_exists():
                    return
                fill()
                text = f"Updated {time.strftime('%Y-%m-%d %H:%M:%S')}."
                if missing:
                    text += "  No AI model yet (train on the AI tab): " + ", ".join(missing)
                info.set(text)

            def report(_fraction, text):
                self.q.put(lambda: win.winfo_exists() and info.set("Calculating " + text))

            def refresh():
                if running[0]:
                    return
                running[0] = True
                info.set("Calculating ... (the first run is the slow one)")

                def work():
                    missing = []
                    try:
                        missing = refresh_ai_history(self.db, progress=report, stop=stop.is_set)
                    except Exception:
                        traceback.print_exc()
                    self.q.put(lambda: finished(missing))

                threading.Thread(target=work, daemon=True).start()

            def export():
                path = filedialog.asksaveasfilename(
                    parent=win, defaultextension=".csv", filetypes=[("CSV", "*.csv")],
                    initialfile=f"ai_signals_{time.strftime('%Y%m%d_%H%M')}.csv")
                if not path:
                    return
                try:
                    data[0].to_csv(path, index=False, encoding="utf-8-sig")
                except OSError as error:
                    messagebox.showerror("Export", str(error), parent=win)

            def open_chart(_event=None):
                if tree.selection():
                    self.open_from_tree(tree)
                    self.root.lift()

            def close():
                stop.set()
                win.destroy()

            ttk.Button(bar, text="⟳ Refresh", command=refresh).pack(side="left", padx=10)
            ttk.Button(bar, text="Export CSV", command=export).pack(side="left")
            market_box.bind("<<ComboboxSelected>>", fill)
            side_box.bind("<<ComboboxSelected>>", fill)
            spin.configure(command=fill)
            spin.bind("<Return>", fill)
            term_var.trace_add("write", fill)
            tree.bind("<<TreeviewSelect>>", show_detail)
            tree.bind("<Double-1>", open_chart)
            win.protocol("WM_DELETE_WINDOW", close)
            fill()
            refresh()

        def build_statusbar(self):
            bar = tk.Frame(self.root, bg=NAVY)
            bar.pack(fill="x", side="bottom")

            tk.Label(
                bar, textvariable=self.status_var, anchor="w", bg=NAVY, fg="#cbd5e1",
                font=("Segoe UI", 9),
            ).pack(side="left", padx=14, pady=6)
            self.progress = ttk.Progressbar(bar, mode="determinate", length=260)
            self.progress.pack(side="right", padx=12, pady=6)
            self.stop_btn = ttk.Button(bar, text="Stop", command=self.stop_task, state="disabled")
            self.stop_btn.pack(side="right", padx=4, pady=3)

        def status(self, text):
            self.status_var.set(text)

        def build_notebook(self):
            self.notebook = ttk.Notebook(self.root)
            self.notebook.pack(fill="both", expand=True, padx=8, pady=8)

            self.tabs = {}
            for name in self.TABS:
                frame = tk.Frame(self.notebook, bg="white")
                self.notebook.add(frame, text=f"  {name}  ")
                self.tabs[name] = frame

            self.build_dashboard(self.tabs["Dashboard"])
            self.build_chart_tab(self.tabs["Chart"])
            self.build_signals_tab(self.tabs["Signals"])
            self.build_alerts_tab(self.tabs["Alerts"])
            self.build_ai_tab(self.tabs["AI"])
            self.build_data_tab(self.tabs["Data & Export"])
            self.build_notify_tab(self.tabs["Notifications"])

            self.notebook.bind("<<NotebookTabChanged>>", self.on_tab_changed)

        def on_tab_changed(self, event=None):
            index = self.notebook.index("current")
            if index == 1:
                self.root.after(50, self.load_chart)
            elif index == 4:
                self.refresh_ai_tab()
            elif index == 5:
                self.refresh_data_status()

        @staticmethod
        def make_tree(parent, columns, widths, height=10, anchors=None):
            wrapper = tk.Frame(parent, bg="white")
            tree = ttk.Treeview(
                wrapper,
                columns=[c for c, _ in columns],
                show="headings",
                height=height,
                selectmode="browse",
            )
            for (col, title), width in zip(columns, widths):
                tree.heading(col, text=title, command=lambda c=col, t=tree: ChartViewer.sort_tree(t, c))
                tree.column(col, width=width, minwidth=30, anchor=(anchors or {}).get(col, "w"))

            scroll = ttk.Scrollbar(wrapper, orient="vertical", command=tree.yview)
            tree.configure(yscrollcommand=scroll.set)
            tree.pack(side="left", fill="both", expand=True)
            scroll.pack(side="right", fill="y")

            tree.tag_configure("odd", background="#f5f8fd")
            tree.tag_configure("rowbuy", background=ROW_BUY)
            tree.tag_configure("rowsell", background=ROW_SELL)
            plain_insert = tree.insert

            def striped_insert(parent, index, iid=None, **kw):
                tags = tuple(kw.get("tags", ()))
                if not ({"rowbuy", "rowsell"} & set(tags)) and len(tree.get_children(parent)) % 2:
                    tags += ("odd",)
                kw["tags"] = tags
                return plain_insert(parent, index, iid=iid, **kw)

            tree.insert = striped_insert
            tree.tag_configure("buy", foreground=GOOD)
            tree.tag_configure("ai", foreground=ACCENT, font=("Segoe UI", 10, "bold"))
            tree.tag_configure("new", font=("Segoe UI", 10, "bold"))
            tree.tag_configure("aisell", foreground=BAD, font=("Segoe UI", 10, "bold"))
            tree.tag_configure("up", foreground=GOOD)
            tree.tag_configure("down", foreground=BAD)
            return wrapper, tree

        @staticmethod
        def restripe(tree):
            for position, item in enumerate(tree.get_children("")):
                tags = [t for t in tree.item(item, "tags") if t != "odd"]
                if position % 2 and not ({"rowbuy", "rowsell"} & set(tags)):
                    tags.append("odd")
                tree.item(item, tags=tags)

        @staticmethod
        def sort_tree(tree, col):
            rows = [(tree.set(i, col), i) for i in tree.get_children("")]

            def key(item):
                text = item[0].replace("%", "").replace(",", "").replace("+", "").strip()
                try:
                    return (0, float(text))
                except ValueError:
                    return (1, item[0].lower())

            reverse = getattr(tree, "_sort", (None, False))
            reverse = (not reverse[1]) if reverse[0] == col else False
            rows.sort(key=key, reverse=reverse)
            for index, (_, item) in enumerate(rows):
                tree.move(item, "", index)
            tree._sort = (col, reverse)
            ChartViewer.restripe(tree)

        def build_dashboard(self, parent):
            cards = tk.Frame(parent, bg="white")
            cards.pack(fill="x", padx=12, pady=(12, 6))

            for i, (key, title, color) in enumerate((
                ("companies", "Companies", NAVY),
                ("buy", "Buy signals now", GOOD),
                ("ai", "AI Buy signals now", ACCENT),
                ("alerts", "New alerts", BAD),
            )):
                card = tk.Frame(cards, bg="white", highlightthickness=1, highlightbackground=LINE)
                card.grid(row=0, column=i, padx=6, sticky="nsew")
                cards.columnconfigure(i, weight=1, uniform="card")
                tk.Frame(card, bg=color, width=6).pack(side="left", fill="y")
                inner = tk.Frame(card, bg="white")
                inner.pack(side="left", fill="both", expand=True, padx=16, pady=(10, 8))
                tk.Label(
                    inner, text=title.upper(), bg="white", fg=MUTED, anchor="w",
                    font=("Segoe UI", 9, "bold"),
                ).pack(fill="x")
                tk.Label(
                    inner, textvariable=self.card_vars[key], bg="white", fg=color, anchor="w",
                    font=("Segoe UI", 30, "bold"),
                ).pack(fill="x")

            body = tk.PanedWindow(parent, orient="horizontal", bg="white", sashwidth=8)
            body.pack(fill="both", expand=True, padx=12, pady=6)

            left = tk.Frame(body, bg="white")
            right = tk.Frame(body, bg="white")
            body.add(left, stretch="always")
            body.add(right, stretch="always")

            tk.Label(left, text="🤖  AI Buy signals now", bg="white", anchor="w", font=("Segoe UI", 11, "bold")).pack(
                fill="x"
            )
            wrap, self.dash_ai = self.make_tree(
                left,
                [("ticker", "Ticker"), ("name", "Company"), ("price", "Price"), ("chg", "Chg %"), ("tf", "TF"), ("ai", "AI %")],
                [70, 220, 80, 70, 60, 60],
                height=12,
                anchors={"price": "e", "chg": "e", "ai": "e"},
            )
            wrap.pack(fill="both", expand=True)

            tk.Label(right, text="🟢  Buy signals now (rule)", bg="white", anchor="w", font=("Segoe UI", 11, "bold")).pack(
                fill="x"
            )
            wrap, self.dash_buy = self.make_tree(
                right,
                [("ticker", "Ticker"), ("name", "Company"), ("price", "Price"), ("chg", "Chg %"), ("tf", "TF")],
                [70, 240, 80, 70, 70],
                height=12,
                anchors={"price": "e", "chg": "e"},
            )
            wrap.pack(fill="both", expand=True)

            for tree in (self.dash_ai, self.dash_buy):
                tree.bind("<Double-1>", lambda e, t=tree: self.open_from_tree(t))

            tk.Label(parent, text="🔔  Latest alerts", bg="white", anchor="w", font=("Segoe UI", 11, "bold")).pack(
                fill="x", padx=12
            )
            wrap, self.dash_alerts = self.make_tree(
                parent,
                [("new", ""), ("time", "Time"), ("text", "Alert")],
                [30, 130, 900],
                height=6,
            )
            wrap.pack(fill="x", padx=12, pady=(0, 10))
            self.dash_alerts.bind("<Double-1>", lambda e: self.open_from_tree(self.dash_alerts))

            tk.Label(parent, text="Double-click a row to open the chart.", bg="white", fg="#5f6b7a").pack(
                anchor="w", padx=12, pady=(0, 6)
            )

        def build_chart_tab(self, parent):
            pane = tk.PanedWindow(parent, orient="horizontal", bg="white", sashwidth=6)
            pane.pack(fill="both", expand=True)

            left = tk.Frame(pane, bg="white")
            row = tk.Frame(left, bg="white")
            row.pack(fill="x", padx=6, pady=(8, 4))

            tk.Label(row, text="🔍", bg="white").pack(side="left")
            entry = ttk.Entry(row, textvariable=self.search_var)
            entry.pack(side="left", fill="x", expand=True, padx=4)
            ttk.Button(row, text="◀", width=3, command=lambda: self.navigate(-1)).pack(side="left")
            ttk.Button(row, text="▶", width=3, command=lambda: self.navigate(1)).pack(side="left", padx=(2, 0))

            wrap, self.ctree = self.make_tree(
                left,
                [("ticker", "Ticker"), ("name", "Company"), ("price", "Price"), ("chg", "Chg %")],
                [62, 150, 72, 62],
                height=25,
                anchors={"ticker": "center", "price": "e", "chg": "e"},
            )
            wrap.pack(fill="both", expand=True, padx=6)
            self.ctree.bind("<<TreeviewSelect>>", self.on_list_select)

            bottom = tk.Frame(left, bg="white")
            bottom.pack(fill="x", padx=6, pady=4)
            ttk.Checkbutton(
                bottom, text="Hide inactive stocks", variable=self.hide_inactive, command=self.refresh_companies
            ).pack(side="left")
            tk.Label(bottom, textvariable=self.hidden_var, bg="white", fg="#5f6b7a").pack(side="left", padx=8)

            pane.add(left, minsize=300, width=370)

            right = tk.Frame(pane, bg="white")
            tools = tk.Frame(right, bg=SOFT)
            tools.pack(fill="x")

            tk.Label(tools, text="Timeframe", bg=SOFT).pack(side="left", padx=(10, 2), pady=6)
            for tf in ALL_TIMEFRAMES:
                ttk.Radiobutton(
                    tools,
                    text=TF_LABELS[tf],
                    value=tf,
                    variable=self.tf_var,
                    style="Seg.Toolbutton",
                    command=self.load_chart,
                    cursor="hand2",
                ).pack(side="left", padx=1)

            tk.Label(tools, text="Horizon", bg=SOFT).pack(side="left", padx=(14, 2))
            spin = ttk.Spinbox(tools, from_=1, to=60, width=4, textvariable=self.horizon_var, command=self.load_chart)
            spin.pack(side="left")
            spin.bind("<Return>", lambda e: self.load_chart())

            ttk.Checkbutton(tools, text="AI filter", variable=self.ai_on, command=self.load_chart).pack(
                side="left", padx=(14, 2)
            )
            tk.Label(tools, text="min %", bg=SOFT).pack(side="left")
            conf = ttk.Spinbox(tools, from_=40, to=100, width=4, textvariable=self.conf_var, command=self.load_chart)
            conf.pack(side="left", padx=2)
            conf.bind("<Return>", lambda e: self.load_chart())

            ttk.Checkbutton(
                tools,
                text="✏ Line tool (magnet)",
                variable=self.line_tool,
                command=self.toggle_line_tool,
                style="Pen.Toolbutton",
                cursor="hand2",
            ).pack(side="left", padx=(16, 2))
            ttk.Button(tools, text="Undo line", command=self.undo_line).pack(side="left", padx=2)
            ttk.Button(tools, text="Clear lines", command=self.clear_lines).pack(side="left")

            rect_bar = tk.Frame(right, bg=SOFT)
            rect_bar.pack(fill="x")
            ttk.Checkbutton(
                rect_bar,
                text="▭ Price rectangle (click a candle)",
                variable=self.rect_tool,
                command=self.toggle_rect_tool,
                style="Pen.Toolbutton",
                cursor="hand2",
            ).pack(side="left", padx=(10, 6), pady=5)
            tk.Label(rect_bar, text="Color", bg=SOFT).pack(side="left", padx=(8, 3))
            self.rect_swatch = tk.Button(
                rect_bar, text="      ", bg=self.rect_color, activebackground=self.rect_color,
                relief="flat", bd=0, highlightthickness=1, highlightbackground="#94a3b8",
                cursor="hand2", command=self.choose_rect_color,
            )
            self.rect_swatch.pack(side="left")
            tk.Label(rect_bar, text="Opacity %", bg=SOFT).pack(side="left", padx=(12, 3))
            opacity_box = ttk.Spinbox(
                rect_bar, from_=5, to=100, increment=5, width=5,
                textvariable=self.rect_opacity_var, command=self.save_rect_style,
            )
            opacity_box.pack(side="left")
            opacity_box.bind("<Return>", lambda e: self.save_rect_style())
            opacity_box.bind("<FocusOut>", lambda e: self.save_rect_style())
            ttk.Button(rect_bar, text="Apply style to all", command=self.apply_rect_style_all).pack(
                side="left", padx=(12, 2))
            ttk.Button(rect_bar, text="Undo rectangle", command=self.undo_rect).pack(side="left", padx=2)
            ttk.Button(rect_bar, text="Clear rectangles", command=self.clear_rects).pack(side="left", padx=2)
            tk.Label(
                rect_bar, text="Right-click a rectangle: color / opacity / delete",
                bg=SOFT, fg=MUTED, font=("Segoe UI", 9),
            ).pack(side="left", padx=12)

            chips = tk.Frame(right, bg="white")
            chips.pack(fill="x", padx=6, pady=(6, 0))
            self.chip_labels = {}
            for tf in ALL_TIMEFRAMES:
                label = tk.Label(
                    chips,
                    text=f"{TF_LABELS[tf]}: -",
                    bg=SOFT,
                    anchor="w",
                    font=("Segoe UI", 10, "bold"),
                    padx=10,
                    pady=5,
                )
                label.pack(side="left", fill="x", expand=True, padx=3)
                self.chip_labels[tf] = label

            self.fig = Figure(figsize=(9, 6), dpi=100, facecolor="white")
            self.ax = self.fig.add_subplot(111)
            self.canvas = FigureCanvasTkAgg(self.fig, master=right)
            self.toolbar = NavigationToolbar2Tk(self.canvas, right)
            self.toolbar.update()

            self.canvas.mpl_connect("button_press_event", self.on_chart_click)
            self.canvas.mpl_connect("motion_notify_event", self.on_chart_move)
            self.canvas.mpl_connect("axes_leave_event", lambda e: self.clear_hover())

            tk.Label(
                right, textvariable=self.score_var, justify="left", anchor="w", font=("Consolas", 9), bg="white"
            ).pack(side="bottom", fill="x", padx=6, pady=2)

            nav = tk.Frame(right, bg=SOFT, highlightthickness=1, highlightbackground=LINE)
            nav.pack(side="bottom", fill="x", padx=6, pady=(4, 2))
            self.nav_var = tk.StringVar(value="")
            inner = tk.Frame(nav, bg=SOFT)
            inner.pack(pady=6)
            ttk.Button(inner, text="⏮  First", command=lambda: self.navigate_to("first")).pack(
                side="left", padx=3)
            ttk.Button(inner, text="◀  Previous", command=lambda: self.navigate(-1)).pack(
                side="left", padx=3)
            tk.Label(
                inner, textvariable=self.nav_var, bg="white", fg=NAVY, width=26,
                font=("Segoe UI", 10, "bold"), highlightthickness=1, highlightbackground=LINE,
                pady=5,
            ).pack(side="left", padx=8)
            ttk.Button(inner, text="Next  ▶", command=lambda: self.navigate(1)).pack(
                side="left", padx=3)
            ttk.Button(inner, text="Last  ⏭", command=lambda: self.navigate_to("last")).pack(
                side="left", padx=3)
            tk.Frame(inner, bg=LINE, width=1, height=26).pack(side="left", padx=14)
            ttk.Button(
                inner, text="◀  Prev Buy signal", style="Accent.TButton",
                command=lambda: self.navigate_signal(-1)).pack(side="left", padx=3)
            ttk.Button(
                inner, text="Next Buy signal  ▶", style="Accent.TButton",
                command=lambda: self.navigate_signal(1)).pack(side="left", padx=3)

            self.canvas.get_tk_widget().pack(fill="both", expand=True)
            pane.add(right, stretch="always")

        def build_signals_tab(self, parent):
            bar = tk.Frame(parent, bg=SOFT)
            bar.pack(fill="x")

            tk.Label(bar, text="🔍", bg=SOFT).pack(side="left", padx=(10, 2), pady=8)
            ttk.Entry(bar, textvariable=self.sig_search, width=26).pack(side="left", padx=4)
            ttk.Checkbutton(bar, text="Buy rule", variable=self.sig_buy, command=self.fill_signals_tree).pack(
                side="left", padx=10
            )
            ttk.Checkbutton(bar, text="AI Buy only", variable=self.sig_ai, command=self.fill_signals_tree).pack(
                side="left", padx=4
            )
            tk.Label(bar, text="min AI %", bg=SOFT).pack(side="left", padx=(12, 2))
            spin = ttk.Spinbox(
                bar, from_=0, to=100, width=4, textvariable=self.sig_min, command=self.fill_signals_tree
            )
            spin.pack(side="left")
            spin.bind("<Return>", lambda e: self.fill_signals_tree())

            self.sig_count = tk.StringVar(value="")
            tk.Label(bar, textvariable=self.sig_count, bg=SOFT, fg="#5f6b7a").pack(side="right", padx=12)

            letters = [TF_LETTERS[tf] for tf in ALL_TIMEFRAMES]
            wrap, self.sig_tree = self.make_tree(
                parent,
                [("ticker", "Ticker"), ("name", "Company"), ("price", "Price"), ("chg", "Chg %")]
                + [(f"b{x}", f"Buy {x}") for x in letters]
                + [(f"a{x}", f"AI {x}") for x in letters],
                [80, 300, 90, 80] + [62] * (2 * len(letters)),
                height=25,
                anchors={
                    "price": "e",
                    "chg": "e",
                    **{f"b{x}": "center" for x in letters},
                    **{f"a{x}": "e" for x in letters},
                },
            )
            wrap.pack(fill="both", expand=True, padx=8, pady=8)
            self.sig_tree.bind("<Double-1>", lambda e: self.open_from_tree(self.sig_tree))

        def build_alerts_tab(self, parent):
            pane = tk.PanedWindow(parent, orient="horizontal", bg="white", sashwidth=6)
            pane.pack(fill="both", expand=True)

            left = tk.Frame(pane, bg="white")
            bar = tk.Frame(left, bg=SOFT)
            bar.pack(fill="x")

            ttk.Button(bar, text="Mark all as seen", command=self.mark_all_seen).pack(side="left", padx=8, pady=6)
            self.alert_scope = tk.StringVar(value="This market")
            for text in ("This market", "All markets"):
                ttk.Radiobutton(
                    bar, text=text, value=text, variable=self.alert_scope, command=self.refresh_alerts
                ).pack(side="left", padx=6)

            wrap, self.alert_tree = self.make_tree(
                left,
                [
                    ("new", ""),
                    ("time", "Time"),
                    ("market", "Market"),
                    ("ticker", "Ticker"),
                    ("name", "Company"),
                    ("tf", "TF"),
                    ("kind", "Type"),
                    ("price", "Price"),
                    ("ai", "AI %"),
                ],
                [26, 120, 120, 70, 230, 70, 70, 80, 60],
                height=25,
                anchors={"new": "center", "price": "e", "ai": "e"},
            )
            wrap.pack(fill="both", expand=True, padx=8, pady=8)
            self.alert_tree.bind("<Double-1>", lambda e: self.open_from_tree(self.alert_tree))
            pane.add(left, stretch="always")

            right = tk.Frame(pane, bg="white")
            box = ttk.LabelFrame(right, text="Alert settings")
            box.pack(fill="x", padx=10, pady=10)

            tk.Label(box, text="AI alerts need at least (%)").grid(row=0, column=0, sticky="w", padx=8, pady=6)
            self.threshold_var = tk.StringVar(value=str(int(self.ai_threshold() * 100)))
            spin = ttk.Spinbox(
                box, from_=40, to=100, width=5, textvariable=self.threshold_var, command=self.save_threshold
            )
            spin.grid(row=0, column=1, padx=8)
            spin.bind("<Return>", lambda e: self.save_threshold())

            self.sound_var = tk.BooleanVar(value=bool(self.db.get_setting("sound", True)))
            ttk.Checkbutton(
                box,
                text="Sound and pop-up on a new alert",
                variable=self.sound_var,
                command=lambda: self.db.set_setting("sound", self.sound_var.get()),
            ).grid(row=1, column=0, columnspan=2, sticky="w", padx=8, pady=6)

            tk.Label(
                right, justify="left", wraplength=360, fg=MUTED,
                text="Telegram, WhatsApp and e-mail delivery of these alerts (several recipients, "
                     "timeframes and minimum AI %) is set up in the Notifications tab.",
            ).pack(fill="x", padx=12, pady=8)
            ttk.Button(right, text="Open Notifications", command=lambda: self.notebook.select(6)).pack(
                anchor="w", padx=12)

            pane.add(right, minsize=360, width=400)

        def build_ai_tab(self, parent):
            top = tk.Frame(parent, bg=SOFT)
            top.pack(fill="x")

            self.train_btn = ttk.Button(
                top, text="Train the AI from the database", style="Accent.TButton", command=self.start_training
            )
            self.train_btn.pack(side="left", padx=10, pady=8)

            self.ai_status = tk.StringVar(value="")
            tk.Label(top, textvariable=self.ai_status, bg=SOFT, fg="#5f6b7a").pack(side="left", padx=10)

            self.ai_text = tk.Text(parent, font=("Consolas", 10), wrap="none", bg="white", relief="flat")
            self.ai_text.pack(fill="both", expand=True, padx=10, pady=10)

        def build_data_tab(self, parent):
            box = ttk.LabelFrame(parent, text="Real-time updater")
            box.pack(fill="x", padx=12, pady=10)

            self.auto_var = tk.BooleanVar(value=bool(self.db.get_setting("auto_update", True)))
            ttk.Checkbutton(
                box, text="Auto-update in the background", variable=self.auto_var, command=self.toggle_auto
            ).grid(row=0, column=0, padx=10, pady=8, sticky="w")

            tk.Label(box, text="every (seconds)").grid(row=0, column=1, padx=(20, 2))
            self.interval_var = tk.StringVar(value=str(self.updater.interval()))
            spin = ttk.Spinbox(
                box, from_=30, to=3600, increment=30, width=6, textvariable=self.interval_var, command=self.save_interval
            )
            spin.grid(row=0, column=2)
            spin.bind("<Return>", lambda e: self.save_interval())

            tk.Label(box, text="Markets:").grid(row=0, column=3, padx=(24, 4))
            self.enabled_vars = {}
            enabled = self.updater.enabled_markets()
            for i, key in enumerate(MARKETS):
                var = tk.BooleanVar(value=key in enabled)
                self.enabled_vars[key] = var
                ttk.Checkbutton(box, text=MARKET_LABELS[key], variable=var, command=self.save_markets).grid(
                    row=0, column=4 + i, padx=4
                )

            buttons = tk.Frame(box)
            buttons.grid(row=1, column=0, columnspan=9, sticky="w", padx=8, pady=(0, 8))
            ttk.Button(buttons, text="⟳ Update now (live prices + signals)", command=self.update_now).pack(
                side="left", padx=4
            )
            ttk.Button(
                buttons, text="Recompute signals (no download)", command=lambda: self.request_update("evaluate")
            ).pack(side="left", padx=4)
            ttk.Button(
                buttons, text="Full refresh (lists + all history)", command=lambda: self.request_update("full")
            ).pack(side="left", padx=4)

            us = ttk.LabelFrame(parent, text="US market = members of")
            us.pack(fill="x", padx=12, pady=4)
            self.us_vars = {}
            chosen = self.db.selected_us_indices()
            for label in US_INDEX_LABELS:
                var = tk.BooleanVar(value=label in chosen)
                self.us_vars[label] = var
                ttk.Checkbutton(us, text=label, variable=var, command=self.save_us_indices).pack(
                    side="left", padx=10, pady=6
                )

            intra = ttk.LabelFrame(parent, text="30 minute data (intraday timeframe)")
            intra.pack(fill="x", padx=12, pady=4)

            self.intraday_var = tk.BooleanVar(value=bool(self.db.get_setting("intraday", True)))
            ttk.Checkbutton(
                intra,
                text="Keep 30 minute bars",
                variable=self.intraday_var,
                command=lambda: self.db.set_setting("intraday", self.intraday_var.get()),
            ).grid(row=0, column=0, padx=10, pady=6, sticky="w")

            self.source_var = tk.StringVar(value=self.db.get_setting("intraday_source", "auto"))
            tk.Label(intra, text="US stocks come from:").grid(row=0, column=1, padx=(20, 4))
            ttk.Radiobutton(
                intra, text="Finnhub, then Yahoo", value="auto", variable=self.source_var, command=self.save_source
            ).grid(row=0, column=2, padx=4)
            ttk.Radiobutton(
                intra, text="Yahoo only", value="yahoo", variable=self.source_var, command=self.save_source
            ).grid(row=0, column=3, padx=4)

            tk.Label(intra, text="Finnhub API key").grid(row=1, column=0, sticky="w", padx=10)
            self.finnhub_var = tk.StringVar(value=finnhub_key(self.db))
            ttk.Entry(intra, textvariable=self.finnhub_var, show="•", width=34).grid(
                row=1, column=1, columnspan=2, sticky="w", padx=4, pady=4
            )
            ttk.Button(intra, text="Save key", command=self.save_finnhub_key).grid(row=1, column=3, padx=4)
            ttk.Button(intra, text="Test key", command=self.test_finnhub).grid(row=1, column=4, padx=4)

            self.finnhub_msg = tk.StringVar(value=self.finnhub_status_text())
            tk.Label(
                intra, textvariable=self.finnhub_msg, fg="#5f6b7a", anchor="w", justify="left", wraplength=900
            ).grid(row=2, column=0, columnspan=6, sticky="w", padx=10, pady=(0, 2))

            status = ttk.LabelFrame(parent, text="Database")
            status.pack(fill="x", padx=12, pady=6)
            wrap, self.data_tree = self.make_tree(
                status,
                [
                    ("market", "Market"),
                    ("companies", "Companies"),
                    ("prices", "With prices"),
                    ("missing", "No prices"),
                    ("newest", "Newest bar"),
                    ("bars", "30 min bars"),
                    ("bnewest", "Newest 30 min"),
                    ("signals", "Signals"),
                    ("update", "Last live update"),
                ],
                [160, 90, 100, 90, 100, 100, 140, 70, 150],
                height=4,
                anchors={"companies": "e", "prices": "e", "missing": "e", "bars": "e", "signals": "e"},
            )
            wrap.pack(fill="x", padx=8, pady=6)

            export = ttk.LabelFrame(parent, text="Save the history as MetaStock files")
            export.pack(fill="x", padx=12, pady=6)
            row = tk.Frame(export)
            row.pack(fill="x", padx=10, pady=6)
            self.export_var = tk.StringVar(value=self.export_dir)
            ttk.Entry(row, textvariable=self.export_var).pack(side="left", fill="x", expand=True)
            ttk.Button(row, text="Browse...", command=self.browse_export).pack(side="left", padx=4)
            self.export_btn = ttk.Button(
                row, text="Save market history", style="Accent.TButton", command=self.start_export
            )
            self.export_btn.pack(side="left", padx=4)
            ttk.Button(row, text="Export companies table", command=self.export_table).pack(
                side="left", padx=4)

        def set_market(self, market):
            if market == self.current_market:
                return
            if self.task_running():
                self.market_var.set(self.current_market)
                return
            self.last_symbol[self.current_market] = self.symbol
            self.current_market = market
            self.market_var.set(market)
            self.symbol = None
            self.search_var.set("")
            self.load_market()

        def navigate_market(self, step):
            index = MARKETS.index(self.current_market)
            self.set_market(MARKETS[(index + step) % len(MARKETS)])

        def load_market(self):
            market = self.current_market
            self.companies_all = self.db.company_list(market)
            self.market_ret[market] = self.db.load_market(market)
            self.load_ai_state()
            self.refresh_companies()
            self.refresh_signals_views()
            self.refresh_alerts()

            order = self.sorted_symbols()
            last = self.last_symbol.get(market)
            target = last if last in self.companies else (order[0] if order else None)
            if target:
                self.set_company(target)
            else:
                self.symbol = None
                self.load_chart()
            self.refresh_data_status()

        def load_ai_state(self):
            market = self.current_market
            model_id = self.db.latest_model_id(market)
            if model_id is None:
                self.ai_by_market.pop(market, None)
                self.ai_ids.pop(market, None)
            elif self.ai_ids.get(market) != model_id:
                bundle = self.db.load_latest_model(market)
                if bundle:
                    self.ai_by_market[market] = bundle
                    self.ai_ids[market] = model_id

        def refresh_companies(self):
            market = self.current_market
            visible, hidden = visible_companies(
                self.db, market, self.companies_all, self.hide_inactive.get(), self.symbol
            )
            self.companies = visible
            self.latest = self.db.latest_prices()
            self.hidden_var.set(f"{hidden} inactive hidden" if hidden else "")
            self.refill_company_list()

        def sorted_symbols(self):
            term = self.search_var.get().strip().lower()
            symbols = [
                s for s, name in self.companies.items()
                if not term or term in s.lower() or term in name.lower()
            ]
            symbols.sort(key=lambda s: (not s.startswith("^"), s))
            return symbols

        def price_cells(self, symbol):
            info = self.latest.get(symbol)
            if not info or info[1] is None:
                return "-", "", ""
            price = f"{info[1]:,.2f}"
            if info[2]:
                change = (info[1] / info[2] - 1) * 100
                return price, f"{change:+.2f}%", "up" if change >= 0 else "down"
            return price, "", ""

        def refill_company_list(self):
            self.ctree.delete(*self.ctree.get_children())
            for symbol in self.sorted_symbols():
                price, change, tag = self.price_cells(symbol)
                self.ctree.insert(
                    "",
                    "end",
                    iid=symbol,
                    values=(short_symbol(symbol), self.companies.get(symbol, ""), price, change),
                    tags=(tag,) if tag else (),
                )
            if self.symbol and self.ctree.exists(self.symbol):
                self.ctree.selection_set(self.symbol)
                self.ctree.see(self.symbol)

        def on_list_select(self, event=None):
            selected = self.ctree.selection()
            if selected and selected[0] != self.symbol:
                self.set_company(selected[0])

        def set_company(self, symbol):
            if not symbol:
                return
            self.symbol = symbol
            self.last_symbol[market_of(symbol)] = symbol
            if self.ctree.exists(symbol):
                self.ctree.selection_set(symbol)
                self.ctree.see(symbol)
            self.load_chart()

        def navigate(self, step):
            items = self.ctree.get_children()
            if not items:
                return
            try:
                index = items.index(self.symbol)
            except ValueError:
                index = -1 if step > 0 else len(items)
            self.set_company(items[(index + step) % len(items)])

        def open_from_tree(self, tree):
            selected = tree.selection()
            if not selected:
                return
            symbol = selected[0].split("|")[0]
            market = market_of(symbol)
            if market != self.current_market:
                self.set_market(market)
            if symbol in self.companies_all:
                self.symbol = symbol
                self.refresh_companies()
                self.set_company(symbol)
                self.notebook.select(1)

        def update_nav(self):
            items = self.ctree.get_children()
            if self.symbol in items:
                self.nav_var.set(
                    f"{items.index(self.symbol) + 1} / {len(items)}  ·  {short_symbol(self.symbol)}")
            else:
                self.nav_var.set(f"{len(items)} companies")

        def navigate_to(self, where):
            items = self.ctree.get_children()
            if items:
                self.set_company(items[0] if where == "first" else items[-1])

        def navigate_signal(self, step):
            items = self.ctree.get_children()
            if not items:
                return
            timeframe = self.tf_var.get()
            buying = {
                r[0] for r in self.db.load_signals(self.current_market)
                if r[1] == timeframe and r[5]
            }
            try:
                index = items.index(self.symbol)
            except ValueError:
                index = -1 if step > 0 else len(items)
            for k in range(1, len(items) + 1):
                symbol = items[(index + step * k) % len(items)]
                if symbol in buying and symbol != self.symbol:
                    self.set_company(symbol)
                    return
            self.status(f"No other company has a Buy signal on the {TF_LABELS[timeframe]} timeframe")

        def load_chart(self):
            symbol = self.symbol
            if not symbol:
                return
            self.update_nav()
            df = load_frame(self.db, symbol, self.tf_var.get())
            self.update_chips()
            if df.empty:
                self.ax.clear()
                self.view_state = None
                self.hover_artists = None
                self.ax.text(
                    0.5,
                    0.5,
                    "No prices in the database yet.\nThe updater is downloading them ...",
                    ha="center",
                    va="center",
                    transform=self.ax.transAxes,
                    fontsize=13,
                )
                self.canvas.draw_idle()
                self.score_var.set("")
                return
            self.draw_chart(symbol, self.tf_var.get(), df)

        def redraw_chart(self):
            self.load_chart()

        def show_scores(self, df, tf, ai):
            horizon = self.get_horizon()
            daily = df if tf != INTRADAY_TF else self.db.load_prices(self.symbol)
            intraday = df if tf == INTRADAY_TF else self.db.load_bars(self.symbol)
            lines = score_lines(daily, tf, horizon, intraday)
            if ai:
                lines += [""] + ai_lines(self.db, ai, self.get_conf() / 100.0, horizon)
            self.score_var.set("\n".join(lines))

        def update_chips(self):
            symbol = self.symbol
            rows = (
                {r[1]: r for r in self.db.load_signals(self.current_market) if r[0] == symbol}
                if symbol
                else {}
            )
            threshold = self.ai_threshold()
            for tf, label in self.chip_labels.items():
                row = rows.get(tf)
                if row is None:
                    label.config(text=f"{TF_LABELS[tf]}: no data", fg="#8a94a3", bg=SOFT)
                    continue
                _, _, bar, price, change, buy, sell, buy_p, sell_p, _ = row
                parts = [f"{price:,.2f}"]
                fg, bg = "#5f6b7a", SOFT
                if buy:
                    parts.append("BUY")
                    fg, bg = GOOD, "#e6f4ea"
                    if buy_p is not None:
                        parts.append(f"AI {buy_p * 100:.0f}%")
                        if buy_p >= threshold:
                            fg, bg = "#0b3d91", "#d2e3fc"
                elif sell:
                    parts.append("SELL rule")
                else:
                    parts.append("no signal")
                label.config(text=f"{TF_LABELS[tf]} · {bar}:  " + "  ·  ".join(parts), fg=fg, bg=bg)

        def draw_chart(self, symbol, tf, df):
            if symbol != self.current_symbol() or tf != self.tf_var.get():
                return
            ax = self.ax
            ax.clear()
            self.hover_artists = None
            self.hover_key = None
            self.view_state = None

            data = resample_ohlc(df, tf)
            if len(data) < 3:
                ax.text(0.5, 0.5, "Not enough data", ha="center", transform=ax.transAxes)
                self.canvas.draw_idle()
                self.status("Not enough data")
                self.score_var.set("")
                return

            full = data.assign(stop=stop_signal(data), exit=exit_signal(data))
            full["buy_p"] = np.nan
            full["sell_p"] = np.nan

            ai = self.ai_for(symbol)
            market_ret = self.market_ret.get(market_of(symbol))
            use_ai = self.ai_on.get() and ai is not None

            if use_ai:
                for col, flag, direction in (("buy_p", "stop", +1), ("sell_p", "exit", -1)):
                    probabilities = ai_probs(ai, full, full[flag], tf, direction, market_ret)
                    if probabilities is not None:
                        full[col] = probabilities

            self.show_scores(df, tf, ai)

            data = full.tail(CANDLES)
            n = len(data)
            opens = data["Open"].values
            highs = data["High"].values
            lows = data["Low"].values
            closes = data["Close"].values
            stops = data["stop"].values
            exits = data["exit"].values
            buy_p = data["buy_p"].values
            sell_p = data["sell_p"].values

            y_min = float(lows.min())
            y_max = float(highs.max())
            price_range = y_max - y_min
            if price_range <= 0:
                price_range = max(abs(y_max) * 0.01, 1.0)
            min_body = price_range * 0.002

            for i in range(n):
                o, h, l, c = opens[i], highs[i], lows[i], closes[i]
                ax.vlines(i, l, h, color="black", linewidth=1, zorder=2)
                ax.add_patch(
                    Rectangle(
                        (i - 0.3, min(o, c)),
                        0.6,
                        max(abs(c - o), min_body),
                        facecolor="white" if c >= o else "black",
                        edgecolor="black",
                        linewidth=1,
                        zorder=3,
                    )
                )

            threshold = self.get_conf() / 100.0
            buy_all = [i for i in range(n) if stops[i]]
            sell_all = [i for i in range(n) if exits[i]]

            if use_ai:
                buy_idx = [i for i in buy_all if not np.isfinite(buy_p[i]) or buy_p[i] >= threshold]
                sell_idx = [i for i in sell_all if not np.isfinite(sell_p[i]) or sell_p[i] >= threshold]
            else:
                buy_idx = buy_all
                sell_idx = sell_all

            kept_buy = set(buy_idx)
            kept_sell = set(sell_idx)
            dropped_buy = [i for i in buy_all if i not in kept_buy]
            dropped_sell = [i for i in sell_all if i not in kept_sell]

            if buy_idx:
                ax.scatter(
                    buy_idx,
                    [lows[i] - price_range * 0.035 for i in buy_idx],
                    marker="^",
                    color="red",
                    s=70,
                    zorder=4,
                    label="Buy",
                )
            if sell_idx:
                ax.scatter(
                    sell_idx,
                    [highs[i] + price_range * 0.035 for i in sell_idx],
                    marker="v",
                    color="blue",
                    s=70,
                    zorder=4,
                    label="Sell",
                )
            if dropped_buy:
                ax.scatter(
                    dropped_buy,
                    [lows[i] - price_range * 0.035 for i in dropped_buy],
                    marker="^",
                    color="lightgrey",
                    edgecolors="grey",
                    s=35,
                    zorder=4,
                    label="Buy rejected by AI",
                )
            if dropped_sell:
                ax.scatter(
                    dropped_sell,
                    [highs[i] + price_range * 0.035 for i in dropped_sell],
                    marker="v",
                    color="lightgrey",
                    edgecolors="grey",
                    s=35,
                    zorder=4,
                    label="Sell rejected by AI",
                )

            if use_ai:
                for i in buy_idx:
                    if np.isfinite(buy_p[i]):
                        ax.text(
                            i,
                            lows[i] - price_range * 0.06,
                            f"{buy_p[i] * 100:.0f}%",
                            fontsize=7,
                            color="red",
                            ha="center",
                            va="top",
                        )
                for i in sell_idx:
                    if np.isfinite(sell_p[i]):
                        ax.text(
                            i,
                            highs[i] + price_range * 0.06,
                            f"{sell_p[i] * 100:.0f}%",
                            fontsize=7,
                            color="blue",
                            ha="center",
                            va="bottom",
                        )

            offset = len(full) - n
            shown = []
            for line_id, bar_date, kind in self.db.load_lines(symbol, tf):
                stamp = pd.Timestamp(bar_date)
                if stamp not in full.index:
                    continue
                price = float(full.at[stamp, "High" if kind == "high" else "Low"])
                pos = full.index.get_loc(stamp) - offset
                shown.append({
                    "id": line_id,
                    "kind": kind,
                    "price": price,
                    "pos": pos,
                    "start": max(pos, 0),
                })

            rect_items = []
            for rect_id, bar_date, rect_col, rect_op in self.db.load_rects(symbol, tf):
                stamp = pd.Timestamp(bar_date)
                if stamp not in full.index:
                    continue
                pos = full.index.get_loc(stamp) - offset
                rect_items.append({
                    "id": rect_id,
                    "pos": pos,
                    "start": max(pos, 0),
                    "low": float(full.at[stamp, "Low"]),
                    "high": float(full.at[stamp, "High"]),
                    "color": rect_col,
                    "opacity": float(rect_op),
                })

            right = n + 7 if (shown or rect_items) else n
            from matplotlib.patches import Rectangle as BoxPatch
            from matplotlib.colors import to_rgba as rgba_of
            for rc in rect_items:
                x0 = rc["start"] - 0.5
                ax.add_patch(BoxPatch(
                    (x0, rc["low"]), right - x0, rc["high"] - rc["low"],
                    facecolor=rgba_of(rc["color"], rc["opacity"]),
                    edgecolor=rgba_of(rc["color"], min(1.0, rc["opacity"] + 0.55)),
                    linewidth=1.1, zorder=0.8,
                ))
                for level, va in ((rc["high"], "bottom"), (rc["low"], "top")):
                    ax.text(
                        right - 0.2, level, f"{level:,.2f}", ha="right", va=va,
                        fontsize=8, color=rc["color"], zorder=6,
                    )
            for ln in shown:
                ax.hlines(ln["price"], ln["start"], right, colors=LINE_COLOR, linewidth=1.3, zorder=3.5)
                if ln["pos"] >= 0:
                    ax.scatter([ln["pos"]], [ln["price"]], s=18, color=LINE_COLOR, zorder=5)
                ax.text(
                    right - 0.2,
                    ln["price"],
                    f"{ln['price']:,.2f}",
                    ha="right",
                    va="bottom",
                    fontsize=8,
                    color=LINE_COLOR,
                    zorder=6,
                    bbox=dict(boxstyle="round,pad=0.15", fc="white", ec=LINE_COLOR, lw=0.6, alpha=0.9),
                )

            self.view_state = {
                "symbol": symbol,
                "tf": tf,
                "index": data.index,
                "highs": highs,
                "lows": lows,
                "n": n,
                "right": right,
                "lines": shown,
                "rects": rect_items,
            }

            if buy_idx or sell_idx or dropped_buy or dropped_sell:
                ax.legend(loc="upper left")

            ax.set_xlim(-1, right)
            ax.set_ylim(y_min - price_range * 0.12, y_max + price_range * 0.12)

            step = max(1, n // 10)
            ticks = list(range(0, n, step))
            date_format = (
                "%Y-%m" if tf == "Monthly" else "%m-%d %H:%M" if tf == INTRADAY_TF else "%Y-%m-%d"
            )
            ax.set_xticks(ticks)
            ax.set_xticklabels([data.index[i].strftime(date_format) for i in ticks], rotation=30, ha="right")
            ax.grid(True, linestyle="-", color="#e5eaf2", linewidth=0.8)
            ax.set_axisbelow(True)
            ax.set_facecolor("white")
            for edge in ("top", "right"):
                ax.spines[edge].set_visible(False)
            for edge in ("left", "bottom"):
                ax.spines[edge].set_color("#c3cfe0")
            ax.tick_params(colors=MUTED, labelsize=9)

            name = self.companies.get(symbol, "")
            title_kwargs = {}
            if ARABIC_CHARS.search(name) and ARABIC_FONT_FAMILY:
                title_kwargs["fontfamily"] = ARABIC_FONT_FAMILY

            ax.set_title(
                f"{short_symbol(symbol)}  ·  {TF_LABELS.get(tf, tf)}  ·  last {n} candles",
                fontsize=13, fontweight="bold", color=NAVY, loc="left",
            )
            if name:
                ax.set_title(
                    fix_arabic(name), fontsize=12, color=MUTED, loc="right", **title_kwargs
                )
            self.fig.tight_layout()
            self.canvas.draw_idle()

            self.status(
                f"{symbol}: {len(buy_idx)} buy / {len(sell_idx)} sell marks"
                + (" [AI filter]" if use_ai else "")
            )

        def tool_active(self):
            return bool(self.line_tool.get() and not self.toolbar.mode)

        def rect_active(self):
            return bool(self.rect_tool.get() and not self.toolbar.mode)

        def rect_opacity(self):
            try:
                return max(5, min(100, int(float(self.rect_opacity_var.get())))) / 100.0
            except ValueError:
                return 0.25

        def save_rect_style(self):
            self.rect_opacity_var.set(str(int(round(self.rect_opacity() * 100))))
            self.db.set_setting(
                "rect_style",
                {"color": self.rect_color, "opacity": int(round(self.rect_opacity() * 100))})

        def choose_rect_color(self):
            picked = colorchooser.askcolor(
                color=self.rect_color, parent=self.root, title="Rectangle color")
            if picked and picked[1]:
                self.rect_color = picked[1]
                self.rect_swatch.config(bg=self.rect_color, activebackground=self.rect_color)
                self.save_rect_style()

        def apply_rect_style_all(self):
            vs = self.view_state
            if vs:
                self.save_rect_style()
                self.db.update_all_rects(
                    vs["symbol"], vs["tf"], self.rect_color, self.rect_opacity())
                self.redraw_chart()

        def toggle_rect_tool(self):
            on = self.rect_tool.get()
            if on and self.line_tool.get():
                self.line_tool.set(False)
            self.clear_hover()
            self.canvas.get_tk_widget().config(cursor="crosshair" if on else "")
            if on:
                self.status(
                    "Rectangle tool: click a candle to box its High-Low to the right "
                    "(right-click a rectangle to edit it, Esc to stop)")

        def undo_rect(self):
            vs = self.view_state
            if vs:
                self.db.delete_last_rect(vs["symbol"], vs["tf"])
                self.redraw_chart()

        def clear_rects(self):
            vs = self.view_state
            if vs and messagebox.askyesno(
                "Clear rectangles",
                f"Delete all rectangles of {short_symbol(vs['symbol'])} ({vs['tf']})?",
            ):
                self.db.clear_rects(vs["symbol"], vs["tf"])
                self.redraw_chart()

        def rect_at(self, event):
            vs = self.view_state
            if not vs or event.xdata is None or event.ydata is None:
                return None
            for rc in reversed(vs.get("rects", [])):
                if (event.xdata >= rc["start"] - 0.5 and event.xdata <= vs["right"]
                        and rc["low"] <= event.ydata <= rc["high"]):
                    return rc
            return None

        def rect_menu(self, rc):
            menu = tk.Menu(self.root, tearoff=0)

            def recolor():
                picked = colorchooser.askcolor(
                    color=rc["color"], parent=self.root, title="Rectangle color")
                if picked and picked[1]:
                    self.db.update_rect(rc["id"], color=picked[1])
                    self.redraw_chart()

            def reopacity():
                value = simpledialog.askinteger(
                    "Opacity", "Opacity % (5 - 100):", parent=self.root,
                    initialvalue=int(round(rc["opacity"] * 100)), minvalue=5, maxvalue=100)
                if value:
                    self.db.update_rect(rc["id"], opacity=value / 100.0)
                    self.redraw_chart()

            def remove():
                self.db.delete_rect(rc["id"])
                self.redraw_chart()

            menu.add_command(label="🎨  Change color ...", command=recolor)
            menu.add_command(label="◐  Change opacity ...", command=reopacity)
            menu.add_separator()
            menu.add_command(label="🗑  Delete rectangle", command=remove)
            try:
                menu.tk_popup(self.root.winfo_pointerx(), self.root.winfo_pointery())
            finally:
                menu.grab_release()

        def toggle_line_tool(self):
            on = self.line_tool.get()
            if on and self.rect_tool.get():
                self.rect_tool.set(False)
                self.canvas.get_tk_widget().config(cursor="")
            self.canvas.get_tk_widget().config(cursor="crosshair" if on else "")
            if on:
                self.status(
                    "Line tool: click near a candle's high or low "
                    "(right-click a line to delete it, Esc to stop)"
                )
            else:
                self.clear_hover()

        def stop_line_tool(self):
            if self.rect_tool.get():
                self.rect_tool.set(False)
                self.toggle_rect_tool()
            if self.line_tool.get():
                self.line_tool.set(False)
                self.toggle_line_tool()

        def clear_hover(self):
            if not self.hover_artists:
                return
            for artist in self.hover_artists:
                try:
                    artist.remove()
                except Exception:
                    pass
            self.hover_artists = None
            self.hover_key = None
            self.canvas.draw_idle()

        def snap_point(self, event):
            vs = self.view_state
            if not vs or event.inaxes is not self.ax or event.xdata is None:
                return None
            centre = int(round(event.xdata))
            best = None
            for i in range(centre - 2, centre + 3):
                if not 0 <= i < vs["n"]:
                    continue
                for kind, price in (("high", vs["highs"][i]), ("low", vs["lows"][i])):
                    px, py = self.ax.transData.transform((i, price))
                    distance = math.hypot(px - event.x, py - event.y)
                    if best is None or distance < best["d"]:
                        best = {"d": distance, "i": i, "kind": kind, "price": float(price)}
            if best is None or best["d"] > SNAP_PIXELS:
                return None
            return best

        def on_chart_move(self, event):
            vs = self.view_state
            if self.rect_active() and vs and event.inaxes is self.ax and event.xdata is not None:
                i = int(round(event.xdata))
                if not 0 <= i < vs["n"]:
                    self.clear_hover()
                    return
                if self.hover_key == ("rect", i):
                    return
                self.clear_hover()
                from matplotlib.patches import Rectangle as BoxPatch
                low, high = float(vs["lows"][i]), float(vs["highs"][i])
                patch = BoxPatch(
                    (i - 0.5, low), vs["right"] - i + 0.5, high - low, fill=False,
                    edgecolor=self.rect_color, linestyle="--", linewidth=1.4, zorder=7)
                self.ax.add_patch(patch)
                self.hover_artists = (patch,)
                self.hover_key = ("rect", i)
                self.canvas.draw_idle()
                return
            if not self.tool_active() or event.inaxes is not self.ax:
                self.clear_hover()
                return
            snap = self.snap_point(event)
            if snap is None:
                self.clear_hover()
                return
            key = (snap["i"], snap["kind"])
            if key == self.hover_key:
                return

            i, price = snap["i"], snap["price"]
            right = self.view_state["right"]
            if self.hover_artists is None:
                dot, = self.ax.plot(
                    [i],
                    [price],
                    marker="o",
                    markersize=10,
                    markerfacecolor="none",
                    markeredgecolor=LINE_COLOR,
                    markeredgewidth=2,
                    linestyle="none",
                    zorder=7,
                    scalex=False,
                    scaley=False,
                )
                guide, = self.ax.plot(
                    [i, right],
                    [price, price],
                    linestyle="--",
                    color=LINE_COLOR,
                    linewidth=1,
                    alpha=0.7,
                    zorder=6,
                    scalex=False,
                    scaley=False,
                )
                self.hover_artists = (dot, guide)
            else:
                dot, guide = self.hover_artists
                dot.set_data([i], [price])
                guide.set_data([i, right], [price, price])

            self.hover_key = key
            self.canvas.draw_idle()

        def on_chart_click(self, event):
            vs = self.view_state
            if vs and event.inaxes is self.ax and not self.toolbar.mode:
                if event.button == 3:
                    hit = self.rect_at(event)
                    if hit:
                        self.rect_menu(hit)
                        return
                elif event.button == 1 and self.rect_active() and event.xdata is not None:
                    i = int(round(event.xdata))
                    if 0 <= i < vs["n"]:
                        self.save_rect_style()
                        self.db.add_rect(
                            vs["symbol"], vs["tf"], bar_stamp(vs["index"][i], vs["tf"]),
                            self.rect_color, self.rect_opacity())
                        self.redraw_chart()
                        self.stop_line_tool()
                        self.status("Rectangle added - the tool is off (switch it on again to draw another)")
                    return
            if not self.tool_active() or event.inaxes is not self.ax:
                return
            if not vs:
                return

            if event.button == 1:
                snap = self.snap_point(event)
                if snap is None:
                    return
                self.db.add_line(
                    vs["symbol"],
                    vs["tf"],
                    bar_stamp(vs["index"][snap["i"]], vs["tf"]),
                    snap["kind"],
                )
                self.redraw_chart()
                self.stop_line_tool()
                self.status("Line added - the tool is off (switch it on again to draw another)")
            elif event.button == 3:
                best = None
                for ln in vs["lines"]:
                    py = self.ax.transData.transform((0, ln["price"]))[1]
                    distance = abs(py - event.y)
                    if (
                        distance <= 8
                        and event.xdata is not None
                        and event.xdata >= ln["start"] - 0.5
                        and (best is None or distance < best[0])
                    ):
                        best = (distance, ln["id"])
                if best:
                    self.db.delete_line(best[1])
                    self.redraw_chart()

        def undo_line(self):
            vs = self.view_state
            if vs:
                self.db.delete_last_line(vs["symbol"], vs["tf"])
                self.redraw_chart()

        def clear_lines(self):
            vs = self.view_state
            if not vs:
                return
            if messagebox.askyesno(
                "Clear lines",
                f"Delete all lines of {short_symbol(vs['symbol'])} ({vs['tf']})?",
            ):
                self.db.clear_lines(vs["symbol"], vs["tf"])
                self.redraw_chart()

        def get_conf(self):
            try:
                return max(40, min(100, int(self.conf_var.get())))
            except (ValueError, AttributeError):
                return 50

        def get_horizon(self):
            try:
                return max(1, min(60, int(self.horizon_var.get())))
            except (ValueError, AttributeError):
                return 5

        def refresh_signals_views(self):
            self.frame = signals_table(self.db, self.current_market, self.companies)
            threshold = self.ai_threshold()
            frame = self.frame
            letters = [TF_LETTERS[tf] for tf in ALL_TIMEFRAMES]
            buy_cols = [f"Buy {x}" for x in letters]
            ai_cols = [f"AI {x}" for x in letters]

            if frame.empty:
                best = pd.Series(dtype=float)
                buy_rows = frame
                ai_rows = frame
            else:
                best = frame[ai_cols].astype(float).max(axis=1)
                buy_rows = frame[frame[buy_cols].any(axis=1)]
                ai_rows = frame[best >= threshold]

            self.card_vars["companies"].set(f"{len(self.companies):,}")
            self.card_vars["buy"].set(f"{len(buy_rows):,}")
            self.card_vars["ai"].set(f"{len(ai_rows):,}")

            self.dash_ai.delete(*self.dash_ai.get_children())
            self.dash_buy.delete(*self.dash_buy.get_children())

            if not ai_rows.empty:
                ranked = ai_rows.assign(_best=best[ai_rows.index]).sort_values("_best", ascending=False)
                for _, r in ranked.iterrows():
                    tfs = ", ".join(
                        x for x in letters if pd.notna(r[f"AI {x}"]) and r[f"AI {x}"] >= threshold
                    )
                    self.dash_ai.insert(
                        "",
                        "end",
                        iid=r["Symbol"],
                        values=(
                            r["Ticker"],
                            r["Company"],
                            self.fmt(r["Price"]),
                            self.fmt(r["Chg %"], "+.2f", "%"),
                            tfs,
                            f"{r['_best'] * 100:.0f}%",
                        ),
                        tags=("ai",),
                    )

            for _, r in buy_rows.iterrows():
                tfs = ", ".join(x for x in letters if r[f"Buy {x}"])
                self.dash_buy.insert(
                    "",
                    "end",
                    iid=r["Symbol"],
                    values=(
                        r["Ticker"],
                        r["Company"],
                        self.fmt(r["Price"]),
                        self.fmt(r["Chg %"], "+.2f", "%"),
                        tfs,
                    ),
                    tags=("buy",),
                )

            self.fill_signals_tree()

        @staticmethod
        def fmt(value, spec=",.2f", suffix=""):
            if value is None or (isinstance(value, float) and math.isnan(value)):
                return ""
            return f"{value:{spec}}{suffix}"

        def fill_signals_tree(self):
            if not hasattr(self, "sig_tree"):
                return
            self.sig_tree.delete(*self.sig_tree.get_children())
            frame = self.frame
            if frame is None or frame.empty:
                self.sig_count.set("no signals in the database yet")
                return

            letters = [TF_LETTERS[tf] for tf in ALL_TIMEFRAMES]
            term = self.sig_search.get().strip().lower()
            try:
                minimum = float(self.sig_min.get()) / 100.0
            except ValueError:
                minimum = 0.0

            def tick(flag):
                return "✔" if flag else ""

            def pct(value):
                return "" if pd.isna(value) else f"{value * 100:.0f}%"

            shown = 0
            for _, r in frame.iterrows():
                if term and term not in r["Company"].lower() and term not in r["Ticker"].lower():
                    continue
                best = max([r[f"AI {x}"] for x in letters if pd.notna(r[f"AI {x}"])] or [-1])
                any_buy = any(bool(r[f"Buy {x}"]) for x in letters)

                if self.sig_ai.get():
                    if best < minimum:
                        continue
                elif self.sig_buy.get() and not any_buy:
                    continue

                shown += 1
                tags = ("ai",) if best >= self.ai_threshold() else (("buy",) if any_buy else ())
                self.sig_tree.insert(
                    "",
                    "end",
                    iid=r["Symbol"],
                    values=tuple(
                        [r["Ticker"], r["Company"], self.fmt(r["Price"]), self.fmt(r["Chg %"], "+.2f", "%")]
                        + [tick(r[f"Buy {x}"]) for x in letters]
                        + [pct(r[f"AI {x}"]) for x in letters]
                    ),
                    tags=tags,
                )

            self.sig_count.set(f"{shown:,} of {len(frame):,} companies · double-click to open")

        def refresh_alerts(self):
            market = self.current_market if self.alert_scope.get() == "This market" else None
            names = self.db.load_companies()
            self.alert_tree.delete(*self.alert_tree.get_children())

            for a in self.db.recent_alerts(400, market):
                ai = "" if a["prob"] is None else f"{a['prob'] * 100:.0f}%"
                self.alert_tree.insert(
                    "",
                    "end",
                    iid=a["symbol"] + "|" + str(a["id"]),
                    values=(
                        "●" if not a["seen"] else "",
                        a["ts"][5:16],
                        MARKET_LABELS.get(a["market"], a["market"]),
                        short_symbol(a["symbol"]),
                        names.get(a["symbol"], ""),
                        a["tf"],
                        alert_label(a["kind"]),
                        self.fmt(a["price"]),
                        ai,
                    ),
                    tags=("aisell",) if a["kind"] == "AI_SELL" else (
                        ("ai",) if a["kind"] == "AI_BUY" else (("new",) if not a["seen"] else ())),
                )

            self.dash_alerts.delete(*self.dash_alerts.get_children())
            for a in self.db.recent_alerts(8, self.current_market):
                self.dash_alerts.insert(
                    "",
                    "end",
                    iid=a["symbol"] + "|" + str(a["id"]),
                    values=("●" if not a["seen"] else "", a["ts"][5:16], alert_text(a, names)),
                    tags=("aisell",) if a["kind"] == "AI_SELL" else (
                        ("ai",) if a["kind"] == "AI_BUY" else ()),
                )

            unseen = self.db.unseen_count()
            self.card_vars["alerts"].set(str(self.db.unseen_count(self.current_market)))
            self.bell_btn.config(text=f"🔔 {unseen}", bg=BAD if unseen else NAVY_LIGHT)

        def mark_all_seen(self):
            self.db.mark_alerts_seen()
            self.refresh_alerts()

        def save_threshold(self):
            try:
                value = max(40, min(100, int(float(self.threshold_var.get())))) / 100.0
            except ValueError:
                return
            self.db.set_setting("ai_threshold", value)
            self.sig_min.set(str(int(value * 100)))
            self.updater.request([self.current_market], "evaluate")
            self.status(f"AI alert threshold {value * 100:.0f}% - signals are being recomputed")

        # ---------------- notifications tab ----------------

        @staticmethod
        def lines_box(parent, value, height=5, width=48):
            box = tk.Text(parent, height=height, width=width, font=("Segoe UI", 10), relief="solid",
                          bd=1, highlightthickness=0, wrap="word")
            box.insert("1.0", "\n".join(split_list(value)) if value else "")
            return box

        def build_notify_tab(self, parent):
            cfg = telegram_settings(self.db)
            db = self.db
            self.tg_on = tk.BooleanVar(value=cfg["telegram_on"])
            self.tg_token = tk.StringVar(value=db.get_setting("telegram_token", ""))
            self.tg_tf_on = {tf: tk.BooleanVar(value=cfg["tfs"][tf]["on"]) for tf in ALL_TIMEFRAMES}
            self.tg_tf_min = {
                tf: tk.StringVar(value=str(int(round(cfg["tfs"][tf]["min"] * 100))))
                for tf in ALL_TIMEFRAMES
            }
            self.tg_ai_buy = tk.BooleanVar(value=cfg["ai_buy"])
            self.tg_ai_sell = tk.BooleanVar(value=cfg["ai_sell"])
            self.tg_plain = tk.BooleanVar(value=cfg["plain_buy"])
            self.wa_on = tk.BooleanVar(value=cfg["whatsapp_on"])
            self.wa_provider = tk.StringVar(value=db.get_setting("wa_provider", "callmebot"))
            self.wa_sid = tk.StringVar(value=db.get_setting("wa_sid", ""))
            self.wa_token = tk.StringVar(value=db.get_setting("wa_token", ""))
            self.wa_from = tk.StringVar(value=db.get_setting("wa_from", ""))
            self.mail_on = tk.BooleanVar(value=cfg["email_on"])
            self.mail_host = tk.StringVar(value=db.get_setting("smtp_host", ""))
            self.mail_port = tk.StringVar(value=str(db.get_setting("smtp_port", 587)))
            self.mail_security = tk.StringVar(value=db.get_setting("smtp_security", "STARTTLS"))
            self.mail_user = tk.StringVar(value=db.get_setting("smtp_user", ""))
            self.mail_pass = tk.StringVar(value=db.get_setting("smtp_password", ""))
            self.mail_from = tk.StringVar(value=db.get_setting("mail_from", ""))
            self.notify_info = tk.StringVar(value="")

            head = tk.Frame(parent, bg=NAVY)
            head.pack(fill="x")
            tk.Label(
                head, text="📣  Alert delivery · Telegram · WhatsApp · E-mail  (several recipients each)",
                bg=NAVY, fg="white", anchor="w", padx=16, pady=10, font=("Segoe UI", 12, "bold"),
            ).pack(fill="x")

            inner = ttk.Notebook(parent)
            inner.pack(fill="both", expand=True, padx=10, pady=8)

            def page(title):
                frame = tk.Frame(inner, bg="white")
                inner.add(frame, text=f"  {title}  ")
                return frame

            def row(frame, r, label, widget, **grid):
                tk.Label(frame, text=label).grid(row=r, column=0, sticky="nw", padx=12, pady=5)
                widget.grid(row=r, column=1, sticky="w", padx=8, pady=5, **grid)

            # ---- rules
            rules = page("Rules (all channels)")
            tk.Label(
                rules, justify="left", wraplength=760, fg=MUTED,
                text="Choose which alerts are sent. The rules apply to Telegram, WhatsApp and e-mail "
                     "together, and sit on top of the AI alert threshold of the Alerts tab.",
            ).grid(row=0, column=0, columnspan=3, sticky="w", padx=12, pady=(12, 4))
            frames_box = ttk.LabelFrame(rules, text="Send alerts for these timeframes")
            frames_box.grid(row=1, column=0, sticky="nw", padx=12, pady=8)
            tk.Label(frames_box, text="Timeframe", font=("Segoe UI", 9, "bold")).grid(
                row=0, column=0, sticky="w", padx=8)
            tk.Label(frames_box, text="Min AI %", font=("Segoe UI", 9, "bold")).grid(
                row=0, column=1, padx=8)
            for r, tf in enumerate(ALL_TIMEFRAMES, start=1):
                ttk.Checkbutton(frames_box, text=TF_LABELS[tf], variable=self.tg_tf_on[tf]).grid(
                    row=r, column=0, sticky="w", padx=8, pady=3)
                ttk.Spinbox(frames_box, from_=0, to=100, increment=5, width=6,
                            textvariable=self.tg_tf_min[tf]).grid(row=r, column=1, padx=8, pady=3)
            kinds = ttk.LabelFrame(rules, text="Signal types")
            kinds.grid(row=1, column=1, sticky="nw", padx=12, pady=8)
            ttk.Checkbutton(kinds, text="AI BUY alerts", variable=self.tg_ai_buy).pack(
                anchor="w", padx=10, pady=4)
            ttk.Checkbutton(kinds, text="AI SELL alerts", variable=self.tg_ai_sell).pack(
                anchor="w", padx=10, pady=4)
            ttk.Checkbutton(kinds, text="Plain BUY signals (no AI)", variable=self.tg_plain).pack(
                anchor="w", padx=10, pady=4)

            # ---- telegram
            tg = page("Telegram")
            ttk.Checkbutton(tg, text="Send Telegram messages", variable=self.tg_on).grid(
                row=0, column=0, columnspan=2, sticky="w", padx=12, pady=(12, 4))
            row(tg, 1, "Bot token", ttk.Entry(tg, textvariable=self.tg_token, show="•", width=50))
            self.tg_chats = self.lines_box(tg, db.get_setting("telegram_chat", ""))
            row(tg, 2, "Chat ids\n(one per line)", self.tg_chats)
            tk.Label(
                tg, justify="left", wraplength=700, fg=MUTED,
                text="Create the bot with @BotFather. Every person (or group/channel) sends /start to the bot, "
                     "then press “Detect chat ids” - all chats that wrote to the bot are added to the list. "
                     "A channel works too: add the bot as administrator and enter @channelname.",
            ).grid(row=3, column=0, columnspan=2, sticky="w", padx=12, pady=4)
            b = tk.Frame(tg, bg="white")
            b.grid(row=4, column=0, columnspan=2, sticky="w", padx=12, pady=8)
            ttk.Button(b, text="Detect chat ids", command=self.detect_telegram_chat).pack(side="left", padx=4)
            ttk.Button(b, text="Send a test", command=lambda: self.test_channel("Telegram")).pack(side="left")

            # ---- whatsapp
            wa = page("WhatsApp")
            ttk.Checkbutton(wa, text="Send WhatsApp messages", variable=self.wa_on).grid(
                row=0, column=0, columnspan=2, sticky="w", padx=12, pady=(12, 4))
            prov = tk.Frame(wa, bg="white")
            ttk.Radiobutton(prov, text="CallMeBot (free, personal numbers)", value="callmebot",
                            variable=self.wa_provider).pack(side="left", padx=4)
            ttk.Radiobutton(prov, text="Twilio (official API)", value="twilio",
                            variable=self.wa_provider).pack(side="left", padx=12)
            row(wa, 1, "Provider", prov)
            row(wa, 2, "Twilio account SID", ttk.Entry(wa, textvariable=self.wa_sid, width=50))
            row(wa, 3, "Twilio auth token", ttk.Entry(wa, textvariable=self.wa_token, show="•", width=50))
            row(wa, 4, "Twilio WhatsApp sender", ttk.Entry(wa, textvariable=self.wa_from, width=22))
            self.wa_numbers = self.lines_box(wa, db.get_setting("wa_numbers", ""))
            row(wa, 5, "Numbers\n(one per line)", self.wa_numbers)
            tk.Label(
                wa, justify="left", wraplength=700, fg=MUTED,
                text="CallMeBot: each person activates it once (see callmebot.com, “WhatsApp API”) and gets "
                     "an API key; write each line as  +9665xxxxxxxx:APIKEY.  Twilio: write only the numbers "
                     "(+country code); in the Twilio sandbox each person must first join it from their phone.",
            ).grid(row=6, column=0, columnspan=2, sticky="w", padx=12, pady=4)
            ttk.Button(wa, text="Send a test", command=lambda: self.test_channel("WhatsApp")).grid(
                row=7, column=0, sticky="w", padx=12, pady=8)

            # ---- e-mail
            ml = page("E-mail")
            ttk.Checkbutton(ml, text="Send e-mails", variable=self.mail_on).grid(
                row=0, column=0, columnspan=2, sticky="w", padx=12, pady=(12, 4))
            server = tk.Frame(ml, bg="white")
            ttk.Entry(server, textvariable=self.mail_host, width=30).pack(side="left")
            tk.Label(server, text="Port").pack(side="left", padx=(12, 4))
            ttk.Entry(server, textvariable=self.mail_port, width=6).pack(side="left")
            ttk.Combobox(server, textvariable=self.mail_security, state="readonly", width=10,
                         values=["STARTTLS", "SSL", "None"]).pack(side="left", padx=10)
            row(ml, 1, "SMTP server", server)
            row(ml, 2, "User name", ttk.Entry(ml, textvariable=self.mail_user, width=40))
            row(ml, 3, "Password", ttk.Entry(ml, textvariable=self.mail_pass, show="•", width=40))
            row(ml, 4, "Send from", ttk.Entry(ml, textvariable=self.mail_from, width=40))
            self.mail_to = self.lines_box(ml, db.get_setting("mail_to", ""))
            row(ml, 5, "Send to\n(one per line)", self.mail_to)
            tk.Label(
                ml, justify="left", wraplength=700, fg=MUTED,
                text="Gmail: smtp.gmail.com, port 587, STARTTLS, and an App Password (Google account, "
                     "2-step verification). Outlook: smtp.office365.com, port 587. Recipients do not see "
                     "each other.",
            ).grid(row=6, column=0, columnspan=2, sticky="w", padx=12, pady=4)
            ttk.Button(ml, text="Send a test", command=lambda: self.test_channel("Email")).grid(
                row=7, column=0, sticky="w", padx=12, pady=8)

            foot = tk.Frame(parent, bg=SOFT)
            foot.pack(fill="x", side="bottom")
            ttk.Button(foot, text="Save all", style="Accent.TButton", command=self.save_notify).pack(
                side="left", padx=12, pady=8)
            tk.Label(foot, textvariable=self.notify_info, bg=SOFT, fg=MUTED).pack(side="left", padx=8)
            self.refresh_notify_info()

        def refresh_notify_info(self):
            last = self.db.get_setting("notify_last", {})
            if isinstance(last, dict) and last.get("ts"):
                text = f"Last delivery {last['ts']}: {last.get('ok', 0)} sent"
                if last.get("failed"):
                    text += f", {len(last['failed'])} failed (first: {last['failed'][0]})"
                self.notify_info.set(text)

        def save_notify(self):
            db = self.db
            db.set_setting("telegram_on", bool(self.tg_on.get()))
            db.set_setting("telegram_token", self.tg_token.get().strip())
            db.set_setting("telegram_chat", "\n".join(split_list(self.tg_chats.get("1.0", "end"))))
            frames = {}
            for tf in ALL_TIMEFRAMES:
                try:
                    minimum = max(0, min(100, int(float(self.tg_tf_min[tf].get())))) / 100.0
                except ValueError:
                    minimum = 0.55
                self.tg_tf_min[tf].set(str(int(round(minimum * 100))))
                frames[tf] = (self.tg_tf_on[tf].get(), minimum)
            save_telegram_frames(db, frames)
            db.set_setting("telegram_ai_buy", bool(self.tg_ai_buy.get()))
            db.set_setting("telegram_ai_sell", bool(self.tg_ai_sell.get()))
            db.set_setting("telegram_plain_buy", bool(self.tg_plain.get()))
            db.set_setting("wa_on", bool(self.wa_on.get()))
            db.set_setting("wa_provider", self.wa_provider.get())
            db.set_setting("wa_sid", self.wa_sid.get().strip())
            db.set_setting("wa_token", self.wa_token.get().strip())
            db.set_setting("wa_from", self.wa_from.get().strip())
            db.set_setting("wa_numbers", "\n".join(split_list(self.wa_numbers.get("1.0", "end"))))
            db.set_setting("mail_on", bool(self.mail_on.get()))
            db.set_setting("smtp_host", self.mail_host.get().strip())
            try:
                port = int(self.mail_port.get())
            except ValueError:
                port = 587
            db.set_setting("smtp_port", port)
            db.set_setting("smtp_security", self.mail_security.get())
            db.set_setting("smtp_user", self.mail_user.get().strip())
            db.set_setting("smtp_password", self.mail_pass.get())
            db.set_setting("mail_from", self.mail_from.get().strip())
            db.set_setting("mail_to", "\n".join(split_list(self.mail_to.get("1.0", "end"))))
            self.status("Notification settings saved")

        def detect_telegram_chat(self):
            self.save_notify()
            token = self.tg_token.get().strip()

            def work():
                ok, data = telegram_check(token)
                if not ok:
                    self.q.put(lambda: messagebox.showerror("Telegram", f"Bad bot token: {data}"))
                    return
                bot = data
                ok, chats = telegram_find_chats(token)

                def done():
                    if not ok:
                        messagebox.showerror("Telegram", str(chats))
                    elif not chats:
                        messagebox.showinfo(
                            "Telegram",
                            f"Bot {bot} is valid, but no chat was found.\n\nEvery recipient must open "
                            f"Telegram, send /start to {bot} (or add it to a group/channel and write a "
                            "message), then click Detect chat ids again.")
                    else:
                        current = split_list(self.tg_chats.get("1.0", "end"))
                        merged = current + [chat_id for chat_id, _ in chats if chat_id not in current]
                        self.tg_chats.delete("1.0", "end")
                        self.tg_chats.insert("1.0", "\n".join(merged))
                        self.save_notify()
                        listing = "\n".join(f"{name}  ({chat_id})" for chat_id, name in chats)
                        messagebox.showinfo(
                            "Telegram", f"Bot {bot}\nChats found:\n{listing}\n\nAll saved in the list.")

                self.q.put(done)

            threading.Thread(target=work, daemon=True).start()

        def test_channel(self, channel):
            self.save_notify()

            def work():
                results = notify_test(self.db, channel)
                self.q.put(lambda: messagebox.showinfo(f"{channel} test", describe_results(results)))

            threading.Thread(target=work, daemon=True).start()

        def show_new_alerts(self):
            alerts = self.db.alerts_after(self.toast_id)
            if not alerts:
                return
            self.toast_id = max(a["id"] for a in alerts)
            if not self.db.get_setting("sound", True):
                return

            names = self.db.load_companies()
            self.toasts = [t for t in self.toasts if t.win.winfo_exists()]

            for alert in alerts[-4:]:
                ai = alert["kind"] == "AI_BUY"
                self.toasts.append(
                    Toast(
                        self.root,
                        alert_text(alert, names),
                        color=BAD if alert["kind"] == "AI_SELL" else (ACCENT if ai else GOOD),
                        slot=len(self.toasts),
                    )
                )

            if len(alerts) > 4:
                self.toasts.append(
                    Toast(
                        self.root,
                        f"... and {len(alerts) - 4} more alert(s)",
                        color=NAVY,
                        slot=len(self.toasts),
                    )
                )

            try:
                if winsound is not None:
                    winsound.Beep(988, 180)
                    winsound.Beep(1319, 220)
                else:
                    self.root.bell()
            except Exception:
                self.root.bell()

        def poll(self):
            try:
                version = self.db.data_version()
                if version != self.version:
                    self.version = version
                    self.on_data_changed()
                self.update_live_status()
            except Exception:
                traceback.print_exc()
            self.root.after(2000, self.poll)

        def on_data_changed(self):
            market = self.current_market
            self.market_ret[market] = self.db.load_market(market)
            self.load_ai_state()
            self.refresh_companies()
            self.refresh_signals_views()
            self.refresh_alerts()
            self.show_new_alerts()

            if self.notebook.index("current") == 1:
                self.load_chart()
            else:
                self.update_chips()

            if self.notebook.index("current") == 5:
                self.refresh_data_status()

            self.status("Database updated")

        @staticmethod
        def age_text(seconds):
            if seconds is None:
                return "never"
            if seconds < 90:
                return "just now"
            if seconds < 5400:
                return f"{seconds / 60:.0f} min ago"
            if seconds < 172800:
                return f"{seconds / 3600:.0f} h ago"
            return f"{seconds / 86400:.0f} days ago"

        def update_live_status(self):
            market = self.current_market
            state = self.updater.public_state()
            last = self.db.get_setting(f"last_update_{market}")
            age = None if not last else time.time() - last
            open_now = market_is_open(market)

            if state.get("busy") and state.get("running"):
                text, color = f"⟳ UPDATING  {state.get('message', '')}", "#8ab4f8"
                self.progress["value"] = 100 * float(state.get("progress") or 0)
            elif state.get("running") and (
                age is not None and (age < 3 * state.get("interval", 300) or not open_now)
            ):
                text = f"● LIVE · {self.age_text(age)} · market {'open' if open_now else 'closed'}"
                color = "#7ee787"
                if not self.task_running():
                    self.progress["value"] = 0
            elif state.get("running"):
                text, color = "● waiting for data", "#ffd479"
            else:
                text, color = "● updater off", "#ff8a80"

            self.live_var.set(text)
            self.live_label.config(fg=color)

        def request_update(self, mode):
            if not self.updater.public_state().get("running"):
                self.db.set_setting("auto_update", True)
                self.auto_var.set(True)
                self.updater.start()
            self.updater.request([self.current_market], mode)
            self.status(
                {
                    "live": "Update requested",
                    "evaluate": "Signals are being recomputed",
                    "full": "Full refresh requested (company list + history)",
                }[mode]
            )

        def update_now(self):
            self.request_update("live")

        def toggle_auto(self):
            want = self.auto_var.get()
            self.db.set_setting("auto_update", want)
            if want:
                if not self.updater.start():
                    self.status("Another updater already works for this database")
            else:
                self.updater.stop()

        def save_interval(self):
            try:
                value = max(30, min(3600, int(float(self.interval_var.get()))))
            except ValueError:
                return
            self.db.set_setting("live_interval", value)

        def save_markets(self):
            chosen = [k for k, v in self.enabled_vars.items() if v.get()]
            if chosen:
                self.db.set_setting("markets", chosen)

        def save_us_indices(self):
            chosen = [k for k, v in self.us_vars.items() if v.get()]
            if not chosen:
                self.us_vars[US_INDEX_LABELS[0]].set(True)
                chosen = [US_INDEX_LABELS[0]]
            self.db.set_setting("us_indices", chosen)
            self.updater.request(["USA"], "evaluate")
            if self.current_market == "USA":
                self.load_market()

        def save_source(self):
            self.db.set_setting("intraday_source", self.source_var.get())

        def save_finnhub_key(self):
            self.db.set_setting("finnhub_key", normalize_finnhub_key(self.finnhub_var.get()))
            FINNHUB["blocked_until"] = 0.0
            self.finnhub_msg.set("Key saved.")

        def finnhub_status_text(self):
            info = self.db.get_setting("finnhub_status")
            if not info:
                return "Finnhub: not used yet."
            return "Finnhub: " + info.get("message", "") + (
                "" if info.get("ok") else " - Yahoo Finance is used instead."
            )

        def test_finnhub(self):
            key = self.finnhub_var.get()
            self.finnhub_msg.set("Testing the key ...")

            def work():
                ok, message = finnhub_test(key)
                self.q.put(lambda: self.finnhub_msg.set(message))

            threading.Thread(target=work, daemon=True).start()

        def refresh_data_status(self):
            self.data_tree.delete(*self.data_tree.get_children())
            for market in MARKETS:
                companies = self.db.company_list(market)
                info = data_status(self.db, market, companies)
                last = self.db.get_setting(f"last_update_{market}")
                self.data_tree.insert(
                    "",
                    "end",
                    values=(
                        MARKET_LABELS[market],
                        f"{info['companies']:,}",
                        f"{info['with_prices']:,}",
                        f"{info['companies'] - info['with_prices']:,}",
                        info["newest"] or "-",
                        f"{intraday_status(self.db, companies)['with_bars']:,}",
                        intraday_status(self.db, companies)["newest"] or "-",
                        self.db.signal_count(market),
                        self.age_text(None if not last else time.time() - last),
                    ),
                )

        def task_running(self):
            return bool(self.task_thread and self.task_thread.is_alive())

        def begin_task(self, text):
            self.stop_event.clear()
            self.stop_btn.config(state="normal")
            self.train_btn.config(state="disabled")
            self.export_btn.config(state="disabled")
            self.progress["value"] = 0
            self.status(text)

        def end_task(self):
            self.stop_btn.config(state="disabled")
            self.train_btn.config(state="normal")
            self.export_btn.config(state="normal")
            self.progress["value"] = 0

        def stop_task(self):
            self.stop_event.set()

        def set_progress(self, fraction, text=None):
            self.progress["value"] = 100 * fraction
            if text:
                self.status(text)

        def refresh_ai_tab(self):
            ai = self.ai_by_market.get(self.current_market)
            self.ai_text.config(state="normal")
            self.ai_text.delete("1.0", "end")

            if ai is None:
                self.ai_status.set(f"{MARKET_LABELS[self.current_market]}: AI not trained")
                self.ai_text.insert("end", "The AI is not trained for this market yet.\n")
            else:
                self.ai_status.set(
                    f"{MARKET_LABELS[self.current_market]}: AI ready, "
                    f"{len(ai.get('models', {}))} models, trained {ai.get('trained', '?')}"
                )
                self.ai_text.insert(
                    "end", "\n".join(ai_lines(self.db, ai, self.ai_threshold(), self.get_horizon()))
                )

            self.ai_text.config(state="disabled")

        def start_training(self):
            if not SKLEARN_OK:
                messagebox.showerror(
                    "Missing dependency", "Install scikit-learn first:\n\npip install scikit-learn"
                )
                return
            if self.task_running() or not self.companies:
                return

            market = self.current_market
            items = list(self.companies.items())
            horizon = self.get_horizon()
            self.begin_task("Training the AI from the database ...")

            def work():
                try:
                    bundle = train_market_ai(
                        self.db,
                        market,
                        items,
                        horizon,
                        progress=lambda f, t: self.q.put(lambda: self.set_progress(f, t)),
                        stop=self.stop_event.is_set,
                    )
                    self.q.put(lambda: self.training_done(market, bundle))
                except InterruptedError:
                    self.q.put(lambda: (self.end_task(), self.status("Training stopped")))
                except Exception as error:
                    traceback.print_exc()
                    message = str(error)
                    self.q.put(lambda: (self.end_task(), messagebox.showerror("Training error", message)))

            self.task_thread = threading.Thread(target=work, daemon=True)
            self.task_thread.start()

        def training_done(self, market, bundle):
            self.end_task()
            self.ai_by_market[market] = bundle
            self.ai_ids[market] = bundle.get("id")
            self.ai_on.set(True)
            self.updater.request([market], "evaluate")
            self.refresh_ai_tab()
            self.load_chart()
            self.status("AI trained - the current signals are being re-evaluated")

        def browse_export(self):
            folder = filedialog.askdirectory(initialdir=self.export_var.get())
            if folder:
                self.export_var.set(folder)

        def start_export(self):
            if self.task_running() or not self.companies:
                return

            market = self.current_market
            items = list(self.companies.items())
            parent = self.export_var.get().strip() or self.export_dir
            folder = os.path.join(parent, f"{MARKET_FOLDERS[market]} {time.strftime('%Y-%m-%d')}")

            try:
                os.makedirs(folder, exist_ok=True)
            except OSError as error:
                messagebox.showerror("Folder", str(error))
                return

            self.export_dir = parent
            hide = self.hide_inactive.get()
            self.begin_task(f"Saving {len(items)} companies to {folder} ...")

            def work():
                try:
                    info = export_market(
                        self.db,
                        market,
                        items,
                        folder,
                        hide=hide,
                        progress=lambda c, t, n: self.q.put(
                            lambda: self.set_progress(c / max(1, t), f"Saving [{c}/{t}] {n}")
                        ),
                        stop=self.stop_event.is_set,
                    )
                    self.q.put(lambda: self.export_done(info))
                except Exception as error:
                    traceback.print_exc()
                    message = str(error)
                    self.q.put(lambda: (self.end_task(), messagebox.showerror("Export error", message)))

            self.task_thread = threading.Thread(target=work, daemon=True)
            self.task_thread.start()

        def export_table(self):
            path = filedialog.asksaveasfilename(
                parent=self.root, defaultextension=".csv",
                filetypes=[("CSV (Excel)", "*.csv"), ("Excel workbook", "*.xlsx")],
                initialfile=f"{self.current_market}_companies_{time.strftime('%Y%m%d')}.csv")
            if not path:
                return
            try:
                save_table(market_snapshot(self.db, self.current_market, self.hide_inactive.get()), path)
                self.status(f"Saved {path}")
            except Exception as error:
                messagebox.showerror("Export", str(error))

        def export_done(self, info):
            self.end_task()
            self.status(f"Saved {info['saved']} file(s) in {info['folder']}")
            messagebox.showinfo(
                "Save market history",
                f"Saved: {info['saved']}\nNo data: {info['nodata']}\n"
                f"Inactive (skipped): {info['inactive']}\nErrors: {info['errors']}\n\n"
                f"Folder:\n{info['folder']}",
            )

        def process_queue(self):
            try:
                while True:
                    fn = self.q.get_nowait()
                    try:
                        fn()
                    except Exception:
                        traceback.print_exc()
            except queue.Empty:
                pass

            try:
                self.root.after(100, self.process_queue)
            except tk.TclError:
                pass

        def close_application(self):
            self.stop_event.set()
            self.updater.stop()
            try:
                self.db.close()
            except Exception:
                pass
            self.root.destroy()

    root = tk.Tk()
    ChartViewer(root)
    root.mainloop()


# ============================================================
# 4. STREAMLIT WEB INTERFACE (TRADINGVIEW-STYLE CHART & AI SIGNALS)
# ============================================================
def run_streamlit():
    import hmac
    import html
    import secrets
    import shutil
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots
    import streamlit as st
    import streamlit.components.v1 as components

    st.set_page_config(
        page_title="Chart Viewer - Live signals",
        page_icon="📈",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    ss = st.session_state

    import inspect
    # newer Streamlit replaced use_container_width=True by width="stretch"
    STRETCH = (
        {"width": "stretch"}
        if "width" in inspect.signature(st.button).parameters
        else {"use_container_width": True}
    )

    # ============================================================
    # PRIVATE ACCESS GATE (ENABLED WHEN PASSWORD ENV VAR IS SET)
    # ============================================================
    _pw_hash = os.environ.get("CHART_VIEWER_PASSWORD_HASH", "").strip()
    _pw_plain = os.environ.get("CHART_VIEWER_PASSWORD", "").strip()
    _auth_enabled = bool(_pw_hash or _pw_plain)
    _expected_user = os.environ.get("CHART_VIEWER_USER", "admin").strip() or "admin"

    @st.cache_resource
    def _get_auth_store():
        return {"lock": threading.Lock(), "failures": [], "sessions": {}}

    def _verify_credentials(user_input, pw_input):
        try:
            user_ok = hmac.compare_digest(
                str(user_input or "").strip().encode("utf-8"),
                _expected_user.encode("utf-8"),
            )
            pw_bytes = str(pw_input or "").encode("utf-8")
            if _pw_hash.startswith("pbkdf2_sha256$"):
                _, iters_s, salt_hex, digest_hex = _pw_hash.split("$", 3)
                cand = hashlib.pbkdf2_hmac(
                    "sha256", pw_bytes, bytes.fromhex(salt_hex), int(iters_s)
                ).hex()
                pw_ok = hmac.compare_digest(cand, digest_hex)
            elif _pw_plain:
                pw_ok = hmac.compare_digest(pw_bytes, _pw_plain.encode("utf-8"))
            else:
                pw_ok = False
            return bool(user_ok and pw_ok)
        except Exception:
            return False

    _auth_store = _get_auth_store() if _auth_enabled else None
    _cookie_tok = None

    if _auth_enabled:
        try:
            _cookie_tok = st.context.cookies.get("cv_session")
        except Exception:
            _cookie_tok = None

        _now = time.time()
        with _auth_store["lock"]:
            _expired = [t for t, exp in _auth_store["sessions"].items() if exp <= _now]
            for _t in _expired:
                _auth_store["sessions"].pop(_t, None)
            if _cookie_tok and _auth_store["sessions"].get(_cookie_tok, 0) > _now:
                ss["_cv_authed"] = True
                ss["_cv_token"] = _cookie_tok

        if not ss.get("_cv_authed"):
            if ss.pop("_cv_clear_cookie", False):
                components.html(
                    "<script>try{parent.document.cookie='cv_session=; Path=/; Max-Age=0; SameSite=Lax; Secure';}"
                    "catch(e){try{document.cookie='cv_session=; Path=/; Max-Age=0; SameSite=Lax; Secure';}catch(e2){}}</script>",
                    height=0,
                )
            st.markdown(
                """
                <style>
                .stApp {background: #eef2f8;}
                #MainMenu, footer, header[data-testid="stHeader"], section[data-testid="stSidebar"] {display: none !important;}
                .block-container {max-width: 440px; padding-top: 9vh; padding-bottom: 3rem;}
                .cv-login-hero {
                    background: linear-gradient(120deg,#0b1b33 0%,#17366e 65%,#2563eb 130%);
                    border-radius: 16px; padding: 22px 24px; margin-bottom: 16px;
                    box-shadow: 0 10px 28px rgba(11,27,51,.22); color: #fff;
                }
                .cv-login-hero .t {font-size: 1.35rem; font-weight: 800; margin-bottom: 4px;}
                .cv-login-hero .s {font-size: .88rem; color: #b9c9e6;}
                </style>
                <div class="cv-login-hero">
                    <div class="t">🔒 Chart Viewer</div>
                    <div class="s">Private AI Trading Workspace · Sign in to continue</div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            with st.form("cv_private_login"):
                _u_in = st.text_input("Username", autocomplete="username")
                _p_in = st.text_input("Password", type="password", autocomplete="current-password")
                _submitted = st.form_submit_button("🔒 Sign in", type="primary", **STRETCH)
            if _submitted:
                _now = time.time()
                _locked_out = False
                with _auth_store["lock"]:
                    _auth_store["failures"] = [ts for ts in _auth_store["failures"] if _now - ts < 300]
                    if len(_auth_store["failures"]) >= 5 and (_now - _auth_store["failures"][-1]) < 60:
                        _locked_out = True
                if _locked_out:
                    st.error("Too many failed attempts. Please wait 60 seconds and try again.")
                    st.stop()
                if _verify_credentials(_u_in, _p_in):
                    _tok = secrets.token_urlsafe(32)
                    with _auth_store["lock"]:
                        _auth_store["failures"].clear()
                        if len(_auth_store["sessions"]) >= 32:
                            _oldest = min(_auth_store["sessions"], key=_auth_store["sessions"].get)
                            _auth_store["sessions"].pop(_oldest, None)
                        _auth_store["sessions"][_tok] = _now + 7 * 86400
                    ss["_cv_authed"] = True
                    ss["_cv_token"] = _tok
                    ss["_cv_set_cookie"] = _tok
                    st.rerun()
                else:
                    with _auth_store["lock"]:
                        _auth_store["failures"].append(_now)
                    st.error("Invalid username or password.")
            st.stop()

        _pending_cookie = ss.pop("_cv_set_cookie", None)
        if _pending_cookie:
            components.html(
                f"<script>try{{parent.document.cookie='cv_session={_pending_cookie}; Path=/; Max-Age=604800; SameSite=Lax; Secure';}}"
                f"catch(e){{try{{document.cookie='cv_session={_pending_cookie}; Path=/; Max-Age=604800; SameSite=Lax; Secure';}}catch(e2){{}}}}</script>",
                height=0,
            )

    DEFAULT_EXPORT_DIR = os.path.join(BASE_DIR, "exports")
    MAX_OPTIONS = 2000
    PLOT_CONFIG = {
        "scrollZoom": True,
        "displaylogo": False,
        "modeBarButtonsToAdd": [
            "drawline",
            "drawopenpath",
            "drawrect",
            "drawcircle",
            "eraseshape",
        ],
    }

    PAGES = [
        "📊 Dashboard",
        "📈 Chart",
        "🤖 AI Signals",
        "🎯 Signals",
        "🔔 Alerts",
        "🧠 AI",
        "🗄 Data & Export",
        "🕘 Last AI Signals",
        "📣 Notifications",
        "🏢 Financials",
    ]

    st.markdown(
        """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
    :root {
        --navy:#0b1b33; --navy2:#17294b; --blue:#2563eb; --blue2:#1d4ed8;
        --green:#15803d; --red:#dc2626; --ink:#0f172a; --muted:#64748b;
        --line:#d7e0ec; --bg:#eef2f8; --card:#ffffff;
    }
    html, body, [class*="css"], .stApp {
        font-family: 'Inter','Segoe UI',system-ui,sans-serif !important;
        color: var(--ink);
    }
    .stApp {background: var(--bg);}
    #MainMenu, footer, header[data-testid="stHeader"] {visibility: hidden; height: 0;}
    .block-container {padding-top: 1.2rem; padding-bottom: 3rem; max-width: 1500px;}

    /* ---------- sidebar ---------- */
    section[data-testid="stSidebar"] {
        background: linear-gradient(180deg, #0b1b33 0%, #10264a 100%);
        border-right: 1px solid #1d3258;
    }
    section[data-testid="stSidebar"] * {color: #dbe5f5;}
    section[data-testid="stSidebar"] hr {border-color: #223a63;}
    section[data-testid="stSidebar"] [data-testid="stSidebarHeader"] {display:none;}
    section[data-testid="stSidebar"] [data-testid="stSidebarUserContent"] {padding-top: 1.2rem;}
    section[data-testid="stSidebar"] {min-width: 400px !important; width: 400px !important;}
    section[data-testid="stSidebar"] input {
        color: var(--ink) !important; background: #fff !important; border-radius: 10px;
    }
    section[data-testid="stSidebar"] [data-testid="stCaptionContainer"] * {color:#8aa0c4 !important;}
    .side-title {
        display:flex; justify-content:space-between; align-items:center;
        font-weight:800; font-size:1.05rem; color:#fff; margin: 4px 0 10px;
    }
    .side-title span {
        font-size:.7rem; letter-spacing:.1em; text-transform:uppercase;
        background:#1d4ed8; padding:3px 10px; border-radius:999px; color:#fff;
    }

    /* ---------- top navigation bar ---------- */
    .st-key-topbar {
        background: linear-gradient(110deg,#0b1b33 0%,#17366e 70%,#1d4ed8 130%);
        border-radius: 18px; padding: 14px 22px 8px; margin: 0 0 18px;
        box-shadow: 0 10px 28px rgba(11,27,51,.25);
    }
    .st-key-topbar p, .st-key-topbar label, .st-key-topbar span {color:#dbe5f5;}
    .st-key-topbar [role="radiogroup"] {gap: 6px; flex-wrap: wrap;}
    .st-key-topbar [role="radiogroup"] label {
        padding: 6px 16px; border-radius: 999px; margin: 0;
        background: rgba(255,255,255,.08); transition: background .15s;
    }
    .st-key-topbar .brand .name {white-space: nowrap;}
    .st-key-topbar [role="radiogroup"] label:hover {background: rgba(255,255,255,.20);}
    .st-key-topbar [role="radiogroup"] label:has(input:checked) {
        background: var(--blue); box-shadow: 0 4px 12px rgba(37,99,235,.5);
    }
    .st-key-topbar [role="radiogroup"] label:has(input:checked) * {color:#fff; font-weight:700;}
    .st-key-topbar [data-testid="stCheckbox"] span, .st-key-topbar [data-testid="stCheckbox"] p {color:#dbe5f5;}
    .brand {display:flex; align-items:center; gap:12px; padding: 4px 2px 14px;}
    .brand .logo {
        width:42px; height:42px; border-radius:12px; display:flex;
        align-items:center; justify-content:center; font-size:22px;
        background: linear-gradient(135deg,#2563eb,#38bdf8);
        box-shadow: 0 6px 16px rgba(37,99,235,.45);
    }
    .brand .name {font-weight:800; font-size:1.15rem; color:#fff !important; line-height:1.1;}
    .brand .tag {font-size:.68rem; letter-spacing:.12em; color:#8aa0c4 !important; font-weight:600;}

    /* ---------- hero header ---------- */
    .hero {
        background: linear-gradient(120deg,#0b1b33 0%,#17366e 55%,#2563eb 120%);
        border-radius: 18px; padding: 20px 28px; margin: 0 0 18px;
        box-shadow: 0 10px 28px rgba(11,27,51,.25);
    }
    .hero .t {font-size:1.55rem; font-weight:800; color:#fff; letter-spacing:-.01em;}
    .hero .s {font-size:.92rem; color:#b9c9e6; margin-top:3px;}

    /* ---------- metric cards ---------- */
    div[data-testid="stMetric"] {
        background: var(--card); border: 1px solid var(--line);
        border-left: 5px solid var(--blue); border-radius: 14px;
        padding: 14px 18px; box-shadow: 0 4px 14px rgba(15,23,42,.06);
    }
    div[data-testid="stMetric"] label p, div[data-testid="stMetricLabel"] p {
        font-size:.72rem !important; text-transform: uppercase;
        letter-spacing:.08em; color: var(--muted) !important; font-weight:700;
    }
    div[data-testid="stMetricValue"] {font-weight:800; color: var(--navy); font-size:1.55rem;}
    div[data-testid="stMetricValue"] > div {overflow: visible; text-overflow: clip;}

    /* ---------- tables, buttons, inputs ---------- */
    div[data-testid="stDataFrame"] {
        border: 1px solid var(--line); border-radius: 14px; overflow: hidden;
        box-shadow: 0 4px 14px rgba(15,23,42,.05); background: #fff;
    }
    .stButton > button, .stDownloadButton > button, .stFormSubmitButton > button {
        border-radius: 10px; font-weight: 600; border: 1px solid var(--line);
        padding: .45rem 1rem; transition: all .15s;
    }
    .stButton > button:hover, .stDownloadButton > button:hover {
        border-color: var(--blue); color: var(--blue); transform: translateY(-1px);
        box-shadow: 0 4px 12px rgba(37,99,235,.18);
    }
    .stButton > button[kind="primary"], .stFormSubmitButton > button[kind="primary"] {
        background: linear-gradient(135deg,#2563eb,#1d4ed8); color:#fff; border: none;
        box-shadow: 0 6px 16px rgba(37,99,235,.35);
    }
    .stButton > button[kind="primary"]:hover {color:#fff; transform: translateY(-1px);}
    div[data-baseweb="input"], div[data-baseweb="select"] > div, div[data-baseweb="base-input"] {
        border-radius: 10px !important;
    }
    div[data-testid="stExpander"] {
        background:#fff; border:1px solid var(--line) !important; border-radius:14px;
        box-shadow: 0 4px 14px rgba(15,23,42,.05);
    }
    div[data-testid="stPlotlyChart"] {
        background:#fff; border:1px solid var(--line); border-radius:16px;
        padding: 6px; box-shadow: 0 6px 20px rgba(15,23,42,.07);
    }
    h2, h3 {color: var(--navy); font-weight: 800; letter-spacing: -.01em;}
    [data-testid="stCaptionContainer"] {color: var(--muted);}
    div[data-testid="stAlert"] {border-radius: 12px;}

    /* ---------- status pills & signal cards ---------- */
    .pill {display:inline-block; padding:5px 14px; border-radius:999px;
           font-size:0.8rem; font-weight:700; white-space:nowrap;}
    .pill-live  {background:#dcfce7; color:#166534 !important;}
    .pill-wait  {background:#dbeafe; color:#1e40af !important;}
    .pill-stale {background:#fef3c7; color:#92400e !important;}
    .pill-off   {background:#fee2e2; color:#991b1b !important;}
    .sig {background:#fff; border:1px solid var(--line); border-radius:14px;
          padding:10px 14px; margin-bottom:6px; line-height:1.55;
          box-shadow: 0 3px 10px rgba(15,23,42,.05);}
    .sig b {font-size:1.0rem; color: var(--navy);}
    .buy  {color:#15803d; font-weight:800;}
    .sell {color:#dc2626; font-weight:800;}
    .ai   {color:#2563eb; font-weight:800;}
    .none {opacity:.55;}
    .navpos {text-align:center; font-weight:700; color:var(--navy); background:#fff;
             border:1px solid var(--line); border-radius:10px; padding:8px 10px;
             box-shadow: 0 3px 10px rgba(15,23,42,.05);}
    </style>
    """,
        unsafe_allow_html=True,
    )

    def page_header(title, subtitle=""):
        st.markdown(
            f'<div class="hero"><div class="t">{html.escape(str(title))}</div>'
            f'<div class="s">{html.escape(str(subtitle))}</div></div>',
            unsafe_allow_html=True,
        )

    # ============================================================
    # DATABASE AND UPDATER
    # ============================================================

    @st.cache_resource
    def get_db():
        database = Database(DB_FILE)
        database.migrate_once()
        return database

    @st.cache_resource
    def get_updater():
        updater_obj = Updater(get_db())
        if get_db().get_setting("auto_update", True):
            updater_obj.start()
        return updater_obj

    db = get_db()
    updater = get_updater()

    @st.cache_data(ttl=3600, show_spinner=False)
    def read_prices(symbol, ver):
        return get_db().load_prices(symbol)

    @st.cache_data(ttl=3600, show_spinner=False)
    def read_bars(symbol, ver):
        return get_db().load_bars(symbol)

    @st.cache_resource(show_spinner=False)
    def cached_ai(market_name, model_id):
        return get_db().load_latest_model(market_name)

    def load_ai(market_name):
        model_id = db.latest_model_id(market_name)
        return None if model_id is None else cached_ai(market_name, model_id)

    @st.cache_data(ttl=120, show_spinner=False, max_entries=16)
    def cached_latest_ai(market_name, ver, model_id, symbols, _companies):
        model = load_ai(market_name)
        return latest_ai_signals_table(
            get_db(), market_name, _companies, ai=model,
            market_ret=get_db().load_market(market_name), min_prob=0.0)

    @st.cache_data(ttl=300, show_spinner=False)
    def read_latest_prices(ver):
        return get_db().latest_prices()

    @st.cache_data(ttl=3600, show_spinner=False)
    def read_market_return(market_name, ver):
        return get_db().load_market(market_name)

    # ============================================================
    # HELPERS & NAVIGATION
    # ============================================================

    def beep():
        components.html(
            "<script>try{const c=new (window.AudioContext||window.webkitAudioContext)();"
            "const o=c.createOscillator();const g=c.createGain();o.connect(g);"
            "g.connect(c.destination);o.frequency.value=880;g.gain.value=0.15;"
            "o.start();setTimeout(()=>{o.stop();c.close()},350);}catch(e){}</script>",
            height=0,
        )

    def age_text(seconds):
        if seconds is None:
            return "never"
        if seconds < 90:
            return "just now"
        if seconds < 5400:
            return f"{seconds / 60:.0f} min ago"
        if seconds < 172800:
            return f"{seconds / 3600:.0f} h ago"
        return f"{seconds / 86400:.0f} days ago"

    def go_to(symbol, tf=None, page=None):
        ss["_goto"] = symbol
        if page:
            ss["_goto_page"] = page
        if tf in ALL_TIMEFRAMES:
            ss["_pending_tf"] = tf
        st.rerun()

    def pick_row_idx(table, state_key):
        state = ss.get(state_key)
        if state is None or table is None or table.empty:
            return None
        try:
            rows = list(state["selection"]["rows"])
        except Exception:
            return None
        if not rows or rows[0] >= len(table):
            return None
        return int(rows[0])

    def pick_row(table, state_key):
        idx = pick_row_idx(table, state_key)
        if idx is None:
            return None
        return table.iloc[idx]["Symbol"]

    def table_with_pick(table, key, **kwargs):
        try:
            st.dataframe(
                table,
                hide_index=True,
                **STRETCH,
                on_select="rerun",
                selection_mode="single-row",
                key=key,
                **kwargs,
            )
            return pick_row(table, key)
        except TypeError:
            st.dataframe(table, hide_index=True, **STRETCH, **kwargs)
            return None

    if ss.pop("_enable_ai", False):
        ss["ai_on"] = True
        st.toast("AI trained - the AI filter and the AI Buy alerts are active.", icon="🤖")

    if "_goto" in ss:
        target = ss.pop("_goto")
        ss["page"] = ss.pop("_goto_page", None) or PAGES[1]
        ss["market"] = market_of(target)
        ss["symbol"] = target
        ss["_pending_symbol"] = target
        _term = ss.get("search", "").strip().lower()
        if _term:
            _name = str(db.company_list(ss["market"]).get(target, ""))
            if _term not in target.lower() and _term not in _name.lower():
                ss["search"] = ""

    # ============================================================
    # TRADINGVIEW-STYLE CHART ENGINE & DRAWING TOOLS
    # ============================================================

    def _compute_rsi(close, period=14):
        delta = close.diff()
        gain = delta.clip(lower=0).rolling(period).mean()
        loss = (-delta.clip(upper=0)).rolling(period).mean()
        rs = gain / loss.replace(0, np.nan)
        rsi = 100.0 - (100.0 / (1.0 + rs))
        rsi = rsi.mask((loss == 0) & (gain > 0), 100.0)
        rsi = rsi.mask((gain == 0) & (loss > 0), 0.0)
        return rsi

    def _compute_macd(close, fast=12, slow=26, signal=9):
        macd_line = close.ewm(span=fast, adjust=False).mean() - close.ewm(span=slow, adjust=False).mean()
        sig_line = macd_line.ewm(span=signal, adjust=False).mean()
        hist = macd_line - sig_line
        return macd_line, sig_line, hist

    def _compute_heikin_ashi(df):
        ha = df.copy()
        ha_close = (df["Open"] + df["High"] + df["Low"] + df["Close"]) / 4.0
        ha_open = pd.Series(index=df.index, dtype=float)
        ha_open.iloc[0] = (df["Open"].iloc[0] + df["Close"].iloc[0]) / 2.0
        for i in range(1, len(df)):
            ha_open.iloc[i] = (ha_open.iloc[i - 1] + ha_close.iloc[i - 1]) / 2.0
        ha["Open"] = ha_open.values
        ha["Close"] = ha_close.values
        ha["High"] = np.maximum.reduce([df["High"].values, ha["Open"].values, ha["Close"].values])
        ha["Low"] = np.minimum.reduce([df["Low"].values, ha["Open"].values, ha["Close"].values])
        return ha

    def _hex_to_rgba(hex_color, alpha=0.18):
        hex_clean = hex_color.lstrip("#")
        if len(hex_clean) != 6:
            return f"rgba(19, 115, 51, {alpha})"
        r = int(hex_clean[0:2], 16)
        g = int(hex_clean[2:4], 16)
        b = int(hex_clean[4:6], 16)
        return f"rgba({r}, {g}, {b}, {alpha})"

    def _drawing_store(symbol, tf):
        store = ss.setdefault("tv_drawings", {})
        return store.setdefault(f"{symbol}|{tf}", [])

    def _add_drawing(symbol, tf, item):
        items = _drawing_store(symbol, tf)
        items.append(item)

    def _undo_drawing(symbol, tf):
        items = _drawing_store(symbol, tf)
        if items:
            items.pop()

    def _clear_drawings(symbol, tf):
        ss.setdefault("tv_drawings", {})[f"{symbol}|{tf}"] = []

    def _delete_drawing_at(symbol, tf, idx):
        items = _drawing_store(symbol, tf)
        if 0 <= idx < len(items):
            items.pop(idx)

    def build_chart(
        symbol,
        name,
        tf,
        df,
        ai,
        market_ret,
        threshold,
        db_lines,
        tv_drawings,
        tool_on,
        candle_count=CANDLES,
        chart_height=700,
        chart_type="Candlestick",
        y_scale="Linear",
        overlays=None,
        show_volume=True,
        show_rsi=False,
        show_macd=False,
        show_atr_bands=False,
        atr_mult=2.0,
        spikes=True,
        bull_color="#137333",
        bear_color="#c5221f",
        show_rejected=True,
        show_ai_pct=True,
        show_last_price_line=True,
        show_session_levels=False,
        rects=None,
    ):
        overlays = set(overlays or [])
        resampled = resample_ohlc(df, tf)
        if len(resampled) < 3:
            return None

        work_df = _compute_heikin_ashi(resampled) if chart_type == "Heikin-Ashi" else resampled
        full = work_df.assign(stop=stop_signal(resampled), exit=exit_signal(resampled))
        full["buy_p"] = np.nan
        full["sell_p"] = np.nan

        use_ai = ai is not None
        if use_ai:
            for col, flag, direction in (("buy_p", "stop", +1), ("sell_p", "exit", -1)):
                probs = ai_probs(ai, resampled, full[flag], tf, direction, market_ret)
                if probs is not None:
                    full[col] = probs

        c_full = full["Close"]
        h_full = full["High"]
        l_full = full["Low"]
        v_full = full["Volume"]

        sma20_full = c_full.rolling(20).mean()
        sma50_full = c_full.rolling(50).mean()
        ema8_full = c_full.ewm(span=8, adjust=False).mean()
        ema21_full = c_full.ewm(span=21, adjust=False).mean()
        bb_mid_full = c_full.rolling(20).mean()
        bb_std_full = c_full.rolling(20).std()
        bb_up_full = bb_mid_full + 2.0 * bb_std_full
        bb_lo_full = bb_mid_full - 2.0 * bb_std_full
        dc_hi_full = h_full.rolling(20).max()
        dc_lo_full = l_full.rolling(20).min()
        tp_full = (h_full + l_full + c_full) / 3.0
        vwap20_full = (tp_full * v_full).rolling(20, min_periods=1).sum() / v_full.rolling(
            20, min_periods=1
        ).sum().replace(0, np.nan)
        rsi14_full = _compute_rsi(c_full, 14)
        macd_line_full, macd_sig_full, macd_hist_full = _compute_macd(c_full)

        tr_full = pd.concat(
            [(h_full - l_full), (h_full - c_full.shift(1)).abs(), (l_full - c_full.shift(1)).abs()],
            axis=1,
        ).max(axis=1)
        atr14_full = tr_full.rolling(14, min_periods=3).mean()

        tail = full.tail(max(10, int(candle_count)))
        n = len(tail)

        opens = tail["Open"].astype(float).values
        highs = tail["High"].astype(float).values
        lows = tail["Low"].astype(float).values
        closes = tail["Close"].astype(float).values
        vols = tail["Volume"].astype(float).values
        stops = tail["stop"].values
        exits = tail["exit"].values
        buy_p = tail["buy_p"].values
        sell_p = tail["sell_p"].values

        y_min = float(lows.min())
        y_max = float(highs.max())
        price_range = y_max - y_min
        if price_range <= 0:
            price_range = max(abs(y_max) * 0.01, 1.0)

        date_format = (
            "%Y-%m" if tf == "Monthly" else "%m-%d %H:%M" if tf == INTRADAY_TF else "%Y-%m-%d"
        )
        dates = [d.strftime(date_format) for d in tail.index]
        x = list(range(n))

        chg_pct = np.where(
            np.roll(closes, 1) != 0, (closes / np.roll(closes, 1) - 1.0) * 100.0, 0.0
        )
        if n > 0:
            chg_pct[0] = ((closes[0] - opens[0]) / opens[0] * 100.0) if opens[0] else 0.0

        hover = [
            f"<b>{dates[i]}</b> ({chg_pct[i]:+.2f}%)<br>"
            f"O: {opens[i]:,.2f}  H: {highs[i]:,.2f}<br>"
            f"L: {lows[i]:,.2f}  C: {closes[i]:,.2f}  V: {vols[i]:,.0f}"
            for i in range(n)
        ]

        buy_all = [i for i in range(n) if stops[i]]
        sell_all = [i for i in range(n) if exits[i]]

        if use_ai:
            buy_idx = [i for i in buy_all if not np.isfinite(buy_p[i]) or buy_p[i] >= threshold]
            sell_idx = [i for i in sell_all if not np.isfinite(sell_p[i]) or sell_p[i] >= threshold]
        else:
            buy_idx = buy_all
            sell_idx = sell_all

        dropped_buy = [i for i in buy_all if i not in set(buy_idx)] if show_rejected else []
        dropped_sell = [i for i in sell_all if i not in set(sell_idx)] if show_rejected else []

        extra_panels = int(bool(show_volume)) + int(bool(show_rsi)) + int(bool(show_macd))
        rows_spec = [[{"secondary_y": False}]]
        if extra_panels == 0:
            row_heights = [1.0]
        elif extra_panels == 1:
            row_heights = [0.78, 0.22]
        elif extra_panels == 2:
            row_heights = [0.66, 0.17, 0.17]
        else:
            row_heights = [0.58, 0.14, 0.14, 0.14]

        price_row = 1
        vol_row = None
        rsi_row = None
        macd_row = None
        cur_row = 2

        if show_volume:
            vol_row = cur_row
            rows_spec.append([{"secondary_y": False}])
            cur_row += 1
        if show_rsi:
            rsi_row = cur_row
            rows_spec.append([{"secondary_y": False}])
            cur_row += 1
        if show_macd:
            macd_row = cur_row
            rows_spec.append([{"secondary_y": False}])
            cur_row += 1

        fig = make_subplots(
            rows=len(rows_spec),
            cols=1,
            shared_xaxes=True,
            vertical_spacing=0.025,
            row_heights=row_heights,
            specs=rows_spec,
        )

        # Primary price series
        if chart_type == "OHLC Bars":
            fig.add_trace(
                go.Ohlc(
                    x=x,
                    open=opens,
                    high=highs,
                    low=lows,
                    close=closes,
                    name="Price",
                    text=hover,
                    hoverinfo="text",
                    showlegend=False,
                    increasing=dict(line=dict(color=bull_color, width=1.4)),
                    decreasing=dict(line=dict(color=bear_color, width=1.4)),
                ),
                row=price_row,
                col=1,
            )
        elif chart_type == "Line":
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=closes,
                    mode="lines",
                    name="Close",
                    text=hover,
                    hoverinfo="text",
                    showlegend=False,
                    line=dict(color="#1a73e8", width=2.0),
                ),
                row=price_row,
                col=1,
            )
        elif chart_type == "Area":
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=closes,
                    mode="lines",
                    name="Close",
                    text=hover,
                    hoverinfo="text",
                    showlegend=False,
                    line=dict(color="#1a73e8", width=2.0),
                    fill="tozeroy" if y_scale == "Linear" else None,
                    fillcolor="rgba(26, 115, 232, 0.12)",
                ),
                row=price_row,
                col=1,
            )
        else:
            fig.add_trace(
                go.Candlestick(
                    x=x,
                    open=opens,
                    high=highs,
                    low=lows,
                    close=closes,
                    name="Heikin-Ashi" if chart_type == "Heikin-Ashi" else "Price",
                    text=hover,
                    hoverinfo="text",
                    showlegend=False,
                    increasing=dict(line=dict(color=bull_color, width=1.1), fillcolor=_hex_to_rgba(bull_color, 0.18)),
                    decreasing=dict(line=dict(color=bear_color, width=1.1), fillcolor=bear_color),
                ),
                row=price_row,
                col=1,
            )

        tail_idx = tail.index
        if "SMA 20" in overlays:
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=sma20_full.reindex(tail_idx).values,
                    mode="lines",
                    name="SMA 20",
                    line=dict(color="#1a73e8", width=1.4),
                ),
                row=price_row,
                col=1,
            )
        if "SMA 50" in overlays:
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=sma50_full.reindex(tail_idx).values,
                    mode="lines",
                    name="SMA 50",
                    line=dict(color="#8e24aa", width=1.4),
                ),
                row=price_row,
                col=1,
            )
        if "EMA 8/21" in overlays:
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=ema8_full.reindex(tail_idx).values,
                    mode="lines",
                    name="EMA 8",
                    line=dict(color="#00897b", width=1.2, dash="dot"),
                ),
                row=price_row,
                col=1,
            )
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=ema21_full.reindex(tail_idx).values,
                    mode="lines",
                    name="EMA 21",
                    line=dict(color="#f57c00", width=1.2, dash="dash"),
                ),
                row=price_row,
                col=1,
            )
        if "Bollinger (20,2)" in overlays:
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=bb_up_full.reindex(tail_idx).values,
                    mode="lines",
                    name="BB Upper",
                    line=dict(color="rgba(95, 107, 122, 0.55)", width=1.0, dash="dash"),
                ),
                row=price_row,
                col=1,
            )
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=bb_lo_full.reindex(tail_idx).values,
                    mode="lines",
                    name="BB Lower",
                    line=dict(color="rgba(95, 107, 122, 0.55)", width=1.0, dash="dash"),
                    fill="tonexty",
                    fillcolor="rgba(95, 107, 122, 0.06)",
                ),
                row=price_row,
                col=1,
            )
        if "Donchian (20)" in overlays:
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=dc_hi_full.reindex(tail_idx).values,
                    mode="lines",
                    name="Donchian High",
                    line=dict(color="rgba(2, 136, 209, 0.65)", width=1.1, dash="dashdot"),
                ),
                row=price_row,
                col=1,
            )
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=dc_lo_full.reindex(tail_idx).values,
                    mode="lines",
                    name="Donchian Low",
                    line=dict(color="rgba(2, 136, 209, 0.65)", width=1.1, dash="dashdot"),
                ),
                row=price_row,
                col=1,
            )
        if "VWAP 20" in overlays:
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=vwap20_full.reindex(tail_idx).values,
                    mode="lines",
                    name="VWAP 20",
                    line=dict(color="#d81b60", width=1.4),
                ),
                row=price_row,
                col=1,
            )

        gap = price_range * 0.035

        def add_marks(idx_list, ys, symbol_name, color, label, size, texts=None, text_position=None, outline=None):
            if not idx_list:
                return
            fig.add_trace(
                go.Scatter(
                    x=idx_list,
                    y=ys,
                    mode="markers+text" if (texts and show_ai_pct) else "markers",
                    name=label,
                    marker=dict(
                        symbol=symbol_name,
                        size=size,
                        color=color,
                        line=outline or dict(width=0),
                    ),
                    text=texts if show_ai_pct else None,
                    textposition=text_position,
                    textfont=dict(size=10, color=color),
                    hoverinfo="skip" if not (texts and show_ai_pct) else "text",
                ),
                row=price_row,
                col=1,
            )

        buy_text = (
            [f"{buy_p[i] * 100:.0f}%" if np.isfinite(buy_p[i]) else "" for i in buy_idx]
            if use_ai
            else None
        )
        sell_text = (
            [f"{sell_p[i] * 100:.0f}%" if np.isfinite(sell_p[i]) else "" for i in sell_idx]
            if use_ai
            else None
        )

        add_marks(
            buy_idx,
            [lows[i] - gap for i in buy_idx],
            "triangle-up",
            "red",
            "Buy",
            12,
            buy_text,
            "bottom center",
        )
        add_marks(
            sell_idx,
            [highs[i] + gap for i in sell_idx],
            "triangle-down",
            "blue",
            "Sell",
            12,
            sell_text,
            "top center",
        )
        add_marks(
            dropped_buy,
            [lows[i] - gap for i in dropped_buy],
            "triangle-up",
            "lightgrey",
            "Buy rejected by AI",
            9,
            outline=dict(color="grey", width=1),
        )
        add_marks(
            dropped_sell,
            [highs[i] + gap for i in dropped_sell],
            "triangle-down",
            "lightgrey",
            "Sell rejected by AI",
            9,
            outline=dict(color="grey", width=1),
        )

        # Persisted DB High/Low levels
        offset = len(full) - n
        shown = []
        for line_id, bar_date, kind in db_lines:
            stamp = pd.Timestamp(bar_date)
            if stamp not in full.index:
                continue
            price = float(full.at[stamp, "High" if kind == "high" else "Low"])
            pos = int(full.index.get_loc(stamp)) - offset
            shown.append({
                "id": line_id,
                "kind": kind,
                "price": price,
                "pos": pos,
                "start": max(pos, 0),
                "date": bar_date,
            })

        rect_items = []
        for rect_id, bar_date, rect_col, rect_op in (rects or []):
            stamp = pd.Timestamp(bar_date)
            if stamp not in full.index:
                continue
            pos = int(full.index.get_loc(stamp)) - offset
            rect_items.append({
                "id": rect_id,
                "start": max(pos, 0),
                "low": float(full.at[stamp, "Low"]),
                "high": float(full.at[stamp, "High"]),
                "color": rect_col,
                "opacity": float(rect_op),
            })

        right = n + 9 if (
            shown or rect_items or tv_drawings or show_last_price_line or show_atr_bands
        ) else n

        for rc in rect_items:
            fig.add_shape(
                type="rect",
                x0=rc["start"] - 0.5,
                x1=right,
                y0=rc["low"],
                y1=rc["high"],
                fillcolor=_hex_to_rgba(rc["color"], rc["opacity"]),
                line=dict(color=_hex_to_rgba(rc["color"], min(1.0, rc["opacity"] + 0.55)), width=1.2),
                layer="below",
                row=price_row,
                col=1,
            )
            for level, anchor in ((rc["high"], "bottom"), (rc["low"], "top")):
                fig.add_annotation(
                    x=right - 0.2,
                    y=level,
                    text=f"{level:,.2f}",
                    xanchor="right",
                    yanchor=anchor,
                    showarrow=False,
                    font=dict(size=10, color=rc["color"]),
                    row=price_row,
                    col=1,
                )

        if show_session_levels and n >= 2:
            win_hi = float(highs.max())
            win_lo = float(lows.min())
            for lvl, lbl, col in (
                (win_hi, f"Range High {win_hi:,.2f}", "rgba(19, 115, 51, 0.65)"),
                (win_lo, f"Range Low {win_lo:,.2f}", "rgba(197, 34, 31, 0.65)"),
            ):
                fig.add_shape(
                    type="line",
                    x0=0,
                    x1=right,
                    y0=lvl,
                    y1=lvl,
                    line=dict(color=col, width=1.0, dash="longdash"),
                    layer="below",
                    row=price_row,
                    col=1,
                )
                fig.add_annotation(
                    x=right - 0.3,
                    y=lvl,
                    text=lbl,
                    xanchor="right",
                    yanchor="bottom",
                    showarrow=False,
                    font=dict(size=10, color=col),
                    bgcolor="rgba(255,255,255,0.85)",
                    row=price_row,
                    col=1,
                )

        if show_atr_bands and len(atr14_full.dropna()) > 0:
            last_c = float(closes[-1])
            last_atr = float(atr14_full.dropna().iloc[-1])
            stop_lvl = max(1e-6, last_c - atr_mult * last_atr)
            tgt_lvl = last_c + atr_mult * last_atr
            for lvl, lbl, col in (
                (tgt_lvl, f"ATR Target ({atr_mult:.1f}x) {tgt_lvl:,.2f}", "#137333"),
                (stop_lvl, f"ATR Stop ({atr_mult:.1f}x) {stop_lvl:,.2f}", "#c5221f"),
            ):
                fig.add_shape(
                    type="line",
                    x0=max(0, n - 25),
                    x1=right,
                    y0=lvl,
                    y1=lvl,
                    line=dict(color=col, width=1.2, dash="dot"),
                    row=price_row,
                    col=1,
                )
                fig.add_annotation(
                    x=right - 0.3,
                    y=lvl,
                    text=lbl,
                    xanchor="right",
                    yanchor="bottom",
                    showarrow=False,
                    font=dict(size=10, color=col),
                    bgcolor="rgba(255,255,255,0.88)",
                    row=price_row,
                    col=1,
                )

        if show_last_price_line and n > 0:
            last_c = float(closes[-1])
            last_col = bull_color if closes[-1] >= opens[-1] else bear_color
            fig.add_shape(
                type="line",
                x0=0,
                x1=right,
                y0=last_c,
                y1=last_c,
                line=dict(color=last_col, width=1.0, dash="dot"),
                row=price_row,
                col=1,
            )
            fig.add_annotation(
                x=right - 0.2,
                y=last_c,
                text=f"{last_c:,.2f}",
                xanchor="right",
                yanchor="middle",
                showarrow=False,
                font=dict(size=10, color="white", family="monospace"),
                bgcolor=last_col,
                borderpad=2,
                row=price_row,
                col=1,
            )

        for ln in shown:
            fig.add_shape(
                type="line",
                x0=ln["start"],
                x1=right,
                y0=ln["price"],
                y1=ln["price"],
                line=dict(color=LINE_COLOR, width=1.5),
                row=price_row,
                col=1,
            )
            if ln["pos"] >= 0:
                fig.add_trace(
                    go.Scatter(
                        x=[ln["pos"]],
                        y=[ln["price"]],
                        mode="markers",
                        marker=dict(size=7, color=LINE_COLOR),
                        hoverinfo="skip",
                        showlegend=False,
                    ),
                    row=price_row,
                    col=1,
                )
            fig.add_annotation(
                x=right - 0.2,
                y=ln["price"],
                text=f"{ln['price']:,.2f}",
                xanchor="right",
                yanchor="bottom",
                showarrow=False,
                font=dict(size=10, color=LINE_COLOR),
                bgcolor="rgba(255,255,255,0.85)",
                row=price_row,
                col=1,
            )

        # TradingView-style session drawings (trendline, ray, hline, measure)
        for idx, drw in enumerate(tv_drawings):
            dtype = drw.get("type")
            col = drw.get("color", "#f59e0b")
            if dtype == "hline":
                p_val = float(drw["p1"])
                fig.add_shape(
                    type="line",
                    x0=0,
                    x1=right,
                    y0=p_val,
                    y1=p_val,
                    line=dict(color=col, width=1.6, dash="dash"),
                    row=price_row,
                    col=1,
                )
                fig.add_annotation(
                    x=right - 0.2,
                    y=p_val,
                    text=f"#{idx + 1} H-Line {p_val:,.2f}",
                    xanchor="right",
                    yanchor="bottom",
                    showarrow=False,
                    font=dict(size=10, color=col),
                    bgcolor="rgba(255,255,255,0.88)",
                    row=price_row,
                    col=1,
                )
            elif dtype in ("trendline", "ray", "measure"):
                x0_v = float(drw["x0"])
                y0_v = float(drw["y0"])
                x1_v = float(drw["x1"])
                y1_v = float(drw["y1"])
                end_x = float(right) if dtype == "ray" else x1_v
                if dtype == "ray" and abs(x1_v - x0_v) > 1e-9:
                    slope = (y1_v - y0_v) / (x1_v - x0_v)
                    end_y = y0_v + slope * (end_x - x0_v)
                else:
                    end_y = y1_v

                if dtype == "measure":
                    fig.add_shape(
                        type="rect",
                        x0=min(x0_v, x1_v),
                        x1=max(x0_v, x1_v),
                        y0=min(y0_v, y1_v),
                        y1=max(y0_v, y1_v),
                        fillcolor="rgba(26, 115, 232, 0.12)",
                        line=dict(color="#1a73e8", width=1.2, dash="dot"),
                        row=price_row,
                        col=1,
                    )

                fig.add_shape(
                    type="line",
                    x0=x0_v,
                    x1=end_x,
                    y0=y0_v,
                    y1=end_y,
                    line=dict(color=col, width=2.0),
                    row=price_row,
                    col=1,
                )
                fig.add_trace(
                    go.Scatter(
                        x=[x0_v, x1_v],
                        y=[y0_v, y1_v],
                        mode="markers",
                        marker=dict(size=7, color=col),
                        hoverinfo="skip",
                        showlegend=False,
                    ),
                    row=price_row,
                    col=1,
                )

                diff_abs = y1_v - y0_v
                diff_pct = (diff_abs / y0_v * 100.0) if y0_v != 0 else 0.0
                bars_span = int(abs(round(x1_v - x0_v)))
                label_txt = (
                    f"#{idx + 1} {diff_abs:+,.2f} ({diff_pct:+.2f}%) · {bars_span} bars"
                    if dtype == "measure"
                    else f"#{idx + 1} ({diff_pct:+.2f}%)"
                )
                fig.add_annotation(
                    x=x1_v,
                    y=y1_v,
                    text=label_txt,
                    xanchor="left",
                    yanchor="bottom",
                    showarrow=True,
                    arrowhead=2,
                    arrowsize=0.8,
                    arrowcolor=col,
                    font=dict(size=10, color=col),
                    bgcolor="rgba(255,255,255,0.9)",
                    row=price_row,
                    col=1,
                )

        if tool_on:
            targets = [("_hit_high", highs), ("_hit_low", lows)]
            if tool_on == "rect":
                targets.append(("_hit_mid", (highs + lows) / 2.0))
            for target_name, ys in targets:
                fig.add_trace(
                    go.Scatter(
                        x=x,
                        y=[float(v) for v in ys],
                        mode="markers",
                        name=target_name,
                        marker=dict(
                            size=9 if target_name == "_hit_mid" else 12,
                            color="rgba(37, 99, 235, 0.30)",
                            line=dict(width=1, color="rgba(37, 99, 235, 0.65)"),
                        ),
                        selected=dict(marker=dict(color="rgba(245, 158, 11, 0.95)", size=15)),
                        unselected=dict(marker=dict(opacity=1.0)),
                        hoverinfo="none",   # "skip" would also disable click events
                        showlegend=False,
                    ),
                    row=price_row,
                    col=1,
                )

        # Sub-panels
        if vol_row is not None:
            vol_colors = [
                _hex_to_rgba(bull_color, 0.55) if closes[i] >= opens[i] else _hex_to_rgba(bear_color, 0.55)
                for i in range(n)
            ]
            fig.add_trace(
                go.Bar(
                    x=x,
                    y=vols,
                    name="Volume",
                    marker=dict(color=vol_colors),
                    showlegend=False,
                ),
                row=vol_row,
                col=1,
            )

        if rsi_row is not None:
            rsi_vals = rsi14_full.reindex(tail_idx).values
            fig.add_trace(
                go.Scatter(
                    x=x,
                    y=rsi_vals,
                    mode="lines",
                    name="RSI (14)",
                    line=dict(color="#6a1b9a", width=1.6),
                    showlegend=False,
                ),
                row=rsi_row,
                col=1,
            )
            fig.add_hline(y=70, line_dash="dash", line_color="rgba(197,34,31,0.45)", row=rsi_row, col=1)
            fig.add_hline(y=30, line_dash="dash", line_color="rgba(19,115,51,0.45)", row=rsi_row, col=1)
            fig.update_yaxes(range=[0, 100], row=rsi_row, col=1)

        if macd_row is not None:
            m_vals = macd_line_full.reindex(tail_idx).values
            s_vals = macd_sig_full.reindex(tail_idx).values
            h_vals = macd_hist_full.reindex(tail_idx).values
            hist_cols = [
                "rgba(19,115,51,0.55)" if (np.isfinite(val) and val >= 0) else "rgba(197,34,31,0.55)"
                for val in h_vals
            ]
            fig.add_trace(
                go.Bar(x=x, y=h_vals, name="MACD Hist", marker=dict(color=hist_cols), showlegend=False),
                row=macd_row,
                col=1,
            )
            fig.add_trace(
                go.Scatter(x=x, y=m_vals, mode="lines", name="MACD", line=dict(color="#1a73e8", width=1.5), showlegend=False),
                row=macd_row,
                col=1,
            )
            fig.add_trace(
                go.Scatter(x=x, y=s_vals, mode="lines", name="Signal", line=dict(color="#f57c00", width=1.3), showlegend=False),
                row=macd_row,
                col=1,
            )

        step = max(1, n // 10)
        tick_vals = x[::step]
        tick_text = [dates[i] for i in tick_vals]

        fig.update_layout(
            title=f"{short_symbol(symbol)} — {name}  ({tf}, last {n} candles)",
            height=int(chart_height),
            hovermode="closest" if (tool_on or not spikes) else "x unified",
            dragmode="pan" if tool_on else "zoom",
            clickmode="event+select" if tool_on else "event",
            newshape=dict(line=dict(color=LINE_COLOR, width=2)),
            xaxis_rangeslider_visible=False,
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=1.01,
                xanchor="left",
                x=0,
            ),
            margin=dict(l=10, r=10, t=55, b=30),
            plot_bgcolor="white",
            paper_bgcolor="white",
            font=dict(family="Inter, Segoe UI, sans-serif", size=12, color="#0f172a"),
            title_font=dict(size=17, color="#0b1b33"),
            hoverlabel=dict(bgcolor="white", font_size=12, bordercolor="#d7e0ec"),
        )

        fig.update_xaxes(
            range=[-1, right],
            tickmode="array",
            tickvals=tick_vals,
            ticktext=tick_text,
            showgrid=True,
            gridcolor="#e8edf5",
            linecolor="#c3cfe0",
            showspikes=bool(spikes),
            spikemode="across",
            spikesnap="cursor",
            spikecolor="rgba(100,116,139,0.55)",
            spikethickness=1,
        )

        y_type = "log" if y_scale == "Log" else "linear"
        if y_type == "linear":
            fig.update_yaxes(
                range=[y_min - price_range * 0.12, y_max + price_range * 0.12],
                type="linear",
                showgrid=True,
                gridcolor="rgba(128,128,128,0.2)",
                showspikes=bool(spikes),
                spikemode="across",
                spikesnap="cursor",
                spikecolor="rgba(100,116,139,0.55)",
                spikethickness=1,
                row=price_row,
                col=1,
            )
        else:
            pos_low = max(1e-6, y_min * 0.92)
            pos_high = max(pos_low * 1.1, y_max * 1.08)
            fig.update_yaxes(
                range=[math.log10(pos_low), math.log10(pos_high)],
                type="log",
                showgrid=True,
                gridcolor="rgba(128,128,128,0.2)",
                showspikes=bool(spikes),
                spikemode="across",
                spikesnap="cursor",
                spikecolor="rgba(100,116,139,0.55)",
                spikethickness=1,
                row=price_row,
                col=1,
            )

        return fig, shown, tail, len(buy_idx), len(sell_idx), len(dropped_buy), len(dropped_sell)

    def render_chart_with_tool(
        symbol,
        name,
        tf,
        df,
        ai,
        market_ret,
        threshold,
        tool_on,
        chart_key,
        candle_count=CANDLES,
        chart_height=700,
        chart_type="Candlestick",
        y_scale="Linear",
        overlays=None,
        show_volume=True,
        show_rsi=False,
        show_macd=False,
        show_atr_bands=False,
        atr_mult=2.0,
        spikes=True,
        bull_color="#137333",
        bear_color="#c5221f",
        show_rejected=True,
        show_ai_pct=True,
        show_last_price_line=True,
        show_session_levels=False,
    ):
        db_lines = db.load_lines(symbol, tf)
        tv_drawings = _drawing_store(symbol, tf)
        rects = db.load_rects(symbol, tf)

        # ---- drawing toolbar (same tools as the desktop app) ----
        message = ss.pop("_tool_msg", None)
        if message:
            st.toast(message)
        has_segmented = hasattr(st, "segmented_control")
        t1, t2, t3, t4 = st.columns([2.8, 0.8, 2.0, 1.2], vertical_alignment="center")
        if has_segmented:
            picked_tool = t1.segmented_control(
                "Drawing tool", ["✏ Line (magnet)", "▭ Rectangle"], selection_mode="single",
                key="draw_tool", label_visibility="collapsed",
                help="Pick a tool, then click near a candle. It switches off after one drawing.")
        else:
            choice = t1.radio(
                "Drawing tool", ["Off", "✏ Line (magnet)", "▭ Rectangle"], horizontal=True,
                key="draw_tool", label_visibility="collapsed")
            picked_tool = None if choice == "Off" else choice
        rect_color = t2.color_picker("Rectangle color", value="#2962ff", key="rect_color")
        rect_opacity = t3.slider("Rectangle opacity %", 5, 100, 25, 5, key="rect_opacity")
        with t4.popover("⋯ Manage"):
            m1, m2 = st.columns(2)
            if m1.button("Undo line", key="undo_db_line", **STRETCH):
                db.delete_last_line(symbol, tf)
                st.rerun()
            if m2.button("Clear lines", key="clear_db_lines", **STRETCH):
                db.clear_lines(symbol, tf)
                st.rerun()
            if m1.button("Undo rectangle", key="undo_rect", **STRETCH):
                db.delete_last_rect(symbol, tf)
                st.rerun()
            if m2.button("Clear rectangles", key="clear_rects", **STRETCH):
                db.clear_rects(symbol, tf)
                st.rerun()
            if st.button("Apply rectangle style to all", key="rect_apply_all", **STRETCH):
                db.update_all_rects(symbol, tf, rect_color, rect_opacity / 100.0)
                st.rerun()
            if st.button("Clear TradingView-style drawings", key="clear_tv_drawings", **STRETCH):
                _clear_drawings(symbol, tf)
                st.rerun()
        mode = (
            "line" if str(picked_tool or "").startswith("✏")
            else "rect" if str(picked_tool or "").startswith("▭") else ""
        )
        tool_on = mode
        chart_key = f"{chart_key}_{ss.get('_draw_gen', 0)}"

        built = build_chart(
            symbol,
            name,
            tf,
            df,
            ai,
            market_ret,
            threshold,
            db_lines,
            tv_drawings,
            tool_on,
            candle_count=candle_count,
            chart_height=chart_height,
            chart_type=chart_type,
            y_scale=y_scale,
            overlays=overlays,
            show_volume=show_volume,
            show_rsi=show_rsi,
            show_macd=show_macd,
            show_atr_bands=show_atr_bands,
            atr_mult=atr_mult,
            spikes=spikes,
            bull_color=bull_color,
            bear_color=bear_color,
            show_rejected=show_rejected,
            show_ai_pct=show_ai_pct,
            show_last_price_line=show_last_price_line,
            show_session_levels=show_session_levels,
            rects=rects,
        )
        if built is None:
            st.info("Not enough data for this timeframe.")
            return

        fig, shown, tail, n_buy, n_sell, n_drop_b, n_drop_s = built

        try:
            event = st.plotly_chart(
                fig,
                **STRETCH,
                config=PLOT_CONFIG,
                key=chart_key,
                on_select="rerun" if mode else "ignore",
                selection_mode=("points",),
            )
        except TypeError:
            event = None
            st.plotly_chart(fig, **STRETCH, config=PLOT_CONFIG, key=chart_key)

        if mode and event is not None:
            try:
                points = list(event["selection"]["points"])
            except Exception:
                points = []
            for point in points:
                try:
                    target = str(fig.data[int(point["curve_number"])].name)
                    bar_pos = int(round(float(point["x"])))
                except Exception:
                    continue
                if not target.startswith("_hit_") or not 0 <= bar_pos < len(tail):
                    continue
                stamp = bar_stamp(tail.index[bar_pos], tf)
                if mode == "rect":
                    db.add_rect(symbol, tf, stamp, rect_color, rect_opacity / 100.0)
                    done = "Rectangle added — the tool is off (pick it again to draw another)"
                else:
                    high = float(tail["High"].iloc[bar_pos])
                    low = float(tail["Low"].iloc[bar_pos])
                    kind = "high" if target == "_hit_high" or (
                        target == "_hit_mid" and float(point["y"]) >= (high + low) / 2.0) else "low"
                    db.add_line(symbol, tf, stamp, kind)
                    done = f"{kind.capitalize()} line added — the tool is off (pick it again to draw another)"
                ss["_tool_msg"] = done
                ss["_tool_reset"] = True
                ss["_draw_gen"] = ss.get("_draw_gen", 0) + 1
                st.rerun()

        if shown or tv_drawings:
            cols = st.columns(min(4, max(1, len(shown) + len(tv_drawings))))
            col_i = 0
            for ln in shown:
                with cols[col_i % len(cols)]:
                    if st.button(
                        f"✕ DB {ln['kind']} {ln['price']:,.2f}",
                        key=f"del_db_{chart_key}_{ln['id']}",
                    ):
                        db.delete_line(ln["id"])
                        st.rerun()
                col_i += 1
            for idx, drw in enumerate(tv_drawings):
                with cols[col_i % len(cols)]:
                    if st.button(
                        f"✕ #{idx + 1} {drw.get('type', 'line')}",
                        key=f"del_tv_{chart_key}_{idx}",
                    ):
                        _delete_drawing_at(symbol, tf, idx)
                        st.rerun()
                col_i += 1

        if rects:
            with st.expander(f"▭ Price rectangles on this chart ({len(rects)})"):
                for rid, bar_date, rcol, rop in rects:
                    q1, q2, q3, q4 = st.columns([2, 1, 3, 1], vertical_alignment="center")
                    q1.markdown(f"**{bar_date}**")
                    new_col = q2.color_picker("Color", rcol, key=f"rc_col_{rid}",
                                              label_visibility="collapsed")
                    new_op = q3.slider("Opacity", 5, 100, int(round(rop * 100)), 5,
                                       key=f"rc_op_{rid}", label_visibility="collapsed")
                    if q4.button("✕", key=f"rc_del_{rid}", help="Delete this rectangle"):
                        db.delete_rect(rid)
                        st.rerun()
                    if new_col != rcol or new_op != int(round(rop * 100)):
                        db.update_rect(rid, new_col, new_op / 100.0)
                        st.rerun()

        if mode == "rect":
            st.caption(
                "Rectangle tool ON — click near a candle (blue dots): a box from its High to its Low "
                "is drawn to the right. The tool switches off after one rectangle.")
        elif mode == "line":
            st.caption(
                "Line tool ON — click a blue dot at a candle's High or Low (magnet): a level line is "
                "drawn to the right. The tool switches off after one line.")
        else:
            st.caption(
                f"Marks: {n_buy} buy, {n_sell} sell"
                + (f" ({n_drop_b} buy, {n_drop_s} sell below the AI bar)" if ai else "")
                + " · Drag to zoom, scroll to zoom, double-click to reset, or use drawing tools."
            )

    # ============================================================
    # BACKGROUND JOBS (TRAINING AND EXPORT)
    # ============================================================

    def job_file(name):
        return os.path.join(BASE_DIR, f"job_{name}.json")

    def read_job(name):
        path = job_file(name)
        if not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return None

    def write_job(name, data):
        path = job_file(name)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, path)

    def clear_job(name):
        try:
            os.remove(job_file(name))
        except OSError:
            pass

    def start_job(name, target, **meta):
        if read_job(name) is not None:
            return
        write_job(name, {"running": True, "progress": 0.0, "text": "Starting...", "error": "", **meta})

        def run():
            job_db = Database(DB_FILE)
            try:
                target(job_db, lambda p, t: write_job(name, {
                    "running": True, "progress": float(p), "text": str(t), "error": "", **meta
                }))
                write_job(name, {"running": False, "progress": 1.0, "text": "Done", "error": "", "done": True, **meta})
            except Exception as e:
                traceback.print_exc()
                write_job(name, {"running": False, "progress": 0.0, "text": "", "error": str(e), **meta})
            finally:
                job_db.close()

        threading.Thread(target=run, daemon=True).start()

    def job_progress_ui(name, on_done):
        job = read_job(name)
        if job is None:
            return False
        if job.get("running"):
            st.progress(min(max(float(job.get("progress", 0.0)), 0.0), 1.0), text=job.get("text", ""))
            time.sleep(0.5)
            st.rerun()
        clear_job(name)
        if job.get("error"):
            st.error(job["error"])
        elif job.get("done"):
            on_done(job)
        return True

    # ============================================================
    # SIDEBAR
    # ============================================================

    # ============================================================
    # AUTO-SAVED INTERFACE SETTINGS (every choice survives restarts)
    # ============================================================

    import logging
    import re as _re

    class _QuietPresetWarning(logging.Filter):
        def filter(self, record):
            return "set via the Session State API" not in record.getMessage()

    try:
        for _name in list(logging.root.manager.loggerDict):
            if _name.startswith("streamlit"):
                logging.getLogger(_name).addFilter(_QuietPresetWarning())
    except Exception:
        pass

    def _flag(v):
        return isinstance(v, bool)

    def _num(lo, hi, kind=int):
        return lambda v: (
            isinstance(v, kind) and not isinstance(v, bool) and lo <= v <= hi
        ) or (kind is float and isinstance(v, int) and not isinstance(v, bool) and lo <= v <= hi)

    def _one(options):
        return lambda v: isinstance(v, str) and v in options

    def _many(options):
        return lambda v: isinstance(v, list) and all(x in options for x in v)

    def _color(v):
        return isinstance(v, str) and bool(_re.fullmatch(r"#[0-9a-fA-F]{6}", v))

    UI_SPEC = {
        "market": _one(MARKETS),
        "page": _one(PAGES),
        "hide_inactive": _flag,
        "symbol": lambda v: isinstance(v, str) and 0 < len(v) < 40,
        "tf": _one(ALL_TIMEFRAMES),
        "tv_chart_type": _one(["Candlestick", "Heikin-Ashi", "OHLC Bars", "Line", "Area"]),
        "tv_y_scale": _one(["Linear", "Log"]),
        "tv_candles": _num(30, 400),
        "tv_height": _num(450, 1050),
        "tv_spikes": _flag,
        "tv_overlays": _many(["SMA 20", "SMA 50", "EMA 8/21", "Bollinger (20,2)",
                              "VWAP 20", "Donchian (20)"]),
        "tv_vol": _flag, "tv_rsi": _flag, "tv_macd": _flag, "tv_atr_bands": _flag,
        "tv_atr_mult": _num(0.5, 5.0, float),
        "horizon": _num(1, 60), "ai_on": _flag, "conf": _num(40, 100),
        "tv_show_rej": _flag, "tv_show_ai_pct": _flag,
        "tv_bull_col": _color, "tv_bear_col": _color, "tv_draw_color": _color,
        "tv_last_line": _flag, "tv_sess_lvl": _flag,
        "tv_draw_mode": _one(["Trendline", "Ray", "Horizontal Line", "Measure (Δ% & Bars)",
                              "Price Rectangle (candle High–Low)"]),
        "rect_color": _color, "rect_opacity": _num(5, 100),
        "tv_p1_field": _one(["Low", "High", "Close", "Open", "Custom"]),
        "tv_p2_field": _one(["Close", "High", "Low", "Open"]),
        "ai_sig_side": _one(["All (Buy & Sell)", "AI BUY Only", "AI SELL Only"]),
        "ai_sig_tf": _one(["All Timeframes"] + ALL_TIMEFRAMES),
        "ai_sig_min": _num(0, 100),
        "sig_b": _flag, "sig_a": _flag, "sig_p": _num(0, 100),
        "al_scope": _one(["This market", "All markets"]),
        "ai_h": _num(1, 60),
        "hist_market": _one(["All markets"] + MARKETS),
        "hist_side": _one(["All", "BUY", "SELL"]),
        "hist_min": _num(0, 100), "hist_more": _flag,
    }

    _saved_ui = db.get_setting("ui_state", {})
    if not isinstance(_saved_ui, dict):
        _saved_ui = {}
    # 1) save whatever the person changed in the previous run
    _changed = {
        k: ss[k] for k, ok in UI_SPEC.items()
        if k in ss and ok(ss[k]) and _saved_ui.get(k, object()) != ss[k]
    }
    if _changed:
        _saved_ui = {**_saved_ui, **_changed}
        try:
            db.set_setting("ui_state", _saved_ui)
        except Exception:
            pass
    # 2) restore saved values for widgets that have no value yet
    for _k, _v in _saved_ui.items():
        if _k in UI_SPEC and _k not in ss and UI_SPEC[_k](_v):
            ss[_k] = _v
    if ss.get("symbol") and market_of(ss["symbol"]) != ss.get("market"):
        del ss["symbol"]

    ss.setdefault("market", "Saudi")
    ss.setdefault("page", PAGES[0])
    ss.setdefault("ai_on", False)
    ss.setdefault("hide_inactive", True)
    ss.setdefault("search", "")
    ss.setdefault("tv_drawings", {})
    if ss.pop("_tool_reset", False):          # a drawing was just placed: the tool switches off
        ss["draw_tool"] = None if hasattr(st, "segmented_control") else "Off"

    ver = db.data_version()
    if ss.get("_last_ver") != ver:
        ss["_last_ver"] = ver
        read_prices.clear()
        read_bars.clear()
        read_market_return.clear()
        read_latest_prices.clear()

    state = updater.public_state()
    last_u = db.get_setting(f"last_update_{ss['market']}")
    age = None if not last_u else time.time() - last_u
    is_open = market_is_open(ss["market"])

    if state.get("busy") and state.get("running"):
        pill_cls, pill_txt = "pill-wait", f"⟳ {state.get('message', 'Updating...')}"
    elif state.get("running") and (
        age is not None and (age < 3 * state.get("interval", 300) or not is_open)
    ):
        pill_cls, pill_txt = (
            "pill-live",
            f"● LIVE · {age_text(age)} · {'open' if is_open else 'closed'}",
        )
    elif state.get("running"):
        pill_cls, pill_txt = "pill-stale", "● waiting for data"
    else:
        pill_cls, pill_txt = "pill-off", "● updater off"

    try:
        topbar = st.container(key="topbar")
    except TypeError:
        topbar = st.container()
    with topbar:
        c_brand, c_market, c_update, c_hide, c_pill = st.columns(
            [2.0, 4.2, 1.7, 1.6, 2.3], vertical_alignment="center"
        )
        c_brand.markdown(
            '<div class="brand"><div class="logo">📈</div><div>'
            '<div class="name">Chart Viewer</div>'
            '<div class="tag">LIVE SIGNALS · AI</div></div></div>',
            unsafe_allow_html=True,
        )
        c_market.radio(
            "Market", MARKETS, format_func=lambda m: MARKET_LABELS[m],
            key="market", horizontal=True, label_visibility="collapsed",
        )
        if c_update.button("⟳ Update now", type="primary", **STRETCH):
            if not updater.public_state().get("running"):
                db.set_setting("auto_update", True)
                updater.start()
            updater.request([ss["market"]], "live")
            st.toast("Update started in the background")
        c_hide.checkbox("Hide inactive", key="hide_inactive")
        c_pill.markdown(f'<span class="pill {pill_cls}">{pill_txt}</span>', unsafe_allow_html=True)
        if state.get("error"):
            c_pill.caption(f"⚠ {state['error']}")
        st.radio("Go to", PAGES, key="page", horizontal=True, label_visibility="collapsed")

    market = ss["market"]
    ver = db.data_version()
    companies_all = db.company_list(market)
    current_sym = ss.get("symbol") if market_of(ss.get("symbol") or "") == market else None
    companies, hidden_count = visible_companies(
        db, market, companies_all, ss["hide_inactive"], keep=current_sym
    )
    ai = load_ai(market)
    market_ret = read_market_return(market, ver)
    threshold = float(db.get_setting("ai_threshold", DEFAULT_AI_THRESHOLD))

    new_alerts = db.alerts_after(ss.get("_toast_id", ver[1]))
    if new_alerts:
        ss["_toast_id"] = max(a["id"] for a in new_alerts)
        if db.get_setting("sound", True) and ss.get("_did_initial_load"):
            beep()
            for a in new_alerts[:5]:
                st.toast(alert_text(a, companies_all), icon={"AI_BUY": "🤖", "AI_SELL": "🔴"}.get(a["kind"], "🟢"))
    ss["_did_initial_load"] = True

    page = ss["page"]

    # ============================================================
    # SIDEBAR: COMPANY LIST OF THE SELECTED MARKET
    # ============================================================

    with st.sidebar:
        if _auth_enabled:
            if st.button("🔒 Sign out", key="cv_logout_btn", **STRETCH):
                with _auth_store["lock"]:
                    for _t in (ss.pop("_cv_token", None), _cookie_tok):
                        if _t:
                            _auth_store["sessions"].pop(_t, None)
                ss["_cv_authed"] = False
                ss["_cv_clear_cookie"] = True
                st.rerun()
        st.markdown(
            f'<div class="side-title">🏢 Companies<span>{MARKET_LABELS[market]}</span></div>',
            unsafe_allow_html=True,
        )
        st.text_input(
            "Search", key="search", placeholder="Search ticker or company ...",
            label_visibility="collapsed",
        )
        side_term = ss["search"].strip().lower()
        side_syms = [
            s for s, n in companies.items()
            if not side_term or side_term in s.lower() or side_term in str(n).lower()
        ]
        side_syms.sort(key=lambda s: (not s.startswith("^"), s))
        latest = read_latest_prices(ver)
        current = ss.get("symbol")
        rows = []
        for sym in side_syms:
            info = latest.get(sym)
            close = info[1] if info else None
            prev = info[2] if info else None
            rows.append({
                "Ticker": short_symbol(sym),
                "Company": companies.get(sym, sym),
                "Price": close,
                "Chg %": (close / prev - 1.0) * 100.0 if close and prev else None,
            })
        side_df = pd.DataFrame(rows, columns=["Ticker", "Company", "Price", "Chg %"])
        for _col in ("Price", "Chg %"):
            side_df[_col] = pd.to_numeric(side_df[_col], errors="coerce")
        current_ticker = short_symbol(current) if current else None

        def _tone(value):
            if value is None or pd.isna(value):
                return ""
            return "color:#15803d;font-weight:600" if value > 0 else (
                "color:#dc2626;font-weight:600" if value < 0 else "")

        def _mark_current(row):
            on = current_ticker is not None and row["Ticker"] == current_ticker
            return ["background-color:#dbe8ff;font-weight:700" if on else ""] * len(row)

        styler = side_df.style.apply(_mark_current, axis=1)
        styler = (getattr(styler, "map", None) or styler.applymap)(_tone, subset=["Chg %"])
        styler = styler.format({"Price": "{:,.2f}", "Chg %": "{:+.2f}%"}, na_rep="–")

        st.caption(
            f"{len(side_syms):,} of {len(companies):,} companies — click a row to "
            + ("load its financials" if ss["page"] == PAGES[9] else "open its chart")
            + (f" · {hidden_count} inactive hidden" if hidden_count else ""))
        side_key = f"side_pick_{market}_{side_term}"
        if ss.get("_side_key") != side_key:
            ss["_side_key"] = side_key
            ss["_side_sel"] = None
        side_args = dict(
            hide_index=True, height=680, key=side_key, on_select="rerun",
            column_config={
                "Ticker": st.column_config.Column(width=58),
                "Company": st.column_config.Column(width=118),
                "Price": st.column_config.Column(width=64),
                "Chg %": st.column_config.Column(width=66),
            },
        )
        try:  # click anywhere on a row (newer Streamlit)
            event = st.dataframe(styler, selection_mode="single-cell", **side_args, **STRETCH)
            cells = list(event.selection.cells)
            picked_row = int(cells[0][0]) if cells else None
        except Exception:
            event = st.dataframe(styler, selection_mode="single-row", **side_args, **STRETCH)
            rows_picked = list(event.selection.rows)
            picked_row = int(rows_picked[0]) if rows_picked else None
        side_pick = side_syms[picked_row] if picked_row is not None and picked_row < len(side_syms) else None
        if side_pick != ss.get("_side_sel"):
            ss["_side_sel"] = side_pick
            if side_pick and ss["page"] == PAGES[9]:
                if side_pick != ss.get("symbol"):
                    go_to(side_pick, page=PAGES[9])      # stay on the Financials page
            elif side_pick and (side_pick != ss.get("symbol") or ss["page"] != PAGES[1]):
                go_to(side_pick)

    # ============================================================
    # PAGE 1: DASHBOARD
    # ============================================================

    if page == PAGES[0]:
        page_header(f"{MARKET_LABELS[market]} — Overview", "Live signals, AI picks and the latest alerts")
        frame = signals_table(db, market, companies)
        letters = [TF_LETTERS[tf] for tf in ALL_TIMEFRAMES]
        buy_cols = [f"Buy {x}" for x in letters]
        ai_cols = [f"AI {x}" for x in letters]

        if frame.empty:
            best = pd.Series(dtype=float)
            buy_rows = frame
            ai_rows = frame
        else:
            best = frame[ai_cols].astype(float).max(axis=1)
            buy_rows = frame[frame[buy_cols].any(axis=1)]
            ai_rows = frame[best >= threshold]

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Companies", f"{len(companies):,}")
        c2.metric("Buy signals now", f"{len(buy_rows):,}")
        c3.metric("AI Buy signals now", f"{len(ai_rows):,}")
        c4.metric("New alerts", f"{db.unseen_count(market):,}")

        left, right = st.columns(2)
        with left:
            st.subheader("🤖 AI Buy signals now")
            if ai_rows.empty:
                st.info(
                    "No AI Buy signals above the threshold yet."
                    if ai
                    else "Train the AI on the AI page to rank Buy signals."
                )
                picked_ai = None
            else:
                ranked = ai_rows.assign(_best=best[ai_rows.index]).sort_values("_best", ascending=False)
                show_ai = pd.DataFrame({
                    "Symbol": ranked["Symbol"],
                    "Ticker": ranked["Ticker"],
                    "Company": ranked["Company"],
                    "Price": ranked["Price"].map(lambda v: f"{v:,.2f}" if pd.notna(v) else ""),
                    "Chg %": ranked["Chg %"].map(lambda v: f"{v:+.2f}%" if pd.notna(v) else ""),
                    "TF": [
                        ", ".join(x for x in letters if pd.notna(r[f"AI {x}"]) and r[f"AI {x}"] >= threshold)
                        for _, r in ranked.iterrows()
                    ],
                    "AI %": ranked["_best"].map(lambda v: f"{v * 100:.0f}%"),
                })
                picked_ai = table_with_pick(
                    show_ai.drop(columns=["Symbol"]),
                    "dash_ai_tbl",
                    column_order=["Ticker", "Company", "Price", "Chg %", "TF", "AI %"],
                )
                if picked_ai is not None:
                    picked_ai = show_ai.iloc[pick_row_idx(show_ai, "dash_ai_tbl")]["Symbol"]

        with right:
            st.subheader("🟢 Buy signals now (rule)")
            if buy_rows.empty:
                st.info("No Buy signals on the latest bar.")
                picked_buy = None
            else:
                show_buy = pd.DataFrame({
                    "Symbol": buy_rows["Symbol"],
                    "Ticker": buy_rows["Ticker"],
                    "Company": buy_rows["Company"],
                    "Price": buy_rows["Price"].map(lambda v: f"{v:,.2f}" if pd.notna(v) else ""),
                    "Chg %": buy_rows["Chg %"].map(lambda v: f"{v:+.2f}%" if pd.notna(v) else ""),
                    "TF": [
                        ", ".join(x for x in letters if r[f"Buy {x}"])
                        for _, r in buy_rows.iterrows()
                    ],
                })
                picked_buy = table_with_pick(
                    show_buy.drop(columns=["Symbol"]),
                    "dash_buy_tbl",
                    column_order=["Ticker", "Company", "Price", "Chg %", "TF"],
                )
                if picked_buy is not None:
                    picked_buy = show_buy.iloc[pick_row_idx(show_buy, "dash_buy_tbl")]["Symbol"]

        st.subheader("🔔 Latest alerts")
        alerts = db.recent_alerts(10, market)
        if not alerts:
            st.caption("No alerts yet.")
        else:
            a_df = pd.DataFrame([
                {
                    "Symbol": a["symbol"],
                    "TF": a["tf"],
                    "New": "●" if not a["seen"] else "",
                    "Time": a["ts"][5:16],
                    "Alert": alert_text(a, companies_all),
                }
                for a in alerts
            ])
            picked_a_idx = pick_row_idx(a_df, "dash_al_tbl")
            table_with_pick(a_df.drop(columns=["Symbol", "TF"]), "dash_al_tbl", height=240)
            if picked_a_idx is not None:
                row_a = a_df.iloc[picked_a_idx]
                go_to(row_a["Symbol"], row_a["TF"])

        st.caption("Select a row to open its chart.")
        if picked_ai:
            go_to(picked_ai)
        if picked_buy:
            go_to(picked_buy)

    # ============================================================
    # PAGE 2: TRADINGVIEW-STYLE CHART
    # ============================================================

    elif page == PAGES[1]:
        page_header("Chart", "Interactive candles, indicators, AI marks and drawing tools")

        if not companies:
            st.warning("No companies loaded for this market yet. Use **Update now** or check **Data & Export**.")
            st.stop()

        def label_of(sym):
            return f"{short_symbol(sym)} — {companies.get(sym, sym)}"

        term = ss.get("search", "").strip().lower()
        filtered = [
            s for s, n in companies.items()
            if not term or term in s.lower() or term in n.lower()
        ]
        filtered.sort(key=lambda s: (not s.startswith("^"), s))
        if len(filtered) > MAX_OPTIONS:
            st.caption(f"Showing first {MAX_OPTIONS:,} of {len(filtered):,} matches — refine your search to narrow down.")
            filtered = filtered[:MAX_OPTIONS]

        if not filtered:
            st.info("No matching companies.")
            st.stop()

        pending_sym = ss.pop("_pending_symbol", None)
        if pending_sym and pending_sym in filtered:
            ss["symbol"] = pending_sym
        elif ss.get("symbol") not in filtered:
            ss["symbol"] = filtered[0]

        pending_tf = ss.pop("_pending_tf", None)
        if pending_tf in ALL_TIMEFRAMES:
            ss["tf"] = pending_tf

        nav_prev, sel_col, nav_next, tf_col = st.columns([0.6, 3.2, 0.6, 2.2])
        pos = filtered.index(ss["symbol"])
        if nav_prev.button("◀", key="prev_sym", **STRETCH, help="Previous company"):
            ss["_pending_symbol"] = filtered[(pos - 1) % len(filtered)]
            st.rerun()
        with sel_col:
            st.selectbox("Company", filtered, format_func=label_of, key="symbol", label_visibility="collapsed")
        if nav_next.button("▶", key="next_sym", **STRETCH, help="Next company"):
            ss["_pending_symbol"] = filtered[(pos + 1) % len(filtered)]
            st.rerun()
        with tf_col:
            tf = st.segmented_control(
                "Timeframe",
                ALL_TIMEFRAMES,
                format_func=lambda t: TF_LABELS[t],
                default=ss.get("tf", "Daily"),
                key="tf_seg",
            ) or ss.get("tf", "Daily")
            ss["tf"] = tf

        symbol = ss["symbol"]
        name = companies.get(symbol, symbol)

        # Quick Jump to Latest AI Buy / Sell Signal Across All Timeframes
        ai_all_df = cached_latest_ai(
            market, ver, db.latest_model_id(market), tuple(companies), companies)
        sym_ai_sigs = ai_all_df[ai_all_df["Symbol"] == symbol] if not ai_all_df.empty else pd.DataFrame()
        if not sym_ai_sigs.empty:
            st.markdown("**🤖 Latest AI Signals for this company (click to open chart at timeframe):**")
            sig_btn_cols = st.columns(min(6, len(sym_ai_sigs)))
            for idx, (_, srow) in enumerate(sym_ai_sigs.iterrows()):
                with sig_btn_cols[idx % len(sig_btn_cols)]:
                    side_icon = "🟢" if "BUY" in srow["Signal"] else "🔴"
                    if st.button(
                        f"{side_icon} {srow['Signal']} · {srow['TF_Label']} ({srow['AI %']})",
                        key=f"jump_ai_{symbol}_{srow['Timeframe']}_{srow['Signal']}_{idx}",
                        **STRETCH,
                    ):
                        ss["_pending_symbol"] = symbol
                        ss["_pending_tf"] = srow["Timeframe"]
                        st.rerun()

        # TradingView-like Top Chart Toolbar
        tv1, tv2, tv3, tv4, tv5, tv6 = st.columns([1.4, 1.1, 1.1, 1.3, 1.1, 1.3])
        with tv1:
            chart_type = st.selectbox(
                "Chart Style",
                ["Candlestick", "Heikin-Ashi", "OHLC Bars", "Line", "Area"],
                key="tv_chart_type",
            )
        with tv2:
            y_scale = st.selectbox("Scale", ["Linear", "Log"], key="tv_y_scale")
        with tv3:
            candle_count = st.slider("Candles", min_value=30, max_value=400, value=CANDLES, step=10, key="tv_candles")
        with tv4:
            chart_height = st.slider("Height (px)", min_value=450, max_value=1050, value=700, step=25, key="tv_height")
        with tv5:
            st.write("")
            spikes = st.checkbox("Crosshair", value=True, key="tv_spikes")
        with tv6:
            st.write("")
            if st.button("Reset View", key="tv_reset_view", **STRETCH):
                ss["tv_candles"] = CANDLES
                ss["tv_y_scale"] = "Linear"
                ss["tv_chart_type"] = "Candlestick"
                st.rerun()

        # Indicators & Overlays Bar
        ind_cols = st.columns([2.6, 1.0, 1.0, 1.0, 1.2])
        with ind_cols[0]:
            overlays = st.multiselect(
                "Overlays (TV Indicators)",
                ["SMA 20", "SMA 50", "EMA 8/21", "Bollinger (20,2)", "VWAP 20", "Donchian (20)"],
                default=["SMA 20"],
                key="tv_overlays",
            )
        with ind_cols[1]:
            st.write("")
            show_volume = st.checkbox("Volume", value=True, key="tv_vol")
        with ind_cols[2]:
            st.write("")
            show_rsi = st.checkbox("RSI (14)", value=False, key="tv_rsi")
        with ind_cols[3]:
            st.write("")
            show_macd = st.checkbox("MACD", value=False, key="tv_macd")
        with ind_cols[4]:
            st.write("")
            show_atr_bands = st.checkbox("ATR Stop/Tgt", value=False, key="tv_atr_bands")

        atr_mult = 2.0
        if show_atr_bands:
            atr_mult = st.slider("ATR Multiplier", min_value=0.5, max_value=5.0, value=2.0, step=0.25, key="tv_atr_mult")

        with st.expander("⚙ AI Filter, Chart Styling & TradingView Drawing Tools"):
            c1, c2, c3, c4 = st.columns(4)
            with c1:
                horizon = st.number_input("Horizon (bars)", min_value=1, max_value=60, value=5, key="horizon")
            with c2:
                ai_on = st.checkbox("AI filter", value=bool(ss.get("ai_on", False)), disabled=ai is None, key="ai_on")
                if ai is None:
                    st.caption("No AI model trained for this market yet.")
            with c3:
                conf = st.slider("AI min confidence %", min_value=40, max_value=100, value=40, step=5, key="conf")
            with c4:
                show_rejected = st.checkbox("Show AI-rejected signals", value=True, key="tv_show_rej")
                show_ai_pct = st.checkbox("Show AI % labels", value=True, key="tv_show_ai_pct")

            st.markdown("**Candles & Levels Styling**")
            st_c1, st_c2, st_c3, st_c4 = st.columns(4)
            with st_c1:
                bull_color = st.color_picker("Bull color", value="#16a34a", key="tv_bull_col")
            with st_c2:
                bear_color = st.color_picker("Bear color", value="#dc2626", key="tv_bear_col")
            with st_c3:
                show_last_price_line = st.checkbox("Last price line", value=True, key="tv_last_line")
            with st_c4:
                show_session_levels = st.checkbox("Window High / Low", value=False, key="tv_sess_lvl")

            st.markdown("**Drawing Tools (SQLite High/Low Snap + Trendline / Ray / Measure)**")
            d1, d2, d3, d4 = st.columns(4)
            with d1:
                st.caption("✏ Line and ▭ Rectangle: use the drawing toolbar right above the chart.")

            df_for_draw = read_bars(symbol, ver) if tf == INTRADAY_TF else read_prices(symbol, ver)
            res_for_draw = resample_ohlc(df_for_draw, tf)
            tail_for_draw = res_for_draw.tail(max(10, int(candle_count)))
            if len(tail_for_draw) >= 2:
                n_pts = len(tail_for_draw)
                tv_d1, tv_d2, tv_d3, tv_d4 = st.columns(4)
                with tv_d1:
                    draw_mode = st.selectbox(
                        "Tool",
                        ["Trendline", "Ray", "Horizontal Line", "Measure (Δ% & Bars)",
                         "Price Rectangle (candle High–Low)"],
                        key="tv_draw_mode",
                    )
                with tv_d2:
                    p1_bar = st.slider("Start / Level Bar #", 0, n_pts - 1, max(0, n_pts - 20), key="tv_p1_bar")
                    p1_field = st.selectbox("Anchor / Price", ["Low", "High", "Close", "Open", "Custom"], key="tv_p1_field")
                with tv_d3:
                    p2_bar = st.slider("End Bar #", 0, n_pts - 1, n_pts - 1, key="tv_p2_bar")
                    p2_field = st.selectbox("End Price", ["Close", "High", "Low", "Open"], key="tv_p2_field")
                with tv_d4:
                    custom_p = st.number_input(
                        "Custom Price",
                        value=float(tail_for_draw["Close"].iloc[-1]),
                        format="%.4f",
                        key="tv_custom_price",
                    )
                    draw_color = st.color_picker("Drawing Color", value="#f59e0b", key="tv_draw_color")

                p1_val = (
                    float(custom_p)
                    if p1_field == "Custom"
                    else float(tail_for_draw[p1_field].iloc[p1_bar])
                )
                p2_val = float(tail_for_draw[p2_field].iloc[p2_bar])

                b_add, b_undo = st.columns(2)
                with b_add:
                    if st.button("+ Add Drawing to Chart", key="tv_add_drawing_btn", **STRETCH):
                        if draw_mode.startswith("Price Rectangle"):
                            db.add_rect(symbol, tf, bar_stamp(tail_for_draw.index[p1_bar], tf),
                                        ss.get("rect_color", "#2962ff"),
                                        ss.get("rect_opacity", 25) / 100.0)
                        elif draw_mode == "Horizontal Line":
                            _add_drawing(symbol, tf, {"type": "hline", "p1": p1_val, "color": draw_color})
                        elif draw_mode == "Ray":
                            _add_drawing(symbol, tf, {
                                "type": "ray",
                                "x0": float(p1_bar),
                                "y0": p1_val,
                                "x1": float(p2_bar),
                                "y1": p2_val,
                                "color": draw_color,
                            })
                        elif draw_mode == "Measure (Δ% & Bars)":
                            _add_drawing(symbol, tf, {
                                "type": "measure",
                                "x0": float(p1_bar),
                                "y0": p1_val,
                                "x1": float(p2_bar),
                                "y1": p2_val,
                                "color": "#1a73e8",
                            })
                        else:
                            _add_drawing(symbol, tf, {
                                "type": "trendline",
                                "x0": float(p1_bar),
                                "y0": p1_val,
                                "x1": float(p2_bar),
                                "y1": p2_val,
                                "color": draw_color,
                            })
                        st.rerun()
                with b_undo:
                    if st.button("↩ Undo Last TV Drawing", key="tv_undo_drawing_btn", **STRETCH):
                        _undo_drawing(symbol, tf)
                        st.rerun()

        rows = {r[1]: r for r in db.load_signals(market) if r[0] == symbol}
        sig_cols = st.columns(len(ALL_TIMEFRAMES))
        for col, t in enumerate(ALL_TIMEFRAMES):
            row = rows.get(t)
            if row is None:
                sig_cols[col].markdown(
                    f'<div class="sig none"><b>{TF_LABELS[t]}</b><br>no data</div>',
                    unsafe_allow_html=True,
                )
                continue
            _, _, bar, price, change, buy, sell, buy_p, sell_p, _ = row
            chg_s = f" ({change:+.2f}%)" if change is not None and np.isfinite(change) else ""
            if buy:
                if buy_p is not None and buy_p >= threshold:
                    body = f'<span class="ai">AI BUY {buy_p * 100:.0f}%</span>'
                elif buy_p is not None:
                    body = f'<span class="buy">BUY</span> <span class="ai">AI {buy_p * 100:.0f}%</span>'
                else:
                    body = '<span class="buy">BUY</span>'
            elif sell:
                body = '<span class="sell">SELL rule</span>'
            else:
                body = '<span class="none">no signal</span>'
            sig_cols[col].markdown(
                f'<div class="sig"><b>{TF_LABELS[t]}</b> · {bar}<br>{price:,.2f}{chg_s} · {body}</div>',
                unsafe_allow_html=True,
            )

        # Navigation under the chart (also shown when a company has no data)
        def render_nav():
            buy_now = {r[0] for r in db.load_signals(market) if r[1] == tf and r[5]}

            def next_signal(step):
                for k in range(1, len(filtered) + 1):
                    sym = filtered[(pos + step * k) % len(filtered)]
                    if sym in buy_now and sym != symbol:
                        return sym
                return None

            def go_sym(sym):
                ss["_pending_symbol"] = sym
                st.rerun()

            nav = st.columns([1, 1.1, 2.2, 1.1, 1, 0.15, 1.5, 1.5])
            if nav[0].button("⏮ First", key="nav_first", **STRETCH):
                go_sym(filtered[0])
            if nav[1].button("◀ Previous", key="nav_prev", **STRETCH):
                go_sym(filtered[(pos - 1) % len(filtered)])
            nav[2].markdown(
                f'<div class="navpos">{pos + 1} / {len(filtered)} · {short_symbol(symbol)}</div>',
                unsafe_allow_html=True,
            )
            if nav[3].button("Next ▶", key="nav_next", **STRETCH):
                go_sym(filtered[(pos + 1) % len(filtered)])
            if nav[4].button("Last ⏭", key="nav_last", **STRETCH):
                go_sym(filtered[-1])
            if nav[6].button("◀ Prev Buy signal", key="nav_sig_prev", type="primary", **STRETCH):
                target = next_signal(-1)
                if target:
                    go_sym(target)
                else:
                    st.toast(f"No other company has a Buy signal on {TF_LABELS[tf]}")
            if nav[7].button("Next Buy signal ▶", key="nav_sig_next", type="primary", **STRETCH):
                target = next_signal(1)
                if target:
                    go_sym(target)
                else:
                    st.toast(f"No other company has a Buy signal on {TF_LABELS[tf]}")


        df = read_bars(symbol, ver) if tf == INTRADAY_TF else read_prices(symbol, ver)
        if df.empty:
            st.info(
                "No prices in the database yet. "
                + ("The updater is downloading them — refresh in a moment." if state.get("running")
                   else "Turn on the updater or run the updater script.")
            )
            render_nav()
            st.stop()

        active_ai = ai if (ai_on and ai is not None) else None
        render_chart_with_tool(
            symbol,
            name,
            tf,
            df,
            active_ai,
            market_ret,
            conf / 100.0,
            False,
            chart_key=f"chart_{symbol}_{tf}",
            candle_count=candle_count,
            chart_height=chart_height,
            chart_type=chart_type,
            y_scale=y_scale,
            overlays=overlays,
            show_volume=show_volume,
            show_rsi=show_rsi,
            show_macd=show_macd,
            show_atr_bands=show_atr_bands,
            atr_mult=atr_mult,
            spikes=spikes,
            bull_color=bull_color,
            bear_color=bear_color,
            show_rejected=show_rejected,
            show_ai_pct=show_ai_pct,
            show_last_price_line=show_last_price_line,
            show_session_levels=show_session_levels,
        )

        render_nav()
        st.download_button(
            "⬇ Download this chart's data (CSV)",
            resample_ohlc(df, tf).to_csv().encode("utf-8-sig"),
            file_name=f"{short_symbol(symbol)}_{tf}.csv", mime="text/csv", key="dl_chart_csv",
        )

        # Signal Quality & Regime Snapshot
        q_info = elite_signal_quality_score(df, tf)
        if q_info["grade"] != "N/A":
            q1, q2, q3, q4 = st.columns(4)
            q1.metric("Signal Quality", f"{q_info['score']}/100 ({q_info['grade']})")
            q2.metric("Trend Regime", q_info["regime"])
            q3.metric("ADX (14)", f"{q_info['adx']:.1f}" if q_info["adx"] is not None else "—")
            q4.metric("Vol Z-Score (20)", f"{q_info['vol_z']:+.2f}" if q_info["vol_z"] is not None else "—")

        with st.expander("Signal accuracy on this company"):
            daily_df = df if tf != INTRADAY_TF else read_prices(symbol, ver)
            bars_df = df if tf == INTRADAY_TF else read_bars(symbol, ver)
            lines = score_lines(daily_df, tf, horizon, bars_df)
            if ai:
                lines += [""] + ai_lines(db, ai, conf / 100.0, horizon)
            st.code("\n".join(lines), language=None)

    # ============================================================
    # PAGE 3: LAST AI BUY / SELL SIGNALS ACROSS ALL TIMEFRAMES
    # ============================================================

    elif page == PAGES[2]:
        page_header(f"{MARKET_LABELS[market]} — Last AI Buy / Sell signals", "Newest AI signal of every company on each timeframe")
        st.caption(
            "Shows the latest AI Buy and AI Sell signals across every timeframe "
            "(Daily, Weekly, Monthly, 30 min) for each company. Select any row to open its chart at that timeframe."
        )

        f1, f2, f3, f4 = st.columns([2.2, 1.3, 1.3, 1.3])
        with f1:
            ai_sig_search = st.text_input("Search ticker or company", key="ai_sig_search")
        with f2:
            ai_sig_side = st.selectbox("Signal Type", ["All (Buy & Sell)", "AI BUY Only", "AI SELL Only"], key="ai_sig_side")
        with f3:
            ai_sig_tf = st.selectbox("Timeframe", ["All Timeframes"] + ALL_TIMEFRAMES, format_func=lambda t: "All Timeframes" if t == "All Timeframes" else TF_LABELS[t], key="ai_sig_tf")
        with f4:
            ai_sig_min = st.number_input("Min AI %", min_value=0, max_value=100, value=int(threshold * 100), step=5, key="ai_sig_min")

        ai_df = latest_ai_signals_table(
            db,
            market,
            companies,
            ai=ai,
            market_ret=market_ret,
            min_prob=float(ai_sig_min) / 100.0,
        )

        if ai_df.empty:
            st.info(
                "No AI Buy/Sell signals match the current filter."
                if ai is not None
                else "Train the AI model on the **🧠 AI** tab to score Buy/Sell signals across timeframes."
            )
            st.stop()

        term_a = ai_sig_search.strip().lower()
        if term_a:
            ai_df = ai_df[
                ai_df["Ticker"].str.lower().str.contains(term_a, na=False)
                | ai_df["Company"].str.lower().str.contains(term_a, na=False)
            ]
        if ai_sig_side == "AI BUY Only":
            ai_df = ai_df[ai_df["Signal"] == "AI BUY"]
        elif ai_sig_side == "AI SELL Only":
            ai_df = ai_df[ai_df["Signal"] == "AI SELL"]
        if ai_sig_tf != "All Timeframes":
            ai_df = ai_df[ai_df["Timeframe"] == ai_sig_tf]

        ai_df = ai_df.reset_index(drop=True)
        if ai_df.empty:
            st.info("No signals match the active search or timeframe filter.")
            st.stop()

        m1, m2, m3 = st.columns(3)
        m1.metric("Matching AI Signals", f"{len(ai_df):,}")
        m2.metric("AI BUY Signals", f"{int((ai_df['Signal'] == 'AI BUY').sum()):,}")
        m3.metric("AI SELL Signals", f"{int((ai_df['Signal'] == 'AI SELL').sum()):,}")

        display_cols = ["Ticker", "Company", "Signal", "TF_Label", "AI %", "Price", "Chg %", "Bar"]
        show_df = ai_df[display_cols].rename(columns={"TF_Label": "Timeframe"})

        try:
            st.dataframe(
                show_df,
                hide_index=True,
                **STRETCH,
                on_select="rerun",
                selection_mode="single-row",
                key="ai_all_tf_tbl",
                height=520,
            )
            sel_idx = pick_row_idx(ai_df, "ai_all_tf_tbl")
        except TypeError:
            st.dataframe(show_df, hide_index=True, **STRETCH, height=520)
            sel_idx = None

        if sel_idx is not None:
            chosen_row = ai_df.iloc[sel_idx]
            st.success(
                f"Selected **{chosen_row['Ticker']} — {chosen_row['Company']}** "
                f"({chosen_row['Signal']} · {chosen_row['AI %']} on **{chosen_row['TF_Label']}**)"
            )
            if st.button(
                f"📈 Open {chosen_row['Ticker']} Chart ({chosen_row['TF_Label']})",
                key="open_selected_ai_sig_btn",
                type="primary",
            ):
                go_to(chosen_row["Symbol"], chosen_row["Timeframe"])

    # ============================================================
    # PAGE 4: SIGNALS
    # ============================================================

    elif page == PAGES[3]:
        page_header(f"{MARKET_LABELS[market]} — Buy signals", "Rule signals and AI confidence on every timeframe")
        frame = signals_table(db, market, companies)
        if frame.empty:
            st.info("No signals in the database yet. Turn on the updater or run the updater script.")
            st.stop()

        letters = [TF_LETTERS[tf] for tf in ALL_TIMEFRAMES]
        buy_cols = [f"Buy {x}" for x in letters]
        ai_cols = [f"AI {x}" for x in letters]

        f1, f2, f3, f4 = st.columns([2, 1.3, 1.3, 1.2])
        with f1:
            term = st.text_input("Search ticker or company", key="sig_q").strip().lower()
        with f2:
            only_buy = st.checkbox("Buy rule", value=True, key="sig_b")
        with f3:
            only_ai = st.checkbox("AI Buy only", value=False, key="sig_a")
        with f4:
            min_p = st.number_input("min AI %", min_value=0, max_value=100, value=int(threshold * 100), step=5, key="sig_p") / 100.0

        best = frame[ai_cols].astype(float).max(axis=1)
        mask = pd.Series(True, index=frame.index)
        if term:
            mask &= (
                frame["Company"].str.lower().str.contains(term, na=False)
                | frame["Ticker"].str.lower().str.contains(term, na=False)
            )
        if only_ai:
            mask &= best >= min_p
        elif only_buy:
            mask &= frame[buy_cols].any(axis=1)

        shown = frame[mask].copy()
        st.caption(f"{len(shown):,} of {len(frame):,} companies — select a row to open its chart.")

        def pct(v):
            return "" if pd.isna(v) else f"{v * 100:.0f}%"

        view = pd.DataFrame({
            "Symbol": shown["Symbol"],
            "Ticker": shown["Ticker"],
            "Company": shown["Company"],
            "Price": shown["Price"].map(lambda v: f"{v:,.2f}" if pd.notna(v) else ""),
            "Chg %": shown["Chg %"].map(lambda v: f"{v:+.2f}%" if pd.notna(v) else ""),
            **{f"Buy {x}": shown[f"Buy {x}"].map(lambda b: "✔" if b else "") for x in letters},
            **{f"AI {x}": shown[f"AI {x}"].map(pct) for x in letters},
        })
        picked = table_with_pick(view.drop(columns=["Symbol"]), "sig_tbl", height=540)
        if picked is not None:
            go_to(view.iloc[pick_row_idx(view, "sig_tbl")]["Symbol"])

    # ============================================================
    # PAGE 5: ALERTS & SETTINGS
    # ============================================================

    elif page == PAGES[4]:
        page_header("Alerts", "New Buy and AI Buy signals as they appear")
        left, right = st.columns([2.2, 1])

        with left:
            b1, b2, _ = st.columns([1.2, 1.4, 2])
            if b1.button("Mark all as seen", **STRETCH):
                db.mark_alerts_seen()
                st.rerun()
            scope = b2.radio("Show", ["This market", "All markets"], horizontal=True, label_visibility="collapsed", key="al_scope")

            alerts = db.recent_alerts(400, market if scope == "This market" else None)
            if not alerts:
                st.info("No alerts yet.")
            else:
                a_df = pd.DataFrame([
                    {
                        "Symbol": a["symbol"],
                        "TF": a["tf"],
                        "New": "●" if not a["seen"] else "",
                        "Time": a["ts"][5:16],
                        "Market": MARKET_LABELS.get(a["market"], a["market"]),
                        "Ticker": short_symbol(a["symbol"]),
                        "Company": companies_all.get(a["symbol"], ""),
                        "Type": alert_label(a["kind"]),
                        "Price": f"{a['price']:,.2f}" if a["price"] is not None else "",
                        "AI %": f"{a['prob'] * 100:.0f}%" if a["prob"] is not None else "",
                    }
                    for a in alerts
                ])
                picked_idx = pick_row_idx(a_df, "al_tbl")
                table_with_pick(a_df.drop(columns=["Symbol", "TF"]), "al_tbl", height=520)
                if picked_idx is not None:
                    r_pick = a_df.iloc[picked_idx]
                    go_to(r_pick["Symbol"], r_pick["TF"])

        with right:
            st.subheader("Alert settings")
            new_t = st.slider("AI alerts need at least (%)", min_value=40, max_value=100, value=int(round(threshold * 100)), step=5) / 100.0
            if new_t != threshold:
                db.set_setting("ai_threshold", new_t)
                updater.request([market], "evaluate")
                st.toast("AI alert threshold saved")

            sound = st.checkbox("Sound and pop-up on a new alert", value=bool(db.get_setting("sound", True)))
            if sound != bool(db.get_setting("sound", True)):
                db.set_setting("sound", sound)

            st.info(
                "Telegram, WhatsApp and e-mail delivery (several recipients, timeframes and minimum AI %) "
                "is set up on the 📣 Notifications page."
            )

    # ============================================================
    # PAGE 6: AI MODEL
    # ============================================================

    elif page == PAGES[5]:
        page_header(f"{MARKET_LABELS[market]} — AI model", "Train and review the signal-quality model")
        if not SKLEARN_OK:
            st.warning("Install scikit-learn to train the AI model (`pip install scikit-learn`).")
            st.stop()

        horizon = st.number_input("Horizon (bars)", min_value=1, max_value=60, value=5, key="ai_h")
        if st.button("Train the AI from the database", type="primary", disabled=read_job("train") is not None):
            start_job(
                "train",
                lambda job_db, prog: train_market_ai(job_db, market, list(companies.items()), int(horizon), progress=prog),
                market=market,
            )
            st.rerun()

        job_progress_ui("train", lambda j: (
            read_prices.clear(),
            read_bars.clear(),
            cached_ai.clear(),
            updater.request([j["market"]], "evaluate"),
            ss.update(_enable_ai=True),
            st.rerun(),
        ))

        if ai is None:
            st.info("The AI is not trained for this market yet.")
        else:
            st.caption(f"Trained {ai.get('trained', '?')} · {len(ai.get('models', {}))} models")
            st.code("\n".join(ai_lines(db, ai, threshold, int(horizon))), language=None)

    # ============================================================
    # PAGE 7: DATA & EXPORT
    # ============================================================

    elif page == PAGES[6]:
        page_header("Data & Export", "Updater, data sources, database health and MetaStock export")

        st.subheader("Real-time updater")
        u1, u2, u3 = st.columns([1.4, 1.2, 2.4])
        auto = u1.checkbox("Auto-update in the background", value=bool(db.get_setting("auto_update", True)))
        if auto != bool(db.get_setting("auto_update", True)):
            db.set_setting("auto_update", auto)
            if auto:
                updater.start()
            else:
                updater.stop()
            st.rerun()

        interval = u2.number_input("every (seconds)", min_value=30, max_value=3600, value=updater.interval(), step=30)
        if int(interval) != updater.interval():
            db.set_setting("live_interval", int(interval))

        enabled = set(updater.enabled_markets())
        chosen = {
            m
            for m, col in zip(MARKETS, u3.columns(len(MARKETS)))
            if col.checkbox(MARKET_LABELS[m], value=m in enabled, key=f"en_{m}")
        }
        if chosen and chosen != enabled:
            db.set_setting("markets", [m for m in MARKETS if m in chosen])

        b1, b2, b3, b4 = st.columns(4)
        if b1.button("⟳ Update now", **STRETCH):
            updater.request([market], "live")
            st.toast("Update started")
        if b2.button("Recompute signals", **STRETCH, help="Re-run signal & AI rules on existing prices"):
            updater.request([market], "evaluate")
            st.toast("Recomputing signals")
        if b3.button("Full refresh", **STRETCH, help="Refresh company lists and full history"):
            updater.request([market], "full")
            st.toast("Full refresh started")
        if b4.button("Stop updater", **STRETCH, disabled=not state.get("own")):
            updater.stop()
            st.rerun()

        st.subheader("US market")
        us_sel = set(db.selected_us_indices())
        us_cols = st.columns(len(US_INDEX_LABELS))
        new_us = [
            lbl
            for lbl, col in zip(US_INDEX_LABELS, us_cols)
            if col.checkbox(lbl, value=lbl in us_sel, key=f"us_{lbl}")
        ]
        if new_us and new_us != db.selected_us_indices():
            db.set_setting("us_indices", new_us)
            updater.request(["USA"], "evaluate")
            st.rerun()

        st.subheader("30 minute data")
        i1, i2, i3 = st.columns([1.4, 1.3, 1.3])
        keep_30 = i1.checkbox("Keep 30 minute bars", value=bool(db.get_setting("intraday", True)))
        if keep_30 != bool(db.get_setting("intraday", True)):
            db.set_setting("intraday", keep_30)
        src = i2.radio(
            "US stocks come from",
            ["auto", "yahoo"],
            format_func=lambda s: "Finnhub, then Yahoo" if s == "auto" else "Yahoo only",
            index=0 if db.get_setting("intraday_source", "auto") != "yahoo" else 1,
            horizontal=True,
        )
        if src != db.get_setting("intraday_source", "auto"):
            db.set_setting("intraday_source", src)

        with st.form("fh_form"):
            fh_key = st.text_input("Finnhub API key", value=finnhub_key(db), type="password")
            k1, k2 = st.columns(2)
            k_save = k1.form_submit_button("Save key", **STRETCH)
            k_test = k2.form_submit_button("Test key", **STRETCH)
        if k_save:
            db.set_setting("finnhub_key", normalize_finnhub_key(fh_key))
            FINNHUB["blocked_until"] = 0.0
            st.toast("Key saved")
        if k_test:
            _, msg = finnhub_test(fh_key)
            st.info(msg)
        fh_info = db.get_setting("finnhub_status")
        if fh_info:
            st.caption(
                "Finnhub: "
                + fh_info.get("message", "")
                + ("" if fh_info.get("ok") else " — Yahoo Finance is used instead.")
            )

        st.subheader("Database")
        rows = []
        for m in MARKETS:
            c_list = db.company_list(m)
            info = data_status(db, m, c_list)
            intra = intraday_status(db, c_list)
            last = db.get_setting(f"last_update_{m}")
            rows.append({
                "Market": MARKET_LABELS[m],
                "Companies": f"{info['companies']:,}",
                "With prices": f"{info['with_prices']:,}",
                "No prices": f"{info['companies'] - info['with_prices']:,}",
                "Newest bar": info["newest"] or "—",
                "30 min bars": f"{intra['with_bars']:,}",
                "Newest 30 min": intra["newest"] or "—",
                "Signals": db.signal_count(m),
                "Last update": age_text(None if not last else time.time() - last),
            })
        st.dataframe(pd.DataFrame(rows), hide_index=True, **STRETCH)

        st.subheader("Companies table")
        snap = market_snapshot(db, market, bool(ss["hide_inactive"]))
        dl1, dl2, _ = st.columns([1.3, 1.3, 3])
        dl1.download_button(
            f"⬇ {MARKET_LABELS[market]} (CSV)", snap.to_csv(index=False).encode("utf-8-sig"),
            file_name=f"{market}_companies_{time.strftime('%Y%m%d')}.csv", mime="text/csv", key="dl_snap_csv")
        try:
            import io
            buffer = io.BytesIO()
            snap.to_excel(buffer, index=False)
            dl2.download_button(
                f"⬇ {MARKET_LABELS[market]} (Excel)", buffer.getvalue(),
                file_name=f"{market}_companies_{time.strftime('%Y%m%d')}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", key="dl_snap_xlsx")
        except Exception:
            dl2.caption("Excel export needs: pip install openpyxl")

        st.subheader("Save history as MetaStock files")
        folder = st.text_input("Folder", value=db.get_setting("export_dir", DEFAULT_EXPORT_DIR))
        if folder != db.get_setting("export_dir", DEFAULT_EXPORT_DIR):
            db.set_setting("export_dir", folder)
        st.caption("Creates one MetaStock text file per company in a dated sub-folder.")

        hide_flag = bool(ss["hide_inactive"])
        if st.button("Save market history", type="primary", disabled=read_job("export") is not None):
            dest = os.path.join(folder.strip() or DEFAULT_EXPORT_DIR, f"{MARKET_FOLDERS[market]} {time.strftime('%Y-%m-%d')}")
            start_job(
                "export",
                lambda job_db, prog: export_market(
                    job_db, market, list(companies_all.items()), dest, hide=hide_flag,
                    progress=lambda c, t, n: prog(c / max(1, t), f"Saving [{c}/{t}] {n}"),
                ),
                dest=dest,
            )
            st.rerun()

        def on_export_done(j):
            read_prices.clear()
            read_bars.clear()
            dest_dir = j["dest"]
            st.success(f"Saved to {dest_dir}")
            zip_base = dest_dir + ".zip"
            shutil.make_archive(dest_dir, "zip", dest_dir)
            with open(zip_base, "rb") as f:
                st.download_button("Download .zip", f.read(), file_name=os.path.basename(zip_base), key="dl_zip")

        job_progress_ui("export", on_export_done)

    # ============================================================
    # AUTO-REFRESH WHILE UPDATING OR MARKET OPEN
    # ============================================================

        st.subheader("Interface settings")
        st.caption("Every choice you make (market, page, company, chart options, filters) "
                   "is saved automatically and restored the next time you open the app.")
        if st.button("↺ Reset saved interface settings", key="reset_ui_state"):
            db.set_setting("ui_state", {})
            for _k in list(UI_SPEC):
                ss.pop(_k, None)
            st.toast("Saved interface settings cleared")
            st.rerun()

    # ============================================================
    # PAGE 8: LAST AI SIGNAL OF EVERY COMPANY
    # ============================================================

    elif page == PAGES[7]:
        page_header("Last AI signals — all markets", "Every company, every timeframe, with the date the signal appeared")
        c1, c2, c3, c4 = st.columns([1.3, 1, 1, 2])
        h_market = c1.selectbox("Market", ["All markets"] + MARKETS, key="hist_market")
        h_side = c2.selectbox("Signal", ["All", "BUY", "SELL"], key="hist_side")
        h_min = c3.number_input(
            "Min AI %", 0, 100,
            int(round(float(db.get_setting("ai_threshold", DEFAULT_AI_THRESHOLD)) * 100)),
            5, key="hist_min")
        h_term = c4.text_input("Search ticker or company", key="hist_term")
        detected = st.checkbox("Show signal price and detection time", key="hist_more")

        key = (db.data_version()[0], tuple(db.latest_model_id(m) for m in MARKETS))
        if st.button("⟳ Refresh") or ss.get("_hist_key") != key:
            bar = st.progress(0.0, text="Calculating (the first run is the slow one) ...")
            ss["_hist_missing"] = refresh_ai_history(
                db, progress=lambda f, t: bar.progress(min(1.0, f), text=t))
            ss["_hist_key"] = key
            bar.empty()
        if ss.get("_hist_missing"):
            st.warning("No AI model yet (train on the 🧠 AI page): "
                       + ", ".join(ss["_hist_missing"]))

        chosen = MARKETS if h_market == "All markets" else [h_market]
        frame = ai_history_table(
            db, chosen, h_min / 100.0, h_side, h_term, ss.get("hide_inactive", True))
        st.caption(
            f"{len(frame):,} companies. Date = bar on which the signal appeared "
            "(30 min includes the time). * = newest bar, can still change. "
            "Select a row to open its chart.")

        cols = ["Market", "Ticker", "Company"]
        for t in ALL_TIMEFRAMES:
            label = TF_LABELS[t]
            cols += [label] + ([f"{label} price", f"{label} detected"] if detected else [])
        event = st.dataframe(
            frame[cols], hide_index=True, height=600, **STRETCH,
            on_select="rerun", selection_mode="single-row", key="hist_table")
        st.download_button(
            "Download CSV", frame.to_csv(index=False).encode("utf-8-sig"),
            file_name="ai_signals.csv", mime="text/csv")

        picked = event.selection.rows
        if picked and picked[0] < len(frame):
            row = frame.iloc[picked[0]]
            if st.button(f"📈 Open {row['Ticker']} chart", type="primary"):
                go_to(row["Symbol"])

    # ============================================================
    # PAGE 9: NOTIFICATIONS (TELEGRAM / WHATSAPP / E-MAIL)
    # ============================================================

    elif page == PAGES[8]:
        page_header("Notifications", "Telegram, WhatsApp and e-mail — several recipients on each channel")
        cfg = telegram_settings(db)
        last = db.get_setting("notify_last", {})
        if isinstance(last, dict) and last.get("ts"):
            note = f"Last delivery {last['ts']}: {last.get('ok', 0)} sent"
            if last.get("failed"):
                note += f", {len(last['failed'])} failed — first: {last['failed'][0]}"
            st.caption(note)

        def show_results(results):
            for who, ok, err in results:
                (st.success if ok else st.error)(f"{who}" + ("" if ok else f" — {err}"))

        tab_rules, tab_tg, tab_wa, tab_mail = st.tabs(
            ["⚙ Rules (all channels)", "✈ Telegram", "💬 WhatsApp", "✉ E-mail"])

        with tab_rules:
            st.caption("These rules apply to every channel and sit on top of the AI alert threshold "
                       "on the Alerts page.")
            with st.form("rules_form"):
                st.markdown("**Send alerts for these timeframes (with their minimum AI %)**")
                tf_cols = st.columns(len(ALL_TIMEFRAMES))
                frames = {}
                for col, tf in zip(tf_cols, ALL_TIMEFRAMES):
                    with col:
                        on = st.checkbox(TF_LABELS[tf], value=cfg["tfs"][tf]["on"], key=f"tg_on_{tf}")
                        minimum = st.number_input(
                            "Min AI %", 0, 100, int(round(cfg["tfs"][tf]["min"] * 100)), 5,
                            key=f"tg_min_{tf}")
                    frames[tf] = (on, minimum / 100.0)
                k1, k2, k3 = st.columns(3)
                r_buy = k1.checkbox("AI BUY alerts", value=cfg["ai_buy"])
                r_sell = k2.checkbox("AI SELL alerts", value=cfg["ai_sell"])
                r_plain = k3.checkbox("Plain BUY signals (no AI)", value=cfg["plain_buy"])
                if st.form_submit_button("Save rules", type="primary"):
                    save_telegram_frames(db, frames)
                    db.set_setting("telegram_ai_buy", bool(r_buy))
                    db.set_setting("telegram_ai_sell", bool(r_sell))
                    db.set_setting("telegram_plain_buy", bool(r_plain))
                    st.toast("Rules saved")

        with tab_tg:
            st.caption("Create the bot with @BotFather. Every recipient (person, group or channel) sends "
                       "/start to the bot, then press “Detect chat ids”. For a channel, add the bot as "
                       "administrator and enter @channelname.")
            with st.form("tg_form"):
                tg_on = st.checkbox("Send Telegram messages", value=cfg["telegram_on"])
                token = st.text_input("Bot token", value=db.get_setting("telegram_token", ""), type="password")
                chats = st.text_area("Chat ids (one per line)", value="\n".join(telegram_chats(db)), height=130)
                c_save, c_find, c_test = st.columns(3)
                saved = c_save.form_submit_button("Save", **STRETCH)
                found = c_find.form_submit_button("Detect chat ids", **STRETCH)
                tested = c_test.form_submit_button("Send a test", **STRETCH)
            if saved or found or tested:
                db.set_setting("telegram_on", bool(tg_on))
                db.set_setting("telegram_token", token.strip())
                db.set_setting("telegram_chat", "\n".join(split_list(chats)))
            if saved:
                st.toast("Telegram settings saved")
            if found:
                ok_bot, bot = telegram_check(token)
                if not ok_bot:
                    st.error(f"Bad bot token: {bot}")
                else:
                    ok_chats, found_chats = telegram_find_chats(token)
                    if not ok_chats:
                        st.error(str(found_chats))
                    elif not found_chats:
                        st.warning(f"Bot {bot} is valid, but no chat was found. Every recipient must send "
                                   f"/start to {bot} (or add it to a group/channel and write a message), "
                                   "then press Detect chat ids again.")
                    else:
                        merged = split_list(chats) + [c for c, _ in found_chats if c not in split_list(chats)]
                        db.set_setting("telegram_chat", "\n".join(merged))
                        st.success("Chats found and saved: " + ", ".join(f"{n} ({c})" for c, n in found_chats))
                        st.rerun()
            if tested:
                show_results(notify_test(db, "Telegram"))

        with tab_wa:
            st.caption("CallMeBot (free): each person activates it once (callmebot.com → WhatsApp API) and "
                       "gets an API key; write each line as +9665xxxxxxxx:APIKEY. Twilio (official): write "
                       "only the numbers; in the Twilio sandbox each person must first join it.")
            with st.form("wa_form"):
                wa_on = st.checkbox("Send WhatsApp messages", value=cfg["whatsapp_on"])
                provider = st.radio("Provider", ["callmebot", "twilio"], horizontal=True,
                                    index=0 if db.get_setting("wa_provider", "callmebot") != "twilio" else 1,
                                    format_func=lambda p: "CallMeBot (free)" if p == "callmebot" else "Twilio")
                w1, w2, w3 = st.columns(3)
                sid = w1.text_input("Twilio account SID", value=db.get_setting("wa_sid", ""))
                wtoken = w2.text_input("Twilio auth token", value=db.get_setting("wa_token", ""), type="password")
                wfrom = w3.text_input("Twilio WhatsApp sender", value=db.get_setting("wa_from", ""))
                numbers = st.text_area("Numbers (one per line)", height=130,
                                       value="\n".join(split_list(db.get_setting("wa_numbers", ""))))
                w_save, w_test = st.columns(2)
                wa_saved = w_save.form_submit_button("Save", **STRETCH)
                wa_tested = w_test.form_submit_button("Send a test", **STRETCH)
            if wa_saved or wa_tested:
                db.set_setting("wa_on", bool(wa_on))
                db.set_setting("wa_provider", provider)
                db.set_setting("wa_sid", sid.strip())
                db.set_setting("wa_token", wtoken.strip())
                db.set_setting("wa_from", wfrom.strip())
                db.set_setting("wa_numbers", "\n".join(split_list(numbers)))
            if wa_saved:
                st.toast("WhatsApp settings saved")
            if wa_tested:
                show_results(notify_test(db, "WhatsApp"))

        with tab_mail:
            st.caption("Gmail: smtp.gmail.com, port 587, STARTTLS and an App Password. Outlook: "
                       "smtp.office365.com, port 587. Recipients do not see each other.")
            with st.form("mail_form"):
                mail_on = st.checkbox("Send e-mails", value=cfg["email_on"])
                m1, m2, m3 = st.columns([3, 1, 1.4])
                host = m1.text_input("SMTP server", value=db.get_setting("smtp_host", ""))
                port = m2.number_input("Port", 1, 65535, int(db.get_setting("smtp_port", 587)))
                security_options = ["STARTTLS", "SSL", "None"]
                current_security = db.get_setting("smtp_security", "STARTTLS")
                security = m3.selectbox("Security", security_options,
                                        index=security_options.index(current_security)
                                        if current_security in security_options else 0)
                u1, u2 = st.columns(2)
                user = u1.text_input("User name", value=db.get_setting("smtp_user", ""))
                password = u2.text_input("Password", value=db.get_setting("smtp_password", ""), type="password")
                sender = st.text_input("Send from", value=db.get_setting("mail_from", ""))
                recipients = st.text_area("Send to (one per line)", height=130,
                                          value="\n".join(split_list(db.get_setting("mail_to", ""))))
                e_save, e_test = st.columns(2)
                mail_saved = e_save.form_submit_button("Save", **STRETCH)
                mail_tested = e_test.form_submit_button("Send a test", **STRETCH)
            if mail_saved or mail_tested:
                db.set_setting("mail_on", bool(mail_on))
                db.set_setting("smtp_host", host.strip())
                db.set_setting("smtp_port", int(port))
                db.set_setting("smtp_security", security)
                db.set_setting("smtp_user", user.strip())
                db.set_setting("smtp_password", password)
                db.set_setting("mail_from", sender.strip())
                db.set_setting("mail_to", "\n".join(split_list(recipients)))
            if mail_saved:
                st.toast("E-mail settings saved")
            if mail_tested:
                show_results(notify_test(db, "Email"))

    # ============================================================
    # PAGE 10: COMPANY FINANCIALS
    # ============================================================

    elif page == PAGES[9]:
        fin_symbol = ss.get("symbol") if ss.get("symbol") in companies else (next(iter(companies), None))
        if not fin_symbol:
            page_header("Financials", "No companies loaded yet")
            st.stop()
        fin_name = companies.get(fin_symbol, fin_symbol)

        @st.cache_data(ttl=FIN_TTL, show_spinner=False, max_entries=64)
        def load_financials(symbol, name, nonce):
            return get_company_financials(get_db(), symbol, name, force=bool(nonce))

        nonce = ss.get("_fin_nonce", 0)
        with st.spinner(f"Loading financial data of {short_symbol(fin_symbol)} ... (the first load takes a few seconds)"):
            bundle = load_financials(fin_symbol, fin_name, nonce)

        page_header(f"{short_symbol(fin_symbol)} · {bundle['name']}",
                    " · ".join(str(v) for v in (bundle["profile"].get("Sector"), bundle["profile"].get("Industry"),
                                                bundle["profile"].get("Exchange"), bundle["currency"]) if v)
                    or "Pick any company in the list on the left")
        b1, b2, b3 = st.columns([1.2, 1.2, 4])
        if b1.button("⟳ Refresh data", key="fin_refresh", **STRETCH):
            ss["_fin_nonce"] = nonce + 1
            load_financials.clear()
            st.rerun()
        try:
            import io
            buffer = io.BytesIO()
            financials_workbook(bundle, buffer)
            b2.download_button("⬇ Excel", buffer.getvalue(), key="fin_xlsx",
                               file_name=f"{short_symbol(fin_symbol)}_financials_{time.strftime('%Y%m%d')}.xlsx",
                               mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", **STRETCH)
        except Exception:
            b2.caption("Excel export needs: pip install openpyxl")
        b3.caption(f"Sources: {', '.join(bundle['sources']) or 'none found'} · updated {bundle['fetched']}"
                   + ("  ·  " + "; ".join(bundle["notes"]) if bundle["notes"] else ""))

        stats = bundle["stats"]
        rev_table = revenue_table(bundle["annual"], 10)
        cagr = revenue_cagr(rev_table) if len(rev_table) else None

        def pick(*names):
            for n in names:
                if n in stats:
                    return stat_display(n, stats[n])
            return "–"
        m = st.columns(6)
        m[0].metric("Market cap", pick("Market cap"))
        m[1].metric("P/E", pick("P/E", "P/E (TTM)", "P/E (trailing)"))
        m[2].metric("Dividend yield", pick("Dividend yield %"))
        m[3].metric("ROE %", pick("ROE %", "ROE % (TTM)"))
        m[4].metric("Price / book", pick("Price / book"))
        m[5].metric("Revenue CAGR", fmt_pct(cagr) if cagr is not None else "–")

        t_over, t_rev, t_inc, t_bal, t_cash, t_years, t_div, t_hold, t_news = st.tabs([
            "Overview", "💰 Revenue · 10 years", "Income statement", "Balance sheet", "Cash flow",
            "All years", "Dividends", "Holders & analysts", "News"])

        def table_or_note(frame, note="No data available for this company."):
            if frame is None or getattr(frame, "empty", True):
                st.info(note)
            else:
                st.dataframe(frame, **STRETCH)

        with t_over:
            left, right = st.columns([1.2, 1])
            with left:
                st.markdown("**Key figures**")
                table_or_note(pd.DataFrame(
                    {"Value": [stat_display(k, v) for k, v in stats.items()]}, index=list(stats)) if stats else None)
            with right:
                st.markdown("**Profile**")
                prof = {k: str(v) for k, v in bundle["profile"].items() if v not in ("", None)}
                table_or_note(pd.DataFrame({"Value": list(prof.values())}, index=list(prof)) if prof else None)
            if bundle["summary"]:
                st.markdown("**About the company**")
                st.write(bundle["summary"])

        with t_rev:
            if rev_table.empty:
                st.info("No revenue history found for this company.")
            else:
                years = len(rev_table)
                st.markdown(
                    f"**{years} fiscal years** ({int(rev_table['Year'].iloc[0])}–{int(rev_table['Year'].iloc[-1])}) · "
                    f"latest revenue **{fmt_big(rev_table['Revenue'].iloc[-1])} {bundle['currency']}**"
                    + (f" · {years}-year CAGR **{fmt_pct(cagr)}**" if cagr is not None else ""))
                if years < 10:
                    st.warning(f"Only {years} fiscal years are available from the data sources for this company.")
                fig = go.Figure()
                fig.add_bar(x=rev_table["Year"].astype(int).astype(str), y=rev_table["Revenue"], name="Revenue",
                            marker_color="#2563eb", text=[fmt_big(v, 1) for v in rev_table["Revenue"]],
                            textposition="outside", offsetgroup=1)
                fig.add_bar(x=rev_table["Year"].astype(int).astype(str), y=rev_table["Net income"], name="Net income",
                            marker_color="#16a34a", offsetgroup=2)
                fig.add_scatter(x=rev_table["Year"].astype(int).astype(str), y=rev_table["YoY %"], name="Revenue growth %",
                                mode="lines+markers", line=dict(color="#f59e0b", width=3), yaxis="y2")
                fig.update_layout(
                    height=470, barmode="group", plot_bgcolor="white", paper_bgcolor="white",
                    font=dict(family="Inter, Segoe UI, sans-serif", size=12, color="#0f172a"),
                    title=dict(text=f"Total revenue — last {years} fiscal years ({bundle['currency']})", font=dict(size=17)),
                    yaxis=dict(title="", gridcolor="#e8edf5"), legend=dict(orientation="h", y=1.12),
                    yaxis2=dict(overlaying="y", side="right", ticksuffix="%", showgrid=False),
                    margin=dict(t=90, b=40))
                fig.update_xaxes(type="category")
                st.plotly_chart(fig, **STRETCH, key=f"fin_rev_{fin_symbol}")
                shown = pd.DataFrame({
                    "Fiscal year": rev_table["Year"].astype(int).astype(str),
                    "Revenue": [fmt_big(v) for v in rev_table["Revenue"]],
                    "Growth": [fmt_pct(v) for v in rev_table["YoY %"]],
                    "Net income": [fmt_big(v) for v in rev_table["Net income"]],
                    "Net margin": [fmt_pct(v).replace("+", "") for v in rev_table["Net margin %"]],
                }).iloc[::-1]
                st.dataframe(shown, hide_index=True, **STRETCH)

        for tab, annual_key, quarterly_key in (
            (t_inc, "income_annual", "income_quarterly"), (t_bal, "balance_annual", "balance_quarterly"),
            (t_cash, "cashflow_annual", "cashflow_quarterly"),
        ):
            with tab:
                period = st.radio("Period", ["Annual", "Quarterly"], horizontal=True, key=f"fin_period_{annual_key}")
                data = bundle["yahoo"].get(annual_key if period == "Annual" else quarterly_key)
                table_or_note(statement_display(data) if data is not None and not data.empty else None)
                st.caption(f"Source: Yahoo Finance · amounts in {bundle['currency'] or 'reporting currency'}")

        with t_years:
            st.caption("Every fiscal year found, newest first · " + ", ".join(bundle["sources"]))
            table_or_note(annual_display(bundle["annual"]) if not bundle["annual"].dropna(how="all").empty else None)

        with t_div:
            d1, d2 = st.columns(2)
            with d1:
                st.markdown("**Dividend per share by fiscal year**")
                dps = bundle["annual"]["Dividend per share"].dropna().sort_index(ascending=False)
                table_or_note(pd.DataFrame({"Dividend per share": [f"{v:,.2f}" for v in dps]},
                                           index=[str(int(y)) for y in dps.index]) if len(dps) else None)
            with d2:
                st.markdown("**Payments (Yahoo Finance)**")
                dividends = bundle["yahoo"].get("dividends")
                table_or_note(pd.DataFrame({"Amount": [f"{v:,.4f}" for v in dividends.iloc[::-1]]},
                                           index=[pd.Timestamp(i).strftime("%Y-%m-%d") for i in dividends.index[::-1]])
                              if dividends is not None and len(dividends) else None)
            splits = bundle["yahoo"].get("splits")
            if splits is not None and len(splits):
                st.markdown("**Stock splits:** " + ", ".join(
                    f"{pd.Timestamp(i).strftime('%Y-%m-%d')} ({v:g}:1)" for i, v in zip(splits.index, splits)))

        with t_hold:
            for title, key in (("Major holders", "major_holders"), ("Top institutional holders", "institutional_holders"),
                               ("Analyst recommendations", "recommendations")):
                st.markdown(f"**{title}**")
                data = bundle["yahoo"].get(key)
                table_or_note(data.astype(object).where(data.notna(), "") if data is not None and not data.empty else None)

        with t_news:
            items = news_items(bundle)
            if not items:
                st.info("No news found.")
            for item in items:
                line = f"**{item['title']}**"
                meta = " · ".join(x for x in (item["publisher"], item["date"]) if x)
                st.markdown((f"[{line}]({item['link']})" if item["link"] else line) + (f"  \n{meta}" if meta else ""))

    live_poll = state.get("running") and (
        state.get("busy")
        or (age is not None and age < 3 * state.get("interval", 300))
        or is_open
    )
    if live_poll and not read_job("train") and not read_job("export"):
        time.sleep(2)
        st.rerun()


# ============================================================
# 5. ENTRY POINT
# ============================================================

def _running_in_streamlit():
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx
        return get_script_run_ctx() is not None
    except Exception:
        return False


def main():
    if _running_in_streamlit():
        run_streamlit()
    elif "--updater" in sys.argv[1:]:
        run_updater()
    else:
        run_tkinter()


if __name__ == "__main__":
    main()