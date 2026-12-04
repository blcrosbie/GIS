#!/usr/bin/env python3
"""
Fetch the non-TIGER reference datasets a national geographic layer needs and
publish them to the lake as typed Parquet.

  gazetteer  Census Gazetteer: one row per geography with land/water area and
             internal point (zcta, place, county, tract, ua, cbsa, cousub)
  rel        2020 ZCTA relationship files: ZCTA x tract / county / place / cousub
             with the land area of each part, for apportioning ZIP data
  ruca       USDA ERS 2020 Rural-Urban Commuting Area codes, tract and ZIP level
  lodes      LEHD LODES8 workplace (WAC) and residence (RAC) job counts by block,
             plus the block crosswalk; OD (commute flows) with --od
  pl         2020 Census PL 94-171 block counts from the Census Data API, one
             call per county: P1_001N (people) and H1_001N (housing units) for
             every block in the 50 states, DC and Puerto Rico (needs CENSUS_API_KEY)

Lake layout (see warehouse/lake_targets.py):

  curated/reference/gazetteer/layer=<zcta|place|...>/year=<Y>/part-0.parquet
  curated/reference/rel2020/pair=<zcta520_tract20|...>/part-0.parquet
  curated/reference/ruca/vintage=2020/level=<tract|zip>/part-0.parquet
  curated/reference/lodes/kind=<wac|rac|od|xwalk>/year=<Y>/state=<st>/part-0.parquet
  curated/reference/dec2020_pl/state=<st>/part-0.parquet
    geoid (15-digit block GEOID), pop, hu; sorted by geoid. A state is only
    written when its blocks add up exactly to the API's state totals and no
    block repeats.

Raw downloads sit in local staging only and are deleted after the run (--keep
keeps them). They are never uploaded: the publishers serve them for free, so
only the typed Parquet goes to the lake. --out writes the Parquet under a
local directory (same keys) instead of publishing.

ID columns (anything named like FIPS / GEOID / CODE / ZIP / geocode) are always
read as text, so leading zeros survive. FCC stations and broadcast contours
are built by fcc_to_lake.py (FCC query lists + the geo.fcc.gov contour API;
the bulk contour zips on fcc.gov refuse scripted clients).

Usage:
  python get_reference_data.py gazetteer --year 2025
  python get_reference_data.py rel ruca
  python get_reference_data.py lodes --lodes-year 2022 [--states ca,co] [--od]
  python get_reference_data.py pl [--states de,ri] [--out ./pl_test]
  python get_reference_data.py all --year 2025 --dry-run
"""

import argparse
import csv
import gzip
import logging
import os
import re
import shutil
import sys
import tempfile
import time
import zipfile

import duckdb
import requests

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "warehouse"))
import lake_targets  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("reference")

UA = {"User-Agent": "GeoDataAnalytics-reference-fetch/1.0"}
GAZ = "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/{y}_Gazetteer/{y}_Gaz_{layer}_national.zip"
GAZ_LAYERS = ["zcta", "place", "counties", "tracts", "ua", "cbsa", "cousubs"]
REL = "https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_{pair}_natl.txt"
REL_PAIRS = ["zcta520_tract20", "zcta520_county20", "zcta520_place20", "zcta520_cousub20"]
RUCA = {
    "tract": "https://www.ers.usda.gov/media/5443/2020-rural-urban-commuting-area-codes-census-tracts.csv",
    "zip": "https://www.ers.usda.gov/media/5444/2020-rural-urban-commuting-area-codes-zip-codes.csv",
}
LODES = "https://lehd.ces.census.gov/data/lodes/LODES8/{st}/{path}"
STATES = ("al ak az ar ca co ct de dc fl ga hi id il in ia ks ky la me md ma mi mn ms mo mt ne "
          "nv nh nj nm ny nc nd oh ok or pa ri sc sd tn tx ut vt va wa wv wi wy").split()
# USPS code -> FIPS for the 50 states, DC and Puerto Rico: the areas the 2020
# PL 94-171 file and the TIGER TABBLOCK20 blocks used here cover.
STATE_FIPS = {
    "al": "01", "ak": "02", "az": "04", "ar": "05", "ca": "06", "co": "08", "ct": "09", "de": "10",
    "dc": "11", "fl": "12", "ga": "13", "hi": "15", "id": "16", "il": "17", "in": "18", "ia": "19",
    "ks": "20", "ky": "21", "la": "22", "me": "23", "md": "24", "ma": "25", "mi": "26", "mn": "27",
    "ms": "28", "mo": "29", "mt": "30", "ne": "31", "nv": "32", "nh": "33", "nj": "34", "nm": "35",
    "ny": "36", "nc": "37", "nd": "38", "oh": "39", "ok": "40", "or": "41", "pa": "42", "ri": "44",
    "sc": "45", "sd": "46", "tn": "47", "tx": "48", "ut": "49", "vt": "50", "va": "51", "wa": "53",
    "wv": "54", "wi": "55", "wy": "56", "pr": "72",
}
PL_API = "https://api.census.gov/data/2020/dec/pl"

ID_COL = re.compile(r"(fips|geoid|code|zip|geocode|^oid|ce\d*$|_ce|cbsafp|statefp|countyfp)", re.I)


class Publisher:
    def __init__(self, staging: str, dry_run: bool, out: str | None = None):
        self.staging, self.dry, self.out = staging, dry_run, out and os.path.abspath(out)
        self.lake = [] if dry_run or out else lake_targets.load_targets()
        self.con = duckdb.connect()

    def local(self, key: str) -> str:
        """Where the Parquet for a lake key is built: under --out, else in staging."""
        path = os.path.join(self.out or os.path.join(self.staging, "lake"), key.replace("/", os.sep))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        return path

    def ship(self, path: str, key: str) -> None:
        """Publish a built file and drop it from staging; with --out, leave it there."""
        if self.out:
            log.info("wrote %s (local only)", path)
            return
        lake_targets.publish(path, key, self.lake)
        os.remove(path)

    def fetch(self, url: str, raw_key: str) -> str | None:
        local = os.path.join(self.staging, "raw", raw_key.replace("/", os.sep))
        if self.dry:
            log.info("would fetch %s", url)
            return None
        if not os.path.exists(local):
            os.makedirs(os.path.dirname(local), exist_ok=True)
            for attempt in range(4):
                try:
                    with requests.get(url, headers=UA, stream=True, timeout=120) as r:
                        if r.status_code == 404:
                            log.warning("404 %s (not published?), skipped", url)
                            return None
                        r.raise_for_status()
                        # census.gov serves some .txt with Content-Encoding: gzip;
                        # r.raw skips that decoding unless asked.
                        r.raw.decode_content = True
                        with open(local + ".tmp", "wb") as f:
                            shutil.copyfileobj(r.raw, f, 8 << 20)
                    os.replace(local + ".tmp", local)
                    break
                except requests.RequestException as e:
                    if attempt == 3:
                        raise
                    log.warning("retry %s (%s)", url, e)
                    time.sleep(10 * (attempt + 1))
        return local

    def to_lake(self, text_path: str, key: str) -> None:
        """Delimited text -> zstd Parquet with ID-like columns forced to VARCHAR.
        The delimiter is read off the header: the Gazetteer moved from tab to
        pipe in 2025, the relationship files are pipe, RUCA and LODES comma."""
        with open(text_path, encoding="utf-8-sig", errors="replace") as f:
            first = f.readline()
        delim = max(("|", "\t", ","), key=first.count)
        header = next(csv.reader([first], delimiter=delim))
        names = [h.strip() for h in header]
        q = lambda v: "'" + v.replace("'", "''") + "'"
        # A struct literal: the Python binding turns a dict parameter into a MAP or
        # STRUCT depending on its shape, and read_csv only accepts the struct.
        types = ", ".join(f"{q(n)}: 'VARCHAR'" for n in names if ID_COL.search(n))
        out = self.local(key)
        try:  # USDA ships Latin-1 ("Doña Ana"); Census ships UTF-8 with a BOM
            with open(text_path, encoding="utf-8-sig") as f:
                for _ in f:
                    pass
            enc = "utf-8"
        except UnicodeDecodeError:
            enc = "latin-1"
        self.con.execute(
            "COPY (SELECT * FROM read_csv(?, delim = ?, header = true, names = ?, "
            + (f"types = {{{types}}}, " if types else "")
            + f"encoding = '{enc}', "
            + "      quote = '\"', sample_size = -1, strict_mode = false)) "
            f"TO {q(out)} (FORMAT parquet, COMPRESSION zstd)",
            [text_path, delim, names],
        )
        n = self.con.execute("SELECT count(*) FROM read_parquet(?)", [out]).fetchone()[0]
        self.ship(out, key)
        log.info("%s: %d rows", key, n)


def unzip_one(path: str) -> str:
    with zipfile.ZipFile(path) as z:
        member = next(m for m in z.namelist() if m.lower().endswith((".txt", ".csv")))
        out = os.path.join(os.path.dirname(path), os.path.basename(member))
        with z.open(member) as src, open(out, "wb") as dst:
            shutil.copyfileobj(src, dst)
    return out


def gunzip(path: str) -> str:
    out = path[:-3]
    with gzip.open(path, "rb") as src, open(out, "wb") as dst:
        shutil.copyfileobj(src, dst)
    return out


def run_gazetteer(pub: Publisher, year: int) -> None:
    for layer in GAZ_LAYERS:
        z = pub.fetch(GAZ.format(y=year, layer=layer), f"gazetteer/{year}/{year}_Gaz_{layer}_national.zip")
        if z:
            pub.to_lake(unzip_one(z), f"curated/reference/gazetteer/layer={layer}/year={year}/part-0.parquet")


def run_rel(pub: Publisher) -> None:
    for pair in REL_PAIRS:
        t = pub.fetch(REL.format(pair=pair), f"rel2020/tab20_{pair}_natl.txt")
        if t:
            pub.to_lake(t, f"curated/reference/rel2020/pair={pair}/part-0.parquet")


def run_ruca(pub: Publisher) -> None:
    for level, url in RUCA.items():
        t = pub.fetch(url, f"ruca/2020/{os.path.basename(url)}")
        if t:
            pub.to_lake(t, f"curated/reference/ruca/vintage=2020/level={level}/part-0.parquet")


def run_lodes(pub: Publisher, year: int, states: list[str], od: bool) -> None:
    for st in states:
        paths = {
            "wac": f"wac/{st}_wac_S000_JT00_{year}.csv.gz",
            "rac": f"rac/{st}_rac_S000_JT00_{year}.csv.gz",
            "xwalk": f"{st}_xwalk.csv.gz",
        }
        if od:
            paths["od"] = f"od/{st}_od_main_JT00_{year}.csv.gz"
        for kind, path in paths.items():
            gz = pub.fetch(LODES.format(st=st, path=path), f"lodes/LODES8/{st}/{path}")
            if gz:
                yr = "all" if kind == "xwalk" else year
                pub.to_lake(gunzip(gz), f"curated/reference/lodes/kind={kind}/year={yr}/state={st}/part-0.parquet")


def census_api(session: requests.Session, params: dict) -> list[dict]:
    """One Census Data API call -> rows as dicts (header row = keys), with retries."""
    p = dict(params)
    if os.getenv("CENSUS_API_KEY"):
        p["key"] = os.environ["CENSUS_API_KEY"]
    for attempt in range(6):
        try:
            r = session.get(PL_API, params=p, timeout=300, allow_redirects=False)
        except requests.RequestException as e:
            log.warning("retry %s (%s)", params, type(e).__name__)
            time.sleep(5 * (attempt + 1))
            continue
        if r.status_code == 302:  # the API redirects to a key page when the key is missing or bad
            sys.exit("Census API refused the key: set a valid CENSUS_API_KEY "
                     "(free, https://api.census.gov/data/key_signup.html)")
        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(5 * (attempt + 1))
            continue
        if r.status_code != 200:
            raise RuntimeError(f"{r.status_code} {params}: {r.text[:300]}")
        head, *rows = r.json()
        return [dict(zip(head, row)) for row in rows]
    raise RuntimeError(f"gave up on {params}")


def run_pl(pub: Publisher, states: list[str]) -> None:
    """Block people and housing units per state, one API call per county,
    checked against the API's state totals before anything is written."""
    from concurrent.futures import ThreadPoolExecutor
    s = requests.Session()
    s.headers.update(UA)
    for st in states:
        fips = STATE_FIPS[st]
        key = f"curated/reference/dec2020_pl/state={st}/part-0.parquet"
        if pub.dry:
            log.info("would fetch %s blocks for state %s -> %s", PL_API, fips, key)
            continue
        t0 = time.time()
        total = census_api(s, {"get": "P1_001N,H1_001N", "for": f"state:{fips}"})[0]
        counties = [r["county"] for r in census_api(s, {"get": "NAME", "for": "county:*", "in": f"state:{fips}"})]
        with ThreadPoolExecutor(8) as ex:
            parts = list(ex.map(lambda c: census_api(s, {"get": "P1_001N,H1_001N", "for": "block:*",
                                                         "in": [f"state:{fips}", f"county:{c}"]}), counties))
        raw = os.path.join(pub.staging, "raw", "dec2020_pl", f"{st}.csv")
        os.makedirs(os.path.dirname(raw), exist_ok=True)
        with open(raw, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["geoid", "pop", "hu"])
            for part in parts:
                for r in part:
                    w.writerow([r["state"] + r["county"] + r["tract"] + r["block"], r["P1_001N"], r["H1_001N"]])
        con = pub.con
        con.execute("CREATE OR REPLACE TEMP TABLE pl AS SELECT * FROM read_csv(?, header = true, "
                    "columns = {'geoid': 'VARCHAR', 'pop': 'BIGINT', 'hu': 'BIGINT'})", [raw])
        n, n_ids, pop, hu, bad_ids = con.execute(
            f"SELECT count(*), count(DISTINCT geoid), sum(pop), sum(hu), "
            f"count(*) FILTER (WHERE length(geoid) <> 15 OR NOT starts_with(geoid, '{fips}')) FROM pl").fetchone()
        problems = []
        if n != n_ids:
            problems.append(f"{n - n_ids} duplicate block GEOIDs")
        if bad_ids:
            problems.append(f"{bad_ids} GEOIDs that are not 15-digit blocks of state {fips}")
        if (pop, hu) != (int(total["P1_001N"]), int(total["H1_001N"])):
            problems.append(f"blocks sum to pop {pop}, hu {hu}; the state total is "
                            f"pop {total['P1_001N']}, hu {total['H1_001N']}")
        if problems:
            sys.exit(f"{st}: {'; '.join(problems)}. Nothing written.")
        out = pub.local(key)
        con.execute(f"COPY (SELECT * FROM pl ORDER BY geoid) TO '{out}' (FORMAT parquet, COMPRESSION zstd)")
        pub.ship(out, key)
        log.info("%s: %d blocks in %d counties, pop %d = state total, hu %d = state total (%.0fs)",
                 key, n, len(counties), pop, hu, time.time() - t0)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("datasets", nargs="+", choices=["gazetteer", "rel", "ruca", "lodes", "pl", "all"])
    ap.add_argument("--year", type=int, default=2025, help="Gazetteer vintage")
    ap.add_argument("--lodes-year", type=int, default=2022, help="LODES job year (lags ~3 years)")
    ap.add_argument("--states", help="LODES / PL states, e.g. ca,co (default: all; PL adds pr)")
    ap.add_argument("--od", action="store_true", help="LODES: also fetch origin-destination flows (large)")
    ap.add_argument("--staging", default=os.getenv("LAKE_STAGING") or tempfile.gettempdir())
    ap.add_argument("--keep", action="store_true", help="keep raw downloads in staging")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--out", help="write the Parquet under this directory (same keys) instead of publishing")
    a = ap.parse_args(argv)

    want = set(a.datasets)
    if "all" in want:
        want = {"gazetteer", "rel", "ruca", "lodes", "pl"}
    picked = [s.strip().lower() for s in a.states.split(",") if s.strip()] if a.states else None
    unknown = set(picked or []) - set(STATE_FIPS)
    if unknown:
        ap.error(f"unknown state(s) {sorted(unknown)}")
    staging = os.path.join(a.staging, "reference")
    pub = Publisher(staging, a.dry_run, a.out)
    if "gazetteer" in want:
        run_gazetteer(pub, a.year)
    if "rel" in want:
        run_rel(pub)
    if "ruca" in want:
        run_ruca(pub)
    if "lodes" in want:
        run_lodes(pub, a.lodes_year, picked or STATES, a.od)
    if "pl" in want:
        run_pl(pub, picked or list(STATE_FIPS))
    if not a.keep and not a.dry_run:
        shutil.rmtree(os.path.join(staging, "raw"), ignore_errors=True)


if __name__ == "__main__":
    main()
