#!/usr/bin/env python3
"""
Population weights from 2020 census blocks to H3 cells, for areal
interpolation in the browser. For every 2020 block group and tract, they say
how its people, housing units and land are spread over H3 cells at
resolutions 3 to 9. GeoAgent can then color hexes with any tract or block-group
field (ACS, urbanicity shares, LODES):

    count(cell)  = sum over geoids of count(geoid) * w_pop      (people-based counts)
    share(cell)  = sum(share(geoid) * pop) / sum(pop)           (rates, medians: weight by pop)

Reads   curated/boundaries/boundary_type=TABBLOCK20/year=2020/state=<st>/part-0.parquet  (tiger_to_lake.py)
        curated/reference/dec2020_pl/state=<st>/part-0.parquet                           (get_reference_data.py pl)
        curated/reference/lodes/kind=<wac|rac>/year=<Y>/state=<st>/part-0.parquet         (lodes)
        curated/derived/lodes/year=<Y>/level=tract/part-0.parquet                         (lodes check)
Writes  curated/derived/h3_weights/vintage=2020/res=<3..9>/state=<st>/part-0.parquet      (weights)
          h3        the cell at that resolution (lowercase hex string, as h3_h3_to_string)
          level     'BG' or 'TRACT', so a field can be used at whichever level it exists
          geoid     2020 block group (12 digits) or tract (11)
          pop, hu   2020 people and housing units of the geoid in this cell
          land_m2   land area of the geoid in this cell, square meters
          w_pop     pop / the geoid's people (NULL when the geoid has nobody)
          w_hu      hu / the geoid's housing units (NULL when it has none)
          w_area    land_m2 / the geoid's land (the fallback when pop is 0). A few
                    water block groups have residents but no land (5 in NY, 1 in
                    SC); theirs is an even split over their cells, so w_area
                    always sums to 1
        sorted by h3, level, geoid. In a state whose res-9 file comes out over
        --split-mb (50 MB), res 8 and 9 are written per county instead:
          .../res=<8|9>/state=<st>/county=<5-digit>/part-0.parquet
        curated/derived/h3_weights/vintage=2020/manifest.json lists every file
        (res, state, county, path, bytes), so a browser needn't list the bucket.

        curated/derived/lodes/year=<Y>/level=h3_r<3..9>/state=<st>/part-0.parquet  (lodes)
          the columns of level=tract (jobs, jobs_earn_*, cns01..cns20, workers,
          jobs_per_worker, lodes_year), with geoid = the H3 cell. LODES counts
          are by block already, so they go straight to cells, without weights.
          States follow lodes_rollup_to_lake.py: Michigan's latest year is 2021,
          and Alaska and Puerto Rico have no LODES files.

Blocks to res-9 cells (both steps):
  - A block with less land than two res-9 cells (ALAND20 < 2 x 105,333 m2,
    about 0.21 km2) goes wholly to the cell of its Census internal point.
  - A bigger block is filled with the res-9 cells whose centers fall inside its
    polygon (H3 polygon-to-cells, center containment; multipolygons are split
    into polygons first), or gets its internal-point cell when none do. Its
    people, housing units, land, jobs and workers are split evenly over those
    cells.
  Land is the Census ALAND20 (Census computes it in an equal-area projection),
  so no reprojection is needed. TIGER block polygons include any water inside
  them. Big water bodies are separate blocks with ALAND20 = 0, which fall under
  the internal-point rule.
Each (res-9 cell, block group) piece rolls up to coarser cells with
h3_cell_to_parent, and tract rows are sums of their block groups. A cell that
crosses a state line appears in each state's file with that state's geoids, so
a reader sums duplicates. Rows with no people, no housing units and no land are
left out.

Checks per state; a failure stops the run before that state is written:
  - every block has a PL record, and every PL record has a block;
  - res-9 people and housing units equal the PL block sums (to 1e-6; the
    integer PL sums were checked against the API state totals when fetched);
  - res-9 land is within 0.5% of the blocks' ALAND20;
  - every cell center lies inside the state's block bounding box (+0.01 deg);
  - at every resolution, each geoid's w_pop sums to 1 (+-1e-6) when it has
    people, its w_hu when it has housing units, and its w_area always;
  - lodes: at every resolution, each state's jobs and workers equal its
    level=tract totals (+-1e-6 relative).
Rows and file size are logged for every (res, state).

Usage:
  python h3_weights_to_lake.py weights lodes --states de --src ./h3_test --out ./h3_test
  python h3_weights_to_lake.py weights lodes                 # every state, published
  python h3_weights_to_lake.py manifest                      # rebuild manifest.json only
--src DIR reads inputs from DIR/<key> when present (an --out tree from
tiger_to_lake.py / get_reference_data.py), else from the lake.
"""

import argparse
import json
import logging
import os
import shutil
import sys
import tempfile
import time

import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "warehouse"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lake_targets  # noqa: E402
from get_reference_data import STATE_FIPS  # noqa: E402
from lodes_rollup_to_lake import COLS as LODES_COLS, latest  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("h3-weights")

RES = range(9, 2, -1)            # 9 first: its size decides the county split
SMALL_M2 = 2 * 105332.513        # two average res-9 cells, h3_get_hexagon_area_avg(9, 'm^2')
BBOX_TOL = 0.01                  # degrees of slack for internal-point cells at a state edge
EPS = 1e-6
WEIGHTS = "curated/derived/h3_weights/vintage=2020"
BLOCKS = "curated/boundaries/boundary_type=TABBLOCK20/year=2020/state={st}/part-0.parquet"
PL = "curated/reference/dec2020_pl/state={st}/part-0.parquet"


class Run:
    def __init__(self, a):
        self.a = a
        self.targets = lake_targets.load_targets()
        self.root = os.path.abspath(a.out) if a.out else os.path.join(a.staging, "h3-weights", "lake")
        self.con = duckdb.connect()
        for ext in ("httpfs", "spatial"):
            self.con.install_extension(ext)
            self.con.load_extension(ext)
        self.con.execute("INSTALL h3 FROM community")
        self.con.execute("LOAD h3")
        tmp = os.path.join(a.staging, "h3-weights", "duckdb_tmp")
        os.makedirs(tmp, exist_ok=True)
        self.con.execute(f"SET temp_directory = '{tmp}'")
        self.con.execute(f"SET memory_limit = '{a.memory_limit}'")  # spills to temp_directory past this
        self.con.execute("SET preserve_insertion_order = true")
        lake_targets.register_duckdb(self.con, self.targets)
        self.failed = []
        self.sizes = []      # (step, res, state, rows, bytes, files) for the summary
        self.wac = self.rac = []
        self.tract = {}

    def src(self, key: str) -> str:
        if self.a.src:
            local = os.path.join(os.path.abspath(self.a.src), key.replace("/", os.sep))
            if os.path.exists(local):
                return local.replace("\\", "/")
        return self.targets[0].url(key)

    def local(self, key: str) -> str:
        path = os.path.join(self.root, key.replace("/", os.sep))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        return path

    def q(self, sql: str, params=None):
        return self.con.execute(sql, params or []).fetchall()

    def fail(self, st: str, msg: str):
        log.error("%s: check failed: %s", st, msg)
        self.failed.append(f"{st}: {msg}")

    # ---- blocks -> res-9 cells ---------------------------------------------------
    def load_blocks(self, st: str) -> bool:
        b, p = self.src(BLOCKS.format(st=st)), self.src(PL.format(st=st))
        con = self.con
        con.execute(f"""
        CREATE OR REPLACE TEMP TABLE blk AS
        SELECT b.geoid AS block, b.ALAND20 AS aland, b.AWATER20 AS awater,
               b.INTPTLAT20 AS lat, b.INTPTLON20 AS lon, b.xmin, b.ymin, b.xmax, b.ymax,
               b.geometry, p.pop, p.hu
        FROM read_parquet('{b}', hive_partitioning = false) b
        JOIN read_parquet('{p}', hive_partitioning = false) p USING (geoid)""")
        n_b, n_p = (self.q(f"SELECT count(*) FROM read_parquet('{f}', hive_partitioning = false)")[0][0]
                    for f in (b, p))
        n = self.q("SELECT count(*) FROM blk")[0][0]
        if not (n_b == n_p == n):
            self.fail(st, f"{n_b} blocks, {n_p} PL records, {n} matched")
            return False
        con.execute(f"""
        CREATE OR REPLACE TEMP TABLE bc AS
        WITH parts AS (
          SELECT block, d.geom AS part
          FROM (SELECT block, unnest(ST_Dump(geometry)) AS d FROM blk WHERE aland >= {SMALL_M2})
          WHERE ST_GeometryType(d.geom) = 'POLYGON'),
        filled AS (
          SELECT DISTINCT block, h3 FROM (
            SELECT block, unnest(h3_polygon_wkb_to_cells(ST_AsWKB(part), 9)) AS h3 FROM parts)),
        cells AS (
          SELECT block, h3 FROM filled
          UNION ALL
          SELECT b.block, h3_latlng_to_cell(b.lat, b.lon, 9) FROM blk b
          WHERE b.aland < {SMALL_M2} OR NOT EXISTS (SELECT 1 FROM filled f WHERE f.block = b.block))
        SELECT block, h3, 1.0 / count(*) OVER (PARTITION BY block) AS frac FROM cells""")
        return True

    def cells_check(self, st: str) -> None:
        con = self.con
        con.execute("""
        CREATE OR REPLACE TEMP TABLE p9 AS
        SELECT c.h3, left(c.block, 12) AS bg, sum(b.pop * c.frac) AS pop, sum(b.hu * c.frac) AS hu,
               sum(b.aland * c.frac) AS land_m2
        FROM bc c JOIN blk b USING (block) GROUP BY 1, 2""")
        con.execute("""
        CREATE OR REPLACE TEMP TABLE tot AS
        SELECT 'BG' AS level, left(block, 12) AS geoid, sum(pop)::DOUBLE AS pop, sum(hu)::DOUBLE AS hu,
               sum(aland)::DOUBLE AS land FROM blk GROUP BY 2
        UNION ALL
        SELECT 'TRACT', left(block, 11), sum(pop)::DOUBLE, sum(hu)::DOUBLE, sum(aland)::DOUBLE FROM blk GROUP BY 2""")
        (pop, hu, land, n_blk, n_big, n_fill, wet_pop), = self.q(f"""
            SELECT sum(pop), sum(hu), sum(aland), count(*), count(*) FILTER (WHERE aland >= {SMALL_M2}),
                   (SELECT count(*) FROM bc WHERE frac < 1),
                   sum(pop) FILTER (WHERE aland >= {SMALL_M2} AND awater > aland) FROM blk""")
        (cpop, chu, cland, n_cells, n_pieces), = self.q(
            "SELECT sum(pop), sum(hu), sum(land_m2), count(DISTINCT h3), count(*) FROM p9")
        if abs(cpop - pop) > EPS * max(pop, 1) or abs(chu - hu) > EPS * max(hu, 1):
            self.fail(st, f"res-9 pop {cpop} / hu {chu} != PL {pop} / {hu}")
        if abs(cland - land) > 0.005 * land:
            self.fail(st, f"res-9 land {cland:.0f} m2 is not within 0.5% of ALAND20 {land}")
        (outside,), = self.q(f"""
            WITH bb AS (SELECT min(xmin) x0, min(ymin) y0, max(xmax) x1, max(ymax) y1 FROM blk)
            SELECT count(*) FROM (SELECT DISTINCT h3 FROM bc) c, bb
            WHERE h3_cell_to_lng(h3) NOT BETWEEN x0 - {BBOX_TOL} AND x1 + {BBOX_TOL}
               OR h3_cell_to_lat(h3) NOT BETWEEN y0 - {BBOX_TOL} AND y1 + {BBOX_TOL}""")
        if outside:
            self.fail(st, f"{outside} res-9 cells outside the state's bounding box")
        log.info("%s: %d blocks (%d filled with cells, %d block-cell pieces), %d res-9 cells, "
                 "%d (cell, BG) pieces; pop %d hu %d land %.1f km2 match PL/ALAND20; "
                 "%d people in filled blocks with more water than land", st, n_blk, n_big, n_fill,
                 n_cells, n_pieces, pop, hu, land / 1e6, wet_pop or 0)

    # ---- weights -------------------------------------------------------------------
    def weights(self, st: str, r: int) -> None:
        cell = "h3" if r == 9 else f"h3_cell_to_parent(h3, {r})"
        self.con.execute(f"""
        CREATE OR REPLACE TEMP TABLE w AS
        WITH p AS (SELECT {cell} AS c, bg, sum(pop) AS pop, sum(hu) AS hu, sum(land_m2) AS land
                   FROM p9 GROUP BY 1, 2),
        lv AS (SELECT c, 'BG' AS level, bg AS geoid, pop, hu, land FROM p
               UNION ALL
               SELECT c, 'TRACT', left(bg, 11), sum(pop), sum(hu), sum(land) FROM p GROUP BY c, left(bg, 11))
        SELECT h3_h3_to_string(lv.c) AS h3, level, geoid, lv.pop, lv.hu, lv.land AS land_m2,
               lv.pop / nullif(t.pop, 0) AS w_pop, lv.hu / nullif(t.hu, 0) AS w_hu,
               CASE WHEN t.land > 0 THEN lv.land / t.land
                    ELSE 1.0 / count(*) OVER (PARTITION BY level, geoid) END AS w_area
        FROM lv JOIN tot t USING (level, geoid)
        WHERE lv.pop > 0 OR lv.hu > 0 OR lv.land > 0
        ORDER BY h3, level, geoid""")
        bad = self.q(f"""
            SELECT level, geoid, sum(w_pop), sum(w_hu), sum(w_area), any_value(t.pop), any_value(t.land)
            FROM w JOIN tot t USING (level, geoid) GROUP BY level, geoid
            HAVING (any_value(t.pop) > 0 AND abs(sum(w_pop) - 1) > {EPS})
                OR (any_value(t.hu) > 0 AND abs(sum(w_hu) - 1) > {EPS})
                OR abs(sum(w_area) - 1) > {EPS}
            LIMIT 5""")
        if bad:
            self.fail(st, f"res {r}: weights don't sum to 1, e.g. {bad}")
        if r == 9:
            dry = self.q("SELECT count(DISTINCT (level, geoid)), sum(w.pop) FROM w JOIN tot t USING (level, geoid) "
                         "WHERE t.land = 0")[0]
            if dry[0]:
                log.info("%s: %d geoids have people but no land (%d people, water block groups); "
                         "their w_area is an even split over their cells", st, dry[0], dry[1] or 0)

    def write_weights(self, st: str, r: int, split: bool) -> tuple[list[tuple[str, str]], int, int]:
        """Write table w; returns ([(local, key)], rows, bytes)."""
        rows = self.q("SELECT count(*) FROM w")[0][0]
        opts = "(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 50000)"
        if not split:
            key = f"{WEIGHTS}/res={r}/state={st}/part-0.parquet"
            path = self.local(key)
            self.con.execute(f"COPY w TO '{path}' {opts}")
            return [(path, key)], rows, os.path.getsize(path)
        files = []
        for (county,) in self.q("SELECT DISTINCT left(geoid, 5) FROM w ORDER BY 1"):
            key = f"{WEIGHTS}/res={r}/state={st}/county={county}/part-0.parquet"
            path = self.local(key)
            self.con.execute(f"COPY (SELECT * FROM w WHERE left(geoid, 5) = '{county}' "
                             f"ORDER BY h3, level, geoid) TO '{path}' {opts}")
            files.append((path, key))
        return files, rows, sum(os.path.getsize(p) for p, _ in files)

    def run_weights(self, st: str) -> list[tuple[str, str]]:
        out, split = [], False
        state_dir = os.path.join(self.root, WEIGHTS.replace("/", os.sep))
        for r in RES:
            self.weights(st, r)
            files, rows, size = self.write_weights(st, r, split)
            if r == 9 and size > self.a.split_mb * 2**20:
                for p, _ in files:
                    os.remove(p)
                split = True
                files, rows, size = self.write_weights(st, r, split)
            if r < 8:
                split = False
            out += files
            log.info("weights res=%d state=%s: %d rows, %.1f MB%s", r, st, rows, size / 2**20,
                     f" in {len(files)} county files" if len(files) > 1 else "")
            self.sizes.append(("weights", r, st, rows, size, len(files)))
        # a rerun that no longer splits (or newly splits) must not leave the other layout behind
        for r in (8, 9):
            d = os.path.join(state_dir, f"res={r}", f"state={st}")
            keep = {os.path.normpath(p) for p, _ in out}
            for dp, _, fs in os.walk(d):
                for f in fs:
                    if os.path.normpath(os.path.join(dp, f)) not in keep:
                        os.remove(os.path.join(dp, f))
        return out

    # ---- LODES -----------------------------------------------------------------------
    def run_lodes(self, st: str) -> list[tuple[str, str]]:
        fips = STATE_FIPS[st]
        wac = [f for f in self.wac if f"/state={st}/" in f]
        rac = [f for f in self.rac if f"/state={st}/" in f]
        if not wac:
            log.info("lodes %s: no LODES workplace file, skipped", st)
            return []
        yr = "regexp_extract(filename, 'year=([0-9]+)', 1)::INT AS lodes_year"
        cols = ", ".join([f"C000::DOUBLE AS jobs", "CE01::DOUBLE AS jobs_earn_low", "CE02::DOUBLE AS jobs_earn_mid",
                          "CE03::DOUBLE AS jobs_earn_high"] + [f"CNS{i:02d}::DOUBLE AS cns{i:02d}" for i in range(1, 21)])
        sums = ", ".join(f"sum({c} * frac) AS {c}" for c in LODES_COLS)
        con = self.con
        con.execute(f"""
        CREATE OR REPLACE TEMP TABLE lw AS
        SELECT c.h3, {sums}, max(lodes_year) AS lodes_year
        FROM (SELECT w_geocode AS block, {cols}, {yr} FROM read_parquet('{wac[0]}', filename = true)) w
        JOIN bc c USING (block) GROUP BY 1""")
        if rac:
            con.execute(f"""
            CREATE OR REPLACE TEMP TABLE lr AS
            SELECT c.h3, sum(workers * frac) AS workers, max(lodes_year) AS lodes_year
            FROM (SELECT h_geocode AS block, C000::DOUBLE AS workers, {yr}
                  FROM read_parquet('{rac[0]}', filename = true)) r
            JOIN bc c USING (block) GROUP BY 1""")
        else:
            con.execute("CREATE OR REPLACE TEMP TABLE lr AS "
                        "SELECT 0::UBIGINT AS h3, 0::DOUBLE AS workers, 0::INT AS lodes_year WHERE false")
        for name, f, col in (("workplace", wac[0], "w_geocode"), ("home", rac[0] if rac else None, "h_geocode")):
            if f:
                (n,), = self.q(f"SELECT count(*) FROM read_parquet('{f}') x "
                               f"WHERE NOT EXISTS (SELECT 1 FROM blk WHERE block = x.{col})")
                if n:
                    log.warning("lodes %s: %d %s blocks are not 2020 blocks of the state", st, n, name)
        want = self.tract.get(fips, (0.0, 0.0))
        out = []
        for r in RES:
            cell = "h3" if r == 9 else f"h3_cell_to_parent(h3, {r})"
            key = f"curated/derived/lodes/year={self.a.lodes_year}/level=h3_r{r}/state={st}/part-0.parquet"
            path = self.local(key)
            con.execute(f"""
            COPY (
              WITH w AS (SELECT {cell} AS c, {", ".join(f"sum({c}) AS {c}" for c in LODES_COLS)},
                                max(lodes_year) AS lodes_year FROM lw GROUP BY 1),
                   r AS (SELECT {cell} AS c, sum(workers) AS workers, max(lodes_year) AS lodes_year
                         FROM lr GROUP BY 1)
              SELECT h3_h3_to_string(c) AS geoid, {", ".join(f"coalesce(w.{c}, 0) AS {c}" for c in LODES_COLS)},
                     coalesce(r.workers, 0) AS workers,
                     coalesce(w.jobs, 0) / nullif(r.workers, 0) AS jobs_per_worker,
                     greatest(w.lodes_year, r.lodes_year) AS lodes_year
              FROM w FULL JOIN r USING (c) ORDER BY 1
            ) TO '{path}' (FORMAT parquet, COMPRESSION zstd)""")
            (rows, jobs, workers), = self.q(f"SELECT count(*), sum(jobs), sum(workers) FROM '{path}'")
            if abs(jobs - want[0]) > EPS * max(want[0], 1) or abs(workers - want[1]) > EPS * max(want[1], 1):
                self.fail(st, f"lodes h3_r{r}: jobs {jobs} / workers {workers} != tract table {want}")
            size = os.path.getsize(path)
            log.info("lodes level=h3_r%d state=%s: %d rows, %.1f MB, jobs %.0f workers %.0f = tract table",
                     r, st, rows, size / 2**20, jobs, workers)
            self.sizes.append(("lodes", r, st, rows, size, 1))
            out.append((path, key))
        return out

    # ---- manifest ------------------------------------------------------------------
    def manifest(self) -> None:
        """manifest.json from every weights file now in the --out tree, or in the lake."""
        base = WEIGHTS + "/"
        if self.a.out:
            d = os.path.join(self.root, WEIGHTS.replace("/", os.sep))
            found = {}
            for dp, _, fs in os.walk(d):
                for f in fs:
                    if f.endswith(".parquet"):
                        p = os.path.join(dp, f)
                        found[base + os.path.relpath(p, d).replace(os.sep, "/")] = os.path.getsize(p)
        else:
            found = {k: v for k, v in self.targets[0].list(base).items() if k.endswith(".parquet")}
        files = []
        for key, size in sorted(found.items()):
            parts = dict(s.split("=", 1) for s in key[len(base):].split("/")[:-1])
            files.append({"res": int(parts["res"]), "state": parts["state"], "county": parts.get("county"),
                          "path": key[len(base):], "bytes": size})
        doc = {"vintage": 2020, "built": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
               "note": "Paths are relative to this file. Res 8 and 9 of a state are per county when "
                       "county is set.", "files": files}
        key = base + "manifest.json"
        path = self.local(key)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(doc, f, separators=(",", ":"))
        if not self.a.out:
            lake_targets.publish(path, key, self.targets)
            os.remove(path)
        log.info("manifest: %d files -> %s", len(files), path if self.a.out else key)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("steps", nargs="+", choices=["weights", "lodes", "manifest"])
    ap.add_argument("--states", help="USPS codes, e.g. de,ri (default: the 50 states, DC and PR)")
    ap.add_argument("--lodes-year", type=int, default=2024, help="LODES target year (as lodes_rollup_to_lake.py)")
    ap.add_argument("--split-mb", type=float, default=50, help="county-split res 8/9 when res 9 exceeds this")
    ap.add_argument("--src", help="read inputs from this local tree first (an --out dir of the input scripts)")
    ap.add_argument("--out", help="write under this directory instead of publishing")
    ap.add_argument("--staging", default=os.getenv("LAKE_STAGING") or tempfile.gettempdir())
    ap.add_argument("--memory-limit", default="12GB", help="DuckDB memory_limit (it spills to staging past it)")
    a = ap.parse_args(argv)

    states = [s.strip().lower() for s in a.states.split(",") if s.strip()] if a.states else list(STATE_FIPS)
    if set(states) - set(STATE_FIPS):
        ap.error(f"unknown state(s) {sorted(set(states) - set(STATE_FIPS))}")
    run = Run(a)
    if "lodes" in a.steps:
        src = run.targets[0].url("curated/reference/lodes")
        run.wac = latest(run.con, src, "wac", a.lodes_year)
        run.rac = latest(run.con, src, "rac", a.lodes_year)
        tract = run.src(f"curated/derived/lodes/year={a.lodes_year}/level=tract/part-0.parquet")
        run.tract = {s: (j, w) for s, j, w in run.q(
            f"SELECT left(geoid, 2), sum(jobs), sum(workers) FROM read_parquet('{tract}') GROUP BY 1")}

    for st in states if {"weights", "lodes"} & set(a.steps) else []:
        t0 = time.time()
        if not run.load_blocks(st):
            break
        run.cells_check(st)
        files = run.run_weights(st) if "weights" in a.steps else []
        files += run.run_lodes(st) if "lodes" in a.steps else []
        if run.failed:
            break
        if not a.out:
            for path, key in files:
                lake_targets.publish(path, key, run.targets)
                os.remove(path)
        log.info("%s done in %.0fs (%d files %s)", st, time.time() - t0, len(files),
                 "written" if a.out else "published")
    if run.failed:
        sys.exit("checks failed; the failing state was not written:\n  " + "\n  ".join(run.failed))
    if run.sizes:
        log.info("summary (step, res, state, rows, MB, files):")
        for step, r, st, rows, size, n in run.sizes:
            log.info("  %-7s res %d %-2s %11d rows %9.1f MB %5d", step, r, st, rows, size / 2**20, n)
    if "weights" in a.steps or "manifest" in a.steps:
        run.manifest()
    if not a.out:
        shutil.rmtree(os.path.join(a.staging, "h3-weights", "lake"), ignore_errors=True)


if __name__ == "__main__":
    main()
