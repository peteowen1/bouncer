#!/usr/bin/env python3
"""Build player-meta-extra.parquet (SNAPPY, player_id-sorted for hyparquet pushdown).

Replaces legacy hex8-keyed player-meta-extra.parquet with canonical numeric ESPN
player IDs matching player-ratings-v3.parquet, player-splits.parquet, and
player-hawkeye.parquet. Powers ESPN headshots (`ci_id`) and DOB/age display across
`cricket/player.qmd`, `cricket/compare.qmd`, and `cricket/cards.qmd`.

Reads `bouncer.duckdb` STRICTLY read_only=True and bridges `main.player_dob`
(Cricinfo + Wikidata verified DOBs) via `source/cricsheet_people.csv`, falling
back to parsed `cricinfo.innings.player_dob`.

Usage:
    python data-raw/release/build_player_meta_extra_r2.py \
        --db C:/dev/bouncerverse/bouncerdata/bouncer.duckdb \
        --people-csv C:/dev/bouncerverse/bouncerdata/source/cricsheet_people.csv \
        --out C:/dev/bouncerverse/bouncerdata/r2_cache/out/player-meta-extra.parquet
"""

from __future__ import annotations

import argparse
import re
import time
from datetime import date
from pathlib import Path
from typing import Dict, Optional

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

_NUM_ID_RE = re.compile(r"^\d+$")
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_YEAR_RE = re.compile(r"'year'\s*:\s*(\d{4})")
_MONTH_RE = re.compile(r"'month'\s*:\s*(\d{1,2})")
_DAY_RE = re.compile(r"'date'\s*:\s*(\d{1,2})")


def normalize_iso_dob(raw: object) -> Optional[str]:
    """Validate and normalize an ISO YYYY-MM-DD or cricinfo dict DOB string."""
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return None
    s = str(raw).strip()
    if not s:
        return None

    m = _ISO_DATE_RE.match(s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        my, mm, md = _YEAR_RE.search(s), _MONTH_RE.search(s), _DAY_RE.search(s)
        if not (my and mm and md):
            return None
        y, mo, d = int(my.group(1)), int(mm.group(1)), int(md.group(1))

    if not (1840 <= y <= 2022):
        return None
    try:
        return date(y, mo, d).isoformat()
    except ValueError:
        return None


def _clean_numeric_id(val: object) -> Optional[str]:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    s = str(val).strip()
    if s.endswith(".0"):
        s = s[:-2]
    return s if _NUM_ID_RE.match(s) else None


def resolve_espn_meta_df(
    con: duckdb.DuckDBPyConnection,
    people_csv: Optional[Path] = None,
) -> pd.DataFrame:
    """Build canonical ESPN numeric (player_id, ci_id, dob) DataFrame."""
    ids: set[str] = set()
    dob_by_espn: Dict[str, str] = {}

    # 1. Canonical numeric player IDs from cricinfo_unified.players (primary)
    try:
        for (pid,) in con.execute(
            "SELECT DISTINCT CAST(player_id AS VARCHAR) FROM cricinfo_unified.players WHERE player_id IS NOT NULL"
        ).fetchall():
            cid = _clean_numeric_id(pid)
            if cid:
                ids.add(cid)
    except Exception:
        pass

    # 2. Load hex8 -> ESPN numeric crosswalk from cricsheet_people.csv (if present)
    hex_to_espn: Dict[str, str] = {}
    if people_csv is not None and people_csv.exists():
        csv_sql = people_csv.as_posix().replace("'", "''")
        cols = {
            r[0].lower()
            for r in con.execute(f"DESCRIBE SELECT * FROM read_csv_auto('{csv_sql}', all_varchar=true)").fetchall()
        }
        key_cols = [c for c in ("key_cricinfo", "key_cricinfo_2", "key_cricinfo_3") if c in cols]
        if "identifier" in cols and key_cols:
            sel = ", ".join(["identifier"] + key_cols)
            for row in con.execute(
                f"SELECT {sel} FROM read_csv_auto('{csv_sql}', all_varchar=true)"
            ).fetchall():
                hx = str(row[0] or "").strip().lower()
                for raw_k in row[1:]:
                    cid = _clean_numeric_id(raw_k)
                    if cid:
                        ids.add(cid)
                        if hx and hx not in hex_to_espn:
                            hex_to_espn[hx] = cid
                        break

    # 3. Tier 1 DOBs: main.player_dob (direct numeric first, then hex8 via crosswalk)
    try:
        rows = con.execute(
            "SELECT CAST(player_id AS VARCHAR), CAST(dob AS VARCHAR) FROM main.player_dob WHERE dob IS NOT NULL"
        ).fetchall()
        # Direct numeric rows take highest priority
        for raw_pid, raw_dob in rows:
            cid = _clean_numeric_id(raw_pid)
            iso = normalize_iso_dob(raw_dob)
            if cid and iso:
                ids.add(cid)
                dob_by_espn[cid] = iso
        # Hex8 rows bridged through crosswalk
        for raw_pid, raw_dob in rows:
            hx = str(raw_pid or "").strip().lower()
            cid = hex_to_espn.get(hx)
            if cid and cid not in dob_by_espn:
                iso = normalize_iso_dob(raw_dob)
                if iso:
                    dob_by_espn[cid] = iso
    except Exception:
        pass

    # 4. Tier 2 DOBs: cricinfo.innings.player_dob (fills players absent from main.player_dob)
    try:
        for raw_pid, raw_dob in con.execute(
            """
            SELECT CAST(player_id AS VARCHAR), MAX(CAST(player_dob AS VARCHAR))
            FROM cricinfo.innings
            WHERE player_id IS NOT NULL
            GROUP BY 1
            """
        ).fetchall():
            cid = _clean_numeric_id(raw_pid)
            if not cid:
                continue
            ids.add(cid)
            if cid not in dob_by_espn:
                iso = normalize_iso_dob(raw_dob)
                if iso:
                    dob_by_espn[cid] = iso
    except Exception:
        pass

    if not ids:
        raise RuntimeError("No canonical numeric ESPN player_ids found in DuckDB or people CSV")

    sorted_ids = sorted(ids)
    return pd.DataFrame({
        "player_id": sorted_ids,
        "ci_id": sorted_ids,
        "dob": [dob_by_espn.get(pid) for pid in sorted_ids],
    })


def write_player_meta_extra(
    db_path: Path,
    out_path: Path,
    people_csv: Optional[Path] = None,
    row_group_size: int = 1500,
) -> pd.DataFrame:
    t0 = time.time()
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        df = resolve_espn_meta_df(con, people_csv=people_csv)
    finally:
        con.close()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([
        ("player_id", pa.string()),
        ("ci_id", pa.string()),
        ("dob", pa.string()),
    ])
    tbl = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    pq.write_table(
        tbl,
        out_path,
        compression="SNAPPY",
        row_group_size=row_group_size,
        write_statistics=True,
    )
    pf = pq.ParquetFile(out_path)
    n_dob = int(df["dob"].notna().sum())
    print(
        f"  [META] Wrote {out_path.name}: {len(df):,} ESPN players "
        f"({n_dob:,} DOBs, {100.0 * n_dob / len(df):.1f}%) | "
        f"{pf.num_row_groups} row groups | {out_path.stat().st_size:,} bytes in {time.time() - t0:.2f}s",
        flush=True,
    )
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Build canonical ESPN-ID player-meta-extra.parquet for R2.")
    parser.add_argument("--db", required=True, help="Path to bouncer.duckdb (opened read_only=True).")
    parser.add_argument(
        "--people-csv",
        default="",
        help="Optional path to cricsheet_people.csv for hex8->ESPN main.player_dob bridging.",
    )
    parser.add_argument("--out", required=True, help="Output parquet path (e.g. player-meta-extra.parquet).")
    args = parser.parse_args()

    db_path = Path(args.db)
    people_csv = Path(args.people_csv) if args.people_csv else (db_path.parent / "source" / "cricsheet_people.csv")
    write_player_meta_extra(db_path=db_path, out_path=Path(args.out), people_csv=people_csv)


if __name__ == "__main__":
    main()
