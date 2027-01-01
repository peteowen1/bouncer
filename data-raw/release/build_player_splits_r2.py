#!/usr/bin/env python3
"""Build player-splits.parquet (SNAPPY, player_id-sorted for hyparquet pushdown).

Reads `bouncer.duckdb` STRICTLY read_only=True (`main.cricsheet_ball_raa` +
`cricinfo_unified.deliveries` + `cricinfo_unified.players`) and computes
Empirical-Bayes shrunk player splits (balls >= 30) with odd/even match split-half
reliability (0..1) and format-level peer benchmarks across:
  - phase:          Powerplay / Middle / Death (T20/ODI), New Ball / Middle / Old Ball (Test)
  - bowler_type:    vs Pace / vs Spin (batters)
  - bowler_subtype: Right-arm Pace / Left-arm Pace / Off-spin / Leg-spin / Left-arm Orthodox (batters)
  - balls_faced:    Balls 1-5 / Balls 6-10 / Balls 11-20 / Balls 21+ (batters, pre-ball legal count)
  - batter_hand:    vs RHB / vs LHB (bowlers)

Usage:
    python data-raw/release/build_player_splits_r2.py \
        --db C:/dev/bouncerverse/bouncerdata/bouncer.duckdb \
        --out C:/dev/bouncerverse/bouncerdata/r2_cache/out/player-splits.parquet
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

SPLIT_BUCKETS = [
    ("t20", "male"),
    ("t20", "female"),
    ("odi", "male"),
    ("odi", "female"),
    ("test", "male"),
]

BOWLER_TYPE_SQL = """
CASE
  WHEN LOWER(COALESCE(bowling_style, '')) LIKE '%offbreak%'
    OR LOWER(COALESCE(bowling_style, '')) LIKE '%orthodox%'
    OR LOWER(COALESCE(bowling_style, '')) LIKE '%legbreak%'
    OR LOWER(COALESCE(bowling_style, '')) LIKE '%wrist-spin%'
    OR LOWER(COALESCE(bowling_style, '')) LIKE '%spin%'
    OR LOWER(COALESCE(bowling_style, '')) LIKE '%slow%'
    OR LOWER(TRIM(COALESCE(bowling_style, ''))) IN ('ob','sla','lb','lbg','lws','rs','ls','rab')
    THEN 'vs Spin'
  WHEN LOWER(COALESCE(bowling_style, '')) LIKE '%fast%'
    OR LOWER(COALESCE(bowling_style, '')) LIKE '%medium%'
    OR LOWER(TRIM(COALESCE(bowling_style, ''))) IN ('rm','rmf','rfm','rf','lfm','lm','lmf','lf','rsm','lsm')
    THEN 'vs Pace'
  ELSE NULL
END
"""

BOWLER_SUBTYPE_SQL = """
CASE
  WHEN LOWER(COALESCE(bowling_style, '')) LIKE '%offbreak%'
    OR LOWER(TRIM(COALESCE(bowling_style, ''))) = 'ob'
    THEN 'Off-spin'
  WHEN LOWER(COALESCE(bowling_style, '')) LIKE '%orthodox%'
    OR LOWER(TRIM(COALESCE(bowling_style, ''))) = 'sla'
    THEN 'Left-arm Orthodox'
  WHEN LOWER(COALESCE(bowling_style, '')) LIKE '%legbreak%'
    OR LOWER(TRIM(COALESCE(bowling_style, ''))) IN ('lb', 'lbg')
    THEN 'Leg-spin'
  WHEN (LOWER(COALESCE(bowling_style, '')) LIKE '%left-arm%' AND (
          LOWER(COALESCE(bowling_style, '')) LIKE '%fast%' OR LOWER(COALESCE(bowling_style, '')) LIKE '%medium%'))
    OR LOWER(TRIM(COALESCE(bowling_style, ''))) IN ('lf','lfm','lmf','lm','lsm')
    THEN 'Left-arm Pace'
  WHEN (LOWER(COALESCE(bowling_style, '')) LIKE '%right-arm%' AND (
          LOWER(COALESCE(bowling_style, '')) LIKE '%fast%' OR LOWER(COALESCE(bowling_style, '')) LIKE '%medium%'))
    OR LOWER(TRIM(COALESCE(bowling_style, ''))) IN ('rf','rfm','rmf','rm','rsm')
    THEN 'Right-arm Pace'
  ELSE NULL
END
"""

BATTER_HAND_SQL = """
CASE
  WHEN LOWER(COALESCE(batting_style, '')) LIKE '%right%' OR LOWER(TRIM(COALESCE(batting_style, ''))) = 'rhb' THEN 'vs RHB'
  WHEN LOWER(COALESCE(batting_style, '')) LIKE '%left%'  OR LOWER(TRIM(COALESCE(batting_style, ''))) = 'lhb' THEN 'vs LHB'
  ELSE NULL
END
"""


def _compute_split_block(
    con: duckdb.DuckDBPyConnection,
    fmt: str,
    gen: str,
    role: str,
    split_type: str,
    split_col: str,
    min_balls: int = 30,
) -> pd.DataFrame:
    pid_col = "batter_id" if role == "batter" else "bowler_id"
    sgn = 1.0 if role == "batter" else -1.0
    runs_expr = "runs_batter" if role == "batter" else "runs_bowler"
    wkt_expr = "bat_out" if role == "batter" else "bowl_wkt"
    rate_expr_pop = (
        "100.0 * SUM(runs_v) / COUNT(*)"
        if role == "batter"
        else "6.0 * SUM(runs_v) / GREATEST(SUM(legal_ball), 1)"
    )
    rate_expr_agg = (
        "100.0 * SUM(runs_batter) / COUNT(*)"
        if role == "batter"
        else "6.0 * SUM(runs_bowler) / GREATEST(SUM(legal_ball), 1)"
    )
    where_extra = "AND wides = 0" if (role == "batter" and split_type == "balls_faced") else ""

    # Population stats & split-half n50 per split_value
    pop_df = con.execute(f"""
        WITH base AS (
            SELECT
                {pid_col} AS pid,
                {split_col} AS sv,
                {sgn} * raa_run AS v_run,
                {runs_expr} AS runs_v,
                {wkt_expr} AS wkt_v,
                legal_ball,
                is_six,
                half
            FROM _sp_balls
            WHERE {split_col} IS NOT NULL AND {pid_col} IS NOT NULL {where_extra}
        ),
        pop AS (
            SELECT
                sv,
                COUNT(*) AS total_balls,
                VAR_SAMP(v_run) AS ball_var,
                100.0 * AVG(v_run) AS pop_raa100,
                AVG(is_six) AS e_six,
                {rate_expr_pop} AS peer_sr_or_econ,
                100.0 * SUM(wkt_v) / GREATEST(COUNT(*), 1) AS peer_dismissal_rate
            FROM base
            GROUP BY sv
            HAVING COUNT(*) >= 500
        ),
        hm AS (
            SELECT sv, pid, half, COUNT(*) AS n, AVG(v_run) AS m
            FROM base
            GROUP BY sv, pid, half
            HAVING COUNT(*) >= 30
        ),
        covs AS (
            SELECT
                h0.sv,
                COUNT(*) AS n_pairs,
                COVAR_SAMP(h0.m, h1.m) AS cov_m
            FROM hm h0
            JOIN hm h1 ON h0.sv = h1.sv AND h0.pid = h1.pid AND h0.half = 0 AND h1.half = 1
            GROUP BY h0.sv
        )
        SELECT
            p.sv,
            p.pop_raa100,
            p.e_six,
            p.peer_sr_or_econ,
            p.peer_dismissal_rate,
            CASE
                WHEN c.n_pairs >= 30 AND c.cov_m > 1e-6 AND p.ball_var IS NOT NULL AND ISFINITE(p.ball_var)
                THEN LEAST(GREATEST(p.ball_var / c.cov_m, 50.0), 1500.0)
                ELSE 200.0
            END AS n50
        FROM pop p
        LEFT JOIN covs c ON c.sv = p.sv
    """).df()

    if pop_df.empty:
        return pd.DataFrame()

    agg_df = con.execute(f"""
        SELECT
            {pid_col} AS player_id,
            {split_col} AS split_value,
            COUNT(*)::INTEGER AS balls,
            SUM({runs_expr})::INTEGER AS runs,
            SUM({wkt_expr})::INTEGER AS wickets,
            {rate_expr_agg} AS sr_or_econ,
            100.0 * AVG({sgn} * raa_run) AS raa_per100_raw,
            AVG(is_six) AS actual_six_rate
        FROM _sp_balls
        WHERE {split_col} IS NOT NULL AND {pid_col} IS NOT NULL {where_extra}
        GROUP BY 1, 2
        HAVING COUNT(*) >= {int(min_balls)}
    """).df()

    if agg_df.empty:
        return pd.DataFrame()

    merged = agg_df.merge(pop_df, left_on="split_value", right_on="sv", how="inner")
    if merged.empty:
        return pd.DataFrame()

    merged["reliability"] = merged["balls"] / (merged["balls"] + merged["n50"])
    merged["raa_per100_shrunk"] = (
        merged["reliability"] * merged["raa_per100_raw"]
        + (1.0 - merged["reliability"]) * merged["pop_raa100"]
    )
    merged["six_rate_vs_exp"] = 100.0 * (merged["actual_six_rate"] - merged["e_six"])
    merged["dismissal_rate"] = 100.0 * merged["wickets"] / merged["balls"].clip(lower=1)
    merged["format"] = fmt
    merged["gender"] = gen
    merged["role"] = role
    merged["split_type"] = split_type

    return merged[[
        "format", "gender", "role", "player_id", "split_type", "split_value",
        "balls", "runs", "wickets", "sr_or_econ", "peer_sr_or_econ",
        "dismissal_rate", "peer_dismissal_rate",
        "raa_per100_raw", "raa_per100_shrunk", "six_rate_vs_exp", "reliability",
    ]]


def build_player_splits(db_path: Path, out_path: Path, min_balls: int = 30) -> pd.DataFrame:
    t0 = time.time()
    con = duckdb.connect()
    try:
        con.execute(f"ATTACH '{db_path.as_posix()}' AS src (READ_ONLY)")
        con.execute(f"""
            CREATE TEMP TABLE _pmeta AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT
                    CAST(player_id AS VARCHAR) AS player_id,
                    COALESCE(full_name, player_name, CAST(player_id AS VARCHAR)) AS player_name,
                    COALESCE(country, '') AS country,
                    {BOWLER_TYPE_SQL} AS bowler_type,
                    {BOWLER_SUBTYPE_SQL} AS bowler_subtype,
                    {BATTER_HAND_SQL} AS batter_hand,
                    ROW_NUMBER() OVER (PARTITION BY CAST(player_id AS VARCHAR) ORDER BY LENGTH(COALESCE(full_name, '')) DESC) AS rn
                FROM src.cricinfo_unified.players
                WHERE player_id IS NOT NULL
            ) WHERE rn = 1
        """)

        frames = []
        for fmt, gen in SPLIT_BUCKETS:
            tb = time.time()
            if fmt == "t20":
                phase_sql = "CASE WHEN r.over_number <= 5 THEN 'Powerplay' WHEN r.over_number <= 14 THEN 'Middle' ELSE 'Death' END"
            elif fmt == "odi":
                phase_sql = "CASE WHEN r.over_number <= 9 THEN 'Powerplay' WHEN r.over_number <= 39 THEN 'Middle' ELSE 'Death' END"
            else:
                phase_sql = "CASE WHEN r.over_number <= 19 THEN 'New Ball' WHEN r.over_number <= 79 THEN 'Middle' ELSE 'Old Ball' END"

            con.execute("DROP TABLE IF EXISTS _sp_balls")
            con.execute(f"""
                CREATE TEMP TABLE _sp_balls AS
                WITH raw AS (
                    SELECT
                        CAST(r.match_id AS VARCHAR) AS match_id,
                        d.innings,
                        d.over,
                        d.ball,
                        r.delivery_id,
                        CAST(r.batter_id AS VARCHAR) AS batter_id,
                        CAST(r.bowler_id AS VARCHAR) AS bowler_id,
                        r.raa_run::DOUBLE AS raa_run,
                        COALESCE(d.runs_batter, 0)::INTEGER AS runs_batter,
                        (COALESCE(d.runs_batter, 0) + COALESCE(d.wides, 0) + COALESCE(d.noballs, 0))::INTEGER AS runs_bowler,
                        COALESCE(d.wides, 0)::INTEGER AS wides,
                        CASE WHEN COALESCE(d.is_six, FALSE) THEN 1.0 ELSE 0.0 END AS is_six,
                        CASE WHEN COALESCE(d.is_wicket, FALSE) AND CAST(d.player_out_id AS VARCHAR) = CAST(r.batter_id AS VARCHAR) THEN 1 ELSE 0 END AS bat_out,
                        CASE WHEN COALESCE(d.is_wicket, FALSE) AND LOWER(COALESCE(d.wicket_kind, '')) IN
                             ('bowled','caught','lbw','caught and bowled','stumped','hit wicket')
                             THEN 1 ELSE 0 END AS bowl_wkt,
                        CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END AS legal_ball,
                        ABS(HASH(CAST(r.match_id AS VARCHAR))) % 2 AS half,
                        {phase_sql} AS phase
                    FROM src.main.cricsheet_ball_raa r
                    JOIN src.cricinfo_unified.deliveries d ON d.delivery_id = r.delivery_id
                    WHERE UPPER(r.format) = '{fmt.upper()}' AND LOWER(r.gender) = '{gen}'
                ),
                numbered AS (
                    SELECT
                        raw.*,
                        COALESCE(
                            SUM(CASE WHEN raw.wides = 0 THEN 1 ELSE 0 END) OVER (
                                PARTITION BY raw.match_id, raw.innings, raw.batter_id
                                ORDER BY raw.over, raw.ball, raw.delivery_id
                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                            ),
                            0
                        ) AS prev_legal_balls
                    FROM raw
                )
                SELECT
                    n.batter_id,
                    n.bowler_id,
                    n.raa_run,
                    n.runs_batter,
                    n.runs_bowler,
                    n.wides,
                    n.is_six,
                    n.bat_out,
                    n.bowl_wkt,
                    n.legal_ball,
                    n.half,
                    n.phase,
                    CASE
                        WHEN n.prev_legal_balls < 5 THEN 'Balls 1-5'
                        WHEN n.prev_legal_balls < 10 THEN 'Balls 6-10'
                        WHEN n.prev_legal_balls < 20 THEN 'Balls 11-20'
                        ELSE 'Balls 21+'
                    END AS balls_faced,
                    pb.bowler_type AS opp_bowler_type,
                    pb.bowler_subtype AS opp_bowler_subtype,
                    pt.batter_hand AS opp_batter_hand
                FROM numbered n
                LEFT JOIN _pmeta pb ON pb.player_id = n.bowler_id
                LEFT JOIN _pmeta pt ON pt.player_id = n.batter_id
            """)

            b_frames = [
                _compute_split_block(con, fmt, gen, "batter", "phase", "phase", min_balls),
                _compute_split_block(con, fmt, gen, "bowler", "phase", "phase", min_balls),
                _compute_split_block(con, fmt, gen, "batter", "bowler_type", "opp_bowler_type", min_balls),
                _compute_split_block(con, fmt, gen, "batter", "bowler_subtype", "opp_bowler_subtype", min_balls),
                _compute_split_block(con, fmt, gen, "batter", "balls_faced", "balls_faced", min_balls),
                _compute_split_block(con, fmt, gen, "bowler", "batter_hand", "opp_batter_hand", min_balls),
            ]
            b_frames = [f for f in b_frames if not f.empty]
            if b_frames:
                frames.extend(b_frames)
            n_b = sum(len(f) for f in b_frames)
            print(f"  [{fmt}-{gen}] {n_b:,} split rows built in {time.time() - tb:.1f}s", flush=True)

        pmeta_df = con.execute("SELECT player_id, player_name, country FROM _pmeta").df()
    finally:
        con.close()

    sp = pd.concat(frames, ignore_index=True)
    sp = sp.merge(pmeta_df, on="player_id", how="left")
    sp["player_name"] = sp["player_name"].fillna(sp["player_id"]).astype(str)
    sp["country"] = sp["country"].fillna("").astype(str)

    for col, dec in [
        ("sr_or_econ", 2),
        ("peer_sr_or_econ", 2),
        ("dismissal_rate", 2),
        ("peer_dismissal_rate", 2),
        ("raa_per100_raw", 2),
        ("raa_per100_shrunk", 2),
        ("six_rate_vs_exp", 3),
        ("reliability", 4),
    ]:
        sp[col] = sp[col].round(dec).astype("float64")
    for col in ("balls", "runs", "wickets"):
        sp[col] = sp[col].astype("int32")

    out_cols = [
        "format", "gender", "role", "player_id", "player_name", "country",
        "split_type", "split_value",
        "balls", "runs", "wickets",
        "sr_or_econ", "peer_sr_or_econ",
        "dismissal_rate", "peer_dismissal_rate",
        "raa_per100_raw", "raa_per100_shrunk", "six_rate_vs_exp", "reliability",
    ]
    sp = sp[out_cols].sort_values(
        ["player_id", "format", "gender", "role", "split_type", "split_value"],
        kind="mergesort",
    ).reset_index(drop=True)

    # Strict invariants
    assert len(sp) > 0, "Empty player-splits output"
    assert not sp["player_id"].isna().any()
    assert (sp["balls"] >= min_balls).all()
    assert ((sp["reliability"] > 0) & (sp["reliability"] < 1)).all()
    assert not sp.duplicated(subset=["format", "gender", "role", "player_id", "split_type", "split_value"]).any()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pandas(sp, preserve_index=False),
        out_path,
        compression="snappy",
        row_group_size=3000,
        write_statistics=True,
    )
    print(
        f"Wrote {out_path} ({len(sp):,} rows, {sp['player_id'].nunique():,} players, "
        f"{out_path.stat().st_size / 1024:.1f} KB SNAPPY) in {time.time() - t0:.1f}s",
        flush=True,
    )
    return sp


def main() -> None:
    ap = argparse.ArgumentParser(description="Build ESPN-ID player-splits.parquet for R2")
    ap.add_argument("--db", default="C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", help="Path to bouncer.duckdb (read_only)")
    ap.add_argument("--out", default="C:/dev/bouncerverse/bouncerdata/r2_cache/out/player-splits.parquet", help="Output SNAPPY parquet path")
    ap.add_argument("--min-balls", type=int, default=30, help="Minimum balls per split row")
    args = ap.parse_args()
    build_player_splits(Path(args.db), Path(args.out), min_balls=args.min_balls)


if __name__ == "__main__":
    main()
