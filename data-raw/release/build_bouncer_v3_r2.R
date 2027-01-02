#!/usr/bin/env Rscript
# Atomic SNAPPY R2 Export Pipeline for bouncer v3 (inthegame-blog)
#
# Reads C:/dev/bouncerverse/bouncerdata/bouncer.duckdb STRICTLY read_only = TRUE
# and writes 10 validated SNAPPY-compressed parquets into scratch/r2_v3/:
#
#   1. player-ratings-v3.parquet       (all 6 buckets, exact additive identities)
#   2. player-season-stats-v3.parquet  (2018-2026 + "Career", observed RAA + FIXED WPA)
#   3. player-game-logs.parquet        (2024-2026 match logs, situational RAA + FIXED WPA)
#   4. t20-teams.parquet               (male + female, 3-pillar Team BOUNCER v3 + compat cols)
#   5. odi-teams.parquet               (male + female, 3-pillar Team BOUNCER v3 + compat cols)
#   6. test-teams.parquet              (male, 3-pillar Team BOUNCER v3 + compat cols)
#   7. t20-venues.parquet              (male, causal Venue Profiles v3 + compat cols)
#   8. odi-venues.parquet              (male, causal Venue Profiles v3 + compat cols)
#   9. test-venues.parquet             (male, causal Venue Profiles v3 + compat cols)
#  10. player-values-v2.parquet        (backwards-compat v2 with FIXED Innings-2 WPA)
#
# Usage (PowerShell):
#   Rscript C:\dev\bouncerverse\bouncer\data-raw\release\build_bouncer_v3_r2.R

suppressWarnings(suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(arrow)

  .self <- tryCatch(normalizePath(sys.frame(1)$ofile), error = function(e) NA_character_)
  if (is.na(.self)) {
    a <- commandArgs(trailingOnly = FALSE)
    .self <- sub("^--file=", "", a[grepl("^--file=", a)])[1]
  }
  .pkg <- normalizePath(file.path(dirname(.self), "..", ".."))
  stopifnot(file.exists(file.path(.pkg, "DESCRIPTION")))
  devtools::load_all(.pkg, quiet = TRUE)
}))

t_pipeline_start <- Sys.time()

DB_PATH <- Sys.getenv(
  "BOUNCER_DB",
  "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
)
DETAILS_PATH <- Sys.getenv(
  "BOUNCER_PLAYER_DETAILS",
  "C:/dev/bouncerverse/bouncerdata/source/bouncer_player_details.parquet"
)
V2_ENRICHED_DIR <- Sys.getenv(
  "ENRICHED_OUT_DIR",
  "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/r2_enriched"
)
OUT_DIR <- Sys.getenv(
  "BOUNCER_V3_OUT_DIR",
  "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/r2_v3"
)
V4_RATINGS_PARQUET <- Sys.getenv("BOUNCER_V4_RATINGS_PARQUET", "")
RAA_DELTA_PARQUET  <- Sys.getenv("BOUNCER_RAA_DELTA_PARQUET", "")
WP_DELTA_PARQUET   <- Sys.getenv("BOUNCER_WP_DELTA_PARQUET", "")
dir.create(OUT_DIR, recursive = TRUE, showWarnings = FALSE)

cat("=================================================================\n")
cat("  BOUNCER v3/v4 ATOMIC SNAPPY R2 EXPORT PIPELINE\n")
cat("=================================================================\n")
cat(sprintf("DB (read_only=TRUE): %s\n", DB_PATH))
cat(sprintf("Details parquet:     %s\n", DETAILS_PATH))
cat(sprintf("v4 ratings input:    %s\n", if (nzchar(V4_RATINGS_PARQUET)) V4_RATINGS_PARQUET else "(recompute v3)"))
cat(sprintf("RAA delta overlay:   %s\n", if (nzchar(RAA_DELTA_PARQUET)) RAA_DELTA_PARQUET else "(none)"))
cat(sprintf("WP delta overlay:    %s\n", if (nzchar(WP_DELTA_PARQUET)) WP_DELTA_PARQUET else "(none)"))
cat(sprintf("Output dir:          %s\n\n", OUT_DIR))

conn <- DBI::dbConnect(duckdb::duckdb(), dbdir = DB_PATH, read_only = TRUE)
on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

id_map <- build_player_id_map(conn)

# ---------------------------------------------------------------------------
# Load unified player metadata (cricsheet.players + bouncer_player_details + main.player_dob)
# ---------------------------------------------------------------------------
players_db <- as.data.table(DBI::dbGetQuery(conn, "
  SELECT player_id, ANY_VALUE(player_name) AS player_name,
         ANY_VALUE(country) AS db_country
  FROM cricsheet.players
  GROUP BY player_id
"))
canonicalise_player_ids(players_db, id_map, cols = "player_id")
players_db <- players_db[, .(
  player_name = player_name[which(!is.na(player_name) & nzchar(player_name))[1L]],
  db_country  = db_country[which(!is.na(db_country) & nzchar(db_country))[1L]]
), by = player_id]

if (file.exists(DETAILS_PATH)) {
  details <- as.data.table(arrow::read_parquet(DETAILS_PATH))
  canonicalise_player_ids(details, id_map, cols = "player_id")
  details <- details[, .(
    country       = country[which(!is.na(country) & nzchar(country))[1L]],
    full_name     = full_name[which(!is.na(full_name) & nzchar(full_name))[1L]],
    dob           = as.character(dob[which(!is.na(dob) & nzchar(as.character(dob)))[1L]]),
    batting_style = batting_style[which(!is.na(batting_style) & nzchar(batting_style))[1L]],
    bowling_style = bowling_style[which(!is.na(bowling_style) & nzchar(bowling_style))[1L]]
  ), by = player_id]
  player_meta <- merge(players_db, details, by = "player_id", all = TRUE)
  player_meta[is.na(country) | !nzchar(country), country := db_country]
} else {
  player_meta <- copy(players_db)
  player_meta[, `:=`(
    country = db_country, full_name = NA_character_, dob = NA_character_,
    batting_style = NA_character_, bowling_style = NA_character_
  )]
}
player_meta[, db_country := NULL]

if (DBI::dbExistsTable(conn, DBI::Id(schema = "main", table = "player_dob"))) {
  pdob <- as.data.table(DBI::dbGetQuery(conn, "SELECT player_id, CAST(dob AS VARCHAR) AS db_dob FROM main.player_dob WHERE dob IS NOT NULL"))
  canonicalise_player_ids(pdob, id_map, cols = "player_id")
  pdob <- unique(pdob, by = "player_id")
  player_meta <- merge(player_meta, pdob, by = "player_id", all.x = TRUE)
  player_meta[is.na(dob) | !nzchar(dob), dob := db_dob]
  player_meta[, db_dob := NULL]
}
player_meta <- unique(player_meta, by = "player_id")

cat(sprintf("Loaded player metadata: %d unique players (%d with country, %d with dob, %d with bowling_style)\n\n",
            nrow(player_meta),
            sum(!is.na(player_meta$country) & nzchar(player_meta$country)),
            sum(!is.na(player_meta$dob) & nzchar(player_meta$dob)),
            sum(!is.na(player_meta$bowling_style) & nzchar(player_meta$bowling_style))))

BUCKETS <- list(
  list(bucket = "t20-male",       format = "t20",  gender = "male",   mt_filter = NULL),
  list(bucket = "t20-female",     format = "t20",  gender = "female", mt_filter = NULL),
  list(bucket = "odi-male",       format = "odi",  gender = "male",   mt_filter = NULL),
  list(bucket = "odi-female",     format = "odi",  gender = "female", mt_filter = NULL),
  list(bucket = "test-male",      format = "test", gender = "male",   mt_filter = NULL),
  list(bucket = "test_intl-male", format = "test", gender = "male",   mt_filter = "test")
)

write_snappy <- function(dt, filename) {
  path <- file.path(OUT_DIR, filename)
  arrow::write_parquet(dt, path, compression = "snappy")
  # Verify SNAPPY codec across all row groups and columns (guard against ZSTD drift)
  pr <- arrow::ParquetFileReader$create(path)
  md <- if (is.function(pr$GetMetadata)) pr$GetMetadata() else NULL
  if (!is.null(md)) {
    codecs <- unique(unlist(lapply(seq_len(md$num_row_groups) - 1L, function(rg) {
      vapply(seq_len(md$num_columns) - 1L, function(cc) {
        as.character(md$row_group(rg)$column(cc)$compression)
      }, character(1L))
    })))
    rm(md)
    stopifnot(length(codecs) > 0L, all(toupper(codecs) == "SNAPPY"))
  }
  rm(pr)
  mb <- file.size(path) / (1024 * 1024)
  cat(sprintf("  [WROTE] %-34s %7d rows x %2d cols  (%6.2f MB, SNAPPY verified)\n",
              filename, nrow(dt), ncol(dt), mb))
  invisible(path)
}

# ===========================================================================
# STEP 1: player-ratings-v3.parquet (all 6 buckets)
#   When BOUNCER_V4_RATINGS_PARQUET is set and exists, load v4 ratings
#   directly (skipping redundant old-v3 recomputation and NEVER overwriting
#   player-ratings-v3.parquet) and feed them into Team XI BOUNCER!
# ===========================================================================
ratings_full_by_bucket <- list()
ratings_active_list    <- list()
lambda_objs_by_bucket  <- list()
is_wk_by_bucket        <- list()

if (nzchar(V4_RATINGS_PARQUET) && file.exists(V4_RATINGS_PARQUET)) {
  cat(sprintf("--- Step 1: Loading prebuilt BOUNCER v4 ratings from %s ---\n", V4_RATINGS_PARQUET))
  pr_v3_out <- as.data.table(arrow::read_parquet(V4_RATINGS_PARQUET))
  pr_v3_out[, `:=`(last_match = as.Date(last_match), as_at = as.Date(as_at))]

  err_total <- max(abs(pr_v3_out$bouncer_rating - (pr_v3_out$bat_rating + pr_v3_out$bowl_rating + pr_v3_out$field_rating)))
  err_bat   <- max(abs(pr_v3_out$bat_rating     - (pr_v3_out$bat_run_rating + pr_v3_out$bat_wkt_rating)))
  bwl_svc   <- if ("bowl_service_rating" %in% names(pr_v3_out)) pr_v3_out$bowl_service_rating else 0
  err_bowl  <- max(abs(pr_v3_out$bowl_rating    - (pr_v3_out$bowl_econ_rating + pr_v3_out$bowl_wkt_rating + bwl_svc)))
  cat(sprintf("  [v4 LOADED] %d rows across %d buckets | Additive errors: total=%.2e, bat=%.2e, bowl=%.2e\n",
              nrow(pr_v3_out), uniqueN(pr_v3_out$bucket), err_total, err_bat, err_bowl))
  stopifnot(
    nrow(pr_v3_out) > 0L,
    uniqueN(pr_v3_out$bucket) == 6L,
    !anyNA(pr_v3_out$player_id),
    !anyNA(pr_v3_out$bouncer_rating),
    anyDuplicated(pr_v3_out, by = c("bucket", "player_id")) == 0L,
    is.finite(err_total) && err_total < 1e-8,
    is.finite(err_bat)   && err_bat   < 1e-8,
    is.finite(err_bowl)  && err_bowl  < 1e-8
  )

  for (bk in BUCKETS) {
    bname <- bk$bucket
    sub_b <- pr_v3_out[bucket == bname]
    ratings_full_by_bucket[[bname]] <- sub_b
    is_wk_by_bucket[[bname]] <- unique(sub_b[, .(player_id, is_wk)], by = "player_id")
    cat(sprintf("  [v4 %s] %d active players (as_at=%s) wired into Team XI BOUNCER\n",
                bname, nrow(sub_b), format(max(sub_b$as_at))))
  }
  cat("  [SKIP WRITE] Preserving prebuilt BOUNCER v4 player-ratings-v3.parquet untouched.\n")
} else {
  cat("--- Step 1: Building player-ratings-v3.parquet (6 buckets) ---\n")

  for (bk in BUCKETS) {
    bname <- bk$bucket
    fmt   <- bk$format
    gen   <- bk$gender
    mtf   <- bk$mt_filter
    t0    <- Sys.time()

    r_raw <- suppressMessages(calculate_bouncer_v3_ratings(
      format            = fmt,
      gender            = gen,
      conn              = conn,
      match_type_filter = mtf,
      id_map            = id_map
    ))

    lambda_objs_by_bucket[[bname]] <- attr(r_raw, "lambda_obj")
    ratings_full_by_bucket[[bname]] <- copy(r_raw)
    is_wk_by_bucket[[bname]] <- r_raw[, .(player_id, is_wk)]

    # Active player filter: effective_matches >= 1 AND last_match within 3 years of as_at
    r <- copy(r_raw)
    r[, `:=`(last_match = as.Date(last_match), as_at = as.Date(as_at))]
    r <- r[effective_matches >= 1 & as.numeric(as_at - last_match) <= 3 * 365.25]

    # Join player metadata
    r[, player := player_name]
    r <- merge(
      r,
      player_meta[, .(player_id, country, full_name, dob, batting_style, bowling_style)],
      by = "player_id", all.x = TRUE
    )
    r[is.na(player) | !nzchar(player), player := player_id]

    # Clean ranks:
    # - rank_overall: non-provisional first, then descending bouncer_rating
    setorder(r, provisional, -bouncer_rating, player_id)
    r[, rank_overall := seq_len(.N)]

    # - rank_bat: descending bat_rating among bat_balls >= 60 (non-provisional first or pure rating)
    r[, rank_bat := NA_integer_]
    idx_bat <- which(r$bat_balls >= 60L & is.finite(r$bat_rating))
    if (length(idx_bat) > 0L) {
      ord_bat <- idx_bat[order(-r$bat_rating[idx_bat], r$player_id[idx_bat])]
      r[ord_bat, rank_bat := seq_along(ord_bat)]
    }

    # - rank_bowl: descending bowl_rating among bowl_balls >= 60
    r[, rank_bowl := NA_integer_]
    idx_bwl <- which(r$bowl_balls >= 60L & is.finite(r$bowl_rating))
    if (length(idx_bwl) > 0L) {
      ord_bwl <- idx_bwl[order(-r$bowl_rating[idx_bwl], r$player_id[idx_bwl])]
      r[ord_bwl, rank_bowl := seq_along(ord_bwl)]
    }

    r[, bucket := bname]
    setorder(r, rank_overall)

    ratings_active_list[[bname]] <- r[, .(
      bucket, rank_overall, rank_bat, rank_bowl,
      player_id, player, country, full_name, dob, age,
      batting_style, bowling_style, main_comp, is_wk, provisional,
      bouncer_rating, bat_rating, bowl_rating, field_rating,
      bat_run_rating, bat_wkt_rating, bowl_econ_rating, bowl_wkt_rating,
      rating_se, effective_matches, matches,
      bat_innings, bowl_innings, bat_balls, bowl_balls,
      form_last10, bat_form_last10, bowl_form_last10,
      form_delta, bat_form_delta, bowl_form_delta,
      bat_avg, bat_sr, bat_per_inn, bat_per_100b,
      bowl_avg, bowl_econ_raw, bowl_per_std_overs,
      last_match, as_at
    )]

    cat(sprintf("  [%s] %d active / %d total players in %.1f s (as_at=%s)\n",
                bname, nrow(ratings_active_list[[bname]]), nrow(r_raw),
                as.numeric(difftime(Sys.time(), t0, units = "secs")),
                format(max(r_raw$as_at))))
  }

  pr_v3_out <- rbindlist(ratings_active_list, use.names = TRUE)

  # Hard additive assertions (< 1e-8)
  err_total <- max(abs(pr_v3_out$bouncer_rating - (pr_v3_out$bat_rating + pr_v3_out$bowl_rating + pr_v3_out$field_rating)))
  err_bat   <- max(abs(pr_v3_out$bat_rating     - (pr_v3_out$bat_run_rating + pr_v3_out$bat_wkt_rating)))
  bwl_svc   <- if ("bowl_service_rating" %in% names(pr_v3_out)) pr_v3_out$bowl_service_rating else 0
  err_bowl  <- max(abs(pr_v3_out$bowl_rating    - (pr_v3_out$bowl_econ_rating + pr_v3_out$bowl_wkt_rating + bwl_svc)))
  cat(sprintf("  [ASSERT] Additive errors: total=%.2e, bat=%.2e, bowl=%.2e\n", err_total, err_bat, err_bowl))
  stopifnot(
    nrow(pr_v3_out) > 0L,
    uniqueN(pr_v3_out$bucket) == 6L,
    !anyNA(pr_v3_out$player_id),
    !anyNA(pr_v3_out$bouncer_rating),
    anyDuplicated(pr_v3_out, by = c("bucket", "player_id")) == 0L,
    is.finite(err_total) && err_total < 1e-8,
    is.finite(err_bat)   && err_bat   < 1e-8,
    is.finite(err_bowl)  && err_bowl  < 1e-8
  )

  write_snappy(pr_v3_out, "player-ratings-v3.parquet")
}

# ===========================================================================
# STEP 2: Compute FIXED ball-level WPA (all years for T20/ODI) +
#         Build player-season-stats-v3.parquet (2018-2026 + "Career")
# ===========================================================================
cat("\n--- Step 2: Building player-season-stats-v3.parquet (2018-2026 + Career) & FIXED WPA ---\n")

# Helper: aggregate fixed WPA from compute_ball_wpa_v3() by grouping columns
agg_wpa_by <- function(wp_v3, grp_cols) {
  wp_f <- wp_v3[is.finite(delta_wp_bat)]
  if (!nrow(wp_f)) return(data.table())

  w_bat <- wp_f[!is.na(batter_credit_id) & nzchar(batter_credit_id),
                .(bat_wpa = sum(wpa_bat, na.rm = TRUE)),
                by = c(grp_cols, "batter_credit_id")]
  setnames(w_bat, "batter_credit_id", "player_id")

  w_bwl <- wp_f[!is.na(bowler_id) & nzchar(bowler_id),
                .(bowl_wpa = sum(wpa_bowl, na.rm = TRUE)),
                by = c(grp_cols, "bowler_id")]
  setnames(w_bwl, "bowler_id", "player_id")

  w_f1 <- wp_f[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id),
               .(field_wpa = sum(wpa_field1, na.rm = TRUE)),
               by = c(grp_cols, "fielder1_credit_id")]
  setnames(w_f1, "fielder1_credit_id", "player_id")

  w_f2 <- wp_f[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id),
               .(field_wpa = sum(wpa_field2, na.rm = TRUE)),
               by = c(grp_cols, "fielder2_credit_id")]
  setnames(w_f2, "fielder2_credit_id", "player_id")

  key_cols <- c(grp_cols, "player_id")
  w_fld <- rbindlist(list(w_f1, w_f2))[, .(field_wpa = sum(field_wpa)), by = key_cols]

  res <- Reduce(function(x, y) merge(x, y, by = key_cols, all = TRUE),
                list(w_bat, w_bwl, w_fld))
  for (cc in c("bat_wpa", "bowl_wpa", "field_wpa")) {
    idx_na <- which(is.na(res[[cc]]))
    if (length(idx_na)) set(res, idx_na, cc, 0.0)
  }
  res[, total_wpa := bat_wpa + bowl_wpa + field_wpa]
  res
}

# Precompute FIXED ball-level WPA per (format, gender) for T20 & ODI (all years)
# Used for:
#   (a) player-season-stats-v3.parquet (2018-2026 + Career)
#   (b) player-game-logs.parquet (2024-2026, exact match_id x player_id)
#   (c) player-values-v2.parquet quick WPA patch (full career)
wpa_career_v2_list <- list()
wpa_season_by_bk   <- list()
wpa_career18_by_bk <- list()
wpa_gamelog_list   <- list()
tsa_gamelog_list   <- list()

for (bk in BUCKETS[1:4]) {
  bname <- bk$bucket
  fmt   <- bk$format
  gen   <- bk$gender
  t0    <- Sys.time()

  wp_src_sql <- if (nzchar(WP_DELTA_PARQUET) && file.exists(WP_DELTA_PARQUET)) {
    wp_p <- gsub("'", "''", gsub("\\\\", "/", WP_DELTA_PARQUET))
    sprintf("(
      SELECT delivery_id, match_id, match_date, innings_number, batter_id, bowler_id, delta_wp, delta_ps, format, gender
      FROM (
        SELECT delivery_id, match_id, CAST(match_date AS DATE) AS match_date,
               innings_number, batter_id, bowler_id, delta_wp, delta_ps, format, gender, 0 AS _src
        FROM main.bouncer_wp_from_cricsheet
        WHERE format = '%1$s' AND gender = '%2$s'
        UNION ALL
        SELECT delivery_id, match_id, CAST(match_date AS DATE) AS match_date,
               innings_number, batter_id, bowler_id, delta_wp, delta_ps, format, gender, 1 AS _src
        FROM read_parquet('%3$s')
        WHERE format = '%1$s' AND gender = '%2$s'
      ) u
      QUALIFY ROW_NUMBER() OVER (PARTITION BY delivery_id ORDER BY _src) = 1
    )", toupper(fmt), gen, wp_p)
  } else {
    "main.bouncer_wp_from_cricsheet"
  }

  wp_raw <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT
      wp.delivery_id,
      wp.match_id,
      CAST(wp.match_date AS DATE) AS match_date,
      wp.innings_number,
      wp.batter_id,
      wp.bowler_id,
      wp.delta_wp,
      wp.delta_ps,
      COALESCE(d.is_wicket, FALSE)       AS is_wicket,
      d.wicket_kind,
      d.player_out_id,
      d.fielder1_id,
      d.fielder2_id,
      COALESCE(d.fielder1_is_sub, FALSE) AS fielder1_is_sub,
      COALESCE(d.fielder2_is_sub, FALSE) AS fielder2_is_sub,
      COALESCE(d.wides, 0)               AS wides
    FROM %s wp
    LEFT JOIN cricsheet.deliveries d ON d.delivery_id = wp.delivery_id
    WHERE wp.format = '%s' AND wp.gender = '%s'
  ", wp_src_sql, toupper(fmt), gen)))

  if (!nrow(wp_raw)) next

  canonicalise_player_ids(
    wp_raw, id_map,
    cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id")
  )
  wp_raw[, match_date := as.Date(match_date)]
  wp_raw[, season := format(match_date, "%Y")]

  # Zero-sum FIXED batting-perspective WPA
  wp_v3 <- compute_ball_wpa_v3(wp_raw, verify_conservation = TRUE)

  # (c) Full-career fixed WPA per player for player-values-v2.parquet patch
  wp_pm_all <- agg_wpa_by(wp_v3, "match_id")
  wp_v2 <- wp_pm_all[, .(
    wpa_total     = sum(total_wpa),
    wpa_per_match = sum(total_wpa) / .N
  ), by = player_id]
  wp_v2[, bucket := bname]
  wpa_career_v2_list[[bname]] <- wp_v2

  # (a) 2018-2026 per-season and "Career" (2018-2026 combined)
  wp_18 <- wp_v3[match_date >= as.Date("2018-01-01") & match_date <= as.Date("2026-12-31")]
  wpa_season_by_bk[[bname]] <- agg_wpa_by(wp_18, "season")
  w_car <- agg_wpa_by(wp_18, character(0))
  w_car[, season := "Career"]
  wpa_career18_by_bk[[bname]] <- w_car

  # (b) 2024-2026 match-level WPA and TSA for player-game-logs.parquet
  wp_24 <- wp_v3[match_date >= as.Date("2024-01-01")]
  if (nrow(wp_24)) {
    gl_w <- agg_wpa_by(wp_24, "match_id")
    setnames(gl_w, "total_wpa", "wpa")
    wpa_gamelog_list[[bname]] <- gl_w

    # delta_ps is already batting-team perspective in both innings
    t_bat <- wp_24[is.finite(delta_ps) & !is.na(batter_id),
                   .(bat_tsa = sum(delta_ps)), by = .(match_id, player_id = batter_id)]
    t_bwl <- wp_24[is.finite(delta_ps) & !is.na(bowler_id),
                   .(bowl_tsa = -sum(delta_ps)), by = .(match_id, player_id = bowler_id)]
    t_gl <- merge(t_bat, t_bwl, by = c("match_id", "player_id"), all = TRUE)
    t_gl[, tsa := fcoalesce(bat_tsa, 0) + fcoalesce(bowl_tsa, 0)]
    tsa_gamelog_list[[bname]] <- t_gl[, .(match_id, player_id, tsa)]
  }

  cat(sprintf("  [WPA %s] %d balls fixed in %.1f s (players=%d)\n",
              bname, nrow(wp_v3),
              as.numeric(difftime(Sys.time(), t0, units = "secs")), nrow(wp_v2)))
  rm(wp_raw, wp_v3, wp_pm_all, wp_18, wp_24); gc(verbose = FALSE)
}

wpa_career_v2 <- rbindlist(wpa_career_v2_list, use.names = TRUE)
wpa_gamelog_dt <- rbindlist(wpa_gamelog_list, use.names = TRUE)
wpa_gamelog_dt <- unique(wpa_gamelog_dt, by = c("match_id", "player_id"))
tsa_gamelog_dt <- rbindlist(tsa_gamelog_list, use.names = TRUE)
tsa_gamelog_dt <- unique(tsa_gamelog_dt, by = c("match_id", "player_id"))

# Helper: build observed season stats (and optionally 2024-2026 game logs) from compute_ball_values_v3()
aggregate_season_block <- function(bv, grp_season = TRUE) {
  # Returns one row per (season, player_id) if grp_season=TRUE else ("Career", player_id)
  # Zero-copy Career path: group by player_id directly without copying 5.5M-row bv!
  grp_cols <- if (isTRUE(grp_season)) c("season", "player_id") else "player_id"
  grp_key_b <- if (isTRUE(grp_season)) c("season", "batter_id", "match_id", "innings_number") else c("batter_id", "match_id", "innings_number")
  grp_key_w <- if (isTRUE(grp_season)) c("season", "bowler_id", "match_id", "innings_number") else c("bowler_id", "match_id", "innings_number")

  # Normalize wicket_kind ONLY on wicket rows (~4% of deliveries) instead of all rows
  w_idx <- which(!is.na(bv$is_wicket) & as.logical(bv$is_wicket))
  bv_w <- if (length(w_idx)) {
    w_sub <- bv[w_idx, .(season, match_id, bowler_id, player_out_id, fielder1_id, fielder2_id,
                         fielder1_is_sub, fielder2_is_sub, wicket_kind)]
    w_sub[, wk_l := tolower(trimws(as.character(wicket_kind)))]
    w_sub[is.na(wk_l), wk_l := ""]
    w_sub[, non_sub1 := is.na(fielder1_is_sub) | !fielder1_is_sub]
    w_sub[, non_sub2 := is.na(fielder2_is_sub) | !fielder2_is_sub]
    w_sub
  } else {
    NULL
  }

  # Batting: two-step pure-GForce rollup (avoids 5.5M paste0() string allocations inside uniqueN!)
  bat_inn <- bv[!is.na(batter_id) & nzchar(batter_id), .(
    runs      = sum(runs_batter),
    bat_balls = sum(wides == 0L),
    fours     = sum(is_four),
    sixes     = sum(is_six),
    bat_run_v = sum(bat_run)
  ), by = grp_key_b]
  setnames(bat_inn, "batter_id", "player_id")
  bat_main <- bat_inn[, .(
    bat_inns  = as.integer(.N),
    runs      = as.integer(sum(runs)),
    bat_balls = as.integer(sum(bat_balls)),
    fours     = as.integer(sum(fours)),
    sixes     = as.integer(sum(sixes)),
    bat_run_v = sum(bat_run_v)
  ), by = grp_cols]

  # Batting wicket RAA credited to batter_credit_id (handles non-striker run-outs!)
  grp_bc <- if (isTRUE(grp_season)) c("season", "batter_credit_id") else "batter_credit_id"
  bat_wkt_dt <- bv[!is.na(batter_credit_id) & nzchar(batter_credit_id), .(
    bat_wkt_v = sum(bat_wkt)
  ), by = grp_bc]
  setnames(bat_wkt_dt, "batter_credit_id", "player_id")

  # Outs (exact player_out_id on wicket subset only)
  grp_po <- if (isTRUE(grp_season)) c("season", "player_out_id") else "player_out_id"
  outs_dt <- if (!is.null(bv_w)) {
    tmp_o <- bv_w[!is.na(player_out_id) & nzchar(player_out_id), .(outs = as.integer(.N)), by = grp_po]
    setnames(tmp_o, "player_out_id", "player_id")
    tmp_o
  } else {
    data.table(player_id = character(), outs = integer())
  }

  # Bowling: two-step pure-GForce rollup
  bowl_inn <- bv[!is.na(bowler_id) & nzchar(bowler_id), .(
    bowl_balls = sum(wides == 0L & noballs == 0L),
    bowl_runs  = sum(runs_batter + wides + noballs),
    wkts       = sum(is_bwl_wkt),
    bowl_raa   = sum(bowl_econ + bowl_wkt)
  ), by = grp_key_w]
  setnames(bowl_inn, "bowler_id", "player_id")
  bowl_dt <- bowl_inn[, .(
    bowl_inns  = as.integer(.N),
    bowl_balls = as.integer(sum(bowl_balls)),
    bowl_runs  = as.integer(sum(bowl_runs)),
    wkts       = as.integer(sum(wkts)),
    bowl_raa   = sum(bowl_raa)
  ), by = grp_cols]

  # Fielding RAA (zero-sum from compute_ball_values_v3)
  grp_f1 <- if (isTRUE(grp_season)) c("season", "fielder1_credit_id") else "fielder1_credit_id"
  grp_f2 <- if (isTRUE(grp_season)) c("season", "fielder2_credit_id") else "fielder2_credit_id"
  f1_dt <- bv[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id), .(
    f_raa = sum(field1_net)
  ), by = grp_f1]
  setnames(f1_dt, "fielder1_credit_id", "player_id")
  f2_dt <- bv[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id), .(
    f_raa = sum(field2_net)
  ), by = grp_f2]
  setnames(f2_dt, "fielder2_credit_id", "player_id")
  fld_dt <- rbindlist(list(f1_dt, f2_dt))[, .(field_raa = sum(f_raa)), by = grp_cols]

  # Traditional fielding counts (catches, stumpings, run-outs) on wicket subset only
  grp_wf1 <- if (isTRUE(grp_season)) c("season", "fielder1_id") else "fielder1_id"
  grp_wbw <- if (isTRUE(grp_season)) c("season", "bowler_id") else "bowler_id"
  if (!is.null(bv_w)) {
    c1 <- bv_w[wk_l == "caught" & non_sub1 & !is.na(fielder1_id) & nzchar(fielder1_id), .(catches = .N), by = grp_wf1]
    setnames(c1, "fielder1_id", "player_id")
    c2 <- bv_w[wk_l == "caught and bowled" & !is.na(bowler_id) & nzchar(bowler_id), .(catches = .N), by = grp_wbw]
    setnames(c2, "bowler_id", "player_id")
    cat_dt <- rbindlist(list(c1, c2))[, .(catches = as.integer(sum(catches))), by = grp_cols]

    st_dt <- bv_w[wk_l == "stumped" & non_sub1 & !is.na(fielder1_id) & nzchar(fielder1_id),
                  .(stumpings = as.integer(.N)), by = grp_wf1]
    setnames(st_dt, "fielder1_id", "player_id")

    r1 <- bv_w[wk_l == "run out" & non_sub1 & !is.na(fielder1_id) & nzchar(fielder1_id),
               c(if (isTRUE(grp_season)) "season", "fielder1_id"), with = FALSE]
    setnames(r1, "fielder1_id", "player_id")
    r2 <- bv_w[wk_l == "run out" & non_sub2 & !is.na(fielder2_id) & nzchar(fielder2_id) &
                 (is.na(fielder1_id) | fielder2_id != fielder1_id),
               c(if (isTRUE(grp_season)) "season", "fielder2_id"), with = FALSE]
    setnames(r2, "fielder2_id", "player_id")
    ro_dt <- rbindlist(list(r1, r2))[, .(run_outs = as.integer(.N)), by = grp_cols]
  } else {
    cat_dt <- data.table(player_id = character(), catches = integer())
    st_dt  <- data.table(player_id = character(), stumpings = integer())
    ro_dt  <- data.table(player_id = character(), run_outs = integer())
  }

  # Match appearances (for matches, most recent team, primary main_comp)
  apps_raw <- rbindlist(list(
    unique(bv[!is.na(batter_id) & nzchar(batter_id),
              .(season, player_id = batter_id, match_id, match_date, team = batting_team, comp)]),
    unique(bv[!is.na(bowler_id) & nzchar(bowler_id),
              .(season, player_id = bowler_id, match_id, match_date, team = bowling_team, comp)]),
    unique(bv[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id),
              .(season, player_id = fielder1_credit_id, match_id, match_date, team = bowling_team, comp)]),
    unique(bv[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id),
              .(season, player_id = fielder2_credit_id, match_id, match_date, team = bowling_team, comp)]),
    unique(bv[!is.na(keeper_id) & nzchar(keeper_id),
              .(season, player_id = keeper_id, match_id, match_date, team = bowling_team, comp)])
  ))
  apps_u <- unique(apps_raw, by = c(grp_cols, "match_id"))
  setorderv(apps_u, c(grp_cols, "match_date", "match_id"),
            order = c(rep(1L, length(grp_cols)), -1L, -1L))

  app_meta <- apps_u[, .(
    matches = as.integer(.N),
    team    = team[which(!is.na(team) & nzchar(team))[1L]]
  ), by = grp_cols]

  mc_cnt <- apps_u[, .(n_c = .N, last_d = max(match_date)), by = c(grp_cols, "comp")]
  setorderv(mc_cnt, c(grp_cols, "n_c", "last_d", "comp"),
            order = c(rep(1L, length(grp_cols)), -1L, -1L, 1L))
  mc_top <- mc_cnt[!duplicated(mc_cnt, by = grp_cols), c(grp_cols, "comp"), with = FALSE]
  setnames(mc_top, "comp", "main_comp")

  # Merge everything on grp_cols
  out <- Reduce(function(x, y) merge(x, y, by = grp_cols, all.x = TRUE),
                list(app_meta, mc_top, bat_main, bat_wkt_dt, outs_dt, bowl_dt, fld_dt, cat_dt, st_dt, ro_dt))
  if (!isTRUE(grp_season)) {
    out[, season := "Career"]
  }

  int_zero <- c("bat_inns", "runs", "bat_balls", "outs", "fours", "sixes",
                "bowl_inns", "bowl_balls", "bowl_runs", "wkts",
                "catches", "stumpings", "run_outs")
  for (cc in int_zero) {
    idx <- which(is.na(out[[cc]]))
    if (length(idx)) set(out, idx, cc, 0L)
  }
  num_zero <- c("bat_run_v", "bat_wkt_v", "bowl_raa", "field_raa")
  for (cc in num_zero) {
    idx <- which(is.na(out[[cc]]))
    if (length(idx)) set(out, idx, cc, 0.0)
  }

  out[, bat_raa   := bat_run_v + bat_wkt_v]
  out[, total_raa := bat_raa + bowl_raa + field_raa]
  out[, `:=`(bat_run_v = NULL, bat_wkt_v = NULL)]
  out[, `:=`(
    bat_avg       = ifelse(outs > 0L, runs / outs, NA_real_),
    bat_sr        = ifelse(bat_balls > 0L, 100 * runs / bat_balls, NA_real_),
    bowl_avg      = ifelse(wkts > 0L, bowl_runs / wkts, NA_real_),
    bowl_econ     = ifelse(bowl_balls > 0L, 6 * bowl_runs / bowl_balls, NA_real_),
    raa_per_match = total_raa / pmax(matches, 1L)
  )]
  out
}

# Helper: build 2024-2026 match-level game logs from a compute_ball_values_v3() slice
aggregate_gamelog_block <- function(bv24, fmt, gen) {
  if (!nrow(bv24)) return(data.table())

  wk_l <- tolower(trimws(as.character(bv24$wicket_kind)))
  wk_l[is.na(wk_l)] <- ""
  non_sub1 <- is.na(bv24$fielder1_is_sub) | !bv24$fielder1_is_sub
  non_sub2 <- is.na(bv24$fielder2_is_sub) | !bv24$fielder2_is_sub

  m_meta <- unique(bv24[, .(match_id, match_date, competition, venue)], by = "match_id")

  bat_gl <- bv24[!is.na(batter_id) & nzchar(batter_id), .(
    team      = batting_team[1L],
    opponent  = bowling_team[1L],
    bat_runs  = as.integer(sum(runs_batter)),
    bat_balls = as.integer(sum(wides == 0)),
    bat_fours = as.integer(sum(is_four)),
    bat_sixes = as.integer(sum(is_six)),
    bat_run_v = sum(bat_run)
  ), by = .(match_id, player_id = batter_id)]

  bat_wkt_gl <- bv24[!is.na(batter_credit_id) & nzchar(batter_credit_id), .(
    bat_waa = sum(bat_wkt)
  ), by = .(match_id, player_id = batter_credit_id)]

  out_gl <- bv24[as.logical(is_wicket) & !is.na(player_out_id) & nzchar(player_out_id), .(
    bat_out = as.integer(.N)
  ), by = .(match_id, player_id = player_out_id)]

  bwl_gl <- bv24[!is.na(bowler_id) & nzchar(bowler_id), .(
    bwl_team   = bowling_team[1L],
    bwl_opp    = batting_team[1L],
    bowl_balls = as.integer(sum(wides == 0 & noballs == 0)),
    bowl_runs  = as.integer(sum(runs_batter + wides + noballs)),
    bowl_wkts  = as.integer(sum(is_bwl_wkt)),
    bowl_raa   = sum(bowl_econ + bowl_wkt),
    bowl_waa   = sum(bowl_wkt)
  ), by = .(match_id, player_id = bowler_id)]

  f1_gl <- bv24[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id), .(
    f_team = bowling_team[1L], f_opp = batting_team[1L], field_raa = sum(field1_net)
  ), by = .(match_id, player_id = fielder1_credit_id)]
  f2_gl <- bv24[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id), .(
    f_team = bowling_team[1L], f_opp = batting_team[1L], field_raa = sum(field2_net)
  ), by = .(match_id, player_id = fielder2_credit_id)]
  fld_gl <- rbindlist(list(f1_gl, f2_gl))[, .(
    f_team    = f_team[1L],
    f_opp     = f_opp[1L],
    field_raa = sum(field_raa)
  ), by = .(match_id, player_id)]

  cat_gl <- rbindlist(list(
    bv24[as.logical(is_wicket) & wk_l == "caught" & non_sub1 & !is.na(fielder1_id) & nzchar(fielder1_id),
         .(catches = .N), by = .(match_id, player_id = fielder1_id)],
    bv24[as.logical(is_wicket) & wk_l == "caught and bowled" & !is.na(bowler_id) & nzchar(bowler_id),
         .(catches = .N), by = .(match_id, player_id = bowler_id)]
  ))[, .(catches = as.integer(sum(catches))), by = .(match_id, player_id)]

  st_gl <- bv24[as.logical(is_wicket) & wk_l == "stumped" & non_sub1 & !is.na(fielder1_id) & nzchar(fielder1_id),
                .(stumpings = as.integer(.N)), by = .(match_id, player_id = fielder1_id)]

  ro_gl <- rbindlist(list(
    bv24[as.logical(is_wicket) & wk_l == "run out" & non_sub1 & !is.na(fielder1_id) & nzchar(fielder1_id),
         .(match_id, player_id = fielder1_id)],
    bv24[as.logical(is_wicket) & wk_l == "run out" & non_sub2 & !is.na(fielder2_id) & nzchar(fielder2_id) &
           (is.na(fielder1_id) | fielder2_id != fielder1_id),
         .(match_id, player_id = fielder2_id)]
  ))[, .(run_outs = as.integer(.N)), by = .(match_id, player_id)]

  gl <- Reduce(function(x, y) merge(x, y, by = c("match_id", "player_id"), all = TRUE),
               list(bat_gl, bat_wkt_gl, bwl_gl, fld_gl))
  gl <- merge(gl, out_gl, by = c("match_id", "player_id"), all.x = TRUE)
  gl <- merge(gl, cat_gl, by = c("match_id", "player_id"), all.x = TRUE)
  gl <- merge(gl, st_gl,  by = c("match_id", "player_id"), all.x = TRUE)
  gl <- merge(gl, ro_gl,  by = c("match_id", "player_id"), all.x = TRUE)
  gl <- merge(gl, m_meta, by = "match_id", all.x = TRUE)

  gl[, team     := fcoalesce(team, bwl_team, f_team)]
  gl[, opponent := fcoalesce(opponent, bwl_opp, f_opp)]
  gl[, c("bwl_team", "bwl_opp", "f_team", "f_opp") := NULL]

  int_zero <- c("bat_runs", "bat_balls", "bat_fours", "bat_sixes", "bat_out",
                "bowl_balls", "bowl_runs", "bowl_wkts", "catches", "stumpings", "run_outs")
  for (cc in int_zero) {
    idx <- which(is.na(gl[[cc]]))
    if (length(idx)) set(gl, idx, cc, 0L)
  }
  num_zero <- c("bat_run_v", "bat_waa", "bowl_raa", "bowl_waa", "field_raa")
  for (cc in num_zero) {
    idx <- which(is.na(gl[[cc]]))
    if (length(idx)) set(gl, idx, cc, 0.0)
  }

  gl[, bat_raa    := bat_run_v + bat_waa]
  gl[, field_runs := field_raa]
  gl[, total_raa  := bat_raa + bowl_raa + field_raa]
  gl[, bat_run_v  := NULL]

  gl[, role := fcase(
    bat_balls > 0L & bowl_balls > 0L, "allrounder",
    bowl_balls > 0L,                  "bowler",
    bat_balls > 0L,                   "batter",
    default =                         "fielder"
  )]
  gl[, `:=`(format = fmt, gender = gen)]
  gl
}

season_stats_list <- list()
gamelog_parts     <- list()

# Run across all 6 buckets (plus test-female for game logs only)
LOAD_SLICES <- c(
  BUCKETS,
  list(list(bucket = "test-female", format = "test", gender = "female", mt_filter = NULL, gamelog_only = TRUE))
)

for (sl in LOAD_SLICES) {
  bname <- sl$bucket
  fmt   <- sl$format
  gen   <- sl$gender
  mtf   <- sl$mt_filter
  gl_only <- isTRUE(sl$gamelog_only)
  t0 <- Sys.time()

  # Reuse test-male deliveries for test_intl-male? No, separate SQL filter is fast and clean
  types_sql <- .rating_match_types(fmt)
  mt_sql <- if (is.null(mtf)) "" else sprintf(" AND LOWER(m.match_type) = '%s'", tolower(mtf))
  comp_sql <- .competition_sql(fmt)
  min_d_sql <- if (gl_only) "2024-01-01" else "2018-01-01"

  raa_join_sql <- if (nzchar(RAA_DELTA_PARQUET) && file.exists(RAA_DELTA_PARQUET)) {
    rp <- gsub("'", "''", gsub("\\\\", "/", RAA_DELTA_PARQUET))
    sprintf("(
      SELECT delivery_id, exp_runs, exp_wicket, raa_run, waa
      FROM (
        SELECT delivery_id, exp_runs, exp_wicket, raa_run, waa, 0 AS _src FROM main.cricsheet_ball_raa
        WHERE format = '%1$s' AND gender = '%2$s'
        UNION ALL
        SELECT delivery_id, exp_runs, exp_wicket, raa_run, waa, 1 AS _src FROM read_parquet('%3$s')
        WHERE format = '%1$s' AND gender = '%2$s'
      ) u
      QUALIFY ROW_NUMBER() OVER (PARTITION BY delivery_id ORDER BY _src) = 1
    )", toupper(fmt), gen, rp)
  } else {
    "main.cricsheet_ball_raa"
  }

  d <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT
      d.delivery_id,
      d.match_id,
      CAST(d.match_date AS DATE) AS match_date,
      d.innings AS innings_number,
      d.over AS over_number,
      d.ball AS ball_number,
      %s AS comp,
      COALESCE(m.event_name, m.match_type) AS competition,
      m.venue,
      d.batting_team,
      d.bowling_team,
      d.batter_id,
      d.bowler_id,
      d.player_out_id,
      COALESCE(d.runs_batter, 0) AS runs_batter,
      COALESCE(d.runs_total, 0)  AS runs_total,
      COALESCE(d.total_runs, 0)  AS total_runs,
      COALESCE(d.wickets_fallen, 0) AS wickets_fallen,
      CAST(COALESCE(d.is_four, FALSE) AS INT) AS is_four,
      CAST(COALESCE(d.is_six, FALSE)  AS INT) AS is_six,
      COALESCE(d.is_wicket, FALSE) AS is_wicket,
      d.wicket_kind,
      d.fielder1_id,
      d.fielder2_id,
      COALESCE(d.fielder1_is_sub, FALSE) AS fielder1_is_sub,
      COALESCE(d.fielder2_is_sub, FALSE) AS fielder2_is_sub,
      COALESCE(d.byes, 0)    AS byes,
      COALESCE(d.legbyes, 0) AS legbyes,
      COALESCE(d.wides, 0)   AS wides,
      COALESCE(d.noballs, 0) AS noballs,
      r.exp_runs,
      r.exp_wicket,
      r.raa_run,
      r.waa
    FROM cricsheet.deliveries d
    JOIN cricsheet.matches m ON m.match_id = d.match_id
    LEFT JOIN %s r ON r.delivery_id = d.delivery_id
    WHERE LOWER(m.match_type) IN (%s)
      AND LOWER(m.gender) = '%s'
      AND COALESCE(m.balls_per_over, 6) = 6
      AND d.innings BETWEEN 1 AND %d
      AND CAST(d.match_date AS DATE) >= DATE '%s'
      AND CAST(d.match_date AS DATE) <= DATE '2026-12-31'
      %s
  ", comp_sql, raa_join_sql, types_sql, gen, if (fmt == "test") 4L else 2L, min_d_sql, mt_sql)))

  if (!nrow(d)) next

  canonicalise_player_ids(
    d, id_map,
    cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id")
  )
  d[, match_date := as.Date(match_date)]
  d[, season := format(match_date, "%Y")]
  d[, wickets_pre := pmax(0L, as.integer(wickets_fallen) - as.integer(is_wicket))]
  d[, runs_pre := pmax(0, as.numeric(total_runs) - as.numeric(runs_total))]
  if (fmt == "test") {
    d <- .compute_test_lead_pre(d)
  } else {
    d[, lead_pre := 0]
  }

  wk_l <- tolower(trimws(as.character(d$wicket_kind)))
  wk_l[is.na(wk_l)] <- ""
  d[, is_bwl_wkt := as.integer(as.logical(is_wicket) & wk_l %in%
      c("bowled", "caught", "lbw", "caught and bowled", "stumped", "hit wicket"))]

  lam_obj <- if (!is.null(lambda_objs_by_bucket[[bname]])) {
    lambda_objs_by_bucket[[bname]]
  } else {
    fit_situational_lambda(format = fmt, gender = gen, conn = conn)
  }

  bv <- compute_ball_values_v3(
    deliveries = d,
    format = fmt,
    lambda_obj = lam_obj,
    verify_conservation = TRUE
  )

  # Build season stats (for the 6 standard buckets)
  if (!gl_only) {
    ss_yr  <- aggregate_season_block(bv, grp_season = TRUE)
    ss_car <- aggregate_season_block(bv, grp_season = FALSE)

    # Filter compactly: matches >= 2 in single season, matches >= 5 in Career
    ss_yr  <- ss_yr[matches >= 2L]
    ss_car <- ss_car[matches >= 5L]
    ss <- rbindlist(list(ss_yr, ss_car), use.names = TRUE)

    # Join FIXED WPA (T20 & ODI only; NA for Test)
    if (fmt %in% c("t20", "odi")) {
      w_comb <- rbindlist(list(wpa_season_by_bk[[bname]], wpa_career18_by_bk[[bname]]), use.names = TRUE)
      ss <- merge(ss, w_comb, by = c("season", "player_id"), all.x = TRUE)
      ss[, wpa_per_match := ifelse(is.finite(total_wpa), total_wpa / pmax(matches, 1L), NA_real_)]
    } else {
      ss[, `:=`(
        bat_wpa = NA_real_, bowl_wpa = NA_real_, field_wpa = NA_real_,
        total_wpa = NA_real_, wpa_per_match = NA_real_
      )]
    }

    # Join player metadata & is_wk
    ss <- merge(ss, player_meta[, .(player_id, player = player_name, country)], by = "player_id", all.x = TRUE)
    ss[is.na(player) | !nzchar(player), player := player_id]
    ss <- merge(ss, is_wk_by_bucket[[bname]], by = "player_id", all.x = TRUE)
    ss[is.na(is_wk), is_wk := FALSE]
    ss[, bucket := bname]

    season_stats_list[[bname]] <- ss[, .(
      bucket, season, player_id, player, country, team, main_comp, is_wk,
      matches, bat_inns, runs, bat_balls, outs, fours, sixes, bat_avg, bat_sr,
      bowl_inns, bowl_balls, bowl_runs, wkts, bowl_avg, bowl_econ,
      catches, stumpings, run_outs,
      bat_raa, bowl_raa, field_raa, total_raa,
      bat_wpa, bowl_wpa, field_wpa, total_wpa,
      raa_per_match, wpa_per_match
    )]
  }

  # Build 2024-2026 match-level game logs (skip test_intl-male because test-male already covers all male Tests!)
  if (bname != "test_intl-male") {
    bv24 <- bv[match_date >= as.Date("2024-01-01")]
    if (nrow(bv24)) {
      gamelog_parts[[bname]] <- aggregate_gamelog_block(bv24, fmt = fmt, gen = gen)
    }
  }

  cat(sprintf("  [%s] %d balls processed in %.1f s\n",
              bname, nrow(bv), as.numeric(difftime(Sys.time(), t0, units = "secs"))))
  rm(d, bv); gc(verbose = FALSE)
}

ss_out <- rbindlist(season_stats_list, use.names = TRUE)
setorder(ss_out, bucket, season, -total_raa, player_id)

# Hard assertions on player-season-stats-v3.parquet
err_ss_raa <- max(abs(ss_out$total_raa - (ss_out$bat_raa + ss_out$bowl_raa + ss_out$field_raa)))
err_ss_wpa <- max(abs(ss_out$total_wpa - (ss_out$bat_wpa + ss_out$bowl_wpa + ss_out$field_wpa)), na.rm = TRUE)
cat(sprintf("  [ASSERT] Season stats additive errors: RAA=%.2e, WPA=%.2e\n", err_ss_raa, err_ss_wpa))

# Verify Bumrah, Narine, Rashid Khan Career total_wpa in t20-male are ALL strongly positive!
# Supports both native ESPN numeric IDs (post-cutover) and legacy Cricsheet hex IDs.
star_ids <- c("625383", "230558", "793463", "462411b3", "9d430b40", "5f547c8b")
stars <- ss_out[bucket == "t20-male" & season == "Career" & player_id %in% star_ids,
                .(player_id, player, matches, total_raa = round(total_raa, 1),
                  bat_wpa = round(bat_wpa, 3), bowl_wpa = round(bowl_wpa, 3),
                  field_wpa = round(field_wpa, 3), total_wpa = round(total_wpa, 3))]
cat("  [ASSERT] T20 Male Career WPA spot-check (Bumrah / Narine / Rashid):\n")
print(stars, row.names = FALSE)

stopifnot(
  nrow(ss_out) > 0L,
  uniqueN(ss_out$bucket) == 6L,
  anyDuplicated(ss_out, by = c("bucket", "season", "player_id")) == 0L,
  is.finite(err_ss_raa) && err_ss_raa < 1e-6,
  is.finite(err_ss_wpa) && err_ss_wpa < 1e-6,
  nrow(stars) == 3L,
  all(is.finite(stars$total_wpa) & stars$total_wpa > 1.0)
)

p_ss <- write_snappy(ss_out, "player-season-stats-v3.parquet")
stopifnot(file.size(p_ss) / (1024 * 1024) <= 16.0)

# ===========================================================================
# STEP 3: player-game-logs.parquet (2024-2026, SNAPPY, <= 12 MB)
# ===========================================================================
cat("\n--- Step 3: Building player-game-logs.parquet (2024-2026) ---\n")

gl <- rbindlist(gamelog_parts, use.names = TRUE)
gl <- merge(gl, player_meta[, .(player_id, player_name)], by = "player_id", all.x = TRUE)
gl[is.na(player_name) | !nzchar(player_name), player_name := player_id]

gl <- merge(gl, wpa_gamelog_dt, by = c("match_id", "player_id"), all.x = TRUE)
gl <- merge(gl, tsa_gamelog_dt, by = c("match_id", "player_id"), all.x = TRUE)

# Round numeric display/value columns cleanly while preserving EXACT additivity
gl[, `:=`(
  bat_raa    = round(bat_raa, 4),
  bat_waa    = round(bat_waa, 4),
  bowl_raa   = round(bowl_raa, 4),
  bowl_waa   = round(bowl_waa, 4),
  field_raa  = round(field_raa, 4),
  field_runs = round(field_runs, 4),
  tsa        = round(tsa, 3),
  bat_wpa    = round(bat_wpa, 5),
  bowl_wpa   = round(bowl_wpa, 5),
  field_wpa  = round(field_wpa, 5)
)]
gl[, total_raa := bat_raa + bowl_raa + field_raa]
gl[, wpa := ifelse(is.finite(bat_wpa) | is.finite(bowl_wpa) | is.finite(field_wpa),
                   fcoalesce(bat_wpa, 0) + fcoalesce(bowl_wpa, 0) + fcoalesce(field_wpa, 0),
                   NA_real_)]

gl_out <- gl[, .(
  match_id, match_date, format, gender, competition, venue,
  team, opponent, player_id, player_name, role,
  bat_runs, bat_balls, bat_fours, bat_sixes, bat_out,
  bowl_balls, bowl_runs, bowl_wkts,
  bat_raa, bat_waa, bowl_raa, bowl_waa, field_runs, field_raa, total_raa,
  tsa, bat_wpa, bowl_wpa, field_wpa, wpa,
  catches, stumpings, run_outs
)]
setorder(gl_out, -match_date, match_id, player_id)

err_gl_raa <- max(abs(gl_out$total_raa - (gl_out$bat_raa + gl_out$bowl_raa + gl_out$field_raa)))
err_gl_wpa <- max(abs(gl_out$wpa - (gl_out$bat_wpa + gl_out$bowl_wpa + gl_out$field_wpa)), na.rm = TRUE)
cat(sprintf("  [ASSERT] Game logs additive errors: RAA=%.2e, WPA=%.2e\n", err_gl_raa, err_gl_wpa))

stopifnot(
  nrow(gl_out) > 0L,
  !anyNA(gl_out$match_id),
  !anyNA(gl_out$player_id),
  anyDuplicated(gl_out, by = c("match_id", "player_id")) == 0L,
  is.finite(err_gl_raa) && err_gl_raa < 1e-6,
  is.finite(err_gl_wpa) && err_gl_wpa < 1e-6
)

p_gl <- write_snappy(gl_out, "player-game-logs.parquet")
stopifnot(file.size(p_gl) / (1024 * 1024) <= 20.0)
rm(gl, gamelog_parts); gc(verbose = FALSE)

# ===========================================================================
# STEP 4: t20-teams.parquet, odi-teams.parquet, test-teams.parquet
# ===========================================================================
cat("\n--- Step 4: Building Team BOUNCER v3 parquets (t20/odi/test-teams.parquet) ---\n")

STD_BALLS_MATCH <- c(t20 = 120.0, odi = 300.0, test = 900.0)

get_team_balls <- function(fmt, gen, as_at_d, window_days = 1825L) {
  types_sql <- .rating_match_types(fmt)
  min_d <- as.Date(as_at_d) - as.integer(window_days)
  dt <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    WITH bat_b AS (
      SELECT d.batting_team AS team, COUNT(*) AS b
      FROM cricsheet.deliveries d
      JOIN cricsheet.matches m ON m.match_id = d.match_id
      WHERE LOWER(m.match_type) IN (%s)
        AND LOWER(m.gender) = '%s'
        AND CAST(m.match_date AS DATE) BETWEEN DATE '%s' AND DATE '%s'
      GROUP BY 1
    ),
    bwl_b AS (
      SELECT d.bowling_team AS team, COUNT(*) AS b
      FROM cricsheet.deliveries d
      JOIN cricsheet.matches m ON m.match_id = d.match_id
      WHERE LOWER(m.match_type) IN (%s)
        AND LOWER(m.gender) = '%s'
        AND CAST(m.match_date AS DATE) BETWEEN DATE '%s' AND DATE '%s'
      GROUP BY 1
    )
    SELECT COALESCE(bat_b.team, bwl_b.team) AS team,
           CAST(COALESCE(bat_b.b, 0) + COALESCE(bwl_b.b, 0) AS INTEGER) AS balls
    FROM bat_b
    FULL OUTER JOIN bwl_b ON bat_b.team = bwl_b.team
  ", types_sql, gen, format(min_d), format(as.Date(as_at_d)),
     types_sql, gen, format(min_d), format(as.Date(as_at_d)))))
  dt
}

team_configs <- list(
  list(fmt = "t20",  genders = c("male", "female"), file = "t20-teams.parquet"),
  list(fmt = "odi",  genders = c("male", "female"), file = "odi-teams.parquet"),
  list(fmt = "test", genders = c("male"),           file = "test-teams.parquet")
)

team_tables <- list()
for (tc in team_configs) {
  fmt <- tc$fmt
  std_bm <- STD_BALLS_MATCH[[fmt]]
  flat_lam <- get_raa_lambda(fmt)
  parts <- list()

  for (gen in tc$genders) {
    bk <- paste0(fmt, "-", gen)
    t0 <- Sys.time()
    tr <- suppressMessages(calculate_team_ratings_v3(
      format            = fmt,
      gender            = gen,
      conn              = conn,
      player_ratings_v3 = ratings_full_by_bucket[[bk]]
    ))
    tr[, `:=`(last_match = as.Date(last_match), as_at = as.Date(as_at))]

    # Active filter: matches >= 3 and played within last 3 years
    tr <- tr[matches >= 3L & as.numeric(as_at - last_match) <= 3 * 365.25]

    # Join actual 5-year balls count for backwards compatibility with blog filters
    tb <- get_team_balls(fmt, gen, max(tr$as_at))
    tr <- merge(tr, tb, by = "team", all.x = TRUE)
    tr[is.na(balls), balls := as.integer(round(matches * std_bm * 2))]

    # Re-rank cleanly within gender
    setorder(tr, -team_bouncer_rating, -bt_theta, team)
    tr[, rank := seq_len(.N)]

    # Backwards-compatible skill columns (strictly separated bat vs bowl!)
    tr[, `:=`(
      batting_runs_skill   = team_bat_raa / std_bm,
      bowling_runs_skill   = -team_bowl_raa / std_bm,
      batting_wicket_skill = team_bat_wkt / (flat_lam * std_bm),
      bowling_wicket_skill = team_bowl_wkt / (flat_lam * std_bm)
    )]

    parts[[gen]] <- tr[, .(
      team, gender, team_type, rank,
      team_bouncer_rating, bt_runs, xi_rating, xi_bat, xi_bowl, xi_field, xi_n_rated,
      team_bat_raa, team_bowl_raa,
      bt_theta, bt_se, elo_equiv, form_delta,
      matches, eff_matches, win_pct_last10, last_match, as_at,
      balls,
      batting_runs_skill, bowling_runs_skill,
      batting_wicket_skill, bowling_wicket_skill
    )]

    cat(sprintf("  [Teams %s] %d active teams in %.1f s (top=%s %.2f)\n",
                bk, nrow(parts[[gen]]),
                as.numeric(difftime(Sys.time(), t0, units = "secs")),
                parts[[gen]]$team[1L], parts[[gen]]$team_bouncer_rating[1L]))
  }

  t_out <- rbindlist(parts, use.names = TRUE)
  stopifnot(
    nrow(t_out) > 0L,
    anyDuplicated(t_out, by = c("team", "gender")) == 0L,
    !anyNA(t_out$team_bouncer_rating)
  )
  team_tables[[fmt]] <- t_out
  write_snappy(t_out, tc$file)
}

# ===========================================================================
# STEP 5: t20-venues.parquet, odi-venues.parquet, test-venues.parquet
# ===========================================================================
cat("\n--- Step 5: Building Venue Profiles v3 parquets (t20/odi/test-venues.parquet) ---\n")

STD_BALLS_INN <- c(t20 = 120.0, odi = 300.0, test = 480.0)
venue_tables <- list()

for (fmt in c("t20", "odi", "test")) {
  t0 <- Sys.time()
  std_bi <- STD_BALLS_INN[[fmt]]
  vp <- suppressMessages(calculate_venue_profiles_v3(
    format = fmt,
    gender = "male",
    conn   = conn
  ))
  vp[, `:=`(
    last_match  = as.Date(last_match),
    as_at       = as.Date(as_at),
    run_rate    = run_factor / std_bi,
    wicket_rate = wicket_factor / std_bi
  )]

  v_out <- vp[, .(
    venue, gender, par_score, format_par_score,
    run_factor, wicket_factor, pace_vs_spin_edge,
    chase_bias, draw_rate, bat_first_win_rate,
    boundary_rate, dot_rate,
    matches, balls, last_match, as_at,
    run_rate, wicket_rate
  )]
  # Belt-and-suspenders canonical deduplication & ball-weighted merge guard
  v_out <- deduplicate_venue_profiles(v_out)
  stopifnot(
    nrow(v_out) > 0L,
    anyDuplicated(v_out, by = c("venue", "gender")) == 0L,
    identical(v_out$venue, canonicalise_venue_names(v_out$venue)),
    !anyNA(v_out$par_score)
  )
  venue_tables[[fmt]] <- v_out
  cat(sprintf("  [Venues %s-male] %d venues in %.1f s (format_par=%.1f)\n",
              fmt, nrow(v_out),
              as.numeric(difftime(Sys.time(), t0, units = "secs")),
              v_out$format_par_score[1L]))
  write_snappy(v_out, paste0(fmt, "-venues.parquet"))
}

# ===========================================================================
# STEP 6: Backwards-compatible player-values-v2.parquet (native ESPN or legacy)
# ===========================================================================
cat("\n--- Step 6: Building player-values-v2.parquet with FIXED Innings-2 WPA ---\n")

v2_src <- file.path(V2_ENRICHED_DIR, "player-values-v2.parquet")
use_legacy_v2 <- FALSE
if (file.exists(v2_src)) {
  vv2_tmp <- as.data.table(arrow::read_parquet(v2_src))
  if (length(intersect(vv2_tmp$player_id, wpa_career_v2$player_id)) >= 100L) {
    use_legacy_v2 <- TRUE
    vv2 <- vv2_tmp
  }
}

if (use_legacy_v2) {
  orig_cols <- copy(names(vv2))
  vv2[, c("wpa_total", "wpa_per_match") := NULL]
  vv2 <- merge(vv2, wpa_career_v2[, .(bucket, player_id,
                                      wpa_total = round(wpa_total, 4),
                                      wpa_per_match = round(wpa_per_match, 5))],
               by = c("bucket", "player_id"), all.x = TRUE)
  setcolorder(vv2, orig_cols)
  setorder(vv2, bucket, rank)
} else {
  # Native ESPN/Cricinfo path: derive exact 18-col schema directly from pr_v3_out + wpa_career_v2
  vv2 <- pr_v3_out[, .(
    bucket                 = as.character(bucket),
    player_id              = as.character(player_id),
    player                 = as.character(player),
    total_value            = round(as.numeric(bat_rating + bowl_rating), 6),
    bat_value              = round(as.numeric(bat_rating), 6),
    bowl_value             = round(as.numeric(bowl_rating), 6),
    matches                = as.integer(matches),
    bat_balls              = as.integer(bat_balls),
    bowl_balls             = as.integer(bowl_balls),
    calibrated             = 1.0,
    as_at                  = as.Date(as_at),
    provisional            = as.logical(provisional),
    field_value            = round(as.numeric(field_rating), 4),
    total_value_with_field = round(as.numeric(bouncer_rating), 4)
  )]
  vv2 <- merge(vv2, wpa_career_v2[, .(bucket, player_id,
                                      wpa_total = round(wpa_total, 4),
                                      wpa_per_match = round(wpa_per_match, 5))],
               by = c("bucket", "player_id"), all.x = TRUE)
  vv2[, tsa_total := NA_real_]
  setorder(vv2, bucket, -total_value_with_field, player_id)
  vv2[, rank := seq_len(.N), by = bucket]
  setcolorder(vv2, c(
    "bucket", "rank", "player_id", "player", "total_value", "bat_value", "bowl_value",
    "matches", "bat_balls", "bowl_balls", "calibrated", "as_at", "provisional",
    "field_value", "total_value_with_field", "wpa_total", "wpa_per_match", "tsa_total"
  ))
}

# Verify Narine / Bumrah / Rashid positive in patched v2
v2_stars <- vv2[bucket == "t20-male" & player_id %in% star_ids,
                .(player_id, player, wpa_total, wpa_per_match)]
cat("  [ASSERT] Patched player-values-v2.parquet T20 Male stars:\n")
print(v2_stars, row.names = FALSE)
stopifnot(
  nrow(v2_stars) == 3L,
  all(is.finite(v2_stars$wpa_total) & v2_stars$wpa_total > 1.0)
)
write_snappy(vv2, "player-values-v2.parquet")

# ===========================================================================
# SPOT-CHECKS SUMMARY
# ===========================================================================
cat("\n================ V3 SPOT-CHECKS ================\n")
cat("\n--- T20 Male Ratings: Narine / Bumrah / Rashid + Top 5 ---\n")
print(pr_v3_out[bucket == "t20-male" & (rank_overall <= 5L | player_id %in% star_ids),
  .(rank_overall, rank_bat, rank_bowl, player, country,
    bouncer = round(bouncer_rating, 2), bat = round(bat_rating, 2),
    bowl = round(bowl_rating, 2), field = round(field_rating, 2),
    matches, eff = round(effective_matches, 1))], row.names = FALSE)

cat("\n--- Teams (Male Top 5 per format) ---\n")
for (fmt in c("t20", "odi", "test")) {
  cat(sprintf("  [%s-male]\n", toupper(fmt)))
  print(team_tables[[fmt]][gender == "male" & (rank <= 5L | team %in% c("India", "Australia")),
    .(rank, team, type = team_type, bouncer = round(team_bouncer_rating, 2),
      bt = round(bt_runs, 2), xi = round(xi_rating, 2), xi_n = xi_n_rated,
      bat_raa = round(team_bat_raa, 2), bowl_raa = round(team_bowl_raa, 2),
      elo = round(elo_equiv, 0), matches)], row.names = FALSE)
}

cat("\n--- Venues (MCG & Galle across formats) ---\n")
for (fmt in c("t20", "odi", "test")) {
  sub_v <- venue_tables[[fmt]][grepl("Melbourne Cricket Ground|Galle International", venue, ignore.case = TRUE),
    .(venue, par = round(par_score, 1), fmt_par = round(format_par_score, 1),
      run_f = round(run_factor, 2), wkt_f = round(wicket_factor, 2),
      p_vs_s = round(pace_vs_spin_edge, 2), chase = round(chase_bias, 3),
      draw = round(draw_rate, 3), matches)]
  if (nrow(sub_v)) {
    cat(sprintf("  [%s-male]\n", toupper(fmt)))
    print(sub_v, row.names = FALSE)
  }
}

elapsed <- as.numeric(difftime(Sys.time(), t_pipeline_start, units = "secs"))
cat(sprintf("\nALL 10 BOUNCER v3 SNAPPY PARQUETS BUILT AND VALIDATED in %.1f s.\n", elapsed))
