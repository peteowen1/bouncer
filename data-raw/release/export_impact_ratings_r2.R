#!/usr/bin/env Rscript
# ==============================================================================
# export_impact_ratings_r2.R
# Reproducible CI & local exporter for Cloudflare R2:
#   inthegame-data/cricket/impact-ratings.parquet
#
# Uses bouncer's Dual-Track Ball-Outcome Track A (100% player-blind context,
# single-pass chronological expanding-year OOF XGBoost) + causal bowler
# pace/spin inference + build_cricket_impact_ratings() across T20 and ODI
# (Men's & Women's), attaches Major-Tier qualification flags, enforces the
# exact 49-column browser-safe Arrow schema (zero int64/uint64, zero NaN/Inf,
# SNAPPY compression), and verifies the written parquet before exit.
#
# Supports two data sources:
#   1. --db <path/to/bouncer.duckdb>       (local full DuckDB, read_only=TRUE)
#   2. --parquet-dir <dir_with_cricsheet>  (CI ephemeral in-memory DuckDB over
#      matches.parquet, players.parquet, deliveries_{T20,IT20,ODI,ODM}_{male,female}.parquet)
#
# Usage:
#   Rscript data-raw/release/export_impact_ratings_r2.R
#   Rscript data-raw/release/export_impact_ratings_r2.R \
#     --parquet-dir /tmp/source \
#     --player-details /tmp/source/bouncer_player_details.parquet \
#     --out /tmp/out/impact-ratings.parquet \
#     --summary-json /tmp/out/impact_ratings_summary.json
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(arrow)
  library(xgboost)
})

t_start <- proc.time()[[3]]

# ---- Parse CLI arguments ----
parse_args <- function(args) {
  opts <- list(
    db              = Sys.getenv("BOUNCER_DB", ""),
    parquet_dir     = Sys.getenv("BOUNCER_PARQUET_DIR", ""),
    player_details  = Sys.getenv("BOUNCER_PLAYER_DETAILS", ""),
    out             = Sys.getenv("BOUNCER_IMPACT_OUT", ""),
    out_weekly      = Sys.getenv("BOUNCER_IMPACT_OUT_WEEKLY", ""),
    formats         = Sys.getenv("BOUNCER_IMPACT_FORMATS", "t20,odi,test"),
    opponent_adjust = TRUE,
    max_date        = Sys.getenv("BOUNCER_IMPACT_MAX_DATE", ""),
    summary_json    = Sys.getenv("BOUNCER_IMPACT_SUMMARY_JSON", ""),
    nthread         = min(8L, max(1L, as.integer(parallel::detectCores(logical = TRUE))))
  )
  i <- 1L
  while (i <= length(args)) {
    k <- args[[i]]
    if (k %in% c("--db", "--parquet-dir", "--player-details", "--out", "--out-weekly",
                 "--formats", "--max-date", "--summary-json", "--nthread")) {
      if (i == length(args)) stop("Missing value for argument: ", k)
      v <- args[[i + 1L]]
      key <- gsub("-", "_", sub("^--", "", k))
      opts[[key]] <- if (key == "nthread") as.integer(v) else v
      i <- i + 2L
    } else if (k == "--no-opponent-adjust") {
      opts$opponent_adjust <- FALSE
      i <- i + 1L
    } else if (k %in% c("-h", "--help")) {
      cat("Usage: Rscript export_impact_ratings_r2.R [--db PATH | --parquet-dir DIR] [--player-details PATH] [--out PATH] [--out-weekly PATH] [--formats t20,odi,test] [--no-opponent-adjust] [--max-date YYYY-MM-DD] [--nthread N] [--summary-json PATH]\n")
      quit(save = "no", status = 0L)
    } else {
      stop("Unknown argument: ", k)
    }
  }
  opts
}

opts <- parse_args(commandArgs(trailingOnly = TRUE))

# ---- Load bouncer package (prefer repo checkout when running from repo root) ----
load_bouncer <- function() {
  if (file.exists("DESCRIPTION") &&
      any(grepl("^Package:\\s*bouncer\\s*$", readLines("DESCRIPTION", n = 5L, warn = FALSE)))) {
    if (requireNamespace("pkgload", quietly = TRUE)) {
      pkgload::load_all(".", quiet = TRUE)
      return(invisible(TRUE))
    }
    if (requireNamespace("devtools", quietly = TRUE)) {
      devtools::load_all(".", quiet = TRUE)
      return(invisible(TRUE))
    }
  }
  suppressPackageStartupMessages(library(bouncer))
  invisible(TRUE)
}

load_bouncer()

# Internal helper accessors (work under both pkgload::load_all and library(bouncer))
.bouncer_ns <- asNamespace("bouncer")
.get_internal <- function(nm) get(nm, envir = .bouncer_ns, inherits = FALSE)

# ---- Resolve paths & DuckDB connection ----
bdata_dir <- tryCatch(find_bouncerdata_dir(create = FALSE), error = function(e) NULL)
if (is.null(bdata_dir) && dir.exists("C:/dev/bouncerverse/bouncerdata")) {
  bdata_dir <- "C:/dev/bouncerverse/bouncerdata"
}

if (!nzchar(opts$out)) {
  if (!is.null(bdata_dir)) {
    opts$out <- file.path(bdata_dir, "parquet", "impact-ratings.parquet")
  } else {
    opts$out <- file.path(getwd(), "impact-ratings.parquet")
  }
}
dir.create(dirname(opts$out), recursive = TRUE, showWarnings = FALSE)

max_date_sql <- ""
if (nzchar(opts$max_date)) {
  parsed_max_date <- as.Date(opts$max_date)
  if (is.na(parsed_max_date)) stop("Invalid --max-date (expected YYYY-MM-DD): ", opts$max_date)
  max_date_sql <- sprintf(" AND CAST(d.match_date AS DATE) <= DATE '%s'", format(parsed_max_date, "%Y-%m-%d"))
  max_date_m_sql <- sprintf(" AND CAST(m.match_date AS DATE) <= DATE '%s'", format(parsed_max_date, "%Y-%m-%d"))
} else {
  max_date_m_sql <- ""
}

sql_escape <- function(p) gsub("'", "''", normalizePath(p, winslash = "/", mustWork = TRUE))

if (nzchar(opts$parquet_dir)) {
  pdir <- opts$parquet_dir
  if (!dir.exists(pdir)) stop("--parquet-dir does not exist: ", pdir)

  matches_pq <- file.path(pdir, "matches.parquet")
  players_pq <- file.path(pdir, "players.parquet")
  if (!file.exists(matches_pq)) stop("Missing required parquet: ", matches_pq)
  if (!file.exists(players_pq)) stop("Missing required parquet: ", players_pq)

  req_formats <- tolower(trimws(strsplit(opts$formats, ",", fixed = TRUE)[[1]]))
  deliv_names <- c(
    if ("t20" %in% req_formats) c(
      "deliveries_T20_male.parquet",
      "deliveries_T20_female.parquet",
      "deliveries_IT20_male.parquet",
      "deliveries_IT20_female.parquet"
    ),
    if ("odi" %in% req_formats) c(
      "deliveries_ODI_male.parquet",
      "deliveries_ODI_female.parquet",
      "deliveries_ODM_male.parquet",
      "deliveries_ODM_female.parquet"
    ),
    if ("test" %in% req_formats) c(
      "deliveries_Test_male.parquet",
      "deliveries_Test_female.parquet",
      "deliveries_MDM_male.parquet"
    )
  )
  deliv_paths <- file.path(pdir, deliv_names)
  missing_deliv <- deliv_names[!file.exists(deliv_paths)]
  if (length(missing_deliv) > 0L) {
    stop("Missing required delivery parquet(s) in ", pdir, ": ", paste(missing_deliv, collapse = ", "))
  }

  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  invisible(DBI::dbExecute(con, "CREATE SCHEMA cricsheet;"))
  invisible(DBI::dbExecute(con, sprintf(
    "CREATE VIEW cricsheet.matches AS SELECT * FROM read_parquet('%s');",
    sql_escape(matches_pq)
  )))
  invisible(DBI::dbExecute(con, sprintf(
    "CREATE VIEW cricsheet.players AS SELECT * FROM read_parquet('%s');",
    sql_escape(players_pq)
  )))
  deliv_list_sql <- paste(sprintf("'%s'", vapply(deliv_paths, sql_escape, character(1))), collapse = ", ")
  invisible(DBI::dbExecute(con, sprintf(
    "CREATE VIEW cricsheet.deliveries AS SELECT * FROM read_parquet([%s], union_by_name = true);",
    deliv_list_sql
  )))

  # Load bundled venue_aliases.csv into main.venue_aliases for venue canonicalisation
  va_csv <- system.file("extdata", "venue_aliases.csv", package = "bouncer")
  if (!nzchar(va_csv) && file.exists("inst/extdata/venue_aliases.csv")) {
    va_csv <- "inst/extdata/venue_aliases.csv"
  }
  if (nzchar(va_csv) && file.exists(va_csv)) {
    invisible(DBI::dbExecute(con, sprintf(
      "CREATE TABLE main.venue_aliases AS SELECT alias, canonical_venue, country FROM read_csv_auto('%s', header = true);",
      sql_escape(va_csv)
    )))
  }

  n_m <- DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM cricsheet.matches")$n
  n_d <- DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM cricsheet.deliveries")$n
  cat(sprintf("Ephemeral DuckDB ready from %s: %s matches, %s deliveries (%s)\n",
              pdir, format(n_m, big.mark = ","), format(n_d, big.mark = ","), opts$formats))
} else {
  db_path <- opts$db
  if (!nzchar(db_path)) {
    if (is.null(bdata_dir)) stop("Provide --db or --parquet-dir (could not auto-locate bouncerdata).")
    db_path <- file.path(bdata_dir, "bouncer.duckdb")
  }
  if (!file.exists(db_path)) stop("DuckDB file not found: ", db_path)
  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = db_path, read_only = TRUE)
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  cat(sprintf("Connected read-only to %s\n", db_path))
}

# ---- Load player metadata (cricsheet.players + optional bouncer_player_details.parquet) ----
p_cols <- tryCatch(
  DBI::dbGetQuery(con, "SELECT * FROM cricsheet.players LIMIT 0"),
  error = function(e) data.frame()
)
has_bstyle <- "bowling_style" %in% names(p_cols)
pl_db <- as.data.table(DBI::dbGetQuery(con, if (has_bstyle) {
  "SELECT player_id, player_name, country, bowling_style FROM cricsheet.players"
} else {
  "SELECT player_id, player_name, country, CAST(NULL AS VARCHAR) AS bowling_style FROM cricsheet.players"
}))
pl_db[, `:=`(
  player_id     = as.character(player_id),
  player_name   = as.character(player_name),
  country       = as.character(country),
  bowling_style = as.character(bowling_style)
)]

# Map ESPN bowling_style text to canonical pace/spin override (fallback to causal model when NA)
infer_style_from_bio <- function(bs) {
  s <- tolower(trimws(as.character(bs)))
  out <- rep(NA_character_, length(s))
  is_spin <- grepl("break|orthodox|chinaman|wrist|slow|googly|spin", s)
  is_pace <- grepl("fast|medium|seam", s) & !is_spin
  out[is_spin] <- "spin"
  out[is_pace] <- "pace"
  out
}
bwl_bio_style <- unique(pl_db[!is.na(bowling_style) & nzchar(bowling_style), .(
  bowler_id = player_id,
  bio_kind  = infer_style_from_bio(bowling_style)
)][!is.na(bio_kind)], by = "bowler_id")
pl_db[, bowling_style := NULL]

pd_candidates <- c(
  opts$player_details,
  if (nzchar(opts$parquet_dir)) file.path(opts$parquet_dir, "bouncer_player_details.parquet") else "",
  if (!is.null(bdata_dir)) file.path(bdata_dir, "blog", "bouncer_player_details.parquet") else "",
  if (!is.null(bdata_dir)) file.path(bdata_dir, "source", "bouncer_player_details.parquet") else ""
)
pd_path <- ""
for (cand in pd_candidates) {
  if (nzchar(cand) && file.exists(cand)) {
    pd_path <- cand
    break
  }
}

if (nzchar(pd_path)) {
  pd <- as.data.table(arrow::read_parquet(pd_path))[, .(
    player_id  = as.character(player_id),
    pd_name    = as.character(player_name),
    full_name  = as.character(full_name),
    pd_country = as.character(country)
  )]
  pl_meta <- merge(pl_db, pd, by = "player_id", all = TRUE)
  pl_meta[, `:=`(
    player_name = fifelse(!is.na(player_name) & nzchar(player_name), player_name, pd_name),
    country     = fifelse(!is.na(country) & nzchar(country), country, pd_country)
  )]
  pl_meta[, full_name := fifelse(!is.na(full_name) & nzchar(full_name), full_name, player_name)]
  pl_meta <- unique(pl_meta[, .(player_id, player_name, full_name, country)], by = "player_id")
  cat(sprintf("Loaded player metadata: %s players (enriched via %s)\n",
              format(nrow(pl_meta), big.mark = ","), basename(pd_path)))
} else {
  pl_meta <- unique(pl_db[, .(player_id, player_name, full_name = player_name, country)], by = "player_id")
  cat(sprintf("Loaded player metadata: %s players (cricsheet.players only)\n",
              format(nrow(pl_meta), big.mark = ",")))
}

# ---- Load format deliveries ----
load_format_deliveries <- function(fmt) {
  types <- switch(fmt,
    t20  = "'t20', 'it20'",
    odi  = "'odi', 'odm'",
    test = "'test'",
    stop("Unsupported format: ", fmt)
  )
  max_inn <- if (fmt == "test") 4L else 2L
  ko_src <- .get_internal(".knockout_title_source_sql")(con, alias = "m")
  mc_cases <- .get_internal(".match_context_cases_sql")(
    alias = "m",
    title_expr = ko_src$title_expr,
    include_event_group = TRUE
  )
  q <- sprintf("
    WITH innings_totals AS (
      SELECT d.match_id, d.innings, d.batting_team, MAX(d.total_runs) AS innings_total
      FROM cricsheet.deliveries d
      WHERE LOWER(d.match_type) IN (%1$s)%4$s
      GROUP BY d.match_id, d.innings, d.batting_team
    ),
    match_context AS (
      SELECT DISTINCT
        m.match_id,
        LOWER(m.team_type) AS team_type,
        %2$s
      FROM cricsheet.matches m
      %3$s
      WHERE LOWER(m.match_type) IN (%1$s)%5$s
    ),
    seq_fh AS (
      SELECT
        d.delivery_id,
        d.match_id,
        d.innings,
        d.over,
        d.ball,
        LOWER(COALESCE(d.match_type, '')) AS mt,
        CAST(d.match_date AS DATE) AS md,
        CASE WHEN COALESCE(d.noballs, 0) > 0 THEN 1 ELSE 0 END AS is_nb,
        COALESCE(SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END) OVER (
          PARTITION BY d.match_id, d.innings
          ORDER BY d.over, d.ball, d.delivery_id
          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 0) AS legal_grp
      FROM cricsheet.deliveries d
      WHERE LOWER(d.match_type) IN (%1$s)%4$s
        AND d.innings BETWEEN 1 AND %6$d
    ),
    causal_fh AS (
      SELECT
        delivery_id,
        CAST((
          mt IN ('t20', 'it20', 'odi', 'odm')
          AND md IS NOT NULL
          AND md >= DATE '2007-10-01'
          AND COALESCE(MAX(is_nb) OVER (
            PARTITION BY match_id, innings, legal_grp
            ORDER BY over, ball, delivery_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
          ), 0) = 1
        ) AS BOOLEAN) AS is_free_hit
      FROM seq_fh
    )
    SELECT
      d.delivery_id,
      d.match_id,
      CAST(d.match_date AS DATE) AS match_date,
      d.innings,
      d.over,
      d.ball,
      d.gender,
      COALESCE(mc.team_type, 'international') AS team_type,
      d.batting_team,
      d.bowling_team,
      d.batter_id,
      d.bowler_id,
      d.runs_batter,
      d.runs_extras,
      CAST(d.is_wicket AS INT) AS is_wicket,
      d.wicket_kind,
      COALESCE(d.wides, 0) AS wides,
      COALESCE(d.noballs, 0) AS noballs,
      (d.wickets_fallen - CAST(d.is_wicket AS INT)) AS wickets_pre,
      (d.total_runs - (d.runs_batter + d.runs_extras)) AS batting_score_pre,
      COALESCE((SELECT SUM(it.innings_total) FROM innings_totals it
                WHERE it.match_id = d.match_id
                  AND it.batting_team = d.bowling_team
                  AND it.innings < d.innings), 0) AS bowling_score_pre,
      COALESCE(mc.is_knockout, 0) AS is_knockout,
      COALESCE(mc.event_tier, 3) AS event_tier,
      COALESCE(cfh.is_free_hit, FALSE) AS is_free_hit
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON m.match_id = d.match_id
    LEFT JOIN match_context mc ON mc.match_id = d.match_id
    LEFT JOIN causal_fh cfh ON cfh.delivery_id = d.delivery_id
    WHERE LOWER(d.match_type) IN (%1$s)%4$s
      AND COALESCE(m.balls_per_over, 6) = 6
      AND d.innings BETWEEN 1 AND %6$d
      AND COALESCE(d.wides, 0) = 0
      AND d.runs_batter >= 0 AND d.runs_batter <= 6 AND d.runs_batter <> 5
      AND d.batter_id IS NOT NULL AND d.bowler_id IS NOT NULL
  ", types, mc_cases, ko_src$joins, max_date_sql, max_date_m_sql, max_inn)

  dt <- as.data.table(DBI::dbGetQuery(con, q))
  if (nrow(dt) == 0L) stop("No deliveries loaded for format: ", fmt)
  if (nzchar(opts$max_date)) {
    stopifnot(max(as.Date(dt$match_date)) <= as.Date(opts$max_date))
  }
  ctx <- .get_internal("compute_context_features")(con, types)
  dt <- merge(dt, ctx, by = "match_id", all.x = TRUE, sort = FALSE)
  prepare_ball_dual_track_features(dt, format = fmt)
}

# ---- Single-pass chronological expanding-year Track A OOF ----
# Matches fit_ball_outcome_dual_track()'s Track A OOF loop identically while
# avoiding redundant multi-fold refits and unused Track B / bootstrap work.
compute_track_a_oof <- function(dt, fmt, oof_start_year = 2016L, nrounds_a = 220L,
                                nthread = 4L, seed = 42L) {
  track_a_cols <- .get_internal(".dt_track_a_cols")(fmt)
  clip_prob <- .get_internal(".dt_clip_prob")

  xa_all <- as.matrix(dt[, track_a_cols, with = FALSE])
  storage.mode(xa_all) <- "double"
  y_runs <- as.numeric(dt$runs_batter)
  y_wkt  <- as.numeric(dt$is_wicket)

  mcw_a <- max(10, min(150, floor(nrow(dt) / 500)))
  mcw_wkt_a <- .get_internal(".dt_hessian_mcw_wkt")(mcw_a, y_wkt)
  params_ra <- list(
    objective = "reg:squarederror", tree_method = "hist",
    max_depth = 6L, eta = 0.05, subsample = 0.8, colsample_bytree = 0.85,
    min_child_weight = mcw_a, lambda = 10.0, nthread = as.integer(nthread),
    seed = as.integer(seed)
  )
  params_wa <- list(
    objective = "binary:logistic", tree_method = "hist",
    max_depth = 6L, eta = 0.05, subsample = 0.8, colsample_bytree = 0.85,
    min_child_weight = mcw_wkt_a, lambda = 10.0, nthread = as.integer(nthread),
    seed = as.integer(seed)
  )

  yrs <- sort(unique(dt$match_year))
  oof_xr <- rep(NA_real_, nrow(dt))
  oof_xw <- rep(NA_real_, nrow(dt))
  oof_xr_fh <- rep(NA_real_, nrow(dt))
  oof_xr_nm <- rep(NA_real_, nrow(dt))
  oof_xw_fh <- rep(NA_real_, nrow(dt))
  oof_xw_nm <- rep(NA_real_, nrow(dt))

  is_wb_fh_nb <- (fmt %in% c("t20", "odi")) && ("is_free_hit_int" %in% track_a_cols) && ("noballs" %in% names(dt))
  nb_elig_mask <- if (is_wb_fh_nb) {
    is.finite(as.numeric(dt$noballs)) & as.numeric(dt$noballs) > 0 &
      !is.na(dt$match_date) & dt$match_date >= as.Date("2007-10-01")
  } else {
    rep(FALSE, nrow(dt))
  }

  score_nb_cf <- function(mr, mw, idx_val) {
    nb_iv <- idx_val[nb_elig_mask[idx_val]]
    if (length(nb_iv) == 0L) return(invisible(NULL))
    xf <- xa_all[nb_iv, , drop = FALSE]; xf[, "is_free_hit_int"] <- 1.0
    xn <- xa_all[nb_iv, , drop = FALSE]; xn[, "is_free_hit_int"] <- 0.0
    dfh <- xgboost::xgb.DMatrix(xf); dnm <- xgboost::xgb.DMatrix(xn)
    oof_xr_fh[nb_iv] <<- pmin(6.0, pmax(0.0, as.numeric(stats::predict(mr, dfh))))
    oof_xr_nm[nb_iv] <<- pmin(6.0, pmax(0.0, as.numeric(stats::predict(mr, dnm))))
    oof_xw_fh[nb_iv] <<- clip_prob(stats::predict(mw, dfh))
    oof_xw_nm[nb_iv] <<- clip_prob(stats::predict(mw, dnm))
  }

  # Warm-up years (< oof_start_year): 2-fold match-grouped OOF
  warm_idx <- which(dt$match_year < oof_start_year)
  if (length(warm_idx) >= 200L) {
    um_w <- unique(dt$match_id[warm_idx])
    set.seed(seed)
    grp_w <- sample(rep(1:2, length.out = length(um_w)))
    nrounds_warm <- max(60L, as.integer(nrounds_a * 0.6))
    for (g in 1:2) {
      m_va <- um_w[grp_w == g]
      iv <- warm_idx[dt$match_id[warm_idx] %in% m_va]
      it <- setdiff(warm_idx, iv)
      if (length(it) < 50L || length(iv) == 0L) next
      mr <- xgboost::xgb.train(params_ra, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_runs[it]),
                               nrounds = nrounds_warm, verbose = 0L)
      mw <- xgboost::xgb.train(params_wa, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_wkt[it]),
                               nrounds = nrounds_warm, verbose = 0L)
      oof_xr[iv] <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(mr, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE])))))
      oof_xw[iv] <- clip_prob(stats::predict(mw, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE])))
      score_nb_cf(mr, mw, iv)
    }
  }

  # Expanding chronological folds for every year >= oof_start_year (incl. 2027+)
  eval_yrs <- yrs[yrs >= oof_start_year]
  for (yr in eval_yrs) {
    it <- which(dt$match_year < yr)
    iv <- which(dt$match_year == yr)
    if (length(it) < 200L || length(iv) == 0L) next
    mr <- xgboost::xgb.train(params_ra, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_runs[it]),
                             nrounds = as.integer(nrounds_a), verbose = 0L)
    mw <- xgboost::xgb.train(params_wa, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_wkt[it]),
                             nrounds = as.integer(nrounds_a), verbose = 0L)
    oof_xr[iv] <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(mr, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE])))))
    oof_xw[iv] <- clip_prob(stats::predict(mw, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE])))
    score_nb_cf(mr, mw, iv)
  }

  # Fallback only if any rows remained NA
  if (anyNA(oof_xr) || anyNA(oof_xw)) {
    mr_all <- xgboost::xgb.train(params_ra, xgboost::xgb.DMatrix(xa_all, label = y_runs),
                                 nrounds = as.integer(nrounds_a), verbose = 0L)
    mw_all <- xgboost::xgb.train(params_wa, xgboost::xgb.DMatrix(xa_all, label = y_wkt),
                                 nrounds = as.integer(nrounds_a), verbose = 0L)
    na_r <- is.na(oof_xr)
    if (any(na_r)) oof_xr[na_r] <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(mr_all, xgboost::xgb.DMatrix(xa_all[na_r, , drop = FALSE])))))
    na_w <- is.na(oof_xw)
    if (any(na_w)) oof_xw[na_w] <- clip_prob(stats::predict(mw_all, xgboost::xgb.DMatrix(xa_all[na_w, , drop = FALSE])))
    score_nb_cf(mr_all, mw_all, which(na_r | na_w))
  }

  list(
    xruns_geo = oof_xr, xwkt_geo = oof_xw,
    xruns_fh = oof_xr_fh, xruns_normal = oof_xr_nm,
    xwkt_fh = oof_xw_fh, xwkt_normal = oof_xw_nm
  )
}

# ---- Build current Impact Ratings for one format (t20 / odi) ----
build_format_impact <- function(fmt) {
  t0 <- proc.time()[[3]]
  cat(sprintf("\n=== Building %s Impact Ratings (Track A OOF, nthread=%d) ===\n",
              toupper(fmt), opts$nthread))

  dt <- load_format_deliveries(fmt)
  cat(sprintf("  Loaded %s deliveries (%s matches, %s .. %s)\n",
              format(nrow(dt), big.mark = ","),
              format(uniqueN(dt$match_id), big.mark = ","),
              as.character(min(dt$match_date)), as.character(max(dt$match_date))))

  oof <- compute_track_a_oof(dt, fmt = fmt, nthread = opts$nthread)
  dt[, `:=`(
    xruns_geo    = oof$xruns_geo,
    xwkt_geo     = oof$xwkt_geo,
    xruns_fh     = oof$xruns_fh,
    xruns_normal = oof$xruns_normal,
    xwkt_fh      = oof$xwkt_fh,
    xwkt_normal  = oof$xwkt_normal
  )]
  cat(sprintf("  Track A OOF complete (%.1fs) | mean xruns=%.4f (actual %.4f) | mean xwkt=%.5f (actual %.5f)\n",
              proc.time()[[3]] - t0,
              mean(dt$xruns_geo), mean(dt$runs_batter),
              mean(dt$xwkt_geo), mean(dt$is_wicket)))

  # Strictly causal bowler pace/spin classification
  open_lim <- if (fmt == "t20") 1L else if (fmt == "odi") 5L else 12L
  mid_lo   <- if (fmt == "t20") 6L else if (fmt == "odi") 11L else 25L
  mid_hi   <- if (fmt == "t20") 14L else if (fmt == "odi") 39L else 75L
  bwl_sig_day <- dt[, .(
    balls = .N,
    wickets = sum(is_wicket),
    stumpings = sum(tolower(as.character(wicket_kind)) == "stumped", na.rm = TRUE),
    open_over_balls = sum(over <= open_lim),
    mid_over_balls  = sum(over >= mid_lo & over <= mid_hi),
    noballs = sum(noballs > 0, na.rm = TRUE),
    wides   = sum(wides > 0, na.rm = TRUE)
  ), by = .(bowler_id, match_date)]
  setorderv(bwl_sig_day, c("bowler_id", "match_date"))
  bwl_sig_day[, `:=`(
    cum_balls = cumsum(as.numeric(balls)),
    cum_wk    = cumsum(as.numeric(wickets)),
    cum_st    = cumsum(as.numeric(stumpings)),
    cum_open  = cumsum(as.numeric(open_over_balls)),
    cum_mid   = cumsum(as.numeric(mid_over_balls)),
    cum_nb    = cumsum(as.numeric(noballs)),
    cum_wd    = cumsum(as.numeric(wides))
  ), by = bowler_id]

  sp_all <- infer_bowler_spin_prob(
    bwl_sig_day[, .(bowler_id, balls = cum_balls, wickets = cum_wk, stumpings = cum_st,
                    open_over_balls = cum_open, mid_over_balls = cum_mid, noballs = cum_nb, wides = cum_wd)],
    min_balls = 30L
  )
  bwl_sp_st <- data.table(
    bowler_id        = bwl_sig_day$bowler_id,
    match_date       = bwl_sig_day$match_date,
    bowler_spin_prob = sp_all$spin_prob,
    bowler_kind      = sp_all$inferred_style
  )
  setkeyv(bwl_sp_st, c("bowler_id", "match_date"))
  ub <- unique(dt[, .(bowler_id, match_date)])
  ub[, join_date := match_date - 1L]
  jb <- bwl_sp_st[ub, roll = TRUE, on = c(bowler_id = "bowler_id", match_date = "join_date")]
  jb[, match_date := ub$match_date]
  jb[is.na(bowler_spin_prob), `:=`(bowler_spin_prob = stats::plogis(-0.50), bowler_kind = "pace")]
  dt <- merge(dt, jb[, .(bowler_id, match_date, bowler_spin_prob, bowler_kind)],
              by = c("bowler_id", "match_date"), all.x = TRUE, sort = FALSE)
  if (nrow(bwl_bio_style) > 0L) {
    dt <- merge(dt, bwl_bio_style, by = "bowler_id", all.x = TRUE, sort = FALSE)
    dt[!is.na(bio_kind), `:=`(
      bowler_kind      = bio_kind,
      bowler_spin_prob = fifelse(bio_kind == "spin", 0.95, 0.05)
    )]
    dt[, bio_kind := NULL]
  }

  ratings <- build_cricket_impact_ratings(
    scored_balls           = dt,
    player_meta            = pl_meta,
    format                 = fmt,
    as_of_date             = max(dt$match_date),
    half_life_days         = if (fmt == "test") 1095 else 730,
    min_balls_rank         = if (fmt == "t20") 300L else if (fmt == "odi") 400L else 1000L,
    weekly_start_date      = "2018-01-01",
    top_n_weekly           = 120L,
    opponent_adjust        = isTRUE(opts$opponent_adjust),
    use_situational_lambda = TRUE
  )

  cat(sprintf("  Built %s ratings: %d current, %d weekly rows (opp_adj=%s, sit_lambda=TRUE, elapsed %.1fs)\n",
              toupper(fmt), nrow(ratings$current), nrow(ratings$weekly),
              as.character(isTRUE(opts$opponent_adjust)), proc.time()[[3]] - t0))
  rm(dt, oof, bwl_sig_day, sp_all, bwl_sp_st, ub, jb); gc()
  list(current = ratings$current, weekly = ratings$weekly)
}

req_formats <- tolower(trimws(strsplit(opts$formats, ",", fixed = TRUE)[[1L]]))
req_formats <- intersect(req_formats, c("t20", "odi", "test"))
if (length(req_formats) == 0L) stop("No valid formats requested in --formats: ", opts$formats)

res_list <- lapply(req_formats, build_format_impact)
cur_all <- rbindlist(lapply(res_list, `[[`, "current"), use.names = TRUE, fill = TRUE)
wk_all  <- rbindlist(lapply(res_list, `[[`, "weekly"),  use.names = TRUE, fill = TRUE)

# ---- Attach Major-Tier qualification flags (FM Intl + Top Franchise Leagues) ----
FM_SQL <- "('India','Australia','England','South Africa','New Zealand','Pakistan','West Indies','Sri Lanka','Bangladesh','Afghanistan','Ireland','Zimbabwe')"
MAJ_EV_SQL <- "(
  LOWER(COALESCE(m.event_name, '')) LIKE '%indian premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%big bash%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%pakistan super league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%caribbean premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%sa20%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%women''s premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%international league t20%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%major league cricket%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%vitality blast%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%t20 blast%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%super smash%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%bangladesh premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%lanka premier league%' OR
  (LOWER(COALESCE(m.event_name, '')) LIKE '%world cup%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%qualifier%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%sub regional%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%league 2%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%challenge%') OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%champions trophy%' OR
  (LOWER(COALESCE(m.event_name, '')) LIKE '%asia cup%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%qualifier%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%emerging%') OR
  (m.team1 IN __FM__ AND m.team2 IN __FM__)
)"
maj_expr <- gsub("__FM__", FM_SQL, MAJ_EV_SQL, fixed = TRUE)
q_maj <- paste0("
  WITH mflag AS (
    SELECT m.match_id,
           CASE
             WHEN LOWER(m.match_type) IN ('t20','it20') THEN 'T20'
             WHEN LOWER(m.match_type) IN ('odi','odm') THEN 'ODI'
             ELSE 'TEST'
           END AS format,
           LOWER(m.gender) AS gender,
           CASE
             WHEN LOWER(m.match_type) = 'test' THEN 1.0
             WHEN ", maj_expr, " THEN 1.0
             ELSE 0.0
           END AS is_maj
    FROM cricsheet.matches m
    WHERE LOWER(m.match_type) IN ('t20','it20','odi','odm','test')", max_date_m_sql, "
  ),
  bat_m AS (
    SELECT d.batter_id AS player_id, mf.format, mf.gender, COUNT(*) AS n_b, SUM(mf.is_maj) AS maj_b
    FROM cricsheet.deliveries d INNER JOIN mflag mf ON d.match_id = mf.match_id
    WHERE d.batter_id IS NOT NULL GROUP BY 1, 2, 3
  ),
  bwl_m AS (
    SELECT d.bowler_id AS player_id, mf.format, mf.gender, COUNT(*) AS n_b, SUM(mf.is_maj) AS maj_b
    FROM cricsheet.deliveries d INNER JOIN mflag mf ON d.match_id = mf.match_id
    WHERE d.bowler_id IS NOT NULL GROUP BY 1, 2, 3
  )
  SELECT player_id, format, gender,
         SUM(maj_b) / NULLIF(SUM(n_b), 0) AS major_tier_share,
         CAST(SUM(maj_b) AS INTEGER) AS major_tier_balls
  FROM (SELECT * FROM bat_m UNION ALL SELECT * FROM bwl_m) u
  GROUP BY 1, 2, 3
")

maj_dt <- as.data.table(DBI::dbGetQuery(con, q_maj))
maj_dt[, `:=`(
  player_id        = as.character(player_id),
  format           = as.character(format),
  gender           = as.character(gender),
  major_tier_share = round(as.numeric(major_tier_share), 4L),
  major_tier_balls = as.integer(major_tier_balls)
)]

cur_all <- merge(cur_all, maj_dt, by = c("player_id", "format", "gender"), all.x = TRUE, sort = FALSE)
cur_all[!is.finite(major_tier_share), major_tier_share := 0.0]
cur_all[is.na(major_tier_balls), major_tier_balls := 0L]
cur_all[, is_major_tier := fifelse(format == "TEST", major_tier_balls >= 1L, major_tier_share >= 0.40 & major_tier_balls >= 250L)]
cur_all[, `:=`(bat_rank_major = NA_integer_, bowl_rank_major = NA_integer_)]

for (fm in unique(cur_all$format)) {
  min_b   <- if (fm == "T20") 300L else if (fm == "ODI") 400L else 1000L
  min_eff <- if (fm == "TEST") 250.0 else 120.0
  for (gn in unique(cur_all$gender)) {
    ib <- which(cur_all$format == fm & cur_all$gender == gn & cur_all$is_major_tier &
                  cur_all$bat_balls >= min_b & cur_all$bat_eff_balls >= min_eff)
    if (length(ib) > 0L) cur_all$bat_rank_major[ib[order(-cur_all$bat_impact_100[ib])]] <- seq_along(ib)
    iw <- which(cur_all$format == fm & cur_all$gender == gn & cur_all$is_major_tier &
                  cur_all$bowl_balls >= min_b & cur_all$bowl_eff_balls >= min_eff)
    if (length(iw) > 0L) cur_all$bowl_rank_major[iw[order(-cur_all$bowl_impact_100[iw])]] <- seq_along(iw)
  }
}

setorderv(cur_all, c("format", "gender", "bat_rank_major", "bowl_rank_major"), na.last = TRUE)

# ---- Enforce exact 49-column live R2 schema & JS-safe types (zero int64/uint64) ----
EXPECTED_SCHEMA <- c(
  player_id           = "utf8",
  format              = "utf8",
  gender              = "utf8",
  bat_balls           = "int32",
  bat_eff_balls       = "double",
  bat_raa_runs_100    = "double",
  bat_waa_100         = "double",
  bat_impact_100      = "double",
  bat_raa_total       = "double",
  bat_pp_raa_100      = "double",
  bat_mid_raa_100     = "double",
  bat_dth_raa_100     = "double",
  bat_pp_balls        = "int32",
  bat_mid_balls       = "int32",
  bat_dth_balls       = "int32",
  bat_vs_pace_raa_100 = "double",
  bat_vs_spin_raa_100 = "double",
  bat_vs_pace_balls   = "int32",
  bat_vs_spin_balls   = "int32",
  bat_spin_pace_diff  = "double",
  bowl_balls          = "int32",
  bowl_eff_balls      = "double",
  bowl_raa_runs_100   = "double",
  bowl_waa_100        = "double",
  bowl_impact_100     = "double",
  bowl_raa_total      = "double",
  bowl_pp_raa_100     = "double",
  bowl_mid_raa_100    = "double",
  bowl_dth_raa_100    = "double",
  bowl_pp_balls       = "int32",
  bowl_mid_balls      = "int32",
  bowl_dth_balls      = "int32",
  bowler_style        = "utf8",
  bowler_spin_prob    = "double",
  matches             = "int32",
  last_match_date     = "date32[day]",
  team                = "utf8",
  tier_level          = "double",
  role_primary        = "utf8",
  player_name         = "utf8",
  full_name           = "utf8",
  country             = "utf8",
  bat_rank            = "int32",
  bowl_rank           = "int32",
  major_tier_share    = "double",
  major_tier_balls    = "int32",
  is_major_tier       = "bool",
  bat_rank_major      = "int32",
  bowl_rank_major     = "int32",
  bat_opp_qual_100    = "double",
  bowl_opp_qual_100   = "double"
)

if (!"bat_opp_qual_100" %in% names(cur_all))  cur_all[, bat_opp_qual_100 := NA_real_]
if (!"bowl_opp_qual_100" %in% names(cur_all)) cur_all[, bowl_opp_qual_100 := NA_real_]

missing_cols <- setdiff(names(EXPECTED_SCHEMA), names(cur_all))
if (length(missing_cols) > 0L) {
  stop("Missing expected output column(s): ", paste(missing_cols, collapse = ", "))
}
cur_all <- cur_all[, names(EXPECTED_SCHEMA), with = FALSE]

for (nm in names(EXPECTED_SCHEMA)) {
  tp <- EXPECTED_SCHEMA[[nm]]
  if (tp == "utf8") {
    cur_all[, (nm) := as.character(get(nm))]
  } else if (tp == "int32") {
    cur_all[, (nm) := as.integer(get(nm))]
  } else if (tp == "double") {
    cur_all[, (nm) := as.numeric(get(nm))]
  } else if (tp == "date32[day]") {
    cur_all[, (nm) := as.Date(get(nm))]
  } else if (tp == "bool") {
    cur_all[, (nm) := as.logical(get(nm))]
  }
}

# ---- Hard sanity checks before writing ----
min_total_rows <- if (length(req_formats) >= 2L) 10000L else 500L
if (nrow(cur_all) < min_total_rows) {
  stop("Refusing to write: row count too small (", nrow(cur_all), " < ", min_total_rows, ").")
}
n_dups <- sum(duplicated(cur_all, by = c("player_id", "format", "gender")))
if (n_dups > 0L) {
  stop("Refusing to write: ", n_dups, " duplicate (player_id, format, gender) rows.")
}
bucket_counts <- cur_all[, .N, by = .(format, gender)]
expected_buckets <- CJ(format = toupper(req_formats), gender = c("male", "female"))
merged_b <- merge(expected_buckets, bucket_counts, by = c("format", "gender"), all.x = TRUE)
merged_b[, min_n := fifelse(format == "TEST" & gender == "female", 50L, 500L)]
if (any(is.na(merged_b$N) | merged_b$N < merged_b$min_n)) {
  stop("Refusing to write: missing or sparse (format, gender) bucket(s):\n",
       paste(capture.output(print(merged_b)), collapse = "\n"))
}
for (cc in names(cur_all)) {
  v <- cur_all[[cc]]
  if (is.numeric(v) && any(is.nan(v) | is.infinite(v), na.rm = TRUE)) {
    stop("Refusing to write: NaN or Inf found in column: ", cc)
  }
}
if (anyNA(cur_all$player_id) || anyNA(cur_all$format) || anyNA(cur_all$gender) || anyNA(cur_all$last_match_date)) {
  stop("Refusing to write: NA in required key/date columns.")
}

# ---- Write SNAPPY parquet atomically & verify Arrow schema ----
tmp_out <- paste0(opts$out, ".tmp")
arrow::write_parquet(cur_all, tmp_out, compression = "snappy")
if (!file.rename(tmp_out, opts$out)) {
  file.copy(tmp_out, opts$out, overwrite = TRUE)
  unlink(tmp_out)
}

pf <- arrow::ParquetFileReader$create(opts$out)
actual_schema <- pf$GetSchema()
actual_names <- actual_schema$names
if (!identical(actual_names, names(EXPECTED_SCHEMA))) {
  stop("Written parquet column names mismatch expected schema.")
}
for (nm in names(EXPECTED_SCHEMA)) {
  actual_tp <- actual_schema$GetFieldByName(nm)$type$ToString()
  if (actual_tp == "string") actual_tp <- "utf8"
  if (!identical(actual_tp, EXPECTED_SCHEMA[[nm]])) {
    stop(sprintf("Written parquet column '%s' type '%s' != expected '%s'",
                 nm, actual_tp, EXPECTED_SCHEMA[[nm]]))
  }
}
if (pf$num_rows != nrow(cur_all)) {
  stop("Written parquet row count mismatch: ", pf$num_rows, " vs ", nrow(cur_all))
}
codecs <- DBI::dbGetQuery(con, sprintf(
  "SELECT DISTINCT compression FROM parquet_metadata('%s')",
  sql_escape(opts$out)
))$compression
if (!identical(toupper(codecs), "SNAPPY")) {
  stop("Written parquet has non-SNAPPY compression codec(s): ", paste(codecs, collapse = ", "))
}

file_bytes <- file.info(opts$out)$size
max_dt_str <- as.character(max(cur_all$last_match_date, na.rm = TRUE))
runtime_sec <- round(proc.time()[[3]] - t_start, 1)

cat(sprintf("\n=== VERIFIED EXPORT: %s ===\n", opts$out))
cat(sprintf("  Rows: %s | Cols: %d | Bytes: %s (%.2f MB) | Codec: SNAPPY | Max date: %s | Runtime: %.1fs\n",
            format(nrow(cur_all), big.mark = ","), ncol(cur_all),
            format(file_bytes, big.mark = ","), file_bytes / 1e6,
            max_dt_str, runtime_sec))
print(merged_b, row.names = FALSE)

if (nzchar(opts$out_weekly) && nrow(wk_all) > 0L) {
  dir.create(dirname(opts$out_weekly), recursive = TRUE, showWarnings = FALSE)
  for (cc in names(wk_all)) {
    if (inherits(wk_all[[cc]], "integer64")) wk_all[, (cc) := as.integer(get(cc))]
  }
  tmp_wk <- paste0(opts$out_weekly, ".tmp")
  arrow::write_parquet(wk_all, tmp_wk, compression = "snappy")
  if (!file.rename(tmp_wk, opts$out_weekly)) {
    file.copy(tmp_wk, opts$out_weekly, overwrite = TRUE)
    unlink(tmp_wk)
  }
  cat(sprintf("  Weekly trajectories exported: %s (%s rows, %.2f MB, SNAPPY)\n",
              opts$out_weekly, format(nrow(wk_all), big.mark = ","),
              file.info(opts$out_weekly)$size / 1e6))
}

# ---- Sanity-check Top 10 Men's Major-Tier Leaders per Format ----
for (fm in toupper(req_formats)) {
  cat(sprintf("\n--- TOP 10 MEN'S %s BATTING IMPACT (Major-Tier) ---\n", fm))
  tb <- head(cur_all[format == fm & gender == "male" & !is.na(bat_rank_major)][order(bat_rank_major)], 10L)
  print(tb[, .(rank = bat_rank_major, player_name, country, team, bat_balls,
               raa_100 = round(bat_raa_runs_100, 2), waa_100 = round(bat_waa_100, 3),
               impact_100 = round(bat_impact_100, 2))], row.names = FALSE)

  cat(sprintf("\n--- TOP 10 MEN'S %s BOWLING IMPACT (Major-Tier) ---\n", fm))
  tw <- head(cur_all[format == fm & gender == "male" & !is.na(bowl_rank_major)][order(bowl_rank_major)], 10L)
  print(tw[, .(rank = bowl_rank_major, player_name, country, team, style = bowler_style, bowl_balls,
               raa_100 = round(bowl_raa_runs_100, 2), waa_100 = round(bowl_waa_100, 3),
               impact_100 = round(bowl_impact_100, 2))], row.names = FALSE)
}

if (nzchar(opts$summary_json)) {
  dir.create(dirname(opts$summary_json), recursive = TRUE, showWarnings = FALSE)
  top_t20_bat <- cur_all[format == "T20" & gender == "male" & bat_rank_major == 1L]
  top_t20_bwl <- cur_all[format == "T20" & gender == "male" & bowl_rank_major == 1L]
  top_odi_bat <- cur_all[format == "ODI" & gender == "male" & bat_rank_major == 1L]
  top_odi_bwl <- cur_all[format == "ODI" & gender == "male" & bowl_rank_major == 1L]
  summary_obj <- list(
    built_at_utc   = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
    runtime_sec    = runtime_sec,
    file           = basename(opts$out),
    rows           = nrow(cur_all),
    cols           = ncol(cur_all),
    bytes          = as.numeric(file_bytes),
    compression    = "SNAPPY",
    max_match_date = max_dt_str,
    buckets        = stats::setNames(as.list(merged_b$N), paste0(merged_b$format, "_", merged_b$gender)),
    leaders        = list(
      t20_men_bat  = if (nrow(top_t20_bat)) sprintf("%s (%+.2f)", top_t20_bat$player_name[1], top_t20_bat$bat_impact_100[1]) else NA_character_,
      t20_men_bowl = if (nrow(top_t20_bwl)) sprintf("%s (%+.2f)", top_t20_bwl$player_name[1], top_t20_bwl$bowl_impact_100[1]) else NA_character_,
      odi_men_bat  = if (nrow(top_odi_bat)) sprintf("%s (%+.2f)", top_odi_bat$player_name[1], top_odi_bat$bat_impact_100[1]) else NA_character_,
      odi_men_bowl = if (nrow(top_odi_bwl)) sprintf("%s (%+.2f)", top_odi_bwl$player_name[1], top_odi_bwl$bowl_impact_100[1]) else NA_character_
    )
  )
  jsonlite::write_json(summary_obj, opts$summary_json, auto_unbox = TRUE, pretty = TRUE)
}
