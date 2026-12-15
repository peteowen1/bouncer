#!/usr/bin/env Rscript
# 05_score_t20_props_v2.R
# Train (or load) the production Cricket T20 Props v2 model
# (`t20_props_v2_gbdt_stack`: Venue Physics + Rolling-XI GBDT/GLM Stack)
# and score upcoming T20 fixtures into `t20_props_predictions.parquet`.
#
# Usage:
#   Rscript data-raw/models/pre-match/05_score_t20_props_v2.R
#   Rscript data-raw/models/pre-match/05_score_t20_props_v2.R --skip-train
#
# Optional environment variables:
#   BOUNCER_DB_PATH      : path to bouncer.duckdb
#   T20_PROPS_MODEL_PATH : path to save/load t20_props_v2_model.rds
#   T20_FEATURES_PATH    : path to t20_prediction_features.rds
#   OUTPUT_DIR           : output directory for t20_props_predictions.parquet
#   DAYS_AHEAD           : forecast horizon in days (default 14)

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(cli)
})

args <- commandArgs(trailingOnly = TRUE)
skip_train <- "--skip-train" %in% args

# Resolve repo root cleanly whether invoked from repo root or anywhere else
args_full <- commandArgs(trailingOnly = FALSE)
file_arg <- grep("^--file=", args_full, value = TRUE)
if (length(file_arg) > 0L) {
  script_dir <- dirname(normalizePath(sub("^--file=", "", file_arg[1L]), winslash = "/"))
  repo_root <- normalizePath(file.path(script_dir, "..", "..", ".."), winslash = "/")
} else {
  repo_root <- getwd()
}

devtools::load_all(repo_root, quiet = TRUE)

cli_h1("Bouncer Cricket T20 Props v2 (Train + Upcoming Fixture Scoring)")

db_path <- Sys.getenv(
  "BOUNCER_DB_PATH",
  file.path(dirname(repo_root), "bouncerdata", "bouncer.duckdb")
)
model_path <- Sys.getenv(
  "T20_PROPS_MODEL_PATH",
  file.path(dirname(repo_root), "bouncerdata", "models", "t20_props_v2_model.rds")
)
t20_feat_path <- Sys.getenv(
  "T20_FEATURES_PATH",
  file.path(dirname(repo_root), "bouncerdata", "models", "t20_prediction_features.rds")
)
output_dir <- Sys.getenv(
  "OUTPUT_DIR",
  file.path(dirname(repo_root), "bouncerdata", "predictions")
)
days_ahead <- as.integer(Sys.getenv("DAYS_AHEAD", "14"))

# 1. Fit or load production model bundle ----
if (skip_train && file.exists(model_path)) {
  cli_h2("Loading existing T20 Props v2 model bundle")
  model <- load_cricket_t20_props_v2(model_path)
  cli_alert_success(paste0(
    "Loaded {model$model_version} (n_train={model$n_train}, ",
    "as_of={model$lookups$as_of_date %||% 'unknown'})"
  ))
} else {
  if (!file.exists(db_path)) {
    cli_abort("DuckDB database not found at {db_path}; cannot train T20 Props v2 model.")
  }
  cli_h2("Building strictly-causal T20 Props v2 training data and live lookups")
  t0 <- proc.time()[[3L]]
  conn <- dbConnect(duckdb(), db_path, read_only = TRUE)
  on.exit(dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  feat_arg <- if (file.exists(t20_feat_path)) t20_feat_path else NULL
  built <- build_t20_props_v2_data(
    conn = conn,
    max_date = Sys.Date(),
    min_train_year = 2015L,
    t20_features_path = feat_arg
  )
  cli_alert_success(paste0(
    "Built {format(nrow(built$train_df), big.mark = ',')} clean T20 training matches ",
    "({min(built$train_df$match_date)} to {max(built$train_df$match_date)}) ",
    "in {round(proc.time()[[3L]] - t0, 1)}s"
  ))

  cli_h2("Fitting Cricket T20 Props v2 model (GLM + Multi-Seed XGBoost stack)")
  t1 <- proc.time()[[3L]]
  model <- fit_cricket_t20_props_v2(built$train_df)
  model$lookups <- built$lookups
  cli_alert_success(paste0(
    "Fitted {model$model_version} in {round(proc.time()[[3L]] - t1, 1)}s | ",
    "OOF n={model$oof_n} | w_xgb=(six={round(model$w_six, 3)}, ",
    "pp={round(model$w_pp, 3)}, inn={round(model$w_inn, 3)})"
  ))
  cli_alert_info(paste0(
    "Per-segment NB sizes: ",
    paste(sprintf("%s=%.2f", names(model$nb_sizes), unlist(model$nb_sizes)), collapse = ", ")
  ))
  cli_alert_info(paste0(
    "Per-segment PP1 SDs : ",
    paste(sprintf("%s=%.2f", names(model$sd_pp_map), unlist(model$sd_pp_map)), collapse = ", ")
  ))
  cli_alert_info(paste0(
    "Per-segment Inn1 SDs: ",
    paste(sprintf("%s=%.2f", names(model$sd_inn_map), unlist(model$sd_inn_map)), collapse = ", ")
  ))

  save_cricket_t20_props_v2(model, model_path)
  sz_kb <- round(file.info(model_path)$size / 1024, 1)
  cli_alert_success("Saved self-contained UBJ model bundle to {model_path} ({sz_kb} KB)")
}

# 2. Load upcoming T20 fixtures ----
cli_h2("Loading upcoming T20 fixtures (next {days_ahead} days)")
fixtures_parquet_env <- Sys.getenv("CRICINFO_FIXTURES_PATH", "")
upcoming <- data.frame()

read_fixtures_window <- function(pq_path, days_ahead) {
  fx_all <- data.table::as.data.table(arrow::read_parquet(pq_path))
  today_str <- as.character(Sys.Date())
  cutoff_str <- as.character(Sys.Date() + days_ahead)
  fx_all[, .d_str := substr(as.character(start_date), 1L, 10L)]
  sub_fx <- fx_all[toupper(as.character(status)) %in% c("PRE", "LIVE") &
                     !is.na(.d_str) & .d_str >= today_str & .d_str <= cutoff_str]
  sub_fx[, .d_str := NULL]
  as.data.frame(sub_fx)
}

if (nzchar(fixtures_parquet_env) && file.exists(fixtures_parquet_env)) {
  upcoming <- read_fixtures_window(fixtures_parquet_env, days_ahead)
  cli_alert_info("Loaded {nrow(upcoming)} upcoming fixtures from CRICINFO_FIXTURES_PATH")
}

if (nrow(upcoming) == 0L) {
  upcoming <- tryCatch(
    get_upcoming_matches(source = "remote", days_ahead = days_ahead),
    error = function(e) {
      cli_alert_warning("Remote Cricinfo fetch failed: {conditionMessage(e)}")
      data.frame()
    }
  )
}

if (nrow(upcoming) == 0L && nzchar(Sys.which("gh"))) {
  tmp_fx <- file.path(tempdir(), "cricinfo_fixtures_props.parquet")
  gh_status <- tryCatch(
    system2("gh", c("release", "download", "cricinfo", "-p", "fixtures.parquet",
                    "--repo", "peteowen1/bouncerdata", "-O", tmp_fx, "--clobber"),
            stdout = FALSE, stderr = FALSE),
    error = function(e) 1L
  )
  if (identical(as.integer(gh_status), 0L) && file.exists(tmp_fx)) {
    upcoming <- read_fixtures_window(tmp_fx, days_ahead)
    cli_alert_info("Loaded {nrow(upcoming)} upcoming fixtures via gh release download")
  }
}

if (nrow(upcoming) == 0L && file.exists(db_path)) {
  conn_fx <- dbConnect(duckdb(), db_path, read_only = TRUE)
  on.exit(try(dbDisconnect(conn_fx, shutdown = TRUE), silent = TRUE), add = TRUE)
  today_str <- as.character(Sys.Date())
  cutoff_str <- as.character(Sys.Date() + days_ahead)
  upcoming <- tryCatch(
    dbGetQuery(conn_fx, sprintf(
      "SELECT * FROM cricinfo.fixtures
       WHERE status IN ('PRE', 'LIVE')
         AND start_date IS NOT NULL
         AND substr(CAST(start_date AS VARCHAR), 1, 10) >= '%s'
         AND substr(CAST(start_date AS VARCHAR), 1, 10) <= '%s'
       ORDER BY start_date",
      today_str, cutoff_str
    )),
    error = function(e) data.frame()
  )
}

if (nrow(upcoming) == 0L) {
  cli_abort("No upcoming fixtures found in next {days_ahead} days.")
}

upcoming$fmt <- vapply(seq_len(nrow(upcoming)), function(i) {
  normalize_format(upcoming$match_type[i] %||% upcoming$format[i] %||% "t20")
}, character(1L))
t20_fx <- upcoming[upcoming$fmt == "t20", , drop = FALSE]
# Drop TBD/TBA placeholder fixtures and deduplicate by match_id
t1_ok <- !is.na(t20_fx$team1) & nzchar(trimws(t20_fx$team1)) & !grepl("^(TBA|TBC|TBD)$", trimws(t20_fx$team1), ignore.case = TRUE)
t2_ok <- !is.na(t20_fx$team2) & nzchar(trimws(t20_fx$team2)) & !grepl("^(TBA|TBC|TBD)$", trimws(t20_fx$team2), ignore.case = TRUE)
t20_fx <- t20_fx[t1_ok & t2_ok, , drop = FALSE]
t20_fx <- t20_fx[!duplicated(as.character(t20_fx$match_id)), , drop = FALSE]
if (nrow(t20_fx) == 0L) {
  cli_abort("No upcoming T20 fixtures found in next {days_ahead} days.")
}

fx_col <- function(col_name) {
  if (col_name %in% names(t20_fx)) t20_fx[[col_name]] else rep(NA_character_, nrow(t20_fx))
}

fixtures_df <- data.frame(
  match_id      = as.character(t20_fx$match_id),
  match_date    = as.Date(substr(as.character(t20_fx$start_date), 1L, 10L)),
  team1         = as.character(t20_fx$team1),
  team2         = as.character(t20_fx$team2),
  gender        = as.character(fx_col("gender")),
  venue         = as.character(fx_col("venue")),
  event_name    = as.character(fx_col("series_name")),
  start_time    = as.character(fx_col("start_time")),
  country       = as.character(fx_col("country")),
  toss_winner   = as.character(fx_col("toss_winner")),
  toss_decision = as.character(fx_col("toss_decision")),
  stringsAsFactors = FALSE
)

cli_alert_success("Found {nrow(fixtures_df)} upcoming T20 fixtures")

# 3. Score upcoming T20 fixtures & validate ----
cli_h2("Scoring upcoming T20 fixtures")
props_dt <- score_t20_props_v2_fixtures(fixtures_df, model, pre_toss = "auto")

# Strict validation guards
num_cols <- c("total_sixes_mu", "total_sixes_nb_size", "pp1_runs_mu", "pp1_runs_sd", "inn1_runs_mu", "inn1_runs_sd")
for (cc in num_cols) {
  bad <- sum(!is.finite(props_dt[[cc]]) | props_dt[[cc]] <= 0)
  if (bad > 0L) {
    cli_abort("Validation failed: {bad} non-finite or non-positive values in {cc}")
  }
}

# Verify exact pre-toss team-order symmetry on upcoming slate
pre_idx <- which(!props_dt$bat_first_known)
if (length(pre_idx) > 0L) {
  fx_sw <- fixtures_df[pre_idx, , drop = FALSE]
  tmp_t1 <- fx_sw$team1
  fx_sw$team1 <- fx_sw$team2
  fx_sw$team2 <- tmp_t1
  props_sw <- score_t20_props_v2_fixtures(fx_sw, model, pre_toss = "auto")
  max_sym <- max(
    abs(props_dt$total_sixes_mu[pre_idx] - props_sw$total_sixes_mu),
    abs(props_dt$pp1_runs_mu[pre_idx] - props_sw$pp1_runs_mu),
    abs(props_dt$inn1_runs_mu[pre_idx] - props_sw$inn1_runs_mu)
  )
  cli_alert_info("Live fixture pre-toss symmetry max |diff| = {formatC(max_sym, format = 'e', digits = 2)}")
  if (max_sym > 1e-3) {
    cli_abort("Pre-toss symmetry check failed: max_sym = {max_sym}")
  }
}

# 4. Write Snappy Parquet + CSV ----
dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
parquet_path <- file.path(output_dir, "t20_props_predictions.parquet")
csv_path <- file.path(output_dir, "t20_props_predictions.csv")

arrow::write_parquet(props_dt, parquet_path, compression = "snappy")
utils::write.csv(props_dt, csv_path, row.names = FALSE)

cli_alert_success("Wrote {nrow(props_dt)} T20 props predictions to {parquet_path} (snappy)")
cli_h2("Segment Summary")
print(props_dt[, .(
  n = .N,
  six_mu = round(mean(total_sixes_mu), 2),
  pp1_mu = round(mean(pp1_runs_mu), 2),
  inn1_mu = round(mean(inn1_runs_mu), 2)
), by = seg4])

cli_h2("Sample BBL / ILT20 / International Fixture Predictions")
sample_idx <- grep("Big Bash|ILT20|International League|New Zealand|Australia|India|England|South Africa",
                   paste(props_dt$event_name, props_dt$team1, props_dt$team2), ignore.case = TRUE)
if (length(sample_idx) == 0L) sample_idx <- seq_len(min(15L, nrow(props_dt)))
print(props_dt[utils::head(sample_idx, 20L), .(
  match_id, match_date, seg4, team1, team2, venue,
  six_mu = round(total_sixes_mu, 2),
  six_k  = round(total_sixes_nb_size, 2),
  pp1_mu = round(pp1_runs_mu, 1),
  pp1_sd = round(pp1_runs_sd, 1),
  inn1_mu = round(inn1_runs_mu, 1),
  inn1_sd = round(inn1_runs_sd, 1)
)])

cli_h1("T20 Props v2 Scoring Complete!")
