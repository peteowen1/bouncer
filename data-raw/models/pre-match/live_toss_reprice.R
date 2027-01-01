#!/usr/bin/env Rscript
# ==============================================================================
# live_toss_reprice.R
# Production T-15m Live Toss + Confirmed Playing XI Auto-Repricer (T20 & ODI)
#
# Combines:
#   1. Live match discovery & toss/XI fetching via ESPN's official public cricket
#      API (discover_espn_live_cricket() + fetch_cricinfo_live_toss(), zero 403).
#   2. Exact Cricinfo -> Cricsheet player ID bridging (cricsheet.people_register).
#   3. Strictly-causal Bouncer DB context:
#        - Expected XI from each team's most recent prior match (main.match_squads)
#        - Player ratings (main.player_rating_v2 + main.cricsheet_ball_raa phase RAA)
#        - Bowler spin share x venue spin advantage (with ESPN bowling-style fallback)
#        - Venue chase bias (pooled + Day/Night split), 1st-innings par, dew-belt
#        - Team rest days (back-to-back fatigue) and T20 confirmed-XI mean age
#   4. OOS-calibrated T-15m dual-ridge offset head (score_cricket_t15m_reprice()).
#   5. Structured JSON + Tab-2-ready Parquet output for betting/Hub + ntfy alerts.
#
# Usage:
#   # Auto-scan upcoming T20/ODI matches in [T-15m .. T+45m]:
#   Rscript data-raw/models/pre-match/live_toss_reprice.R \
#     --preds C:/dev/betting/store/jobs/daily/_model_cache/cricket_predictions.parquet \
#     --out-json C:/dev/betting/store/jobs/daily/_model_cache/cricket_post_toss_live.json \
#     --out-parquet C:/dev/betting/store/jobs/daily/_model_cache/bouncer_post_toss_preds.parquet
#
#   # Re-price a single live match by Cricinfo/ESPN match_id or URL:
#   Rscript data-raw/models/pre-match/live_toss_reprice.R --match-id 1545498 --odds-t1 2.50 --odds-t2 1.55
#
#   # Replay historical matches from bouncer.duckdb (strictly < match_date context):
#   Rscript data-raw/models/pre-match/live_toss_reprice.R --replay-recent 20 --format odi
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(jsonlite)
  library(cli)
})

# Ensure OpenSSL backend on Windows BEFORE loading curl/bouncer for reliable HTTPS (ESPN + R2)
if (.Platform$OS.type == "windows" && !nzchar(Sys.getenv("CURL_SSL_BACKEND"))) {
  Sys.setenv(CURL_SSL_BACKEND = "openssl")
}

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)

# ------------------------------------------------------------------------------
# CLI Argument Parsing
# ------------------------------------------------------------------------------
args <- commandArgs(trailingOnly = TRUE)
has_flag <- function(flag) flag %in% args
get_arg <- function(flag, default = NULL) {
  idx <- which(args == flag)
  if (length(idx) == 0L || idx[1L] >= length(args)) return(default)
  args[idx[1L] + 1L]
}

db_path         <- get_arg("--db", "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb")
preds_path      <- get_arg("--preds", "C:/dev/betting/store/jobs/daily/_model_cache/cricket_predictions.parquet")
out_json        <- get_arg("--out-json", NULL)
out_parquet     <- get_arg("--out-parquet", NULL)
cache_dir       <- get_arg("--cache-dir", file.path(tempdir(), "bouncer_espn_live_cache"))
cache_ttl_sec   <- as.numeric(get_arg("--cache-ttl-sec", "120"))

match_id_arg    <- get_arg("--match-id", NULL)
league_id_arg   <- get_arg("--league-id", NULL)
url_arg         <- get_arg("--url", NULL)
pre_p1_override <- suppressWarnings(as.numeric(get_arg("--pre-p1", NA_character_)))
fmt_override    <- get_arg("--format", NULL)
odds_t1_arg     <- suppressWarnings(as.numeric(get_arg("--odds-t1", NA_character_)))
odds_t2_arg     <- suppressWarnings(as.numeric(get_arg("--odds-t2", NA_character_)))
comm_arg        <- suppressWarnings(as.numeric(get_arg("--commission", "0.0")))
if (!is.finite(comm_arg)) comm_arg <- 0.0

window_min      <- as.numeric(get_arg("--window-min", "45"))
window_past_min <- as.numeric(get_arg("--window-past-min", "15"))
all_live_mode   <- has_flag("--all-live")

replay_recent   <- suppressWarnings(as.integer(get_arg("--replay-recent", NA_character_)))
replay_ids_arg  <- get_arg("--replay-matches", NULL)
xi_source_arg   <- tolower(trimws(get_arg("--xi-rating-source", "v4_comp")))
if (!(xi_source_arg %in% c("v4_comp", "v2"))) {
  cli::cli_abort("--xi-rating-source must be 'v4_comp' or 'v2' (got {.val {xi_source_arg}}).")
}
v4_ratings_arg   <- get_arg("--v4-ratings", NULL)
v4_snapshots_arg <- get_arg("--v4-snapshots", NULL)
allow_remote_v4  <- !has_flag("--no-remote-v4")
quiet_mode      <- has_flag("--quiet")

log_info <- function(..., .envir = parent.frame()) if (!quiet_mode) cli::cli_alert_info(..., .envir = .envir)
log_ok   <- function(..., .envir = parent.frame()) if (!quiet_mode) cli::cli_alert_success(..., .envir = .envir)
log_warn <- function(..., .envir = parent.frame()) cli::cli_alert_warning(..., .envir = .envir)

# ------------------------------------------------------------------------------
# Team Normalization & Helper Functions
# ------------------------------------------------------------------------------
norm_team_key <- function(x) {
  s <- tolower(trimws(as.character(x %||% "")))
  s <- gsub("\\b(men|xi|1st xi|cricket team)\\b", " ", s)
  s <- gsub("[^a-z0-9]+", " ", s)
  s <- trimws(gsub("\\s+", " ", s))
  s <- ifelse(s == "royal challengers bangalore", "royal challengers bengaluru", s)
  s <- ifelse(s == "kings xi punjab", "punjab kings", s)
  s <- ifelse(s == "delhi daredevils", "delhi capitals", s)
  s <- ifelse(s == "rising pune supergiants", "rising pune supergiant", s)
  s
}

infer_gender_from_names <- function(t1, t2, league_name = "") {
  blob <- tolower(paste(t1, t2, league_name))
  if (grepl("\\b(women|woman|womens|ladies|wbbl|wpl|wt20|wodi)\\b|\\(w\\)", blob)) "female" else "male"
}

strip_women_suffix <- function(x) {
  trimws(gsub("\\s+Women$", "", as.character(x), ignore.case = TRUE))
}

is_espn_spin_style <- function(style_str) {
  s <- tolower(trimws(as.character(style_str %||% "")))
  if (!nzchar(s) || is.na(s)) return(NA_real_)
  if (grepl("spin|break|orthodox|chinaman|slow|googly|wrist", s)) return(1.0)
  if (grepl("fast|medium|seam|pace", s)) return(0.0)
  NA_real_
}

lookup_pre_pred <- function(preds_df, match_id, t1_name, t2_name, fmt) {
  if (is.null(preds_df) || nrow(preds_df) == 0L) return(NULL)
  df <- as.data.frame(preds_df, stringsAsFactors = FALSE)
  p1_col <- if ("team1_win_prob" %in% names(df)) "team1_win_prob" else if ("prob_team1" %in% names(df)) "prob_team1" else NULL
  if (is.null(p1_col)) return(NULL)

  # 1. Exact match_id lookup
  if (!is.na(match_id) && nzchar(match_id) && "match_id" %in% names(df)) {
    hit <- which(as.character(df$match_id) == as.character(match_id))
    if (length(hit) >= 1L) {
      r <- df[hit[1L], , drop = FALSE]
      n1 <- norm_team_key(t1_name); n2 <- norm_team_key(t2_name)
      r1 <- norm_team_key(r$team1); r2 <- norm_team_key(r$team2)
      swapped <- (r1 == n2 && r2 == n1)
      p1_val <- as.numeric(r[[p1_col]])
      if (swapped) p1_val <- 1.0 - p1_val
      return(list(p_team1 = p1_val, matched_by = "match_id", model_version = as.character(r$model_version %||% NA_character_)))
    }
  }

  # 2. Team-pair normalized lookup (respecting format if present)
  n1 <- norm_team_key(t1_name); n2 <- norm_team_key(t2_name)
  if (!nzchar(n1) || !nzchar(n2)) return(NULL)
  for (i in seq_len(nrow(df))) {
    if ("format" %in% names(df) && !is.na(df$format[i]) && tolower(df$format[i]) != tolower(fmt)) next
    r1 <- norm_team_key(df$team1[i]); r2 <- norm_team_key(df$team2[i])
    p1_raw <- suppressWarnings(as.numeric(df[[p1_col]][i]))
    if (!is.finite(p1_raw)) next
    if (r1 == n1 && r2 == n2) {
      return(list(p_team1 = p1_raw, matched_by = "team_pair", model_version = as.character(df$model_version[i] %||% NA_character_)))
    }
    if (r1 == n2 && r2 == n1) {
      return(list(p_team1 = 1.0 - p1_raw, matched_by = "team_pair_swapped", model_version = as.character(df$model_version[i] %||% NA_character_)))
    }
  }
  NULL
}

# ------------------------------------------------------------------------------
# Bouncer DuckDB Context Loader (Strictly Read-Only, Single Pass per Format)
# ------------------------------------------------------------------------------
load_format_db_context <- function(conn,
                                   fmt,
                                   as_of_date = Sys.Date(),
                                   xi_rating_source = c("v4_comp", "v2"),
                                   v4_ratings_path = NULL,
                                   v4_snapshots_path = NULL,
                                   allow_remote_v4 = TRUE) {
  fmt <- tolower(fmt)
  xi_rating_source <- match.arg(xi_rating_source)
  mt_sql <- if (fmt == "t20") "'t20', 'it20'" else "'odi', 'odm'"
  as_of_d <- as.Date(as_of_date)

  # 1. People register (Cricinfo ID <-> Cricsheet ID; schema-adaptive for slim DuckDB tables)
  pr_cols <- tryCatch(
    DBI::dbListFields(conn, DBI::Id(schema = "cricsheet", table = "people_register")),
    error = function(e) c("identifier", "name", "key_cricinfo")
  )
  sel_uname <- if ("unique_name" %in% pr_cols) "unique_name" else "name AS unique_name"
  sel_kc2 <- if ("key_cricinfo_2" %in% pr_cols) "CAST(key_cricinfo_2 AS VARCHAR) AS key_cricinfo_2" else "CAST(NULL AS VARCHAR) AS key_cricinfo_2"
  sel_kc3 <- if ("key_cricinfo_3" %in% pr_cols) "CAST(key_cricinfo_3 AS VARCHAR) AS key_cricinfo_3" else "CAST(NULL AS VARCHAR) AS key_cricinfo_3"
  people_reg <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT identifier, name, %s,
           CAST(key_cricinfo AS VARCHAR) AS key_cricinfo,
           %s, %s
    FROM cricsheet.people_register
  ", sel_uname, sel_kc2, sel_kc3)))

  # 2. Player names & DOB
  players_dt <- as.data.table(DBI::dbGetQuery(conn, "
    SELECT p.player_id, p.player_name, CAST(d.dob AS DATE) AS dob
    FROM cricsheet.players p
    LEFT JOIN main.player_dob d ON p.player_id = d.player_id
  "))
  players_dt <- unique(players_dt, by = "player_id")

  # 3. Player Rating v2 (strictly < as_of_date using snapshots if historical, else latest main.player_rating_v2)
  pr2_snaps <- load_format_pr2_snapshots(fmt, conn = conn)
  if (!is.null(pr2_snaps) && nrow(pr2_snaps) > 0L) {
    pr2_sub <- pr2_snaps[snap_date < as_of_d]
    setorder(pr2_sub, player_id, gender, role, snap_date)
    pr2_lat <- pr2_sub[, .(rating = rating[.N]), by = .(player_id, gender, role)]
  } else {
    pr2_lat <- data.table(player_id = character(), gender = character(), role = character(), rating = numeric())
  }
  # Supplement with latest main.player_rating_v2 when scoring live (as_of_d >= max snapshot date)
  if (as_of_d >= as.Date("2026-10-07")) {
    pr2_live <- as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role, CAST(rating AS DOUBLE) AS rating
      FROM main.player_rating_v2
      WHERE LOWER(format) = '%s'
    ", fmt)))
    if (nrow(pr2_live) > 0L) {
      pr2_lat <- unique(rbindlist(list(pr2_lat, pr2_live), use.names = TRUE),
                        by = c("player_id", "gender", "role"), fromLast = TRUE)
    }
  }
  pr2_lat[, role := ifelse(role %in% c("batting", "batter", "bat"), "bat_r",
                    ifelse(role %in% c("bowling", "bowler", "bowl"), "bwl_r", role))]
  pr2_lat <- pr2_lat[role %in% c("bat_r", "bwl_r") & is.finite(rating)]
  pr2_wide <- if (nrow(pr2_lat) > 0L) {
    w <- dcast(pr2_lat, player_id + gender ~ role, value.var = "rating", fun.aggregate = mean)
    if (!("bat_r" %in% names(w))) w[, bat_r := NA_real_]
    if (!("bwl_r" %in% names(w))) w[, bwl_r := NA_real_]
    w
  } else {
    data.table(player_id = character(), gender = character(), bat_r = numeric(), bwl_r = numeric())
  }

  # 3b. Clean BOUNCER v4_comp (bat_rating + bowl_rating ONLY; NO ovr11/fld11)
  # Strictly causal (< as_of_d) when multi-date snapshots exist; live snapshot when as_of_d >= min(snap_date);
  # falls back gracefully to v2 if unavailable or if replaying strictly before a single live snapshot.
  v4_wide <- data.table(player_id = character(), gender = character(), bat_r = numeric(), bwl_r = numeric())
  xi_source_used <- "v2"
  if (identical(xi_rating_source, "v4_comp")) {
    v4_snaps <- if (!is.null(v4_snapshots_path) && nzchar(v4_snapshots_path)) {
      load_format_v4_ratings(fmt, v4_path = v4_snapshots_path, allow_remote = FALSE)
    } else {
      NULL
    }
    v4_live <- load_format_v4_ratings(
      fmt,
      v4_path = v4_ratings_path,
      allow_remote = allow_remote_v4,
      cache_dir = cache_dir
    )
    v4_pick <- NULL
    if (!is.null(v4_snaps) && nrow(v4_snaps) > 0L) {
      sub_s <- v4_snaps[snap_date < as_of_d]
      if (nrow(sub_s) > 0L) {
        setorder(sub_s, player_id, gender, snap_date)
        v4_pick <- sub_s[, .(bat_r = bat_rating[.N], bwl_r = bowl_rating[.N]), by = .(player_id, gender)]
      }
    }
    if ((is.null(v4_pick) || nrow(v4_pick) == 0L) && !is.null(v4_live) && nrow(v4_live) > 0L) {
      n_dates_live <- length(unique(v4_live$snap_date[!is.na(v4_live$snap_date)]))
      min_d_live <- min(v4_live$snap_date, na.rm = TRUE)
      if (n_dates_live > 1L && any(v4_live$snap_date < as_of_d, na.rm = TRUE)) {
        sub_l <- v4_live[snap_date < as_of_d]
        setorder(sub_l, player_id, gender, snap_date)
        v4_pick <- sub_l[, .(bat_r = bat_rating[.N], bwl_r = bowl_rating[.N]), by = .(player_id, gender)]
      } else if (is.finite(as.numeric(min_d_live)) && as_of_d >= min_d_live) {
        setorder(v4_live, player_id, gender, snap_date)
        v4_pick <- v4_live[, .(bat_r = bat_rating[.N], bwl_r = bowl_rating[.N]), by = .(player_id, gender)]
      } else {
        log_warn("Live v4 snapshot date ({min_d_live}) is after replay date ({as_of_d}) with no historical --v4-snapshots; falling back to v2 to prevent lookahead.")
      }
    }
    if (!is.null(v4_pick) && nrow(v4_pick) >= 20L) {
      v4_wide <- v4_pick
      xi_source_used <- "v4_comp"
      log_ok("Loaded clean BOUNCER v4_comp ratings for {toupper(fmt)} ({nrow(v4_wide)} player-gender rows; bat6 + bwl5 ONLY).")
    } else {
      log_warn("Clean BOUNCER v4_comp unavailable for {toupper(fmt)} (< {as_of_d}); falling back gracefully to v2 (player_rating_v2).")
    }
  }

  # 4. Strictly-prior (< as_of_date) Phase Batting & Bowling RAA (Bayesian shrunk)
  ph_case <- if (fmt == "t20") {
    "CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END"
  } else {
    "CASE WHEN over_number <= 9 THEN 'pp' WHEN over_number <= 39 THEN 'mid' ELSE 'dth' END"
  }
  bat_ph_raw <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT batter_id AS player_id, %s AS phase, COUNT(*) AS balls, SUM(raa) AS sum_raa
    FROM main.cricsheet_ball_raa
    WHERE LOWER(format) = '%s' AND batter_id IS NOT NULL AND raa IS NOT NULL
      AND CAST(match_date AS DATE) < DATE '%s'
    GROUP BY 1, 2
  ", ph_case, fmt, format(as_of_d, "%Y-%m-%d"))))
  bwl_ph_raw <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT bowler_id AS player_id, %s AS phase, COUNT(*) AS balls, SUM(-raa) AS sum_raa
    FROM main.cricsheet_ball_raa
    WHERE LOWER(format) = '%s' AND bowler_id IS NOT NULL AND raa IS NOT NULL
      AND CAST(match_date AS DATE) < DATE '%s'
    GROUP BY 1, 2
  ", ph_case, fmt, format(as_of_d, "%Y-%m-%d"))))

  collapse_phase <- function(dt_p, pseudo = 80.0) {
    if (nrow(dt_p) == 0L) return(data.table(player_id = character(), pp = numeric(), mid = numeric(), dth = numeric()))
    dt_p[, rate := as.numeric(sum_raa) / (as.numeric(balls) + pseudo)]
    w <- dcast(dt_p, player_id ~ phase, value.var = "rate", fill = 0.0)
    for (cc in c("pp", "mid", "dth")) if (!(cc %in% names(w))) w[, (cc) := 0.0]
    w[, .(player_id, pp, mid, dth)]
  }
  bat_ph <- collapse_phase(bat_ph_raw, 80.0)
  bwl_ph <- collapse_phase(bwl_ph_raw, 80.0)

  # 5. Strictly-prior bowler spin probability & venue spin advantage
  b_del <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT d.bowler_id, COUNT(*) AS balls,
           SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets,
           SUM(CASE WHEN LOWER(d.wicket_kind) = 'stumped' THEN 1 ELSE 0 END) AS stumpings,
           SUM(CASE WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over <= 1) OR (LOWER(m.match_type) IN ('odi','odm') AND d.over <= 5) OR (LOWER(m.match_type) IN ('test','mdm') AND d.over <= 15) THEN 1 ELSE 0 END) AS open_over_balls,
           SUM(CASE WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over BETWEEN 6 AND 14) OR (LOWER(m.match_type) IN ('odi','odm') AND d.over BETWEEN 11 AND 39) OR (LOWER(m.match_type) IN ('test','mdm') AND d.over > 20) THEN 1 ELSE 0 END) AS mid_over_balls,
           SUM(CASE WHEN d.noballs > 0 THEN 1 ELSE 0 END) AS noballs,
           SUM(CASE WHEN d.wides > 0 THEN 1 ELSE 0 END) AS wides
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE d.bowler_id IS NOT NULL AND CAST(m.match_date AS DATE) < DATE '%s'
    GROUP BY 1
  ", format(as_of_d, "%Y-%m-%d"))))
  spin_dt <- if (nrow(b_del) > 0L) infer_bowler_spin_prob(b_del) else data.table(bowler_id = character(), spin_prob = numeric(), balls = numeric())
  if (!("balls" %in% names(spin_dt)) && nrow(spin_dt) > 0L) {
    spin_dt <- merge(spin_dt, b_del[, .(bowler_id, balls)], by = "bowler_id", all.x = TRUE)
  }

  v_bwl <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT m.venue, d.bowler_id, COUNT(*) AS balls, SUM(d.runs_total) AS runs,
           SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND d.bowler_id IS NOT NULL AND m.venue IS NOT NULL
      AND CAST(m.match_date AS DATE) < DATE '%s'
    GROUP BY 1, 2
  ", mt_sql, format(as_of_d, "%Y-%m-%d"))))
  v_spin_dt <- if (nrow(v_bwl) > 0L && nrow(spin_dt) > 0L) {
    vb <- merge(v_bwl, spin_dt[, .(bowler_id, spin_prob)], by = "bowler_id", all.x = TRUE)
    vb[is.na(spin_prob), spin_prob := 0.38]
    vb[, vk := normalise_cricket_venue_key(venue)]
    va <- vb[, .(sb = sum(balls * spin_prob), sr = sum(runs * spin_prob), sw = sum(wickets * spin_prob),
                 pb = sum(balls * (1 - spin_prob)), pr = sum(runs * (1 - spin_prob)), pw = sum(wickets * (1 - spin_prob))), by = vk]
    va[, venue_spin_adv := (((pr + 300 * 1.32) / (pb + 300) - (sr + 300 * 1.25) / (sb + 300)) - 0.07) +
                           12.0 * (((sw + 300 * 0.045) / (sb + 300) - (pw + 300 * 0.050) / (pb + 300)) + 0.005)]
    va[, .(vk, venue_spin_adv)]
  } else {
    data.table(vk = character(), venue_spin_adv = numeric())
  }

  # 6. Strictly-prior venue chase bias (pooled + day/night) & 1st-innings par & coordinates
  hist_m <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender,
           m.venue, m.team1, m.team2, m.toss_winner, LOWER(m.toss_decision) AS toss_decision,
           m.outcome_winner, f.start_time, f.country, vc.longitude
    FROM cricsheet.matches m
    LEFT JOIN cricinfo.fixtures f ON CAST(m.match_id AS VARCHAR) = CAST(f.match_id AS VARCHAR)
    LEFT JOIN main.venue_coordinates vc ON m.venue = vc.venue
    WHERE LOWER(m.match_type) IN (%s) AND m.match_date IS NOT NULL
      AND CAST(m.match_date AS DATE) < DATE '%s'
  ", mt_sql, format(as_of_d, "%Y-%m-%d"))))
  inn_m <- as.data.table(DBI::dbGetQuery(conn, "
    SELECT match_id, innings, batting_team, total_runs
    FROM cricsheet.match_innings WHERE innings IN (1, 2) AND NOT COALESCE(is_super_over, FALSE)
  "))
  hist_m <- merge(hist_m, unique(inn_m[innings == 1L, .(match_id, inn1_runs = as.numeric(total_runs))], by = "match_id"), by = "match_id", all.x = TRUE)
  hist_m <- merge(hist_m, unique(inn_m[innings == 2L, .(match_id, chaser_team = batting_team)], by = "match_id"), by = "match_id", all.x = TRUE)
  hist_m[, `:=`(
    vk = normalise_cricket_venue_key(venue),
    match_date = as.Date(match_date),
    chaser_won = fifelse(!is.na(outcome_winner) & !is.na(chaser_team), as.numeric(chaser_team == outcome_winner), NA_real_)
  )]
  utc_hr <- ifelse(!is.na(hist_m$start_time) & nchar(hist_m$start_time) >= 16L,
                   suppressWarnings(as.numeric(substr(hist_m$start_time, 12, 13)) + as.numeric(substr(hist_m$start_time, 15, 16)) / 60.0),
                   NA_real_)
  loc_hr <- ifelse(is.finite(utc_hr) & is.finite(hist_m$longitude), (utc_hr + hist_m$longitude / 15.0) %% 24.0, NA_real_)
  nthr <- if (fmt == "t20") 16.5 else 11.5
  hist_m[, is_n := ifelse(is.finite(loc_hr), as.numeric(loc_hr >= nthr | loc_hr < 4.0), NA_real_)]

  p0_all <- mean(hist_m$chaser_won, na.rm = TRUE); if (!is.finite(p0_all)) p0_all <- 0.50
  p0_day <- mean(hist_m[!is.na(is_n) & is_n == 0]$chaser_won, na.rm = TRUE); if (!is.finite(p0_day)) p0_day <- p0_all
  p0_ngt <- mean(hist_m[!is.na(is_n) & is_n == 1]$chaser_won, na.rm = TRUE); if (!is.finite(p0_ngt)) p0_ngt <- p0_all
  par0   <- mean(hist_m$inn1_runs, na.rm = TRUE); if (!is.finite(par0)) par0 <- if (fmt == "odi") 250.0 else 155.0

  v_agg <- hist_m[, .(
    n_c    = sum(!is.na(chaser_won)),
    cw     = sum(chaser_won, na.rm = TRUE),
    n_day  = sum(!is.na(chaser_won) & !is.na(is_n) & is_n == 0),
    cw_day = sum(ifelse(!is.na(chaser_won) & !is.na(is_n) & is_n == 0, chaser_won, 0.0)),
    n_ngt  = sum(!is.na(chaser_won) & !is.na(is_n) & is_n == 1),
    cw_ngt = sum(ifelse(!is.na(chaser_won) & !is.na(is_n) & is_n == 1, chaser_won, 0.0)),
    n_par  = sum(is.finite(inn1_runs)),
    s_par  = sum(ifelse(is.finite(inn1_runs), inn1_runs, 0.0)),
    lon    = if (any(is.finite(longitude))) mean(longitude, na.rm = TRUE) else NA_real_
  ), by = vk]
  v_agg[, `:=`(
    v_cr_eb     = (cw + 20.0 * p0_all) / (n_c + 20.0),
    v_day_cr_eb = (cw_day + 15.0 * p0_day) / (n_day + 15.0),
    v_ngt_cr_eb = (cw_ngt + 15.0 * p0_ngt) / (n_ngt + 15.0),
    v_par_eb    = (s_par + 10.0 * par0) / (n_par + 10.0)
  )]
  par_mu <- mean(v_agg$v_par_eb, na.rm = TRUE); par_sd <- stats::sd(v_agg$v_par_eb, na.rm = TRUE)
  if (!is.finite(par_sd) || par_sd < 1e-3) par_sd <- 15.0
  v_agg[, `:=`(
    v_cr_lgt     = stats::qlogis(pmin(0.85, pmax(0.15, v_cr_eb))) - stats::qlogis(p0_all),
    v_day_cr_lgt = stats::qlogis(pmin(0.85, pmax(0.15, v_day_cr_eb))) - stats::qlogis(p0_day),
    v_ngt_cr_lgt = stats::qlogis(pmin(0.85, pmax(0.15, v_ngt_cr_eb))) - stats::qlogis(p0_ngt),
    z_v_par      = (v_par_eb - par_mu) / par_sd
  )]
  v_agg <- merge(v_agg, v_spin_dt, by = "vk", all.x = TRUE)
  v_agg[is.na(venue_spin_adv), venue_spin_adv := 0.0]

  # 7. Venue coordinates fallback table
  vc_dt <- as.data.table(DBI::dbGetQuery(conn, "SELECT venue, longitude FROM main.venue_coordinates WHERE longitude IS NOT NULL"))
  vc_dt[, vk := normalise_cricket_venue_key(venue)]
  vc_u <- vc_dt[, .(lon = mean(as.numeric(longitude), na.rm = TRUE)), by = vk]

  # 8. Most recent prior squad per (team_norm, gender) & last match date per team (for B2B rest days)
  sq_all <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT s.match_id, s.team, s.player_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
    FROM main.match_squads s
    INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND CAST(m.match_date AS DATE) < DATE '%s'
  ", mt_sql, format(as_of_d, "%Y-%m-%d"))))
  sq_all[, `:=`(
    match_date = as.Date(match_date),
    t_norm = norm_team_key(strip_women_suffix(team))
  )]
  last_sq_mid <- sq_all[order(match_date, match_id), .(last_mid = match_id[.N], last_sq_date = match_date[.N]), by = .(t_norm, gender)]
  latest_squads <- merge(sq_all, last_sq_mid, by.x = c("t_norm", "gender", "match_id"), by.y = c("t_norm", "gender", "last_mid"))

  # Team last match date (from ALL matches in format, not just squads)
  tm_last_dt <- rbind(
    hist_m[, .(t_norm = norm_team_key(strip_women_suffix(team1)), gender, match_date)],
    hist_m[, .(t_norm = norm_team_key(strip_women_suffix(team2)), gender, match_date)]
  )[, .(last_match_date = max(match_date, na.rm = TRUE)), by = .(t_norm, gender)]

  list(
    fmt = fmt, as_of_date = as_of_d,
    xi_rating_source_requested = xi_rating_source,
    xi_rating_source_used = xi_source_used,
    people_reg = people_reg, players_dt = players_dt,
    pr2_wide = pr2_wide, v4_wide = v4_wide,
    bat_ph = bat_ph, bwl_ph = bwl_ph,
    spin_dt = spin_dt, v_agg = v_agg, vc_u = vc_u,
    latest_squads = latest_squads, tm_last_dt = tm_last_dt
  )
}

# ------------------------------------------------------------------------------
# Single-Team XI Metric Aggregator + Surprise Extractor
# ------------------------------------------------------------------------------
compute_xi_profile <- function(player_ids, gender, ctx, match_date = Sys.Date(), bowling_styles = NULL) {
  ids <- unique(as.character(player_ids[!is.na(player_ids) & nzchar(player_ids)]))
  if (length(ids) == 0L) {
    return(list(
      pr2_bat6 = NA_real_, pr2_bwl5 = NA_real_,
      pr2_star1_bat = NA_real_, pr2_star1_bwl = NA_real_,
      v4_bat6 = NA_real_, v4_bwl5 = NA_real_,
      ph_bat = 0.0, ph_bwl = 0.0, spin_sh = 0.38, mean_age = NA_real_,
      n_pr2 = 0L, n_v4 = 0L
    ))
  }
  gnd_key <- tolower(gender)
  pr_g <- ctx$pr2_wide[gender == gnd_key & player_id %in% ids]
  br <- pr_g$bat_r[is.finite(pr_g$bat_r)]
  wr <- pr_g$bwl_r[is.finite(pr_g$bwl_r)]

  v4_g <- if (!is.null(ctx$v4_wide) && nrow(ctx$v4_wide) > 0L) {
    ctx$v4_wide[gender == gnd_key & player_id %in% ids]
  } else {
    data.table(player_id = character(), gender = character(), bat_r = numeric(), bwl_r = numeric())
  }
  v4_br <- v4_g$bat_r[is.finite(v4_g$bat_r)]
  v4_wr <- v4_g$bwl_r[is.finite(v4_g$bwl_r)]

  # Phase RAA (mean of top-5 across pp, mid, dth)
  ph_top5 <- function(ph_tbl) {
    sub <- ph_tbl[player_id %in% ids]
    # Pad missing players with 0.0 up to length(ids)
    pad <- max(0L, length(ids) - nrow(sub))
    mean(vapply(c("pp", "mid", "dth"), function(col) {
      vals <- c(sub[[col]], rep(0.0, pad))
      mean(utils::head(sort(vals, decreasing = TRUE), min(length(vals), 5L)))
    }, numeric(1L)))
  }
  ph_b <- ph_top5(ctx$bat_ph)
  ph_w <- ph_top5(ctx$bwl_ph)

  # Bowler spin share (Cricsheet deliveries spin_prob + ESPN bowling style fallback)
  sp_m <- merge(data.table(player_id = ids), ctx$spin_dt[, .(player_id = bowler_id, spin_prob, balls)], by = "player_id", all.x = TRUE)
  if (!is.null(bowling_styles) && length(bowling_styles) == length(player_ids)) {
    # Map ESPN style fallback for players with 0 historical balls
    st_map <- stats::setNames(vapply(bowling_styles, is_espn_spin_style, numeric(1L)), as.character(player_ids))
    miss_sp <- which(is.na(sp_m$spin_prob))
    for (idx in miss_sp) {
      sv <- unname(st_map[sp_m$player_id[idx]])
      if (length(sv) == 1L && is.finite(sv)) {
        sp_m$spin_prob[idx] <- sv
        sp_m$balls[idx] <- 60.0 # light prior weight for confirmed bowling style
      }
    }
  }
  sp_m[is.na(balls), balls := 0.0]
  sp_m[is.na(spin_prob), spin_prob := 0.38]
  bw <- sqrt(pmax(0.0, sp_m$balls))
  spin_sh <- if (sum(bw) > 0) sum(bw * sp_m$spin_prob) / sum(bw) else 0.38

  # Mean XI age
  pl_d <- ctx$players_dt[player_id %in% ids & !is.na(dob)]
  m_age <- if (nrow(pl_d) >= 5L && !is.na(match_date)) {
    mean(as.numeric(as.Date(match_date) - as.Date(pl_d$dob)) / 365.25)
  } else {
    NA_real_
  }

  list(
    pr2_bat6 = if (length(br) > 0L) mean(utils::head(sort(br, decreasing = TRUE), 6L)) else NA_real_,
    pr2_bwl5 = if (length(wr) > 0L) mean(utils::head(sort(wr, decreasing = TRUE), 5L)) else NA_real_,
    pr2_star1_bat = if (length(br) > 0L) max(br) else NA_real_,
    pr2_star1_bwl = if (length(wr) > 0L) max(wr) else NA_real_,
    v4_bat6 = if (length(v4_br) > 0L) mean(utils::head(sort(v4_br, decreasing = TRUE), 6L)) else NA_real_,
    v4_bwl5 = if (length(v4_wr) > 0L) mean(utils::head(sort(v4_wr, decreasing = TRUE), 5L)) else NA_real_,
    ph_bat = ph_b,
    ph_bwl = ph_w,
    spin_sh = spin_sh,
    mean_age = m_age,
    n_pr2 = nrow(pr_g),
    n_v4 = nrow(v4_g)
  )
}

summarize_xi_surprises <- function(conf_ids, exp_ids, gender, ctx, conf_names = NULL) {
  c_ids <- unique(as.character(conf_ids[!is.na(conf_ids) & nzchar(conf_ids)]))
  e_ids <- unique(as.character(exp_ids[!is.na(exp_ids) & nzchar(exp_ids)]))
  if (length(c_ids) == 0L || length(e_ids) == 0L) {
    return(list(n_changes = 0L, ins = list(), outs = list(), star_ins = character(), star_outs = character()))
  }
  ins_ids  <- setdiff(c_ids, e_ids)
  outs_ids <- setdiff(e_ids, c_ids)

  nm_map <- stats::setNames(ctx$players_dt$player_name, ctx$players_dt$player_id)
  if (!is.null(conf_names) && length(conf_names) == length(conf_ids)) {
    ok <- !is.na(conf_ids) & nzchar(conf_ids) & !is.na(conf_names) & nzchar(conf_names)
    nm_map[as.character(conf_ids[ok])] <- as.character(conf_names[ok])
  }
  gnd_key <- tolower(gender)
  use_v4_s <- identical(ctx$xi_rating_source_used, "v4_comp") && !is.null(ctx$v4_wide) && nrow(ctx$v4_wide) > 0L
  pr_g <- if (use_v4_s) ctx$v4_wide[gender == gnd_key] else ctx$pr2_wide[gender == gnd_key]
  bat_map <- stats::setNames(pr_g$bat_r, pr_g$player_id)
  bwl_map <- stats::setNames(pr_g$bwl_r, pr_g$player_id)

  describe_set <- function(id_vec) {
    if (length(id_vec) == 0L) return(list())
    rows <- lapply(id_vec, function(pid) {
      b <- suppressWarnings(as.numeric(unname(bat_map[pid])))
      w <- suppressWarnings(as.numeric(unname(bwl_map[pid])))
      imp <- max(c(if (is.finite(b)) b else -99, if (is.finite(w)) w else -99))
      list(
        player_id = pid,
        name = as.character(unname(nm_map[pid]) %||% pid),
        bat_rating = if (is.finite(b)) round(b, 2) else NA_real_,
        bwl_rating = if (is.finite(w)) round(w, 2) else NA_real_,
        rating_source = if (use_v4_s) "v4_comp" else "v2",
        impact = if (imp > -50) round(imp, 2) else NA_real_
      )
    })
    ord <- order(vapply(rows, function(x) if (is.finite(x$impact)) x$impact else -99, numeric(1L)), decreasing = TRUE)
    rows[ord]
  }

  ins_l  <- describe_set(ins_ids)
  outs_l <- describe_set(outs_ids)
  star_thr <- if (use_v4_s) {
    if (ctx$fmt == "odi") 4.0 else 2.5
  } else {
    if (ctx$fmt == "odi") 5.0 else 3.0
  }
  star_ins  <- vapply(Filter(function(x) is.finite(x$impact) && x$impact >= star_thr, ins_l), function(x) sprintf("%s (+%.1f)", x$name, x$impact), character(1L))
  star_outs <- vapply(Filter(function(x) is.finite(x$impact) && x$impact >= star_thr, outs_l), function(x) sprintf("%s (+%.1f)", x$name, x$impact), character(1L))

  list(
    n_changes = length(ins_ids),
    ins = utils::head(ins_l, 5L),
    outs = utils::head(outs_l, 5L),
    star_ins = unname(star_ins),
    star_outs = unname(star_outs)
  )
}

# ------------------------------------------------------------------------------
# Core Match Re-Pricer (Live OR Historical Replay)
# ------------------------------------------------------------------------------
reprice_single_match <- function(lt, ctx, p_pre, pre_source = "preds_parquet",
                                 match_date = Sys.Date(), mins_to_start = NA_real_,
                                 odds_t1 = NA_real_, odds_t2 = NA_real_, commission = 0.0,
                                 exp_xi1_override = NULL, exp_xi2_override = NULL) {
  fmt <- ctx$fmt
  t1 <- as.character(lt$team1_name)
  t2 <- as.character(lt$team2_name)
  gender <- infer_gender_from_names(t1, t2, lt$league_name %||% "")

  # 1. Resolve venue stats, day/night, dew-belt, venue spin advantage
  v_nm <- as.character(lt$venue_name %||% NA_character_)
  vk_key <- normalise_cricket_venue_key(v_nm)
  v_hit <- ctx$v_agg[vk == vk_key]
  v_matches <- if (nrow(v_hit) >= 1L) as.integer(v_hit$n_c[1L]) else 0L
  v_cr_eb   <- if (nrow(v_hit) >= 1L) as.numeric(v_hit$v_cr_eb[1L]) else 0.50
  v_cr_lgt  <- if (nrow(v_hit) >= 1L) as.numeric(v_hit$v_cr_lgt[1L]) else 0.0
  z_v_par   <- if (nrow(v_hit) >= 1L) as.numeric(v_hit$z_v_par[1L]) else 0.0
  v_spin_adv <- if (nrow(v_hit) >= 1L) as.numeric(v_hit$venue_spin_adv[1L]) else 0.0

  # Day / Night detection: start_time_utc + longitude, else present_local_time
  lon <- if (nrow(v_hit) >= 1L && is.finite(v_hit$lon[1L])) as.numeric(v_hit$lon[1L]) else {
    vc_h <- ctx$vc_u[vk == vk_key]
    if (nrow(vc_h) >= 1L) as.numeric(vc_h$lon[1L]) else NA_real_
  }
  st_utc <- as.character(lt$start_time_utc %||% NA_character_)
  dn <- compute_dew_night_index(start_time = st_utc, longitude = lon, format = fmt)
  is_night <- if (is.finite(dn$is_night[1L])) dn$is_night[1L] else {
    plt <- as.character(lt$present_local_time %||% "")
    if (grepl("^[0-9]{1,2}:[0-9]{2}", plt)) {
      hr <- suppressWarnings(as.numeric(substr(plt, 1, 2)) + as.numeric(substr(plt, 4, 5)) / 60.0)
      nthr <- if (fmt == "t20") 16.5 else 11.5
      if (is.finite(hr)) as.numeric(hr >= nthr | hr < 4.0) else 0.0
    } else 0.0
  }
  v_dn_cr_lgt <- if (nrow(v_hit) >= 1L) {
    if (is_night >= 0.5) as.numeric(v_hit$v_ngt_cr_lgt[1L]) else as.numeric(v_hit$v_day_cr_lgt[1L])
  } else 0.0

  v_country <- as.character(lt$venue_country %||% NA_character_)
  if (is.na(v_country) || !nzchar(v_country)) {
    vcm <- tryCatch(get_venue_country_map(), error = function(e) NULL)
    if (!is.null(vcm) && !is.na(vk_key) && nzchar(vk_key)) {
      vcm_k <- normalise_cricket_venue_key(names(vcm))
      hit_c <- which(vcm_k == vk_key)
      if (length(hit_c) >= 1L) v_country <- as.character(vcm[[hit_c[1L]]])
    }
  }
  is_dew_belt <- as.numeric(is_cricket_dew_belt_country(v_country))

  # 2. Bridge confirmed XI Cricinfo IDs -> Cricsheet IDs
  xi_conf <- isTRUE(lt$xi_confirmed)
  if (identical(lt$source, "replay_db")) {
    c1_ids <- as.character(lt$xi_team1); c2_ids <- as.character(lt$xi_team2)
    m1_str <- sprintf("%d/%d", length(c1_ids), length(c1_ids))
    m2_str <- sprintf("%d/%d", length(c2_ids), length(c2_ids))
    unm1 <- character(); unm2 <- character()
  } else {
    res1 <- resolve_cricinfo_player_ids(lt$xi_team1, lt$xi_team1_names, people_register = ctx$people_reg)
    res2 <- resolve_cricinfo_player_ids(lt$xi_team2, lt$xi_team2_names, people_register = ctx$people_reg)
    c1_ids <- res1$cricsheet_ids; c2_ids <- res2$cricsheet_ids
    m1_str <- sprintf("%d/%d", res1$n_matched, res1$n_total)
    m2_str <- sprintf("%d/%d", res2$n_matched, res2$n_total)
    unm1 <- res1$unmatched_names; unm2 <- res2$unmatched_names
  }

  # 3. Resolve Expected (Rolling Prior) XIs from main.match_squads
  tn1 <- norm_team_key(strip_women_suffix(t1))
  tn2 <- norm_team_key(strip_women_suffix(t2))
  gnd_key <- tolower(gender)
  exp1 <- if (!is.null(exp_xi1_override)) exp_xi1_override else ctx$latest_squads[t_norm == tn1 & gender == gnd_key]$player_id
  exp2 <- if (!is.null(exp_xi2_override)) exp_xi2_override else ctx$latest_squads[t_norm == tn2 & gender == gnd_key]$player_id

  # 4. Compute Confirmed vs Expected XI deltas (only when both confirmed & prior XI exist!)
  d_pr2_bat6 <- 0.0; d_pr2_bwl5 <- 0.0
  d_pr2_star1_bat <- 0.0; d_pr2_star1_bwl <- 0.0
  d_v4_bat6 <- 0.0; d_v4_bwl5 <- 0.0
  d_ph_bat <- 0.0; d_ph_bwl <- 0.0
  d_spin_x_venue <- 0.0; xi_age_diff <- 0.0
  xi_src_eff <- ctx$xi_rating_source_used %||% "v2"
  surp1 <- list(n_changes = 0L, ins = list(), outs = list(), star_ins = character(), star_outs = character())
  surp2 <- list(n_changes = 0L, ins = list(), outs = list(), star_ins = character(), star_outs = character())

  safe_diff <- function(a, b) if (is.finite(a) && is.finite(b)) (a - b) else 0.0

  if (xi_conf) {
    cp1 <- compute_xi_profile(c1_ids, gender, ctx, match_date = match_date, bowling_styles = lt$xi_team1_bowling_styles)
    cp2 <- compute_xi_profile(c2_ids, gender, ctx, match_date = match_date, bowling_styles = lt$xi_team2_bowling_styles)
    if (is.finite(cp1$mean_age) && is.finite(cp2$mean_age)) {
      xi_age_diff <- cp1$mean_age - cp2$mean_age
    }
    if (length(exp1) >= 8L && length(exp2) >= 8L) {
      ep1 <- compute_xi_profile(exp1, gender, ctx, match_date = match_date)
      ep2 <- compute_xi_profile(exp2, gender, ctx, match_date = match_date)
      d_pr2_bat6      <- safe_diff(cp1$pr2_bat6, ep1$pr2_bat6) - safe_diff(cp2$pr2_bat6, ep2$pr2_bat6)
      d_pr2_bwl5      <- safe_diff(cp1$pr2_bwl5, ep1$pr2_bwl5) - safe_diff(cp2$pr2_bwl5, ep2$pr2_bwl5)
      d_pr2_star1_bat <- safe_diff(cp1$pr2_star1_bat, ep1$pr2_star1_bat) - safe_diff(cp2$pr2_star1_bat, ep2$pr2_star1_bat)
      d_pr2_star1_bwl <- safe_diff(cp1$pr2_star1_bwl, ep1$pr2_star1_bwl) - safe_diff(cp2$pr2_star1_bwl, ep2$pr2_star1_bwl)
      if (identical(xi_src_eff, "v4_comp")) {
        has_v4_xi <- is.finite(cp1$v4_bat6) && is.finite(ep1$v4_bat6) &&
          is.finite(cp2$v4_bat6) && is.finite(ep2$v4_bat6) &&
          is.finite(cp1$v4_bwl5) && is.finite(ep1$v4_bwl5) &&
          is.finite(cp2$v4_bwl5) && is.finite(ep2$v4_bwl5)
        if (has_v4_xi) {
          d_v4_bat6 <- (cp1$v4_bat6 - ep1$v4_bat6) - (cp2$v4_bat6 - ep2$v4_bat6)
          d_v4_bwl5 <- (cp1$v4_bwl5 - ep1$v4_bwl5) - (cp2$v4_bwl5 - ep2$v4_bwl5)
        } else {
          xi_src_eff <- "v2"
        }
      }
      d_ph_bat        <- (cp1$ph_bat - ep1$ph_bat) - (cp2$ph_bat - ep2$ph_bat)
      d_ph_bwl        <- (cp1$ph_bwl - ep1$ph_bwl) - (cp2$ph_bwl - ep2$ph_bwl)
      d_spin_x_venue  <- ((cp1$spin_sh - ep1$spin_sh) - (cp2$spin_sh - ep2$spin_sh)) * v_spin_adv

      surp1 <- summarize_xi_surprises(c1_ids, exp1, gender, ctx, conf_names = lt$xi_team1_names)
      surp2 <- summarize_xi_surprises(c2_ids, exp2, gender, ctx, conf_names = lt$xi_team2_names)
    }
  }

  # 5. Back-to-back turnaround fatigue from last match date
  r1_row <- ctx$tm_last_dt[t_norm == tn1 & gender == gnd_key]
  r2_row <- ctx$tm_last_dt[t_norm == tn2 & gender == gnd_key]
  rest1 <- if (nrow(r1_row) >= 1L) as.numeric(as.Date(match_date) - r1_row$last_match_date[1L]) else NA_real_
  rest2 <- if (nrow(r2_row) >= 1L) as.numeric(as.Date(match_date) - r2_row$last_match_date[1L]) else NA_real_
  b2b_diff <- if (is.finite(rest1) && is.finite(rest2)) as.numeric(rest1 <= 2) - as.numeric(rest2 <= 2) else 0.0

  # 6. Score with strictly OOS-calibrated T-15m dual-ridge head
  rp <- score_cricket_t15m_reprice(
    p_team1_pre      = p_pre,
    format           = fmt,
    toss_winner      = lt$toss_winner,
    toss_decision    = lt$toss_decision,
    v_cr_lgt         = v_cr_lgt,
    v_dn_cr_lgt      = v_dn_cr_lgt,
    is_night         = is_night,
    is_dew_belt      = is_dew_belt,
    z_v_par          = z_v_par,
    d_pr2_bat6       = d_pr2_bat6,
    d_pr2_bwl5       = d_pr2_bwl5,
    d_pr2_star1_bat  = d_pr2_star1_bat,
    d_pr2_star1_bwl  = d_pr2_star1_bwl,
    d_v4_bat6        = d_v4_bat6,
    d_v4_bwl5        = d_v4_bwl5,
    xi_rating_source = xi_src_eff,
    d_ph_bat         = d_ph_bat,
    d_ph_bwl         = d_ph_bwl,
    d_spin_x_venue   = d_spin_x_venue,
    xi_age_diff      = xi_age_diff,
    b2b_diff         = b2b_diff,
    odds_team1       = odds_t1,
    odds_team2       = odds_t2,
    commission       = commission
  )

  # 6b. Wave 2 (bouncer#175): Franchise T20 Clean Confirmed-XI + Post-Toss A3_Hybrid routing
  is_fran_t20 <- isTRUE(
    tolower(fmt) == "t20" &&
      is_franchise_t20_match(
        event_name = lt$league_name,
        team1      = t1,
        team2      = t2,
        match_type = fmt,
        gender     = gender
      )
  )
  t20_model_engine <- if (is_fran_t20) "a3_hybrid_pending_toss_xi" else "legacy_post_toss"
  if (is_fran_t20 && !is.na(rp$team1_bats_first) && isTRUE(xi_conf)) {
    xi_to_diff <- if (length(exp1) >= 8L && length(exp2) >= 8L) {
      (length(setdiff(c1_ids, exp1)) / 11.0) - (length(setdiff(c2_ids, exp2)) / 11.0)
    } else 0.0
    rp_a3 <- reprice_cricket_post_toss(
      p_team1_pre      = p_pre,
      toss_winner      = lt$toss_winner,
      toss_decision    = lt$toss_decision,
      venue_chase_rate = v_cr_eb,
      venue_matches    = v_matches,
      dew_index        = if (isTRUE(is_night == 1L && is_dew_belt == 1L)) 1.0 else 0.0,
      b2b_diff         = b2b_diff,
      format           = "t20",
      event_name       = lt$league_name,
      team1            = t1,
      team2            = t2,
      gender           = gender,
      is_franchise_t20 = TRUE,
      xi_confirmed     = TRUE,
      is_night         = as.numeric(is_night),
      xi_turnover_diff = xi_to_diff
    )
    if (identical(rp_a3$t20_model_engine, "a3_hybrid_clean_xi_post_toss") && is.finite(rp_a3$p_team1)) {
      rp$p_team1 <- as.numeric(rp_a3$p_team1)
      rp$p_team2 <- as.numeric(rp_a3$p_team2)
      rp$fair_odds_1 <- as.numeric(rp_a3$fair_odds_1)
      rp$fair_odds_2 <- as.numeric(rp_a3$fair_odds_2)
      rp$delta_pp <- 100.0 * (rp$p_team1 - rp$p_team1_pre)
      rp$toss_logit_shift <- as.numeric(rp_a3$toss_logit_shift)
      rp$xi_logit_shift <- as.numeric(rp_a3$xi_logit_shift)
      rp$context_logit_shift <- as.numeric(rp_a3$context_logit_shift)
      rp$total_logit_shift <- as.numeric(rp_a3$total_logit_shift)
      rp$model_version <- "a3_hybrid_clean_xi_post_toss"
      t20_model_engine <- "a3_hybrid_clean_xi_post_toss"
    }
  }

  # 6c. Wave 3 (EB5 ODI): Multi-Pool Pool Classification + A1_LinPhys_PT Stabilized Post-Toss routing
  odi_pool_val <- NA_character_
  is_fm_odi <- FALSE
  odi_model_engine <- NA_character_
  if (tolower(fmt) == "odi") {
    odi_pool_val <- classify_odi_pool(
      event_name = lt$league_name,
      team1      = t1,
      team2      = t2,
      gender     = gender,
      match_date = match_date
    )[1L]
    is_fm_odi <- identical(odi_pool_val, "M_intl_FM")
    odi_model_engine <- "a1_linphys_zs2_pending_toss"
    if (!is.na(rp$team1_bats_first)) {
      rp_odi <- reprice_cricket_post_toss(
        p_team1_pre      = p_pre,
        toss_winner      = lt$toss_winner,
        toss_decision    = lt$toss_decision,
        venue_chase_rate = v_cr_eb,
        venue_matches    = v_matches,
        b2b_diff         = b2b_diff,
        format           = "odi",
        event_name       = lt$league_name,
        team1            = t1,
        team2            = t2,
        gender           = gender,
        odi_pool         = odi_pool_val,
        venue_chase_eb   = v_cr_lgt,
        is_night         = as.numeric(is_night),
        is_dew_belt      = as.numeric(is_dew_belt),
        country          = v_country
      )
      if (identical(rp_odi$odi_model_engine, "a1_linphys_zs2_post_toss") && is.finite(rp_odi$p_team1)) {
        xi_sh_keep <- if (is.finite(rp$xi_logit_shift)) as.numeric(rp$xi_logit_shift) else 0.0
        tot_sh_odi <- as.numeric(rp_odi$toss_logit_shift) + xi_sh_keep + as.numeric(rp_odi$context_logit_shift)
        p1_odi <- min(1.0 - 1e-6, max(1e-6, stats::plogis(stats::qlogis(min(1.0 - 1e-6, max(1e-6, p_pre))) + tot_sh_odi)))
        rp$p_team1 <- p1_odi
        rp$p_team2 <- 1.0 - p1_odi
        rp$fair_odds_1 <- 1.0 / p1_odi
        rp$fair_odds_2 <- 1.0 / (1.0 - p1_odi)
        rp$delta_pp <- 100.0 * (rp$p_team1 - rp$p_team1_pre)
        rp$toss_logit_shift <- as.numeric(rp_odi$toss_logit_shift)
        rp$context_logit_shift <- as.numeric(rp_odi$context_logit_shift)
        rp$total_logit_shift <- tot_sh_odi
        rp$model_version <- "a1_linphys_zs2_post_toss"
        odi_model_engine <- "a1_linphys_zs2_post_toss"
      }
    }
  }

  # Build human-readable XI surprise headline & ntfy line
  s_parts <- character()
  if (length(surp1$star_outs) > 0L) s_parts <- c(s_parts, sprintf("%s OUT: %s", t1, paste(utils::head(surp1$star_outs, 2L), collapse = ", ")))
  if (length(surp1$star_ins)  > 0L) s_parts <- c(s_parts, sprintf("%s IN: %s",  t1, paste(utils::head(surp1$star_ins, 2L),  collapse = ", ")))
  if (length(surp2$star_outs) > 0L) s_parts <- c(s_parts, sprintf("%s OUT: %s", t2, paste(utils::head(surp2$star_outs, 2L), collapse = ", ")))
  if (length(surp2$star_ins)  > 0L) s_parts <- c(s_parts, sprintf("%s IN: %s",  t2, paste(utils::head(surp2$star_ins, 2L),  collapse = ", ")))
  xi_headline <- if (length(s_parts) > 0L) paste(s_parts, collapse = " | ") else if (xi_conf) sprintf("XI confirmed (%d/%d chg)", surp1$n_changes, surp2$n_changes) else "XI pending"

  toss_applied <- !is.na(rp$team1_bats_first)
  tw_label <- if (identical(lt$toss_winner, "team1")) t1 else if (identical(lt$toss_winner, "team2")) t2 else "TBD"
  td_label <- if (!is.null(lt$toss_decision) && length(lt$toss_decision) == 1L && !is.na(lt$toss_decision) && nzchar(lt$toss_decision)) as.character(lt$toss_decision) else "TBD"
  pps_tag <- if (!is.null(lt$players_per_side) && is.finite(lt$players_per_side) && lt$players_per_side > 11L) sprintf(" [%d-player]", lt$players_per_side) else ""
  edge_tag <- if (!is.null(rp$market)) {
    best_side <- if (!is.na(rp$market$ev_team2_pct) && rp$market$ev_team2_pct > rp$market$ev_team1_pct) {
      sprintf(" | Best EV: %s %+.1f%% @ %.2f", t2, rp$market$ev_team2_pct, rp$market$odds_team2)
    } else {
      sprintf(" | Best EV: %s %+.1f%% @ %.2f", t1, rp$market$ev_team1_pct, rp$market$odds_team1)
    }
    best_side
  } else ""

  ntfy_line <- sprintf(
    "[CRK T-15m %s %s]%s %s v %s | %s->%s | %s %.1f%%->%.1f%% (%+.1fpp; toss %+.3f, xi %+.3f)%s | %s",
    toupper(fmt), rp$xi_rating_source, pps_tag, t1, t2,
    tw_label, td_label,
    t1, 100.0 * rp$p_team1_pre, 100.0 * rp$p_team1, rp$delta_pp,
    rp$toss_logit_shift, rp$xi_logit_shift, edge_tag, xi_headline
  )

  list(
    match_id = as.character(lt$match_id),
    league_id = as.character(lt$league_id %||% NA_character_),
    league_name = as.character(lt$league_name %||% ""),
    format = fmt,
    gender = gender,
    event = paste(t1, "v", t2),
    team1 = t1,
    team2 = t2,
    venue = v_nm,
    country = v_country,
    start_time_utc = st_utc,
    mins_to_start = mins_to_start,
    match_state = as.character(lt$match_state %||% NA_character_),
    players_per_side = as.integer(lt$players_per_side %||% 11L),
    pre_prob_source = pre_source,
    model_version = rp$model_version,
    is_franchise_t20 = is_fran_t20,
    t20_model_engine = t20_model_engine,
    odi_pool = odi_pool_val,
    is_full_member_odi = is_fm_odi,
    odi_model_engine = odi_model_engine,
    xi_rating_source = rp$xi_rating_source,
    toss_applied = toss_applied,
    toss_winner = as.character(lt$toss_winner %||% NA_character_),
    toss_winner_name = tw_label,
    toss_decision = as.character(lt$toss_decision %||% NA_character_),
    toss_text = as.character(lt$toss_text %||% NA_character_),
    team1_bats_first = rp$team1_bats_first,
    is_night = as.integer(is_night),
    is_dew_belt = as.integer(is_dew_belt),
    venue_matches = v_matches,
    venue_chase_rate = round(v_cr_eb, 4),
    xi_confirmed = xi_conf,
    xi_matched_team1 = m1_str,
    xi_matched_team2 = m2_str,
    xi_unmatched_team1 = unm1,
    xi_unmatched_team2 = unm2,
    xi_surprises = list(
      team1_changes = surp1$n_changes,
      team2_changes = surp2$n_changes,
      team1_star_ins = surp1$star_ins,
      team1_star_outs = surp1$star_outs,
      team2_star_ins = surp2$star_ins,
      team2_star_outs = surp2$star_outs,
      headline = xi_headline
    ),
    p_team1_pre = round(rp$p_team1_pre, 5),
    p_team1_post = round(rp$p_team1, 5),
    p_team2_post = round(rp$p_team2, 5),
    fair_odds_1_post = round(rp$fair_odds_1, 3),
    fair_odds_2_post = round(rp$fair_odds_2, 3),
    delta_pp = round(rp$delta_pp, 2),
    toss_logit_shift = round(rp$toss_logit_shift, 4),
    xi_logit_shift = round(rp$xi_logit_shift, 4),
    context_logit_shift = round(rp$context_logit_shift, 4),
    total_logit_shift = round(rp$total_logit_shift, 4),
    market = rp$market,
    alert_worthy = isTRUE((toss_applied || xi_conf) && (abs(rp$delta_pp) >= 1.5 || length(surp1$star_outs) > 0L || length(surp2$star_outs) > 0L)),
    ntfy_line = ntfy_line
  )
}

# ------------------------------------------------------------------------------
# Main Execution
# ------------------------------------------------------------------------------
if (!file.exists(db_path)) {
  cli::cli_abort("DuckDB not found at {.path {db_path}}.")
}
con <- DBI::dbConnect(duckdb::duckdb(), db_path, read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

preds_df <- if (!is.null(preds_path) && file.exists(preds_path)) {
  tryCatch(arrow::read_parquet(preds_path), error = function(e) {
    log_warn("Could not read pre-toss parquet {preds_path}: {conditionMessage(e)}")
    NULL
  })
} else NULL

ctx_cache <- list()
get_ctx <- function(fmt, as_of_d = Sys.Date()) {
  key <- paste0(fmt, "_", format(as.Date(as_of_d), "%Y-%m-%d"), "_", xi_source_arg)
  if (is.null(ctx_cache[[key]])) {
    log_info("Loading strictly-causal {toupper(fmt)} DB context (< {format(as.Date(as_of_d), '%Y-%m-%d')}; xi_source={xi_source_arg})...")
    ctx_cache[[key]] <<- load_format_db_context(
      con, fmt,
      as_of_date = as_of_d,
      xi_rating_source = xi_source_arg,
      v4_ratings_path = v4_ratings_arg,
      v4_snapshots_path = v4_snapshots_arg,
      allow_remote_v4 = allow_remote_v4
    )
  }
  ctx_cache[[key]]
}

records_out <- list()

if (!is.na(replay_recent) || !is.null(replay_ids_arg)) {
  # ---- MODE A: REAL HISTORICAL REPLAY (strictly < match_date) ----
  fmt_r <- tolower(fmt_override %||% "t20")
  if (!(fmt_r %in% c("t20", "odi"))) cli::cli_abort("--format must be 't20' or 'odi' for replay.")
  mt_sql <- if (fmt_r == "t20") "'t20', 'it20'" else "'odi', 'odm'"

  if (!is.null(replay_ids_arg)) {
    mids <- trimws(strsplit(replay_ids_arg, ",")[[1]])
    mids_sql <- paste0("'", gsub("'", "''", mids), "'", collapse = ",")
    q_m <- sprintf("
      SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender,
             m.team1, m.team2, m.venue, m.toss_winner, LOWER(m.toss_decision) AS toss_decision,
             m.outcome_winner, f.start_time, f.country
      FROM cricsheet.matches m
      LEFT JOIN cricinfo.fixtures f ON CAST(m.match_id AS VARCHAR) = CAST(f.match_id AS VARCHAR)
      WHERE m.match_id IN (%s)
      ORDER BY m.match_date DESC
    ", mids_sql)
  } else {
    q_m <- sprintf("
      SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender,
             m.team1, m.team2, m.venue, m.toss_winner, LOWER(m.toss_decision) AS toss_decision,
             m.outcome_winner, f.start_time, f.country
      FROM cricsheet.matches m
      LEFT JOIN cricinfo.fixtures f ON CAST(m.match_id AS VARCHAR) = CAST(f.match_id AS VARCHAR)
      WHERE LOWER(m.match_type) IN (%s)
        AND m.outcome_winner IS NOT NULL AND m.toss_winner IS NOT NULL
        AND EXISTS (SELECT 1 FROM main.match_squads s WHERE s.match_id = m.match_id)
      ORDER BY m.match_date DESC, m.match_id DESC
      LIMIT %d
    ", mt_sql, replay_recent)
  }
  rm_dt <- as.data.table(DBI::dbGetQuery(con, q_m))
  log_info("Replaying {nrow(rm_dt)} real historical {toupper(fmt_r)} matches strictly < match_date...")

  # Load team Elo (strictly prior elo_after < match_date) for realistic pre-toss prior in replay mode
  elo_dt <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT team_id, CAST(match_date AS DATE) AS match_date, CAST(elo_after AS DOUBLE) AS elo_after
    FROM main.team_elo WHERE LOWER(format) = '%s' AND elo_after IS NOT NULL
  ", fmt_r)))
  setkey(elo_dt, team_id, match_date)

  # Helper to resolve strictly-prior Elo for a team
  lookup_prior_elo <- function(team_nm, gnd, m_d) {
    tn <- strip_women_suffix(team_nm)
    cands <- c(
      make_team_id_vec(tn, gnd, fmt_r, "international"),
      make_team_id_vec(tn, gnd, fmt_r, "club")
    )
    for (tid in unique(cands)) {
      hit <- elo_dt[.(tid, m_d - 1L), roll = TRUE, nomatch = NULL]
      if (nrow(hit) >= 1L && is.finite(hit$elo_after[1L])) return(hit$elo_after[1L])
    }
    NA_real_
  }

  for (i in seq_len(nrow(rm_dt))) {
    r <- rm_dt[i]
    m_d <- as.Date(r$match_date)
    # Use a single context dated at min(match_date) for speed when batching recent matches, or per-match date if small
    ctx <- get_ctx(fmt_r, as_of_d = if (nrow(rm_dt) <= 10L) m_d else min(as.Date(rm_dt$match_date)))

    sq_m <- as.data.table(DBI::dbGetQuery(con, sprintf(
      "SELECT team, player_id FROM main.match_squads WHERE match_id = '%s'", gsub("'", "''", r$match_id)
    )))
    xi1 <- sq_m[team == r$team1]$player_id
    xi2 <- sq_m[team == r$team2]$player_id

    tw <- if (identical(r$toss_winner, r$team1)) "team1" else if (identical(r$toss_winner, r$team2)) "team2" else NA_character_
    lt_rep <- list(
      source = "replay_db",
      match_id = as.character(r$match_id),
      league_id = NA_character_,
      league_name = paste0("Replay ", toupper(fmt_r)),
      format = fmt_r,
      match_state = "post",
      start_time_utc = as.character(r$start_time %||% NA_character_),
      team1_name = as.character(r$team1),
      team2_name = as.character(r$team2),
      venue_name = as.character(r$venue),
      venue_country = as.character(r$country %||% NA_character_),
      toss_winner = tw,
      toss_decision = as.character(r$toss_decision),
      toss_text = sprintf("%s, elected to %s first", r$toss_winner, r$toss_decision),
      players_per_side = max(length(xi1), length(xi2), 11L),
      xi_team1 = xi1, xi_team2 = xi2,
      xi_confirmed = (length(xi1) >= 11L && length(xi2) >= 11L)
    )
    e1 <- lookup_prior_elo(r$team1, r$gender, m_d)
    e2 <- lookup_prior_elo(r$team2, r$gender, m_d)
    p_pre <- if (is.finite(pre_p1_override)) {
      pre_p1_override
    } else if (is.finite(e1) && is.finite(e2)) {
      1.0 / (1.0 + 10.0^((e2 - e1) / 400.0))
    } else {
      0.50
    }
    rec <- reprice_single_match(lt_rep, ctx, p_pre = p_pre, pre_source = if (is.finite(e1) && is.finite(e2)) "replay_elo" else "replay_0.50", match_date = m_d)
    rec$actual_winner <- as.character(r$outcome_winner)
    rec$team1_won <- identical(as.character(r$outcome_winner), as.character(r$team1))
    records_out[[length(records_out) + 1L]] <- rec
    if (!quiet_mode) cat("  ", rec$ntfy_line, " | Actual:", rec$actual_winner, "\n", sep = "")
  }
} else if (!is.null(match_id_arg) || !is.null(url_arg)) {
  # ---- MODE B: SINGLE LIVE MATCH BY ID OR URL ----
  target <- if (!is.null(url_arg)) url_arg else match_id_arg
  log_info("Fetching live toss & Confirmed XI for {.val {target}}...")
  lt <- fetch_cricinfo_live_toss(
    url_or_path = target,
    match_id = match_id_arg %||% NA_character_,
    league_id = league_id_arg,
    cache_dir = cache_dir,
    cache_ttl_sec = cache_ttl_sec
  )
  if (is.null(lt)) {
    cli::cli_abort("Failed to fetch live toss/XI for {.val {target}}.")
  }
  fmt <- tolower(fmt_override %||% lt$format %||% "t20")
  if (!(fmt %in% c("t20", "odi"))) {
    log_warn("Match {lt$match_id} has format '{fmt}' (only T20/ODI supported by T-15m re-pricer); exiting cleanly.")
  } else {
    ctx <- get_ctx(fmt, as_of_d = Sys.Date())
    pre_hit <- lookup_pre_pred(preds_df, lt$match_id, lt$team1_name, lt$team2_name, fmt)
    p_pre <- if (is.finite(pre_p1_override)) pre_p1_override else if (!is.null(pre_hit)) pre_hit$p_team1 else 0.50
    p_src <- if (is.finite(pre_p1_override)) "cli_override" else if (!is.null(pre_hit)) paste0("preds_", pre_hit$matched_by) else "fallback_0.50"
    rec <- reprice_single_match(
      lt, ctx, p_pre = p_pre, pre_source = p_src, match_date = Sys.Date(),
      odds_t1 = odds_t1_arg, odds_t2 = odds_t2_arg, commission = comm_arg
    )
    records_out[[1L]] <- rec
    if (!quiet_mode) cat("  ", rec$ntfy_line, "\n", sep = "")
  }
} else {
  # ---- MODE C: AUTO-SCAN UPCOMING WINDOW [T - window_past_min .. T + window_min] ----
  log_info("Discovering live & upcoming Cricket matches via ESPN public API...")
  disc <- discover_espn_live_cricket(cache_dir = cache_dir, cache_ttl_sec = cache_ttl_sec)
  wb <- disc[disc$format %in% c("t20", "odi"), , drop = FALSE]
  cands <- if (all_live_mode) {
    wb[wb$state %in% c("pre", "in"), , drop = FALSE]
  } else {
    wb[!is.na(wb$mins_to_start) & wb$mins_to_start >= -window_past_min & wb$mins_to_start <= window_min, , drop = FALSE]
  }
  log_info("Found {nrow(disc)} total ESPN cricket matches ({nrow(wb)} T20/ODI; {nrow(cands)} in target window).")

  for (i in seq_len(nrow(cands))) {
    row_c <- cands[i, , drop = FALSE]
    lt <- fetch_cricinfo_live_toss(
      url_or_path = row_c$summary_url,
      match_id = row_c$match_id,
      league_id = row_c$league_id,
      cache_dir = cache_dir,
      cache_ttl_sec = cache_ttl_sec
    )
    if (is.null(lt)) next
    fmt <- if (lt$format %in% c("t20", "odi")) lt$format else row_c$format
    if (!(fmt %in% c("t20", "odi"))) next
    ctx <- get_ctx(fmt, as_of_d = Sys.Date())
    pre_hit <- lookup_pre_pred(preds_df, lt$match_id, lt$team1_name, lt$team2_name, fmt)
    p_pre <- if (!is.null(pre_hit)) pre_hit$p_team1 else 0.50
    p_src <- if (!is.null(pre_hit)) paste0("preds_", pre_hit$matched_by) else "fallback_0.50"
    rec <- reprice_single_match(
      lt, ctx, p_pre = p_pre, pre_source = p_src, match_date = Sys.Date(),
      mins_to_start = row_c$mins_to_start
    )
    records_out[[length(records_out) + 1L]] <- rec
    if (!quiet_mode) cat("  ", rec$ntfy_line, "\n", sep = "")
  }
}

# ------------------------------------------------------------------------------
# Write Structured JSON & Tab-2-Ready Parquet Outputs
# ------------------------------------------------------------------------------
payload <- list(
  generated_utc = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
  n_matches = length(records_out),
  n_toss_applied = sum(vapply(records_out, function(x) isTRUE(x$toss_applied), logical(1L))),
  n_xi_confirmed = sum(vapply(records_out, function(x) isTRUE(x$xi_confirmed), logical(1L))),
  n_alerts = sum(vapply(records_out, function(x) isTRUE(x$alert_worthy), logical(1L))),
  matches = records_out
)

if (!is.null(out_json) && nzchar(out_json)) {
  dir.create(dirname(out_json), recursive = TRUE, showWarnings = FALSE)
  tmp_j <- paste0(out_json, ".tmp")
  jsonlite::write_json(payload, tmp_j, auto_unbox = TRUE, pretty = TRUE, na = "null")
  file.rename(tmp_j, out_json)
  log_ok("Wrote JSON payload ({payload$n_matches} matches) -> {out_json}")
}

if (!is.null(out_parquet) && nzchar(out_parquet)) {
  dir.create(dirname(out_parquet), recursive = TRUE, showWarnings = FALSE)
  pq_df <- if (length(records_out) > 0L) {
    do.call(rbind, lapply(records_out, function(x) {
      data.frame(
        match_id = as.character(x$match_id),
        format = as.character(x$format),
        model_version = as.character(x$model_version),
        is_franchise_t20 = isTRUE(x$is_franchise_t20),
        t20_model_engine = as.character(x$t20_model_engine %||% "legacy_post_toss"),
        odi_pool = as.character(x$odi_pool %||% NA_character_),
        is_full_member_odi = isTRUE(x$is_full_member_odi),
        odi_model_engine = as.character(x$odi_model_engine %||% NA_character_),
        xi_rating_source = as.character(x$xi_rating_source %||% "v2"),
        team1 = as.character(x$team1),
        team2 = as.character(x$team2),
        team1_win_prob = as.numeric(x$p_team1_post),
        team2_win_prob = as.numeric(x$p_team2_post),
        team1_win_prob_pre = as.numeric(x$p_team1_pre),
        post_toss_shift_pp = as.numeric(x$delta_pp),
        toss_logit_shift = as.numeric(x$toss_logit_shift),
        xi_logit_shift = as.numeric(x$xi_logit_shift),
        context_logit_shift = as.numeric(x$context_logit_shift),
        toss_applied = as.logical(x$toss_applied),
        xi_confirmed = as.logical(x$xi_confirmed),
        toss_winner = as.character(x$toss_winner_name),
        toss_decision = as.character(x$toss_decision),
        xi_summary = as.character(x$xi_surprises$headline),
        alert_worthy = as.logical(x$alert_worthy),
        ntfy_line = as.character(x$ntfy_line),
        updated_utc = as.character(payload$generated_utc),
        stringsAsFactors = FALSE
      )
    }))
  } else {
    data.frame(
      match_id = character(), format = character(), model_version = character(),
      is_franchise_t20 = logical(), t20_model_engine = character(),
      odi_pool = character(), is_full_member_odi = logical(), odi_model_engine = character(),
      xi_rating_source = character(),
      team1 = character(), team2 = character(),
      team1_win_prob = numeric(), team2_win_prob = numeric(), team1_win_prob_pre = numeric(),
      post_toss_shift_pp = numeric(), toss_logit_shift = numeric(), xi_logit_shift = numeric(),
      context_logit_shift = numeric(), toss_applied = logical(), xi_confirmed = logical(),
      toss_winner = character(), toss_decision = character(), xi_summary = character(),
      alert_worthy = logical(), ntfy_line = character(), updated_utc = character(),
      stringsAsFactors = FALSE
    )
  }
  tmp_p <- paste0(out_parquet, ".tmp")
  arrow::write_parquet(pq_df, tmp_p)
  file.rename(tmp_p, out_parquet)
  log_ok("Wrote Tab-2 parquet ({nrow(pq_df)} rows) -> {out_parquet}")
}

# Print JSON to stdout when --quiet is used (ideal for Python subprocess callers)
if (quiet_mode) {
  cat(jsonlite::toJSON(payload, auto_unbox = TRUE, na = "null"), "\n")
}
