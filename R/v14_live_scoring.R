# Live v14 White-Ball Scoring Helpers (T20 & ODI)
#
# Promotes the OOS-verified Cricket v14 upgrades into live fixture scoring
# (data-raw/models/pre-match/run_predictions_gha.R):
#   - Online Layoff-Adaptive Dual Kalman EKF (add_cricket_adaptive_kalman_features, bouncer#102)
#   - Roster-First Franchise Shrinkage & Split Intl/Club Linear-Physics Hybrid
#     (add_cricket_roster_first_features, fit_cricket_v11_split, blend_cricket_v9_hybrid)
#   - Strictly-Causal ODI/T20 pr2 Rolling-XI Ratings (load_odi_pr2_snapshots, bouncer#108)
#   - Strictly-Causal Day-Night, Dew-Belt & Venue Par/Chase Profile
#     (add_cricket_venue_dew_features, bouncer#108)
#
# All helpers degrade gracefully on GitHub Actions where only lightweight
# prediction caches are present (no local full DuckDB required).

utils::globalVariables(c(
  "..keep_cols", "as_at", "balls", "bat_r", "bat_rating", "batting_team", "bowl_rating",
  "bwl_r", "cb", "chaser_team", "cr",
  "chasing_side", "country", "d", "dr_t", "dw_t", "elo_diff_result", "elo_diff_roster",
  "elo_diff_shrunk", "elo_result", "gender", "home_side", "humidity_mean", "inn1_runs",
  "innings", "is_club", "is_dew_belt", "is_female", "is_night",
  "is_upcoming", "join_date", "kal_p", "last_sq_mid", "legal_balls", "longitude",
  "match_date", "match_id", "outcome_winner", "phase", "player_id", "pr2_bat6",
  "pr2_bat6_1", "pr2_bat6_2", "pr2_bat6_diff", "pr2_bwl5", "pr2_bwl5_1",
  "pr2_bwl5_2", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov", "pr2_cov_1",
  "pr2_cov_2", "pr2_cov_diff", "prev_sq_mid", "rate", "rating", "role", "row_key",
  "snap_date", "start_time", "sum_raa", "t1_m", "t2_m", "team", "team1", "team1_id",
  "team1_is_home", "team1_wins", "team2", "team2_id", "team_id",
  "team_type", "tm_key", "toss_decision", "toss_winner", "total_runs",
  "v4_bat6", "v4_bat6_1", "v4_bat6_2", "v4_bat6_diff", "v4_bwl5",
  "v4_bwl5_1", "v4_bwl5_2", "v4_bwl5_diff",
  "v_dn_cr_lgt", "venue", "vk"
))


#' Resolve Production Model Version Tag by Format
#'
#' Maps each supported cricket format to its promoted production model version
#' tag: `"v15_hier_lp"` for Test (exact orientation-symmetric hierarchical
#' 3-class linear-physics + causal era/venue draw head + lead-damped weather,
#' falling back to `"v13_test5d"` if disabled), `"v15_split_xgb"` for T20
#' (6-component split Intl/Club mirrored XGBoost + rich linear-physics +
#' 4-segment stacker + post-toss dew offset), and `"v14_pr2_dew"` for ODI
#' (pr2 snapshots + adaptive Kalman EKF + linear-physics hybrid + dew/venue
#' profile).
#'
#' @param fmt Character. Normalized format (`"t20"`, `"odi"`, or `"test"`).
#' @param v14_applied Logical. Whether v14/v15 scoring succeeded. When `FALSE`,
#'   falls back to `"v13_test5d"` for Test and `"v1.0"` for T20/ODI.
#' @return Single character string model version tag.
#' @keywords internal
format_model_version <- function(fmt, v14_applied = TRUE) {
  fmt <- tolower(as.character(fmt)[1L])
  if (identical(fmt, "test")) return(if (isTRUE(v14_applied)) "v15_hier_lp" else "v13_test5d")
  if (!isTRUE(v14_applied)) return("v1.0")
  if (identical(fmt, "t20")) return("v15_split_xgb")
  if (identical(fmt, "odi")) return("v14_pr2_dew")
  "v1.0"
}


#' Safely Load Format `pr2` Snapshots for Live Scoring
#'
#' Delegates to [load_odi_pr2_snapshots()] for ODI and [load_t20_pr2_snapshots()]
#' for T20 (merging live `main.player_rating_v2_snapshots` with the pre-2023
#' unfloored backfill parquet when available, with single-scheme ID alignment).
#' Always degrades gracefully to `NULL` if snapshots are absent.
#'
#' @param fmt Character. `"odi"` or `"t20"`.
#' @param conn Optional open DBI connection.
#' @param backfill_path Optional explicit path to pre-2023 format backfill parquet.
#' @return A `data.table` with `player_id`, `gender`, `role`, `snap_date`,
#'   `rating`, or `NULL` when unavailable.
#' @keywords internal
load_format_pr2_snapshots <- function(fmt, conn = NULL, backfill_path = NULL) {
  fmt <- tolower(as.character(fmt)[1L])
  if (!(fmt %in% c("odi", "t20"))) return(NULL)

  has_table <- !is.null(conn) && tryCatch({
    res <- DBI::dbGetQuery(conn, "
      SELECT COUNT(*) AS n
      FROM information_schema.tables
      WHERE table_schema = 'main' AND table_name = 'player_rating_v2_snapshots'
    ")
    nrow(res) > 0L && as.integer(res$n[1L]) > 0L
  }, error = function(e) FALSE)

  loader_fn <- if (identical(fmt, "odi")) load_odi_pr2_snapshots else load_t20_pr2_snapshots
  default_files <- if (identical(fmt, "odi")) {
    c("odi_pr2_unfloored_backfill_2003_2022.parquet",
      "odi_pr2_unfloored_backfill_2016_2022.parquet")
  } else {
    c("t20_pr2_unfloored_backfill_2010_2022.parquet",
      "t20_pr2_unfloored_backfill_2015_2022.parquet")
  }

  if (has_table) {
    snaps <- tryCatch(
      loader_fn(conn = conn, backfill_path = backfill_path),
      error = function(e) {
        cli::cli_alert_warning("load_{fmt}_pr2_snapshots() skipped: {conditionMessage(e)}")
        NULL
      }
    )
    if (!is.null(snaps) && nrow(snaps) > 0L) return(snaps)
  }

  # Fallback when main.player_rating_v2_snapshots is absent in temp DB but a
  # backfill parquet was supplied explicitly or exists locally.
  bf_cand <- backfill_path
  if (is.null(bf_cand)) {
    bdata <- tryCatch(find_bouncerdata_dir(create = FALSE), error = function(e) NULL)
    if (!is.null(bdata) && dir.exists(bdata)) {
      cands <- file.path(bdata, "models", default_files)
      hit <- cands[file.exists(cands)]
      if (length(hit) > 0L) bf_cand <- hit[1L]
    }
  }
  if (!is.null(bf_cand) && file.exists(bf_cand) && requireNamespace("arrow", quietly = TRUE)) {
    bf <- tryCatch({
      dt <- data.table::as.data.table(arrow::read_parquet(bf_cand))
      dt[, `:=`(
        player_id = as.character(player_id),
        gender    = tolower(as.character(gender)),
        role      = tolower(as.character(role)),
        snap_date = as.Date(snap_date),
        rating    = as.numeric(rating)
      )]
      dt[, .(player_id, gender, role, snap_date, rating)]
    }, error = function(e) NULL)
    if (!is.null(bf) && nrow(bf) > 0L) return(bf)
  }

  NULL
}


#' Attach Strictly-Causal Rolling-XI `pr2` Differentials
#'
#' Computes strictly pre-match (`< match_date`, same-day isolated) Rolling-XI
#' `pr2` batting (top 6) and bowling (top 5) differentials from either
#' `main.match_squads` (when available) or `participation_dt` (recent lineups),
#' joined strictly prior (`snap_date <= match_date - 1L`) against `snaps_dt`.
#'
#' Enforces a train/serve coverage guard: `pr2_*` columns are only activated
#' when at least `min_train_pr2` labelled historical rows have finite
#' `pr2_bat6_diff` so `fit_cricket_v11_split()` never trains on degenerate
#' sparse player ratings.
#'
#' @param combined_dt `data.table` of historical + upcoming matches.
#' @param snaps_dt `data.table` from [load_format_pr2_snapshots()].
#' @param participation_dt `data.table` from `load_pre_match_inputs()`.
#' @param conn Optional open DBI connection (checks for `main.match_squads`).
#' @param fmt Character (`"odi"` or `"t20"`).
#' @param min_train_pr2 Minimum labelled historical rows with finite `pr2`
#'   required to activate `pr2` columns (default `100L`).
#' @return List with `data` (`data.table`), `pr2_active` (logical),
#'   `n_pr2_train` (integer), and `n_pr2_upcoming` (integer).
#' @keywords internal
attach_rolling_pr2_features <- function(combined_dt,
                                        snaps_dt,
                                        participation_dt = NULL,
                                        conn = NULL,
                                        fmt = c("odi", "t20"),
                                        min_train_pr2 = 100L) {
  fmt <- match.arg(fmt)
  dt <- data.table::copy(data.table::as.data.table(combined_dt))
  empty_res <- list(data = dt, pr2_active = FALSE, n_pr2_train = 0L, n_pr2_upcoming = 0L)

  if (is.null(snaps_dt) || nrow(snaps_dt) < 20L || nrow(dt) == 0L) {
    return(empty_res)
  }

  # Prefer full main.match_squads when present in DuckDB; fall back to participation_dt
  sq_src <- NULL
  if (!is.null(conn)) {
    has_sq <- tryCatch({
      r <- DBI::dbGetQuery(conn, "
        SELECT COUNT(*) AS n
        FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = 'match_squads'
      ")
      nrow(r) > 0L && as.integer(r$n[1L]) > 0L
    }, error = function(e) FALSE)
    if (has_sq) {
      mt_sql <- if (fmt == "t20") "'t20', 'it20'" else "'odi', 'odm'"
      sq_src <- tryCatch(
        data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
          SELECT s.match_id, s.team, s.player_id,
                 CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
          FROM main.match_squads s
          INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
          WHERE LOWER(m.match_type) IN (%s) AND m.match_date IS NOT NULL
        ", mt_sql))),
        error = function(e) NULL
      )
    }
  }

  if ((is.null(sq_src) || nrow(sq_src) == 0L) &&
      !is.null(participation_dt) && nrow(participation_dt) > 0L) {
    pdt <- data.table::as.data.table(participation_dt)
    g_col <- if ("gender" %in% names(pdt)) tolower(as.character(pdt$gender)) else rep("male", nrow(pdt))
    sq_src <- unique(data.table::rbindlist(list(
      data.table::data.table(
        match_id   = as.character(pdt$match_id),
        team       = as.character(pdt$batting_team),
        player_id  = as.character(pdt$batter_id),
        match_date = as.Date(pdt$match_date),
        gender     = g_col
      ),
      data.table::data.table(
        match_id   = as.character(pdt$match_id),
        team       = as.character(pdt$bowling_team),
        player_id  = as.character(pdt$bowler_id),
        match_date = as.Date(pdt$match_date),
        gender     = g_col
      )
    )))
    sq_src <- sq_src[!is.na(player_id) & nzchar(player_id) & !is.na(team) & !is.na(match_date)]
  }

  if (is.null(sq_src) || nrow(sq_src) < 20L) {
    return(empty_res)
  }

  sq_src[, `:=`(
    match_id   = as.character(match_id),
    team       = normalize_cricket_team_alias(as.character(team)),
    player_id  = as.character(player_id),
    match_date = as.Date(match_date),
    gender     = tolower(as.character(gender))
  )]
  sq_src[gender == "female", team := trimws(sub("\\s+Women$", "", team, ignore.case = TRUE))]
  sq_src[, tm_key := paste(team, gender, sep = "__")]

  # Build strictly-prior Rolling XI (< match_date) for every row in combined_dt
  sq_day <- unique(sq_src[, .(tm_key, match_date, match_id)])
  data.table::setorderv(sq_day, c("tm_key", "match_date", "match_id"))
  sq_day_last <- sq_day[, .(last_sq_mid = match_id[.N]), by = .(tm_key, match_date)]
  data.table::setkeyv(sq_day_last, c("tm_key", "match_date"))

  sched <- data.table::rbindlist(list(
    dt[, .(row_key, match_date, team = as.character(t1_m), gender = tolower(as.character(gender)))],
    dt[, .(row_key, match_date, team = as.character(t2_m), gender = tolower(as.character(gender)))]
  ))
  sched[, `:=`(
    tm_key    = paste(team, gender, sep = "__"),
    join_date = as.Date(match_date) - 1L
  )]

  j_prev <- sq_day_last[sched[, .(row_key, tm_key, join_date)], roll = TRUE,
                        on = .(tm_key, match_date = join_date)]
  sched[, prev_sq_mid := j_prev$last_sq_mid]
  sq_by_mid <- unique(sq_src[, .(prev_sq_mid = match_id, tm_key, player_id)])

  sq_roll <- merge(
    sched[!is.na(prev_sq_mid), .(row_key, team, gender, tm_key, join_date, prev_sq_mid)],
    sq_by_mid,
    by = c("prev_sq_mid", "tm_key"),
    allow.cartesian = TRUE
  )
  if (nrow(sq_roll) == 0L) return(empty_res)

  # Pivot pr2 snapshots to wide (batter / bowler) and join strictly prior (snap_date <= match_date - 1L)
  sn <- data.table::copy(data.table::as.data.table(snaps_dt))
  sn[, `:=`(
    player_id = as.character(player_id),
    gender    = tolower(as.character(gender)),
    role      = tolower(as.character(role)),
    snap_date = as.Date(snap_date),
    rating    = as.numeric(rating)
  )]
  sn[, role := ifelse(role %in% c("batting", "batter", "bat"), "bat_r",
                      ifelse(role %in% c("bowling", "bowler", "bowl"), "bwl_r", role))]
  sn <- sn[role %in% c("bat_r", "bwl_r") & is.finite(rating)]
  if (nrow(sn) == 0L) return(empty_res)

  # Bridge hex8 Cricsheet pr2 snapshot IDs <-> numeric ESPN match_squads IDs when schemes differ
  sn_aligned <- align_player_id_schemes(
    sn$player_id, sq_roll$player_id,
    conn = conn, context = paste0("attach_rolling_pr2_features (", fmt, ")")
  )
  if (isTRUE(attr(sn_aligned, "bridged"))) {
    sn[, player_id := as.character(sn_aligned)]
  }

  sw <- data.table::dcast(
    sn, player_id + gender + snap_date ~ role,
    value.var = "rating", fun.aggregate = mean
  )
  if (!("bat_r" %in% names(sw))) sw[, bat_r := NA_real_]
  if (!("bwl_r" %in% names(sw))) sw[, bwl_r := NA_real_]
  data.table::setkeyv(sw, c("player_id", "gender", "snap_date"))

  j_pr2 <- sw[sq_roll, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
  tm_pr2 <- j_pr2[, .(
    pr2_bat6 = if (any(is.finite(bat_r))) mean(utils::head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
    pr2_bwl5 = if (any(is.finite(bwl_r))) mean(utils::head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
    pr2_cov  = mean(is.finite(bat_r) | is.finite(bwl_r))
  ), by = .(row_key, team)]

  pm <- merge(
    merge(dt[, .(row_key, t1_m = as.character(t1_m), t2_m = as.character(t2_m))],
          tm_pr2, by.x = c("row_key", "t1_m"), by.y = c("row_key", "team"), all.x = TRUE),
    tm_pr2, by.x = c("row_key", "t2_m"), by.y = c("row_key", "team"),
    all.x = TRUE, suffixes = c("_1", "_2")
  )
  pm[, `:=`(
    pr2_bat6_diff = pr2_bat6_1 - pr2_bat6_2,
    pr2_bwl5_diff = pr2_bwl5_1 - pr2_bwl5_2,
    pr2_cov_diff  = pr2_cov_1 - pr2_cov_2
  )]

  m_idx <- match(dt$row_key, pm$row_key)
  b6_diff <- pm$pr2_bat6_diff[m_idx]
  b5_diff <- pm$pr2_bwl5_diff[m_idx]
  cv_diff <- pm$pr2_cov_diff[m_idx]

  is_tr <- !dt$is_upcoming & is.finite(dt$team1_wins)
  n_tr <- sum(is.finite(b6_diff[is_tr]))
  n_up <- sum(is.finite(b6_diff[dt$is_upcoming]))

  if (n_tr < as.integer(min_train_pr2)) {
    return(list(data = dt, pr2_active = FALSE, n_pr2_train = as.integer(n_tr), n_pr2_upcoming = as.integer(n_up)))
  }

  dt[, `:=`(
    pr2_bat6_diff = b6_diff,
    pr2_bwl5_diff = b5_diff,
    pr2_cov_diff  = cv_diff,
    pr2_comp_diff = 0.55 * ifelse(is.finite(b6_diff), b6_diff, 0.0) +
                    0.45 * ifelse(is.finite(b5_diff), b5_diff, 0.0)
  )]
  list(data = dt, pr2_active = TRUE, n_pr2_train = as.integer(n_tr), n_pr2_upcoming = as.integer(n_up))
}


#' Frozen `< 2025-01-01` Scale Alignment Factors from BOUNCER `v4_comp` to `v2`
#'
#' Returns the exact unit-variance scale ratios `sd(pr2_diff) / sd(v4f_diff)`
#' measured strictly on historical `< 2025-01-01` Rolling-XI differentials so
#' live single-snapshot `player-ratings-v3.parquet` (`bat_rating` top-6 and
#' `bowl_rating` top-5 ONLY) aligns cleanly to `fit_cricket_v11_split()` slopes
#' trained on `v2` history without attenuation or orientation bias.
#'
#' @param fmt Character. `"t20"` or `"odi"`.
#' @return Named list with `bat` and `bwl` positive numeric scale factors.
#' @keywords internal
get_v4_to_v2_scale_factors <- function(fmt = c("t20", "odi")) {
  fmt <- match.arg(tolower(as.character(fmt)[1L]), c("t20", "odi"))
  if (identical(fmt, "t20")) {
    # Frozen < 2025-01-01: sd(r_pr2_bat6_diff)/sd(r_v4f_bat6_diff) = 0.959/0.876 = 1.0955,
    #                      sd(r_pr2_bwl5_diff)/sd(r_v4f_bwl5_diff) = 0.850/0.515 = 1.6486
    list(bat = 1.0955, bwl = 1.6486)
  } else {
    # Frozen < 2025-01-01: sd(r_pr2_bat6_diff)/sd(r_v4f_bat6_diff) = 1.547/1.379 = 1.1215,
    #                      sd(r_pr2_bwl5_diff)/sd(r_v4f_bwl5_diff) = 2.140/1.201 = 1.7820
    list(bat = 1.1215, bwl = 1.7820)
  }
}


#' Safely Load Clean BOUNCER `v4_comp` Player Ratings (`bat_rating` + `bowl_rating` ONLY)
#'
#' Loads match-fresh `player-ratings-v3.parquet` (or multi-date `v4` snapshots
#' parquet) from an explicit local path/URL, `BOUNCER_V4_RATINGS_PATH`, local
#' `bouncerdata`, or live R2 (`https://data.inthegame.blog/cricket/player-ratings-v3.parquet`).
#' Strictly retains ONLY `bat_rating` and `bowl_rating` (dropping noisy
#' `bouncer_rating`/`ovr11` and `field_rating`/`fld11`). Always degrades
#' gracefully to `NULL` if unavailable.
#'
#' @param fmt Character. `"t20"` or `"odi"`.
#' @param v4_path Optional explicit local path or `http(s)://` URL to a `v4`
#'   parquet. When an explicit local path is passed and does not exist, returns
#'   `NULL` without falling back to R2.
#' @param allow_remote Logical. Whether to fetch live R2 parquet when no local
#'   copy is found (default `TRUE`).
#' @param cache_dir Directory for caching downloaded remote parquet.
#' @param cache_ttl_sec Cache lifetime in seconds for remote downloads (default `3600`).
#' @return A `data.table` keyed by `(player_id, gender, snap_date)` with
#'   `player_id`, `gender`, `snap_date`, `bat_rating`, `bowl_rating`, or `NULL`.
#' @keywords internal
load_format_v4_ratings <- function(fmt = c("t20", "odi"),
                                   v4_path = NULL,
                                   allow_remote = TRUE,
                                   cache_dir = file.path(tempdir(), "bouncer_v4_cache"),
                                   cache_ttl_sec = 3600) {
  fmt <- match.arg(tolower(as.character(fmt)[1L]), c("t20", "odi"))
  if (!requireNamespace("arrow", quietly = TRUE)) return(NULL)

  r2_url <- "https://data.inthegame.blog/cricket/player-ratings-v3.parquet"

  fetch_remote_pq <- function(url_str) {
    if (!isTRUE(allow_remote)) return(NULL)
    tryCatch({
      dir.create(cache_dir, recursive = TRUE, showWarnings = FALSE)
      dest <- file.path(cache_dir, basename(sub("\\?.*$", "", url_str)))
      use_cached <- file.exists(dest) && file.info(dest)$size > 1024 &&
        as.numeric(difftime(Sys.time(), file.info(dest)$mtime, units = "secs")) <= cache_ttl_sec
      if (!use_cached) {
        tmp <- paste0(dest, ".tmp")
        dl_ok <- FALSE
        if (.Platform$OS.type == "windows" && !nzchar(Sys.getenv("CURL_SSL_BACKEND"))) {
          Sys.setenv(CURL_SSL_BACKEND = "openssl")
        }
        if (requireNamespace("curl", quietly = TRUE)) {
          dl_ok <- tryCatch({
            h <- curl::new_handle(useragent = "bouncer/1.0", timeout = 30L)
            curl::curl_download(url_str, tmp, handle = h)
            file.exists(tmp) && file.info(tmp)$size >= 1024
          }, error = function(e) FALSE)
        }
        if (!isTRUE(dl_ok)) {
          old_to <- getOption("timeout")
          on.exit(options(timeout = old_to), add = TRUE)
          options(timeout = min(30L, as.integer(old_to %||% 30L)))
          status <- suppressWarnings(utils::download.file(url_str, tmp, mode = "wb", quiet = TRUE))
          dl_ok <- identical(as.integer(status), 0L) && file.exists(tmp) && file.info(tmp)$size >= 1024
        }
        if (!isTRUE(dl_ok)) {
          unlink(tmp)
          return(NULL)
        }
        file.rename(tmp, dest)
      }
      dest
    }, error = function(e) NULL)
  }

  target <- NULL
  if (!is.null(v4_path) && length(v4_path) == 1L && !is.na(v4_path) && nzchar(trimws(v4_path))) {
    vp <- trimws(as.character(v4_path))
    if (grepl("^https?://", vp, ignore.case = TRUE)) {
      target <- fetch_remote_pq(vp)
    } else if (file.exists(vp)) {
      target <- vp
    } else {
      return(NULL)
    }
  } else {
    env_p <- trimws(Sys.getenv("BOUNCER_V4_RATINGS_PATH", ""))
    if (nzchar(env_p) && file.exists(env_p)) {
      target <- env_p
    } else {
      bdata <- tryCatch(find_bouncerdata_dir(create = FALSE), error = function(e) NULL)
      if (!is.null(bdata) && dir.exists(bdata)) {
        cands <- file.path(bdata, c(
          file.path("models", "player-ratings-v3.parquet"),
          file.path("source", "player-ratings-v3.parquet")
        ))
        hit <- cands[file.exists(cands)]
        if (length(hit) > 0L) target <- hit[1L]
      }
      if (is.null(target) && isTRUE(allow_remote)) {
        target <- fetch_remote_pq(r2_url)
      }
    }
  }

  if (is.null(target) || !file.exists(target)) return(NULL)

  dt <- tryCatch(
    data.table::as.data.table(arrow::read_parquet(target)),
    error = function(e) {
      cli::cli_alert_warning("load_format_v4_ratings() skipped: {conditionMessage(e)}")
      NULL
    }
  )
  if (is.null(dt) || nrow(dt) == 0L) return(NULL)
  if (!all(c("player_id", "bat_rating", "bowl_rating") %in% names(dt))) return(NULL)

  # Parse format & gender from either (format, gender) or bucket ("t20-male", "odi-female")
  fmt_vec <- if ("format" %in% names(dt)) {
    tolower(as.character(dt$format))
  } else if ("bucket" %in% names(dt)) {
    tolower(sub("-.*$", "", as.character(dt$bucket)))
  } else {
    rep(fmt, nrow(dt))
  }

  gnd_vec <- if ("gender" %in% names(dt)) {
    tolower(as.character(dt$gender))
  } else if ("bucket" %in% names(dt)) {
    tolower(sub("^[^-]+-", "", as.character(dt$bucket)))
  } else {
    rep("male", nrow(dt))
  }

  snap_vec <- if ("snap_date" %in% names(dt)) {
    as.Date(dt$snap_date)
  } else if ("as_at" %in% names(dt)) {
    as.Date(dt$as_at)
  } else {
    rep(Sys.Date(), nrow(dt))
  }

  keep_idx <- which(fmt_vec == fmt & gnd_vec %in% c("male", "female"))
  if (length(keep_idx) == 0L) return(NULL)

  # Clean v4_comp ONLY: bat_rating + bowl_rating (explicitly drop bouncer_rating/ovr11 & field_rating/fld11)
  out <- data.table::data.table(
    player_id   = as.character(dt$player_id[keep_idx]),
    gender      = gnd_vec[keep_idx],
    snap_date   = snap_vec[keep_idx],
    bat_rating  = as.numeric(dt$bat_rating[keep_idx]),
    bowl_rating = as.numeric(dt$bowl_rating[keep_idx])
  )
  out <- out[!is.na(player_id) & nzchar(player_id) & (is.finite(bat_rating) | is.finite(bowl_rating))]
  if (nrow(out) == 0L) return(NULL)

  out <- unique(out, by = c("player_id", "gender", "snap_date"), fromLast = TRUE)
  data.table::setorderv(out, c("player_id", "gender", "snap_date"))
  data.table::setkeyv(out, c("player_id", "gender", "snap_date"))
  out[]
}


#' Compute Clean BOUNCER `v4_comp` XI Profile (`bat6` + `bwl5` ONLY)
#'
#' Aggregates top-6 `bat_rating` and top-5 `bowl_rating` for a playing XI from
#' `v4_dt` (returned by [load_format_v4_ratings()]), strictly excluding
#' `ovr11` (`bouncer_rating`) and `fld11` (`field_rating`).
#'
#' @param player_ids Character vector of Cricsheet `player_id`s in the XI.
#' @param gender Character (`"male"` or `"female"`).
#' @param v4_dt `data.table` from [load_format_v4_ratings()].
#' @param as_of_date Optional `Date`. When `v4_dt` contains multiple snapshot
#'   dates (or `strict_causal = TRUE`), restricts to `snap_date < as.Date(as_of_date)`
#'   and takes the latest rating per player.
#' @param strict_causal Logical. If `TRUE` and `as_of_date` is provided, never
#'   uses snapshots with `snap_date >= as_of_date` (even for single-snapshot live files).
#' @return Named list with `v4_bat6`, `v4_bwl5`, `v4_comp`, and `n_matched`.
#' @keywords internal
compute_v4_xi_ratings <- function(player_ids,
                                  gender,
                                  v4_dt,
                                  as_of_date = NULL,
                                  strict_causal = FALSE) {
  empty <- list(v4_bat6 = NA_real_, v4_bwl5 = NA_real_, v4_comp = NA_real_, n_matched = 0L)
  ids <- unique(as.character(player_ids[!is.na(player_ids) & nzchar(player_ids)]))
  if (length(ids) == 0L || is.null(v4_dt) || nrow(v4_dt) == 0L) return(empty)

  gnd_key <- tolower(as.character(gender)[1L])
  sub <- data.table::as.data.table(v4_dt)[gender == gnd_key & player_id %in% ids]
  if (nrow(sub) == 0L) return(empty)

  if ("snap_date" %in% names(sub)) {
    n_dates <- length(unique(sub$snap_date[!is.na(sub$snap_date)]))
    if (!is.null(as_of_date) && !is.na(as.Date(as_of_date)) && (isTRUE(strict_causal) || n_dates > 1L)) {
      sub <- sub[snap_date < as.Date(as_of_date)]
      if (nrow(sub) == 0L) return(empty)
    }
    data.table::setorderv(sub, c("player_id", "snap_date"))
    sub <- sub[, .(
      bat_rating  = bat_rating[.N],
      bowl_rating = bowl_rating[.N]
    ), by = player_id]
  }

  br <- sub$bat_rating[is.finite(sub$bat_rating)]
  wr <- sub$bowl_rating[is.finite(sub$bowl_rating)]
  b6 <- if (length(br) > 0L) mean(utils::head(sort(br, decreasing = TRUE), 6L)) else NA_real_
  b5 <- if (length(wr) > 0L) mean(utils::head(sort(wr, decreasing = TRUE), 5L)) else NA_real_
  comp <- if (is.finite(b6) && is.finite(b5)) {
    0.55 * b6 + 0.45 * b5
  } else if (is.finite(b6)) {
    0.55 * b6
  } else if (is.finite(b5)) {
    0.45 * b5
  } else {
    NA_real_
  }

  list(
    v4_bat6   = b6,
    v4_bwl5   = b5,
    v4_comp   = comp,
    n_matched = as.integer(nrow(sub))
  )
}


#' Attach Clean BOUNCER `v4_comp` Rolling-XI Differentials (`bat6` + `bwl5` ONLY)
#'
#' Resolves strictly pre-match (`< match_date`) Rolling-XI squads and attaches
#' clean `v4_comp` (`bat_rating` top-6 & `bowl_rating` top-5 ONLY; NO `ovr11`,
#' NO `fld11`) differentials in one of two scale-safe modes:
#' \enumerate{
#'   \item **`"native_v4"`**: When multi-date historical `v4` snapshots cover at
#'     least `min_train_v4` labelled historical rows, trains & scores directly
#'     on `v4_bat6_diff` + `v4_bwl5_diff` + `v4_comp_diff` (dropping noisy
#'     `pr2_cov_diff`).
#'   \item **`"calibrated_live_v4"`**: When only a live single-snapshot
#'     `player-ratings-v3.parquet` is available alongside historical `pr2`
#'     training coverage (`pr2_active = TRUE`), replaces upcoming fixtures'
#'     Rolling-XI differentials with match-fresh `v4_comp` scaled by
#'     [get_v4_to_v2_scale_factors()] onto the exact `< 2025-01-01` `pr2`
#'     standard-deviation scale (preserving exact `team1 <-> team2` antisymmetry).
#' }
#'
#' @param combined_dt `data.table` of historical + upcoming matches.
#' @param v4_dt Live `data.table` from [load_format_v4_ratings()].
#' @param v4_snaps_dt Optional multi-date historical `v4` snapshots `data.table`.
#' @param participation_dt Optional `data.table` from `load_pre_match_inputs()`.
#' @param conn Optional open DBI connection.
#' @param fmt Character (`"odi"` or `"t20"`).
#' @param pr2_active Logical. Whether `pr2` historical features are already
#'   active on `combined_dt`.
#' @param min_train_v4 Minimum labelled historical rows required for native `v4`
#'   training (default `100L`).
#' @return Named list with `data`, `v4_active`, `v4_mode`, `n_v4_train`, and
#'   `n_v4_upcoming`.
#' @keywords internal
attach_rolling_v4_features <- function(combined_dt,
                                       v4_dt,
                                       v4_snaps_dt = NULL,
                                       participation_dt = NULL,
                                       conn = NULL,
                                       fmt = c("odi", "t20"),
                                       pr2_active = FALSE,
                                       min_train_v4 = 100L) {
  fmt <- match.arg(fmt)
  dt <- data.table::copy(data.table::as.data.table(combined_dt))
  fallback_res <- list(
    data = dt, v4_active = FALSE, v4_mode = "v2_fallback",
    n_v4_train = 0L, n_v4_upcoming = 0L
  )

  has_live <- !is.null(v4_dt) && nrow(v4_dt) >= 10L
  has_snaps <- !is.null(v4_snaps_dt) && nrow(v4_snaps_dt) >= 20L
  if ((!has_live && !has_snaps) || nrow(dt) == 0L) return(fallback_res)

  # Combine historical v4 snapshots (if provided) with live match-fresh v4
  v4_all <- if (has_snaps && has_live) {
    m <- data.table::rbindlist(list(
      data.table::as.data.table(v4_snaps_dt)[, .(player_id, gender, snap_date, bat_rating, bowl_rating)],
      data.table::as.data.table(v4_dt)[, .(player_id, gender, snap_date, bat_rating, bowl_rating)]
    ), use.names = TRUE)
    m <- unique(m, by = c("player_id", "gender", "snap_date"), fromLast = TRUE)
    data.table::setorderv(m, c("player_id", "gender", "snap_date"))
    data.table::setkeyv(m, c("player_id", "gender", "snap_date"))
    m
  } else if (has_snaps) {
    data.table::copy(data.table::as.data.table(v4_snaps_dt))
  } else {
    data.table::copy(data.table::as.data.table(v4_dt))
  }
  data.table::setkeyv(v4_all, c("player_id", "gender", "snap_date"))

  # Build latest live lookup per (player_id, gender) for upcoming matches
  v4_live_latest <- if (has_live) {
    lv <- data.table::copy(data.table::as.data.table(v4_dt))
    data.table::setorderv(lv, c("player_id", "gender", "snap_date"))
    lv <- lv[, .(bat_rating = bat_rating[.N], bowl_rating = bowl_rating[.N]), by = .(player_id, gender)]
    data.table::setkeyv(lv, c("player_id", "gender"))
    lv
  } else {
    NULL
  }

  # Resolve squads (main.match_squads preferred, participation_dt fallback)
  sq_src <- NULL
  if (!is.null(conn)) {
    has_sq <- tryCatch({
      r <- DBI::dbGetQuery(conn, "
        SELECT COUNT(*) AS n
        FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = 'match_squads'
      ")
      nrow(r) > 0L && as.integer(r$n[1L]) > 0L
    }, error = function(e) FALSE)
    if (has_sq) {
      mt_sql <- if (fmt == "t20") "'t20', 'it20'" else "'odi', 'odm'"
      sq_src <- tryCatch(
        data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
          SELECT s.match_id, s.team, s.player_id,
                 CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
          FROM main.match_squads s
          INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
          WHERE LOWER(m.match_type) IN (%s) AND m.match_date IS NOT NULL
        ", mt_sql))),
        error = function(e) NULL
      )
    }
  }

  if ((is.null(sq_src) || nrow(sq_src) == 0L) &&
      !is.null(participation_dt) && nrow(participation_dt) > 0L) {
    pdt <- data.table::as.data.table(participation_dt)
    g_col <- if ("gender" %in% names(pdt)) tolower(as.character(pdt$gender)) else rep("male", nrow(pdt))
    sq_src <- unique(data.table::rbindlist(list(
      data.table::data.table(
        match_id   = as.character(pdt$match_id),
        team       = as.character(pdt$batting_team),
        player_id  = as.character(pdt$batter_id),
        match_date = as.Date(pdt$match_date),
        gender     = g_col
      ),
      data.table::data.table(
        match_id   = as.character(pdt$match_id),
        team       = as.character(pdt$bowling_team),
        player_id  = as.character(pdt$bowler_id),
        match_date = as.Date(pdt$match_date),
        gender     = g_col
      )
    )))
    sq_src <- sq_src[!is.na(player_id) & nzchar(player_id) & !is.na(team) & !is.na(match_date)]
  }

  if (is.null(sq_src) || nrow(sq_src) < 20L) return(fallback_res)

  sq_src[, `:=`(
    match_id   = as.character(match_id),
    team       = normalize_cricket_team_alias(as.character(team)),
    player_id  = as.character(player_id),
    match_date = as.Date(match_date),
    gender     = tolower(as.character(gender))
  )]
  sq_src[gender == "female", team := trimws(sub("\\s+Women$", "", team, ignore.case = TRUE))]
  sq_src[, tm_key := paste(team, gender, sep = "__")]

  sq_day <- unique(sq_src[, .(tm_key, match_date, match_id)])
  data.table::setorderv(sq_day, c("tm_key", "match_date", "match_id"))
  sq_day_last <- sq_day[, .(last_sq_mid = match_id[.N]), by = .(tm_key, match_date)]
  data.table::setkeyv(sq_day_last, c("tm_key", "match_date"))

  sched <- data.table::rbindlist(list(
    dt[, .(row_key, is_upcoming, match_date, team = as.character(t1_m), gender = tolower(as.character(gender)))],
    dt[, .(row_key, is_upcoming, match_date, team = as.character(t2_m), gender = tolower(as.character(gender)))]
  ))
  sched[, `:=`(
    tm_key    = paste(team, gender, sep = "__"),
    join_date = as.Date(match_date) - 1L
  )]

  j_prev <- sq_day_last[sched[, .(row_key, tm_key, join_date)], roll = TRUE,
                        on = .(tm_key, match_date = join_date)]
  sched[, prev_sq_mid := j_prev$last_sq_mid]
  sq_by_mid <- unique(sq_src[, .(prev_sq_mid = match_id, tm_key, player_id)])

  sq_roll <- merge(
    sched[!is.na(prev_sq_mid), .(row_key, is_upcoming, team, gender, tm_key, join_date, prev_sq_mid)],
    sq_by_mid,
    by = c("prev_sq_mid", "tm_key"),
    allow.cartesian = TRUE
  )
  if (nrow(sq_roll) == 0L) return(fallback_res)

  # Bridge hex8 Cricsheet <-> numeric ESPN player IDs if v4_all and sq_roll differ
  v4_aligned <- align_player_id_schemes(
    v4_all$player_id, sq_roll$player_id,
    conn = conn, context = paste0("attach_rolling_v4_features (", fmt, ")")
  )
  if (isTRUE(attr(v4_aligned, "bridged"))) {
    v4_all[, player_id := as.character(v4_aligned)]
    v4_all <- unique(v4_all, by = c("player_id", "gender", "snap_date"), fromLast = TRUE)
    data.table::setkeyv(v4_all, c("player_id", "gender", "snap_date"))
  }
  if (!is.null(v4_live_latest) && nrow(v4_live_latest) > 0L) {
    v4_lv_aligned <- align_player_id_schemes(
      v4_live_latest$player_id, sq_roll$player_id,
      conn = conn, context = paste0("attach_rolling_v4_features live (", fmt, ")")
    )
    if (isTRUE(attr(v4_lv_aligned, "bridged"))) {
      v4_live_latest[, player_id := as.character(v4_lv_aligned)]
      v4_live_latest <- unique(v4_live_latest, by = c("player_id", "gender"), fromLast = TRUE)
      data.table::setkeyv(v4_live_latest, c("player_id", "gender"))
    }
  }

  agg_v4_tm <- function(joined_dt) {
    joined_dt[, .(
      v4_bat6 = if (any(is.finite(bat_rating))) mean(utils::head(sort(bat_rating[is.finite(bat_rating)], decreasing = TRUE), 6L)) else NA_real_,
      v4_bwl5 = if (any(is.finite(bowl_rating))) mean(utils::head(sort(bowl_rating[is.finite(bowl_rating)], decreasing = TRUE), 5L)) else NA_real_
    ), by = .(row_key, team)]
  }

  # Strictly-causal historical join (snap_date <= match_date - 1L)
  j_hist <- v4_all[sq_roll[is_upcoming == FALSE], roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
  # Upcoming join: prefer live match-fresh v4_live_latest, falling back to v4_all roll
  sq_up <- sq_roll[is_upcoming == TRUE]
  j_up <- if (nrow(sq_up) > 0L) {
    if (!is.null(v4_live_latest)) {
      v4_live_latest[sq_up, on = .(player_id, gender)]
    } else {
      v4_all[sq_up, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
    }
  } else {
    NULL
  }

  tm_parts <- Filter(function(x) !is.null(x) && nrow(x) > 0L, list(
    if (nrow(j_hist) > 0L) agg_v4_tm(j_hist) else NULL,
    if (!is.null(j_up) && nrow(j_up) > 0L) agg_v4_tm(j_up) else NULL
  ))
  if (length(tm_parts) == 0L) return(fallback_res)
  tm_v4 <- data.table::rbindlist(tm_parts, use.names = TRUE)

  pm <- merge(
    merge(dt[, .(row_key, t1_m = as.character(t1_m), t2_m = as.character(t2_m))],
          tm_v4, by.x = c("row_key", "t1_m"), by.y = c("row_key", "team"), all.x = TRUE),
    tm_v4, by.x = c("row_key", "t2_m"), by.y = c("row_key", "team"),
    all.x = TRUE, suffixes = c("_1", "_2")
  )
  pm[, `:=`(
    v4_bat6_diff = v4_bat6_1 - v4_bat6_2,
    v4_bwl5_diff = v4_bwl5_1 - v4_bwl5_2
  )]

  m_idx <- match(dt$row_key, pm$row_key)
  b6_diff <- pm$v4_bat6_diff[m_idx]
  b5_diff <- pm$v4_bwl5_diff[m_idx]

  is_tr <- !dt$is_upcoming & is.finite(dt$team1_wins)
  n_tr <- sum(is.finite(b6_diff[is_tr]) & is.finite(b5_diff[is_tr]))
  n_up <- sum(is.finite(b6_diff[dt$is_upcoming]) & is.finite(b5_diff[dt$is_upcoming]))

  # Mode 1: Full multi-date historical v4 snapshots cover training -> native clean v4_comp (bat6 + bwl5 ONLY)
  if (n_tr >= as.integer(min_train_v4)) {
    dt[, `:=`(
      v4_bat6_diff  = b6_diff,
      v4_bwl5_diff  = b5_diff,
      pr2_bat6_diff = b6_diff,
      pr2_bwl5_diff = b5_diff,
      pr2_comp_diff = 0.55 * ifelse(is.finite(b6_diff), b6_diff, 0.0) +
                      0.45 * ifelse(is.finite(b5_diff), b5_diff, 0.0)
    )]
    # Clean v4_comp drops noisy pr2_cov_diff
    if ("pr2_cov_diff" %in% names(dt)) dt[, pr2_cov_diff := NULL]
    return(list(
      data = dt, v4_active = TRUE, v4_mode = "native_v4",
      n_v4_train = as.integer(n_tr), n_v4_upcoming = as.integer(n_up)
    ))
  }

  # Mode 2: Live single-snapshot v4 over pr2-trained history -> scale-align upcoming v4_comp onto < 2025 pr2 scale
  # Do NOT attach sparse v4_bat6_diff / v4_bwl5_diff onto dt here (prevents 99%-NA column leak into XGBoost fcols)
  if (isTRUE(pr2_active) && n_up > 0L) {
    sc <- get_v4_to_v2_scale_factors(fmt)
    up_ok <- which(dt$is_upcoming & is.finite(b6_diff) & is.finite(b5_diff))
    b6_cal <- sc$bat * b6_diff[up_ok]
    b5_cal <- sc$bwl * b5_diff[up_ok]
    dt[up_ok, `:=`(
      pr2_bat6_diff = b6_cal,
      pr2_bwl5_diff = b5_cal,
      pr2_comp_diff = 0.55 * b6_cal + 0.45 * b5_cal
    )]
    if ("pr2_cov_diff" %in% names(dt)) dt[up_ok, pr2_cov_diff := 0.0]
    return(list(
      data = dt, v4_active = TRUE, v4_mode = "calibrated_live_v4",
      n_v4_train = as.integer(n_tr), n_v4_upcoming = as.integer(n_up)
    ))
  }

  list(
    data = dt, v4_active = FALSE, v4_mode = "v2_fallback",
    n_v4_train = as.integer(n_tr), n_v4_upcoming = as.integer(n_up)
  )
}


#' Enrich Matches with Strictly-Causal Day-Night, Dew-Belt & Venue Features
#'
#' Resolves historical 1st-innings runs / chaser team from `venue_stats_dt`,
#' start times / countries from `cricinfo.fixtures` and [get_venue_country_map()],
#' and venue longitudes from `main.venue_coordinates` or `sportweather`
#' (instant in-memory lookup, zero HTTP calls), then runs
#' [add_cricket_venue_dew_features()] with strict `< fit_cutoff_date` priors.
#'
#' @param combined_dt `data.table` of historical + upcoming matches.
#' @param fmt Character (`"odi"` or `"t20"`).
#' @param venue_stats_dt Optional `data.table` from `load_pre_match_inputs()`.
#' @param conn Optional open DBI connection.
#' @param fit_cutoff_date Optional `Date` cutoff for baseline priors.
#' @return Copy of `combined_dt` with causal venue/dew columns attached.
#' @keywords internal
attach_live_venue_dew_features <- function(combined_dt,
                                           fmt = c("odi", "t20"),
                                           venue_stats_dt = NULL,
                                           conn = NULL,
                                           fit_cutoff_date = NULL) {
  fmt <- match.arg(fmt)
  dt <- data.table::copy(data.table::as.data.table(combined_dt))
  if (nrow(dt) == 0L) return(dt)

  # Ensure optional input columns exist
  for (cc in c("start_time", "country", "toss_winner", "toss_decision", "outcome_winner")) {
    if (!(cc %in% names(dt))) dt[, (cc) := NA_character_]
  }

  # Attach historical inn1_runs & chaser_team from cricsheet.match_innings when present
  if (!is.null(conn)) {
    inn_dt <- tryCatch(
      data.table::as.data.table(DBI::dbGetQuery(conn, "
        SELECT match_id, innings, total_runs, batting_team
        FROM cricsheet.match_innings
        WHERE innings IN (1, 2)
      ")),
      error = function(e) NULL
    )
    if (!is.null(inn_dt) && nrow(inn_dt) > 0L) {
      i1 <- unique(inn_dt[innings == 1L, .(match_id = as.character(match_id),
                                           inn1_runs_db = as.numeric(total_runs))], by = "match_id")
      i2 <- unique(inn_dt[innings == 2L, .(match_id = as.character(match_id),
                                           chaser_team_db = as.character(batting_team))], by = "match_id")
      m1 <- match(dt$match_id, i1$match_id)
      m2 <- match(dt$match_id, i2$match_id)
      dt[, inn1_runs := ifelse(is_upcoming, NA_real_, i1$inn1_runs_db[m1])]
      dt[, chaser_team := ifelse(is_upcoming, NA_character_, i2$chaser_team_db[m2])]
    }
  }

  # Enrich historical start_time & country from cricinfo.fixtures when present
  if (!is.null(conn)) {
    has_cf <- tryCatch({
      r <- DBI::dbGetQuery(conn, "
        SELECT COUNT(*) AS n
        FROM information_schema.tables
        WHERE table_schema = 'cricinfo' AND table_name = 'fixtures'
      ")
      nrow(r) > 0L && as.integer(r$n[1L]) > 0L
    }, error = function(e) FALSE)
    if (has_cf) {
      cf <- tryCatch(
        data.table::as.data.table(DBI::dbGetQuery(conn, "
          SELECT CAST(match_id AS VARCHAR) AS match_id,
                 CAST(start_time AS VARCHAR) AS cf_start_time,
                 CAST(country AS VARCHAR) AS cf_country
          FROM cricinfo.fixtures
        ")),
        error = function(e) NULL
      )
      if (!is.null(cf) && nrow(cf) > 0L) {
        cf <- unique(cf, by = "match_id")
        mc <- match(dt$match_id, cf$match_id)
        miss_st <- is.na(dt$start_time) | !nzchar(trimws(as.character(dt$start_time)))
        dt[miss_st, start_time := cf$cf_start_time[mc[miss_st]]]
        miss_co <- is.na(dt$country) | !nzchar(trimws(as.character(dt$country)))
        dt[miss_co, country := cf$cf_country[mc[miss_co]]]
      }
    }
  }

  # Venue country fallback via built-in get_venue_country_map()
  vcm <- tryCatch(get_venue_country_map(), error = function(e) NULL)
  if (!is.null(vcm) && length(vcm) > 0L) {
    vcm_dt <- data.table::data.table(
      vk = normalise_cricket_venue_key(names(vcm)),
      vcm_country = unlist(vcm, use.names = FALSE)
    )
    vcm_u <- vcm_dt[!is.na(vk) & nzchar(vk) & !is.na(vcm_country) & nzchar(vcm_country),
                    .(vcm_country = vcm_country[1L]), by = vk]
    vk_all <- normalise_cricket_venue_key(as.character(dt$venue))
    mv <- match(vk_all, vcm_u$vk)
    miss_co <- is.na(dt$country) | !nzchar(trimws(as.character(dt$country)))
    dt[miss_co, country := vcm_u$vcm_country[mv[miss_co]]]
  }

  # Resolve venue longitude locally (main.venue_coordinates + sportweather registry; zero HTTP)
  dt[, longitude := NA_real_]
  u_venues <- unique(as.character(dt$venue[!is.na(dt$venue) & nzchar(trimws(as.character(dt$venue)))]))
  lon_map <- stats::setNames(rep(NA_real_, length(u_venues)), u_venues)

  if (!is.null(conn) && length(u_venues) > 0L) {
    vc <- tryCatch(
      data.table::as.data.table(DBI::dbGetQuery(conn, "
        SELECT venue, longitude FROM main.venue_coordinates WHERE longitude IS NOT NULL
      ")),
      error = function(e) NULL
    )
    if (!is.null(vc) && nrow(vc) > 0L) {
      vc[, vk := normalise_cricket_venue_key(venue)]
      vc_u <- vc[!is.na(vk) & nzchar(vk), .(lon = mean(as.numeric(longitude), na.rm = TRUE)), by = vk]
      u_vk <- normalise_cricket_venue_key(u_venues)
      hit <- match(u_vk, vc_u$vk)
      ok <- !is.na(hit)
      if (any(ok)) lon_map[ok] <- vc_u$lon[hit[ok]]
    }
  }

  if (requireNamespace("sportweather", quietly = TRUE) && any(!is.finite(lon_map))) {
    sw_fn <- tryCatch(getExportedValue("sportweather", "sw_lookup_venue"), error = function(e) NULL)
    if (is.function(sw_fn)) {
      miss_v <- names(lon_map)[!is.finite(lon_map)]
      for (vn in miss_v) {
        hit <- tryCatch(sw_fn(vn, sport = "cricket"), error = function(e) NULL)
        if (!is.null(hit) && nrow(hit) > 0L && is.finite(hit$lon[1L])) {
          lon_map[[vn]] <- as.numeric(hit$lon[1L])
        }
      }
    }
  }

  if (length(lon_map) > 0L) {
    dt[, longitude := unname(lon_map[as.character(venue)])]
  }

  # Optional daily humidity lookup from main.venue_weather_daily (for H1 dew offset)
  if (!("humidity_mean" %in% names(dt))) dt[, humidity_mean := NA_real_]
  if (!is.null(conn)) {
    has_vw <- tryCatch({
      r <- DBI::dbGetQuery(conn, "
        SELECT COUNT(*) AS n
        FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = 'venue_weather_daily'
      ")
      nrow(r) > 0L && as.integer(r$n[1L]) > 0L
    }, error = function(e) FALSE)
    if (has_vw) {
      vw <- tryCatch(
        data.table::as.data.table(DBI::dbGetQuery(conn, "
          SELECT venue, CAST(date AS DATE) AS d, humidity_mean
          FROM main.venue_weather_daily
          WHERE humidity_mean IS NOT NULL
        ")),
        error = function(e) NULL
      )
      if (!is.null(vw) && nrow(vw) > 0L) {
        vw[, vk := normalise_cricket_venue_key(venue)]
        vw_u <- vw[!is.na(vk) & nzchar(vk),
                   .(hum_db = mean(as.numeric(humidity_mean), na.rm = TRUE)),
                   by = .(vk, d)]
        vk_dt <- normalise_cricket_venue_key(as.character(dt$venue))
        m_hw <- match(paste(vk_dt, as.character(dt$match_date), sep = "|"),
                      paste(vw_u$vk, as.character(vw_u$d), sep = "|"))
        miss_h <- !is.finite(as.numeric(dt$humidity_mean)) & !is.na(m_hw)
        if (any(miss_h)) {
          dt[miss_h, humidity_mean := vw_u$hum_db[m_hw[miss_h]]]
        }
      }
    }
  }

  add_cricket_venue_dew_features(dt, format = fmt, fit_cutoff_date = fit_cutoff_date)
}


#' Attach Strictly-Causal Rolling-XI Phase RAA Features (PP / Mid / Death)
#'
#' When `main.cricsheet_ball_raa` is available in `conn`, computes strictly
#' pre-match (`< match_date`) Powerplay/Middle/Death batting & bowling RAA
#' top-5 averages per team using Rolling-XI squads (`main.match_squads` or
#' `participation_dt`). Degrades gracefully to a no-op on lightweight GHA
#' DuckDB caches where ball-level RAA is absent.
#'
#' @param combined_dt `data.table` of historical + upcoming matches.
#' @param conn Optional open DBI connection.
#' @param participation_dt Optional `data.table` from `load_pre_match_inputs()`.
#' @param fmt Character (`"t20"` or `"odi"`).
#' @param pseudo_balls Empirical-Bayes shrinkage pseudo-count (default `80.0`).
#' @return List with `data` (`data.table`), `phase_active` (logical),
#'   `n_phase_train`, and `n_phase_upcoming`.
#' @keywords internal
attach_rolling_phase_xi_features <- function(combined_dt,
                                             conn = NULL,
                                             participation_dt = NULL,
                                             fmt = c("t20", "odi"),
                                             pseudo_balls = 80.0) {
  fmt <- match.arg(fmt)
  dt <- data.table::copy(data.table::as.data.table(combined_dt))
  empty_res <- list(data = dt, phase_active = FALSE, n_phase_train = 0L, n_phase_upcoming = 0L)
  if (is.null(conn) || nrow(dt) == 0L) return(empty_res)

  has_raa <- tryCatch({
    r <- DBI::dbGetQuery(conn, "
      SELECT COUNT(*) AS n
      FROM information_schema.tables
      WHERE table_schema = 'main' AND table_name = 'cricsheet_ball_raa'
    ")
    nrow(r) > 0L && as.integer(r$n[1L]) > 0L
  }, error = function(e) FALSE)
  if (!has_raa) return(empty_res)

  pp_max <- if (fmt == "odi") 9L else 5L
  mid_max <- if (fmt == "odi") 39L else 14L
  max_hist_d <- max(dt$match_date[!dt$is_upcoming], na.rm = TRUE)
  if (!is.finite(max_hist_d)) return(empty_res)

  bat_ph <- tryCatch(data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT CAST(batter_id AS VARCHAR) AS player_id,
           CAST(match_date AS DATE) AS match_date,
           CASE WHEN over_number <= %d THEN 'pp'
                WHEN over_number <= %d THEN 'mid' ELSE 'dth' END AS phase,
           COUNT(*) AS balls,
           SUM(raa) AS sum_raa
    FROM main.cricsheet_ball_raa
    WHERE LOWER(format) = '%s' AND batter_id IS NOT NULL AND raa IS NOT NULL
      AND CAST(match_date AS DATE) <= DATE '%s'
    GROUP BY 1, 2, 3
  ", pp_max, mid_max, fmt, as.character(max_hist_d)))), error = function(e) NULL)

  bwl_ph <- tryCatch(data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT CAST(bowler_id AS VARCHAR) AS player_id,
           CAST(match_date AS DATE) AS match_date,
           CASE WHEN over_number <= %d THEN 'pp'
                WHEN over_number <= %d THEN 'mid' ELSE 'dth' END AS phase,
           COUNT(*) AS balls,
           SUM(-raa) AS sum_raa
    FROM main.cricsheet_ball_raa
    WHERE LOWER(format) = '%s' AND bowler_id IS NOT NULL AND raa IS NOT NULL
      AND CAST(match_date AS DATE) <= DATE '%s'
    GROUP BY 1, 2, 3
  ", pp_max, mid_max, fmt, as.character(max_hist_d)))), error = function(e) NULL)

  if (is.null(bat_ph) || nrow(bat_ph) < 50L || is.null(bwl_ph) || nrow(bwl_ph) < 50L) {
    return(empty_res)
  }

  # Resolve squads (main.match_squads preferred, participation_dt fallback)
  sq_src <- NULL
  has_sq <- tryCatch({
    r <- DBI::dbGetQuery(conn, "
      SELECT COUNT(*) AS n
      FROM information_schema.tables
      WHERE table_schema = 'main' AND table_name = 'match_squads'
    ")
    nrow(r) > 0L && as.integer(r$n[1L]) > 0L
  }, error = function(e) FALSE)
  if (has_sq) {
    mt_sql <- if (fmt == "t20") "'t20', 'it20'" else "'odi', 'odm'"
    sq_src <- tryCatch(data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT CAST(s.match_id AS VARCHAR) AS match_id,
             CAST(s.team AS VARCHAR) AS team,
             CAST(s.player_id AS VARCHAR) AS player_id,
             CAST(m.match_date AS DATE) AS match_date,
             LOWER(m.gender) AS gender
      FROM main.match_squads s
      INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
      WHERE LOWER(m.match_type) IN (%s) AND m.match_date IS NOT NULL
    ", mt_sql))), error = function(e) NULL)
  }
  if ((is.null(sq_src) || nrow(sq_src) == 0L) &&
      !is.null(participation_dt) && nrow(participation_dt) > 0L) {
    pdt <- data.table::as.data.table(participation_dt)
    g_col <- if ("gender" %in% names(pdt)) tolower(as.character(pdt$gender)) else rep("male", nrow(pdt))
    sq_src <- unique(data.table::rbindlist(list(
      data.table::data.table(
        match_id = as.character(pdt$match_id), team = as.character(pdt$batting_team),
        player_id = as.character(pdt$batter_id), match_date = as.Date(pdt$match_date),
        gender = g_col
      ),
      data.table::data.table(
        match_id = as.character(pdt$match_id), team = as.character(pdt$bowling_team),
        player_id = as.character(pdt$bowler_id), match_date = as.Date(pdt$match_date),
        gender = g_col
      )
    )))
    sq_src <- sq_src[!is.na(player_id) & nzchar(player_id) & !is.na(team) & !is.na(match_date)]
  }
  if (is.null(sq_src) || nrow(sq_src) < 20L) return(empty_res)

  sq_src[, `:=`(
    match_id = as.character(match_id),
    team = as.character(team),
    player_id = as.character(player_id),
    match_date = as.Date(match_date),
    gender = tolower(as.character(gender))
  )]
  sq_src[gender == "female", team := sub(" Women$", "", team)]
  sq_src[, tm_key := paste(team, gender, sep = "__")]

  sq_day <- unique(sq_src[, .(tm_key, match_date, match_id)])
  data.table::setorderv(sq_day, c("tm_key", "match_date", "match_id"))
  sq_day_last <- sq_day[, .(last_sq_mid = match_id[.N]), by = .(tm_key, match_date)]
  data.table::setkeyv(sq_day_last, c("tm_key", "match_date"))

  sched <- data.table::rbindlist(list(
    dt[, .(row_key, match_date, team = as.character(t1_m), gender = tolower(as.character(gender)))],
    dt[, .(row_key, match_date, team = as.character(t2_m), gender = tolower(as.character(gender)))]
  ))
  sched[, `:=`(
    tm_key = paste(team, gender, sep = "__"),
    join_date = as.Date(match_date) - 1L
  )]
  j_prev <- sq_day_last[sched[, .(row_key, tm_key, join_date)], roll = TRUE,
                        on = .(tm_key, match_date = join_date)]
  sched[, prev_sq_mid := j_prev$last_sq_mid]
  sq_by_mid <- unique(sq_src[, .(prev_sq_mid = match_id, tm_key, player_id)])

  sq_roll <- merge(
    sched[!is.na(prev_sq_mid), .(row_key, team, join_date, prev_sq_mid, tm_key)],
    sq_by_mid, by = c("prev_sq_mid", "tm_key"), allow.cartesian = TRUE
  )
  if (nrow(sq_roll) == 0L) return(empty_res)

  # Bridge hex8 Cricsheet <-> numeric ESPN player IDs if cricsheet_ball_raa and sq_roll differ
  bat_ph_aligned <- align_player_id_schemes(
    bat_ph$player_id, sq_roll$player_id,
    conn = conn, context = paste0("attach_rolling_phase_xi_features bat (", fmt, ")")
  )
  if (isTRUE(attr(bat_ph_aligned, "bridged"))) {
    bat_ph[, player_id := as.character(bat_ph_aligned)]
  }
  bwl_ph_aligned <- align_player_id_schemes(
    bwl_ph$player_id, sq_roll$player_id,
    conn = conn, context = paste0("attach_rolling_phase_xi_features bwl (", fmt, ")")
  )
  if (isTRUE(attr(bwl_ph_aligned, "bridged"))) {
    bwl_ph[, player_id := as.character(bwl_ph_aligned)]
  }

  shrink_cum <- function(dt_p) {
    dt_p[, match_date := as.Date(match_date)]
    data.table::setorderv(dt_p, c("player_id", "phase", "match_date"))
    dt_p[, `:=`(cb = cumsum(as.numeric(balls)), cr = cumsum(as.numeric(sum_raa))),
         by = .(player_id, phase)]
    dt_p[, rate := cr / (cb + pseudo_balls)]
    dt_p[, .(player_id, phase, match_date, rate)]
  }
  bat_c <- shrink_cum(bat_ph)
  bwl_c <- shrink_cum(bwl_ph)

  agg_ph <- function(cum_dt, prefix) {
    parts <- lapply(c("pp", "mid", "dth"), function(ph) {
      cs <- cum_dt[phase == ph, .(player_id, match_date, rate)]
      data.table::setkeyv(cs, c("player_id", "match_date"))
      jj <- cs[sq_roll[, .(row_key, team, player_id, join_date)], roll = TRUE,
               on = .(player_id, match_date = join_date)]
      jj[is.na(rate), rate := 0.0]
      a <- jj[, .(top5 = mean(utils::head(sort(rate, decreasing = TRUE), 5L))),
              by = .(row_key, team)]
      data.table::setnames(a, "top5", paste0(prefix, "_", ph))
      a
    })
    Reduce(function(a, b) merge(a, b, by = c("row_key", "team"), all = TRUE), parts)
  }

  xi_ph <- merge(agg_ph(bat_c, "ph_bat"), agg_ph(bwl_c, "ph_bwl"),
                 by = c("row_key", "team"), all = TRUE)
  phn <- setdiff(names(xi_ph), c("row_key", "team"))

  m1 <- merge(dt[, .(row_key, team = as.character(t1_m))], xi_ph,
              by = c("row_key", "team"), all.x = TRUE)
  m2 <- merge(dt[, .(row_key, team = as.character(t2_m))], xi_ph,
              by = c("row_key", "team"), all.x = TRUE)
  i1 <- match(dt$row_key, m1$row_key)
  i2 <- match(dt$row_key, m2$row_key)

  for (col in phn) {
    dt[, (paste0("t1_", col)) := as.numeric(m1[[col]][i1])]
    dt[, (paste0("t2_", col)) := as.numeric(m2[[col]][i2])]
  }
  dt[, `:=`(
    pp_bat_diff  = t1_ph_bat_pp  - t2_ph_bat_pp,
    mid_bat_diff = t1_ph_bat_mid - t2_ph_bat_mid,
    dth_bat_diff = t1_ph_bat_dth - t2_ph_bat_dth,
    pp_bwl_diff  = t1_ph_bwl_pp  - t2_ph_bwl_pp,
    mid_bwl_diff = t1_ph_bwl_mid - t2_ph_bwl_mid,
    dth_bwl_diff = t1_ph_bwl_dth - t2_ph_bwl_dth
  )]

  is_tr <- !dt$is_upcoming & is.finite(dt$team1_wins)
  n_tr <- sum(is.finite(dt$dth_bat_diff[is_tr]))
  n_up <- sum(is.finite(dt$dth_bat_diff[dt$is_upcoming]))
  list(data = dt, phase_active = (n_tr >= 100L),
       n_phase_train = as.integer(n_tr), n_phase_upcoming = as.integer(n_up))
}


#' Fit Exact Antisymmetric L2-Regularised Post-Toss Dew/Venue Offset Head
#'
#' Fits an exact orientation-antisymmetric ridge offset head on strictly causal
#' post-toss features (`chasing_side`, `chase_x_night`,
#' `chase_x_night_dew_belt`, `chase_x_v_dn_lgt`, `chase_x_v_par`) anchored at
#' pre-toss log-odds `off_lgt`. Returns exact zero shift whenever `chasing_side == 0`.
#'
#' @param train_dt Data frame / `data.table` of labelled historical matches.
#' @param off_lgt Numeric vector of pre-toss log-odds aligned with `train_dt`.
#' @param cols Character vector of antisymmetric post-toss feature columns.
#' @param lambda L2 regularisation strength (default `300.0`).
#' @return List with `beta_raw`, `cols`, `lambda`, or `NULL` if insufficient rows.
#' @keywords internal
fit_post_toss_dew_offset <- function(train_dt,
                                     off_lgt,
                                     cols = c("chasing_side", "chase_x_night",
                                              "chase_x_night_dew_belt",
                                              "chase_x_v_dn_lgt", "chase_x_v_par"),
                                     lambda = 300.0) {
  df <- as.data.frame(train_dt)
  cols <- intersect(cols, names(df))
  if (length(cols) == 0L || nrow(df) < 50L) return(NULL)

  y <- as.numeric(df$team1_wins)
  off <- as.numeric(off_lgt)
  ok <- is.finite(y) & (y %in% c(0, 1)) & is.finite(off)
  if ("chasing_side" %in% names(df)) {
    ok <- ok & is.finite(df$chasing_side) & (abs(df$chasing_side) > 0)
  }
  if (sum(ok) < 50L) return(NULL)

  df <- df[ok, , drop = FALSE]
  y <- y[ok]
  off <- off[ok]

  X <- as.matrix(df[, cols, drop = FALSE])
  storage.mode(X) <- "double"
  X[!is.finite(X)] <- 0.0
  n_obs <- nrow(X)

  sdv <- apply(X, 2L, function(z) {
    nz <- z[is.finite(z) & abs(z) > 1e-9]
    s <- if (length(nz) >= 20L) stats::sd(nz) else stats::sd(z, na.rm = TRUE)
    if (!is.finite(s) || s < 1e-4) 1.0 else s
  })
  Xs <- sweep(X, 2L, sdv, "/")

  # Recency weights (3.5-year half-life matching bouncer#108)
  w <- rep(1.0, n_obs)
  if ("match_date" %in% names(df)) {
    dts <- as.Date(df$match_date)
    ref_d <- max(dts, na.rm = TRUE)
    age_y <- pmax(0.0, as.numeric(ref_d - dts) / 365.25)
    age_y[!is.finite(age_y)] <- 0.0
    w <- 0.5^(age_y / 3.5)
  }

  # Exact mirror symmetry: (y, off, Xs) + (1 - y, -off, -Xs)
  Xfit <- rbind(Xs, -Xs)
  ofit <- c(off, -off)
  yfit <- c(y, 1.0 - y)
  wfit <- rep(w, 2L)
  wsum <- sum(wfit)

  obj <- function(b) {
    eta <- pmin(20.0, pmax(-20.0, ofit + as.numeric(Xfit %*% b)))
    p <- stats::plogis(eta)
    -sum(wfit * (yfit * log(pmax(1e-7, p)) + (1.0 - yfit) * log(pmax(1e-7, 1.0 - p)))) / wsum +
      0.5 * (lambda / n_obs) * sum(b^2)
  }
  gr <- function(b) {
    eta <- pmin(20.0, pmax(-20.0, ofit + as.numeric(Xfit %*% b)))
    p <- stats::plogis(eta)
    as.numeric(crossprod(Xfit, wfit * (p - yfit))) / wsum + (lambda / n_obs) * b
  }

  opt <- stats::optim(rep(0.0, ncol(Xfit)), obj, gr, method = "BFGS")
  beta_raw <- opt$par / sdv
  names(beta_raw) <- cols
  list(beta_raw = beta_raw, cols = cols, lambda = lambda, n_train = n_obs)
}


#' Predict Post-Toss Dew/Venue Log-Odds Offset
#'
#' @param head_obj Object from [fit_post_toss_dew_offset()], or `NULL`.
#' @param newdata Data frame / `data.table` containing `head_obj$cols`.
#' @return Numeric vector of log-odds shifts (`0.0` when `head_obj` is `NULL`
#'   or when toss is unknown).
#' @keywords internal
predict_post_toss_dew_offset <- function(head_obj, newdata) {
  df <- as.data.frame(newdata)
  n <- nrow(df)
  if (n == 0L) return(numeric(0L))
  if (is.null(head_obj) || length(head_obj$cols) == 0L) return(rep(0.0, n))

  X <- matrix(0.0, nrow = n, ncol = length(head_obj$cols))
  colnames(X) <- head_obj$cols
  for (j in seq_along(head_obj$cols)) {
    cc <- head_obj$cols[j]
    if (cc %in% names(df)) {
      v <- as.numeric(df[[cc]])
      X[, j] <- ifelse(is.finite(v), v, 0.0)
    }
  }
  as.numeric(X %*% head_obj$beta_raw)
}


#' Attach Strictly-Causal Joint Bat/Bowl Poisson Ridge Features (`dr_t`, `dw_t`)
#'
#' Computes strictly pre-match opponent-, venue-, and league-adjusted team
#' run-rate (`dr_t`) and wicket-rate (`dw_t`) differentials via
#' [compute_cricket_joint_walkforward()] on historical rows and
#' [fit_cricket_joint_bat_bowl()] + [predict_cricket_joint_match()] on upcoming
#' fixtures (fit strictly on innings prior to `min(upcoming_dates)`).
#'
#' Degrades cleanly to a no-op (`jbb_active = FALSE`) when `innings_dt` is
#' absent and `cricsheet.match_innings` on `conn` lacks the required innings
#' columns (`bowling_team`, `total_runs`, `total_wickets`, `total_overs`).
#'
#' @param combined_dt Combined historical + upcoming `data.table` from
#'   [score_v14_whiteball_fixtures()].
#' @param fmt Character. `"t20"` or `"odi"`.
#' @param conn Optional open DBI connection containing `cricsheet.match_innings`
#'   and `cricsheet.matches`.
#' @param innings_dt Optional pre-loaded innings data frame / `data.table`
#'   (primarily for tests or offline scoring).
#' @param step_days Integer walk-forward refit cadence in days for historical
#'   training rows (default `30L`).
#' @param min_train_innings Minimum strictly-prior innings required before
#'   fitting a snapshot (default `40L`).
#' @return Named list with `data`, `jbb_active`, `n_jbb_train`, and
#'   `n_jbb_upcoming`.
#' @keywords internal
attach_joint_bat_bowl_features <- function(combined_dt,
                                           fmt = c("t20", "odi"),
                                           conn = NULL,
                                           innings_dt = NULL,
                                           step_days = 30L,
                                           min_train_innings = 40L) {
  fmt <- match.arg(fmt)
  dt <- data.table::copy(data.table::as.data.table(combined_dt))
  if (nrow(dt) == 0L) {
    return(list(data = dt, jbb_active = FALSE, n_jbb_train = 0L, n_jbb_upcoming = 0L))
  }

  inn_dt <- NULL
  if (!is.null(innings_dt)) {
    inn_dt <- data.table::copy(data.table::as.data.table(innings_dt))
  } else if (!is.null(conn)) {
    mi_cols <- tryCatch(
      DBI::dbListFields(conn, DBI::Id(schema = "cricsheet", table = "match_innings")),
      error = function(e) character(0L)
    )
    m_cols <- tryCatch(
      DBI::dbListFields(conn, DBI::Id(schema = "cricsheet", table = "matches")),
      error = function(e) character(0L)
    )
    req_mi <- c("match_id", "batting_team", "bowling_team", "total_runs", "total_wickets", "total_overs")
    if (all(req_mi %in% mi_cols) && all(c("match_id", "match_date", "match_type") %in% m_cols)) {
      mts <- if (fmt == "t20") "'t20', 'it20'" else "'odi', 'odm'"
      sel_tov <- if ("target_overs" %in% mi_cols) "mi.target_overs" else "CAST(NULL AS DOUBLE) AS target_overs"
      sel_opi <- if ("overs_per_innings" %in% m_cols) "m.overs_per_innings" else "CAST(NULL AS DOUBLE) AS overs_per_innings"
      sel_ev  <- if ("event_name" %in% m_cols) "m.event_name" else "CAST(NULL AS VARCHAR) AS event_name"
      sel_ven <- if ("venue" %in% m_cols) "m.venue" else "CAST(NULL AS VARCHAR) AS venue"
      sel_g   <- if ("gender" %in% m_cols) "m.gender" else "'male' AS gender"
      sel_tt  <- if ("team_type" %in% m_cols) "m.team_type" else "'international' AS team_type"
      sel_t1  <- if ("team1" %in% m_cols) "m.team1" else "mi.batting_team AS team1"
      sel_t2  <- if ("team2" %in% m_cols) "m.team2" else "mi.bowling_team AS team2"
      so_filt <- if ("is_super_over" %in% mi_cols) "AND COALESCE(mi.is_super_over, FALSE) = FALSE" else ""
      inn_q <- sprintf("
        SELECT mi.match_id, m.match_date, mi.innings,
               mi.batting_team, mi.bowling_team,
               mi.total_runs AS runs_total, mi.total_wickets AS wickets,
               mi.total_overs, %s, %s,
               %s, %s, %s, %s, %s, %s
        FROM cricsheet.match_innings mi
        JOIN (SELECT DISTINCT ON (match_id) * FROM cricsheet.matches ORDER BY match_id) m
          ON mi.match_id = m.match_id
        WHERE LOWER(m.match_type) IN (%s)
          AND mi.innings IN (1, 2)
          %s
          AND mi.total_overs IS NOT NULL AND mi.total_overs > 0
      ", sel_tov, sel_opi, sel_g, sel_tt, sel_ven, sel_ev, sel_t1, sel_t2, mts, so_filt)
      inn_dt <- tryCatch(
        data.table::as.data.table(DBI::dbGetQuery(conn, inn_q)),
        error = function(e) NULL
      )
    }
  }

  if (is.null(inn_dt) || nrow(inn_dt) < as.integer(min_train_innings)) {
    return(list(data = dt, jbb_active = FALSE, n_jbb_train = 0L, n_jbb_upcoming = 0L))
  }

  # Normalize legal_balls from cricket decimal overs (e.g. 14.1 -> 85 balls) when needed
  if (!("legal_balls" %in% names(inn_dt)) && !("balls" %in% names(inn_dt))) {
    if (!("total_overs" %in% names(inn_dt))) {
      return(list(data = dt, jbb_active = FALSE, n_jbb_train = 0L, n_jbb_upcoming = 0L))
    }
    ov <- suppressWarnings(as.numeric(inn_dt$total_overs))
    whole <- floor(ov + 1e-9)
    balls_part <- round((ov - whole) * 10.0)
    inn_dt[, legal_balls := whole * 6.0 + pmin(6.0, pmax(0.0, balls_part))]
  }
  if ("legal_balls" %in% names(inn_dt)) {
    inn_dt <- inn_dt[is.finite(legal_balls) & legal_balls > 0]
  }
  if (nrow(inn_dt) < as.integer(min_train_innings)) {
    return(list(data = dt, jbb_active = FALSE, n_jbb_train = 0L, n_jbb_upcoming = 0L))
  }
  inn_dt[, match_date := as.Date(match_date)]

  # Propagate home_side from combined_dt to innings when absent so home_bat is fitted
  if (!any(c("home_bat", "home_side", "causal_home_side", "team1_is_home") %in% names(inn_dt)) &&
      all(c("match_id", "team1_is_home") %in% names(dt))) {
    m_hm <- match(as.character(inn_dt$match_id), as.character(dt$match_id))
    hs <- as.numeric(dt$team1_is_home[m_hm])
    hs[!is.finite(hs)] <- 0.0
    inn_dt[, team1_is_home := hs]
  }

  hist_idx <- which(!dt$is_upcoming)
  up_idx <- which(dt$is_upcoming)
  dr_vec <- rep(NA_real_, nrow(dt))
  dw_vec <- rep(NA_real_, nrow(dt))

  # 1. Strictly-causal walk-forward on historical training rows
  if (length(hist_idx) > 0L) {
    hist_sub <- dt[hist_idx]
    d_min <- min(inn_dt$match_date, na.rm = TRUE)
    d_max <- max(inn_dt$match_date, na.rm = TRUE)
    hist_eval_start <- if (is.finite(as.numeric(d_max - d_min)) && as.numeric(d_max - d_min) > 4000) {
      d_max - 3650L
    } else {
      NULL
    }
    wf <- compute_cricket_joint_walkforward(
      innings = inn_dt,
      upcoming = hist_sub,
      step_days = as.integer(step_days),
      format = fmt,
      eval_start = hist_eval_start,
      min_train_innings = as.integer(min_train_innings)
    )
    dr_vec[hist_idx] <- as.numeric(wf$dr_t)
    dw_vec[hist_idx] <- as.numeric(wf$dw_t)
  }

  # 2. Freshest strictly pre-match snapshot (< min upcoming match_date) for upcoming fixtures
  if (length(up_idx) > 0L) {
    up_sub <- dt[up_idx]
    up_cutoff <- min(as.Date(up_sub$match_date), na.rm = TRUE)
    as_of <- up_cutoff - 1L
    inn_prior <- inn_dt[!is.na(match_date) & match_date <= as_of]
    if (nrow(inn_prior) >= as.integer(min_train_innings)) {
      fit_up <- fit_cricket_joint_bat_bowl(
        innings = inn_prior,
        as_of_date = as_of,
        format = fmt
      )
      pr_up <- predict_cricket_joint_match(
        fit = fit_up,
        team1 = up_sub$team1,
        team2 = up_sub$team2,
        venue = if ("venue" %in% names(up_sub)) up_sub$venue else NULL,
        league = if ("event_name" %in% names(up_sub)) up_sub$event_name else NULL,
        home_team = if ("team1_is_home" %in% names(up_sub)) up_sub$team1_is_home else NULL,
        gender = if ("gender" %in% names(up_sub)) up_sub$gender else NULL,
        team_type = if ("team_type" %in% names(up_sub)) up_sub$team_type else NULL
      )
      dr_vec[up_idx] <- as.numeric(pr_up$dr_t)
      dw_vec[up_idx] <- as.numeric(pr_up$dw_t)
    }
  }

  n_jbb_train <- sum(is.finite(dr_vec[hist_idx]) & is.finite(dw_vec[hist_idx]))
  n_jbb_up <- sum(is.finite(dr_vec[up_idx]) & is.finite(dw_vec[up_idx]))
  if (n_jbb_train < 20L || n_jbb_up == 0L) {
    return(list(data = dt, jbb_active = FALSE, n_jbb_train = as.integer(n_jbb_train), n_jbb_upcoming = as.integer(n_jbb_up)))
  }

  dt[, `:=`(dr_t = dr_vec, dw_t = dw_vec)]
  list(
    data = dt,
    jbb_active = TRUE,
    n_jbb_train = as.integer(n_jbb_train),
    n_jbb_upcoming = as.integer(n_jbb_up)
  )
}


#' Score Live T20 or ODI Fixtures with Promoted Cricket v14 Physics
#'
#' Combines base two-stage XGBoost win probabilities with the OOS-verified
#' Cricket v14 stack:
#' \enumerate{
#'   \item Chronological Roster-First Franchise Shrinkage
#'     ([add_cricket_roster_first_features()]).
#'   \item Chronological Online Layoff-Adaptive Dual Kalman EKF
#'     ([add_cricket_adaptive_kalman_features()], bouncer#102).
#'   \item Strictly-Causal Rolling-XI `pr2` ratings when available
#'     ([load_odi_pr2_snapshots()] for ODI, bouncer#108).
#'   \item Strictly-Causal Day-Night, Dew-Belt & Venue Par/Chase profile
#'     ([add_cricket_venue_dew_features()], bouncer#108).
#'   \item Split International vs Franchise-Club Antisymmetric Linear-Physics
#'     ([fit_cricket_v11_split()]) blended in logit space with XGBoost via
#'     [blend_cricket_v9_hybrid()] (`w_intl = 0.70 / w_club = 0.50` for T20;
#'     `w_intl = 0.55 / w_club = 0.55` for ODI), plus an antisymmetric
#'     post-toss dew/venue logit offset applied only when toss is known.
#' }
#'
#' @param fmt Character. `"t20"` or `"odi"`.
#' @param fixtures Data frame of upcoming fixtures (`match_id`, `match_date`,
#'   `team1`, `team2`, `gender`, optional `venue`, `start_time`, `country`,
#'   `toss_winner`, `toss_decision`).
#' @param feats Data frame returned by [build_fixture_features()].
#' @param base_probs Data frame returned by [predict_fixture_probs()].
#' @param inputs List returned by [load_pre_match_inputs()].
#' @param conn Optional open DBI connection (temp GHA DuckDB or full DuckDB).
#' @param hist_features_df Optional historical pre-match feature data frame
#'   (e.g., `$all` from `{fmt}_prediction_features.rds`).
#' @param pr2_backfill_path Optional explicit path to pre-2023 ODI pr2 backfill.
#' @param xi_rating_source Character. Rolling-XI player rating backend:
#'   `"v4_comp"` (default — clean BOUNCER v4 `bat_rating` top-6 & `bowl_rating`
#'   top-5 ONLY from `player-ratings-v3.parquet`, gracefully falling back to
#'   `"v2"` if unavailable) or `"v2"` (`player_rating_v2_snapshots`).
#' @param v4_ratings_path Optional explicit path or URL to `player-ratings-v3.parquet`.
#' @param v4_snapshots_path Optional explicit path to historical multi-date `v4`
#'   snapshots parquet (enables native `v4_comp` training on history).
#' @param allow_remote_v4 Logical. Allow downloading `player-ratings-v3.parquet`
#'   from R2 when no local file is found (defaults to `TRUE` outside `testthat`).
#' @param innings_dt Optional pre-loaded innings frame passed to
#'   [attach_joint_bat_bowl_features()] (primarily for tests).
#' @return Named list with `probs` (data frame matching `predict_fixture_probs()`),
#'   `model_version`, `model_type`, and `diagnostics`.
#' @keywords internal
score_v14_whiteball_fixtures <- function(fmt = c("t20", "odi"),
                                         fixtures,
                                         feats,
                                         base_probs,
                                         inputs,
                                         conn = NULL,
                                         hist_features_df = NULL,
                                         pr2_backfill_path = NULL,
                                         xi_rating_source = c("v4_comp", "v2"),
                                         v4_ratings_path = NULL,
                                         v4_snapshots_path = NULL,
                                         allow_remote_v4 = !identical(Sys.getenv("TESTTHAT"), "true"),
                                         innings_dt = NULL) {
  fmt <- match.arg(fmt)
  xi_rating_source <- match.arg(xi_rating_source)
  n_up <- nrow(fixtures)
  if (n_up == 0L) {
    return(list(
      probs = base_probs,
      model_version = format_model_version(fmt, v14_applied = TRUE),
      model_type = if (identical(fmt, "t20")) "v15_split_xgb" else "v14_hybrid",
      diagnostics = list(
        n_upcoming = 0L,
        xi_rating_source_requested = xi_rating_source,
        xi_rating_source_used = xi_rating_source
      )
    ))
  }

  # 1. Build historical match table (all completed matches up to yesterday)
  hist_raw <- data.table::copy(data.table::as.data.table(inputs$matches_dt))
  hist_raw <- hist_raw[!is.na(match_date) & !is.na(outcome_winner) & outcome_winner != ""]
  if (nrow(hist_raw) < 20L) {
    cli::cli_abort("Need at least 20 completed historical {toupper(fmt)} matches for v14 scoring (found {nrow(hist_raw)}).")
  }

  hist_raw[, `:=`(
    row_key       = paste0("H_", seq_len(.N)),
    is_upcoming   = FALSE,
    match_id      = as.character(match_id),
    match_date    = as.Date(match_date),
    gender        = tolower(as.character(gender)),
    team_type     = tolower(as.character(team_type)),
    team1         = as.character(team1),
    team2         = as.character(team2),
    t1_m          = as.character(team1),
    t2_m          = as.character(team2),
    venue         = as.character(venue),
    toss_winner   = as.character(toss_winner),
    toss_decision = as.character(toss_decision),
    outcome_winner = as.character(outcome_winner),
    team1_wins    = as.numeric(outcome_winner == team1),
    is_club       = as.numeric(tolower(as.character(team_type)) == "club"),
    is_female     = as.numeric(tolower(as.character(gender)) == "female"),
    start_time    = NA_character_,
    country       = NA_character_
  )]

  # Attach pre-computed base + M1 rich pre-match features from hist_features_df
  rich_feat_cols <- c(
    "elo_diff_result", "elo_diff_roster",
    "team1_elo_result", "team2_elo_result",
    "team1_elo_roster", "team2_elo_roster",
    "team1_elo_scaled", "team2_elo_scaled",
    "team1_roster_scaled", "team2_roster_scaled",
    "match_quality",
    "form_diff", "team1_form", "team2_form",
    "h2h_advantage", "h2h_matches",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "overall_bat_advantage", "overall_bowl_advantage",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "venue_run_rate_skill", "venue_wicket_rate_skill",
    "venue_boundary_rate", "venue_dot_rate",
    "venue_run_skill", "venue_wicket_skill",
    "venue_boundary", "venue_dot",
    "venue_avg_score", "venue_chase_success_rate", "venue_matches", "venue_high_scoring",
    "is_knockout", "team1_is_home",
    "elo_form_interaction", "bat_advantage_high_scoring", "total_advantage"
  )
  for (dc in rich_feat_cols) hist_raw[, (dc) := NA_real_]
  hist_raw[, actual_margin := NA_real_]

  if (!is.null(hist_features_df) && nrow(hist_features_df) > 0L) {
    hf <- data.table::as.data.table(prepare_prediction_features(as.data.frame(hist_features_df)))
    hf[, match_id := as.character(match_id)]
    hf <- unique(hf, by = "match_id")
    # Guard against team1/team2 swap between cached prediction features RDS and cricsheet.matches
    if (all(c("team1", "team2") %in% names(hf))) {
      hf <- align_match_features_orientation(
        features_df = hf,
        ref_matches_df = hist_raw,
        match_id_col = "match_id",
        feat_t1 = "team1", feat_t2 = "team2",
        ref_t1 = "team1", ref_t2 = "team2",
        flip_target = TRUE,
        drop_unmatched = FALSE
      )
    }
    m_hf <- match(hist_raw$match_id, hf$match_id)
    for (dc in intersect(c(rich_feat_cols, "actual_margin"), names(hf))) {
      vals <- as.numeric(hf[[dc]][m_hf])
      hist_raw[, (dc) := vals]
    }
  }

  # Backfill missing historical elo_diff_result from inputs$team_elo_dt (e.g., matches after RDS build)
  if (any(!is.finite(hist_raw$elo_diff_result)) &&
      !is.null(inputs$team_elo_dt) && nrow(inputs$team_elo_dt) > 0L) {
    elo_ref <- data.table::copy(data.table::as.data.table(inputs$team_elo_dt))
    elo_ref[, match_date := as.Date(match_date)]
    data.table::setkeyv(elo_ref, c("team_id", "match_date"))
    miss_idx <- which(!is.finite(hist_raw$elo_diff_result))
    q1 <- data.table::data.table(team_id = hist_raw$team1_id[miss_idx],
                                 join_date = hist_raw$match_date[miss_idx] - 1L)
    q2 <- data.table::data.table(team_id = hist_raw$team2_id[miss_idx],
                                 join_date = hist_raw$match_date[miss_idx] - 1L)
    e1 <- elo_ref[q1, roll = TRUE, on = .(team_id, match_date = join_date)]$elo_result
    e2 <- elo_ref[q2, roll = TRUE, on = .(team_id, match_date = join_date)]$elo_result
    ok_e <- is.finite(e1) & is.finite(e2)
    if (any(ok_e)) {
      hist_raw[miss_idx[ok_e], elo_diff_result := e1[ok_e] - e2[ok_e]]
    }
  }
  hist_raw[!is.finite(team1_is_home), team1_is_home := 0.0]

  # 2. Build upcoming fixture rows with identical schema & composite team IDs
  fx_df <- as.data.frame(fixtures, stringsAsFactors = FALSE)
  ft_prep <- as.data.frame(prepare_prediction_features(as.data.frame(feats)))
  g_up <- tolower(as.character(fx_df$gender))
  t1_up <- as.character(fx_df$team1)
  t2_up <- as.character(fx_df$team2)
  norm_up <- normalize_fixture_teams(t1_up, t2_up, g_up)
  g_up <- norm_up$gender
  t1_clean <- norm_up$team1
  t2_clean <- norm_up$team2
  tt_up <- tolower(as.character(feats$team_type_resolved))

  get_fx_col <- function(nm, default = NA_character_) {
    if (nm %in% names(fx_df)) as.character(fx_df[[nm]]) else rep(default, n_up)
  }

  raw_tw_up <- get_fx_col("toss_winner")
  if (any(!is.na(raw_tw_up) & nzchar(raw_tw_up))) {
    tw_up_clean <- normalize_fixture_teams(raw_tw_up, rep("", n_up), g_up)$team1
    raw_tw_up <- ifelse(!is.na(raw_tw_up) & nzchar(raw_tw_up), tw_up_clean, NA_character_)
  }

  up_dt <- data.table::data.table(
    row_key        = paste0("U_", seq_len(n_up)),
    is_upcoming    = TRUE,
    match_id       = as.character(fx_df$match_id),
    match_date     = as.Date(fx_df$match_date),
    gender         = g_up,
    team_type      = tt_up,
    team1          = t1_clean,
    team2          = t2_clean,
    t1_m           = t1_clean,
    t2_m           = t2_clean,
    team1_id       = make_team_id_vec(t1_clean, g_up, fmt, tt_up),
    team2_id       = make_team_id_vec(t2_clean, g_up, fmt, tt_up),
    venue          = get_fx_col("venue"),
    toss_winner    = raw_tw_up,
    toss_decision  = get_fx_col("toss_decision"),
    outcome_winner = rep(NA_character_, n_up),
    team1_wins     = rep(NA_real_, n_up),
    actual_margin  = rep(NA_real_, n_up),
    is_club        = as.numeric(tt_up == "club"),
    is_female      = as.numeric(g_up == "female"),
    start_time     = get_fx_col("start_time"),
    country        = get_fx_col("country")
  )
  for (dc in rich_feat_cols) {
    v <- if (dc %in% names(ft_prep)) as.numeric(ft_prep[[dc]]) else rep(NA_real_, n_up)
    if (identical(dc, "team1_is_home")) v <- ifelse(is.finite(v), v, 0.0)
    up_dt[, (dc) := v]
  }

  keep_cols <- names(up_dt)
  combined <- data.table::rbindlist(
    list(hist_raw[, ..keep_cols], up_dt[, ..keep_cols]),
    use.names = TRUE
  )
  # Ensure upcoming rows always sort after historical rows on identical dates
  data.table::setorderv(combined, c("match_date", "is_upcoming", "match_id"))

  # 3. Strictly-causal v10/v11 Roster-First features & v14 Adaptive Kalman EKF
  combined <- add_cricket_roster_first_features(combined)
  combined <- add_cricket_adaptive_kalman_features(combined)

  # 3b. Men's International ODI zero-sum Elo + canonical country aliases
  # (fixes legacy main.team_elo drift 961..3135; leaves F_intl/M_club/F_club untouched)
  if (identical(fmt, "odi") &&
      sum(combined$is_club <= 0.5 & combined$is_female <= 0.5 & !combined$is_upcoming) >= 20L) {
    odi_zs_elo <- compute_mens_odi_elo_zero_sum(combined)
    combined <- apply_mens_odi_elo_zero_sum(combined, elo_res = odi_zs_elo)
  }

  # 4. Strictly-causal Rolling-XI ratings: clean v4_comp (bat6 + bwl5 ONLY) with graceful v2 fallback
  pr2_snaps <- load_format_pr2_snapshots(fmt, conn = conn, backfill_path = pr2_backfill_path)
  pr2_res <- attach_rolling_pr2_features(
    combined_dt = combined,
    snaps_dt = pr2_snaps,
    participation_dt = inputs$participation_dt,
    conn = conn,
    fmt = fmt
  )
  combined <- pr2_res$data

  v4_res <- list(
    data = combined, v4_active = FALSE, v4_mode = "v2_fallback",
    n_v4_train = 0L, n_v4_upcoming = 0L
  )
  if (identical(xi_rating_source, "v4_comp")) {
    v4_live <- load_format_v4_ratings(
      fmt = fmt,
      v4_path = v4_ratings_path,
      allow_remote = allow_remote_v4
    )
    v4_snaps <- if (!is.null(v4_snapshots_path)) {
      load_format_v4_ratings(fmt = fmt, v4_path = v4_snapshots_path, allow_remote = FALSE)
    } else {
      NULL
    }
    if (!is.null(v4_live) || !is.null(v4_snaps)) {
      v4_res <- attach_rolling_v4_features(
        combined_dt = combined,
        v4_dt = v4_live,
        v4_snaps_dt = v4_snaps,
        participation_dt = inputs$participation_dt,
        conn = conn,
        fmt = fmt,
        pr2_active = pr2_res$pr2_active
      )
      combined <- v4_res$data
    }
  }
  xi_source_used <- if (isTRUE(v4_res$v4_active)) "v4_comp" else "v2"

  # 5. Strictly-causal Day-Night, Dew-Belt & Venue Par/Chase profile (bouncer#108)
  cutoff_d <- min(up_dt$match_date, na.rm = TRUE)
  combined <- attach_live_venue_dew_features(
    combined_dt = combined,
    fmt = fmt,
    venue_stats_dt = inputs$venue_stats_dt,
    conn = conn,
    fit_cutoff_date = cutoff_d
  )

  # 5b. Strictly-causal Joint Bat/Bowl Poisson Ridge (dr_t, dw_t)
  jbb_res <- attach_joint_bat_bowl_features(
    combined_dt = combined,
    fmt = fmt,
    conn = conn,
    innings_dt = innings_dt
  )
  combined <- jbb_res$data

  # 6. Score upcoming fixtures
  train_dt <- combined[!is_upcoming & is.finite(team1_wins) & is.finite(elo_diff_result)]
  if (nrow(train_dt) < 20L) {
    train_dt <- combined[!is_upcoming & is.finite(team1_wins)]
  }

  # Map upcoming rows back to exact original fixture order
  up_scored <- combined[is_upcoming == TRUE]
  ord <- match(paste0("U_", seq_len(n_up)), up_scored$row_key)
  up_scored <- up_scored[ord]
  p_xgb <- as.numeric(base_probs$team1_win_prob)

  # T20 promoted v15 champion (6 compounding OOS wins: M1 mirror fix + rich lin-phys,
  # H4 phase x VRR nonlinearities, H2 club pr2 head, M2 split Intl/Club mirrored XGB,
  # H3 4-seg 3-learner logit stacker, H1 walk-forward post-toss dew/night offset)
  if (identical(fmt, "t20") && requireNamespace("xgboost", quietly = TRUE)) {
    ph_res <- attach_rolling_phase_xi_features(
      combined_dt = combined,
      conn = conn,
      participation_dt = inputs$participation_dt,
      fmt = "t20"
    )
    if (isTRUE(ph_res$phase_active)) {
      combined <- ph_res$data
      train_dt <- combined[!is_upcoming & is.finite(team1_wins) & is.finite(elo_diff_result)]
      if (nrow(train_dt) < 20L) train_dt <- combined[!is_upcoming & is.finite(team1_wins)]
      up_scored <- combined[is_upcoming == TRUE]
      ord <- match(paste0("U_", seq_len(n_up)), up_scored$row_key)
      up_scored <- up_scored[ord]
    }

    v15_fit <- fit_cricket_t20_v15(train_dt)
    v15_pred <- predict_cricket_t20_v15(v15_fit, up_scored)
    p_final <- pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(v15_pred$pred_win)))
    has_toss_up <- is.finite(up_scored$chasing_side) & (abs(up_scored$chasing_side) > 0)
    n_toss_applied <- sum(has_toss_up)

    out_probs <- data.frame(
      match_id       = as.character(base_probs$match_id),
      team1_win_prob = p_final,
      draw_prob      = rep(0.0, n_up),
      team2_win_prob = 1.0 - p_final,
      stringsAsFactors = FALSE
    )

    return(list(
      probs = out_probs,
      model_version = format_model_version(fmt, v14_applied = TRUE),
      model_type = "v15_split_xgb",
      diagnostics = list(
        n_upcoming = n_up,
        n_hist_kalman = sum(!combined$is_upcoming),
        n_train_lp = nrow(train_dt),
        xi_rating_source_requested = xi_rating_source,
        xi_rating_source_used = xi_source_used,
        v4_active = isTRUE(v4_res$v4_active),
        v4_mode = v4_res$v4_mode,
        n_v4_train = v4_res$n_v4_train,
        n_v4_upcoming = v4_res$n_v4_upcoming,
        pr2_active = pr2_res$pr2_active,
        n_pr2_train = pr2_res$n_pr2_train,
        n_pr2_upcoming = pr2_res$n_pr2_upcoming,
        phase_active = isTRUE(ph_res$phase_active),
        n_phase_train = ph_res$n_phase_train,
        n_phase_upcoming = ph_res$n_phase_upcoming,
        jbb_active = isTRUE(jbb_res$jbb_active),
        n_jbb_train = jbb_res$n_jbb_train,
        n_jbb_upcoming = jbb_res$n_jbb_upcoming,
        jbb_dr_t = if ("dr_t" %in% names(up_scored)) up_scored$dr_t else rep(NA_real_, n_up),
        jbb_dw_t = if ("dw_t" %in% names(up_scored)) up_scored$dw_t else rep(NA_real_, n_up),
        v15_active = TRUE,
        v15_best_intl_lam = v15_fit$best_intl_lam,
        v15_best_club_lam = v15_fit$best_club_lam,
        v15_alpha_pr2 = v15_fit$alpha_pr2,
        v15_cal_lam = v15_fit$cal_lam,
        v15_dew_lam = v15_fit$dew_lam,
        v15_dew_beta = v15_fit$dew_beta,
        v15_seg_ab = v15_fit$seg_ab,
        v15_dew_offset = v15_pred$dew_offset,
        n_toss_applied = as.integer(n_toss_applied),
        n_night_upcoming = sum(is.finite(up_scored$is_night) & up_scored$is_night > 0.5),
        n_dew_belt_upcoming = sum(is.finite(up_scored$is_dew_belt) & up_scored$is_dew_belt > 0.5),
        mean_abs_shift_pp = 100.0 * mean(abs(p_final - p_xgb)),
        p_xgb = p_xgb,
        p_lin = p_final,
        kal_p = up_scored$kal_p,
        is_night = up_scored$is_night,
        is_dew_belt = up_scored$is_dew_belt,
        v_dn_cr_lgt = up_scored$v_dn_cr_lgt
      )
    ))
  }

  # ODI v14 Split International vs Franchise-Club Linear-Physics hybrid
  lam_club <- 20.0
  v14_lp <- fit_cricket_v11_split(train_dt, lambda_intl = 8.0, lambda_club = lam_club)

  # Predict linear-physics probability per segment, falling back to p_xgb if a segment wasn't fitted
  p_lin <- p_xgb
  has_lp <- rep(FALSE, n_up)
  is_cl_up <- as.numeric(up_scored$is_club) > 0.5
  ii <- which(!is_cl_up)
  ci <- which(is_cl_up)
  if (length(ii) > 0L && !is.null(v14_lp$intl)) {
    p_lin[ii] <- predict_cricket_linear_physics(v14_lp$intl, up_scored[ii])
    has_lp[ii] <- TRUE
  }
  if (length(ci) > 0L && !is.null(v14_lp$club)) {
    p_lin[ci] <- predict_cricket_linear_physics(v14_lp$club, up_scored[ci])
    has_lp[ci] <- TRUE
  }

  # 7. Blend Linear-Physics + XGBoost in logit space (proven weights from bouncer#102/#108)
  w_intl <- if (fmt == "t20") 0.70 else 0.55
  w_club <- if (fmt == "t20") 0.50 else 0.55
  p_pre <- p_xgb
  if (any(has_lp)) {
    p_pre[has_lp] <- blend_cricket_v9_hybrid(
      p_lin = p_lin[has_lp],
      p_xgb = p_xgb[has_lp],
      is_club = up_scored$is_club[has_lp],
      w_intl = w_intl,
      w_club = w_club
    )
  }

  # 8. Optional strictly-causal post-toss dew/venue offset (ONLY when toss is known)
  n_toss_applied <- 0L
  p_final <- p_pre
  has_toss_up <- is.finite(up_scored$chasing_side) & (abs(up_scored$chasing_side) > 0)
  if (any(has_toss_up)) {
    p_tr_off <- predict_cricket_v11_split(v14_lp, train_dt)
    off_tr <- stats::qlogis(pmin(1.0 - 1e-6, pmax(1e-6, p_tr_off)))
    dew_head <- fit_post_toss_dew_offset(train_dt, off_lgt = off_tr, lambda = 300.0)
    if (!is.null(dew_head)) {
      delta_dew <- predict_post_toss_dew_offset(dew_head, up_scored)
      z_pre <- stats::qlogis(pmin(1.0 - 1e-6, pmax(1e-6, p_pre)))
      p_final <- ifelse(has_toss_up, stats::plogis(pmin(20.0, pmax(-20.0, z_pre + delta_dew))), p_pre)
      n_toss_applied <- sum(has_toss_up)
    }
  }

  p_final <- pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p_final)))
  out_probs <- data.frame(
    match_id       = as.character(base_probs$match_id),
    team1_win_prob = p_final,
    draw_prob      = rep(0.0, n_up),
    team2_win_prob = 1.0 - p_final,
    stringsAsFactors = FALSE
  )

  list(
    probs = out_probs,
    model_version = format_model_version(fmt, v14_applied = TRUE),
    model_type = "v14_hybrid",
    diagnostics = list(
      n_upcoming = n_up,
      n_hist_kalman = sum(!combined$is_upcoming),
      n_train_lp = nrow(train_dt),
      xi_rating_source_requested = xi_rating_source,
      xi_rating_source_used = xi_source_used,
      v4_active = isTRUE(v4_res$v4_active),
      v4_mode = v4_res$v4_mode,
      n_v4_train = v4_res$n_v4_train,
      n_v4_upcoming = v4_res$n_v4_upcoming,
      pr2_active = pr2_res$pr2_active,
      n_pr2_train = pr2_res$n_pr2_train,
      n_pr2_upcoming = pr2_res$n_pr2_upcoming,
      jbb_active = isTRUE(jbb_res$jbb_active),
      n_jbb_train = jbb_res$n_jbb_train,
      n_jbb_upcoming = jbb_res$n_jbb_upcoming,
      jbb_dr_t = if ("dr_t" %in% names(up_scored)) up_scored$dr_t else rep(NA_real_, n_up),
      jbb_dw_t = if ("dw_t" %in% names(up_scored)) up_scored$dw_t else rep(NA_real_, n_up),
      n_toss_applied = as.integer(n_toss_applied),
      n_night_upcoming = sum(is.finite(up_scored$is_night) & up_scored$is_night > 0.5),
      n_dew_belt_upcoming = sum(is.finite(up_scored$is_dew_belt) & up_scored$is_dew_belt > 0.5),
      mean_abs_shift_pp = 100.0 * mean(abs(p_final - p_xgb)),
      p_xgb = p_xgb,
      p_lin = p_lin,
      kal_p = up_scored$kal_p,
      is_night = up_scored$is_night,
      is_dew_belt = up_scored$is_dew_belt,
      v_dn_cr_lgt = up_scored$v_dn_cr_lgt
    )
  )
}
