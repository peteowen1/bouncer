#' T-15m Post-Toss & Confirmed-XI Re-Pricer for T20 and ODI Cricket
#'
#' Bridges pre-toss Bouncerverse match probabilities (v11/v13 or XGBoost) to
#' T-15m closing-line information once the coin toss, bat/field decision, venue
#' dew/swing weather, and confirmed 11-player XIs are announced.
#'
#' Guarantees:
#' \enumerate{
#'   \item Exact orientation antisymmetry: swapping `(team1, team2)` flips the
#'     logit shift sign and preserves `p_team1 + p_team2 == 1.0`.
#'   \item Exact zero-shift when `toss_winner` or `toss_decision` is `NA` and
#'     confirmed-XI deltas are zero (never silently treats `NA` as "team2 chases").
#'   \item Empirical-Bayes shrinkage of `venue_chase_rate` toward `0.50` so
#'     small-sample venues cannot over-shift probabilities.
#' }
#'
#' @name post-toss-pricing
NULL

#' Adjust Pre-Toss Cricket Win Probability for Toss, Venue Chase Bias & Weather
#'
#' Computes a centered, orientation-antisymmetric log-odds shift based on which
#' team actually chases (`+1` if `team1` chases, `-1` if `team2` chases, `0` if
#' toss is unknown), combining shrunk venue chase advantage with `sportweather`
#' night dew (`dew_index`) and first-innings swing (`swing_index`).
#'
#' @param p_team1_pre Numeric pre-toss win probability for `team1` in `(0, 1)`.
#' @param toss_winner Character (`"team1"`, `"team2"`, or `NA_character_`).
#' @param toss_decision Character (`"bat"`, `"field"`, or `NA_character_`).
#' @param venue_chase_rate Historical proportion of matches won by the chasing
#'   team at this venue in `(0, 1)` (default `0.50`).
#' @param venue_matches Number of historical matches supporting
#'   `venue_chase_rate` (default `0L`, shrunk toward `0.50` with `prior_matches`).
#' @param dew_index Numeric night-dew severity index from `sportweather` (0 = dry,
#'   higher favours chasing; default `0.0`).
#' @param swing_index Numeric swing severity index from `sportweather` (higher
#'   mildly penalises batting first; default `0.0`).
#' @param format `"t20"` (default) or `"odi"`.
#' @param prior_matches Empirical-Bayes prior pseudo-matches for shrinking
#'   `venue_chase_rate` toward `0.50` (default `20.0`).
#' @param venue_chase_beta Calibrated log-odds slope applied to
#'   `qlogis(shrunk_chase_rate)` (default `0.107` for T20 and `0.05` for ODI
#'   when `NULL`; calibrated strictly on `<= 2024` Tune OOS in
#'   `data-raw/models/pre-match/eval_t15m_post_toss_xi_holdout.R`, replacing
#'   the unscaled `1.0` multiplier that over-shifted holdout predictions).
#' @param dew_beta Calibrated log-odds boost to chasing side per unit
#'   `dew_index` (default `0.02` for T20, `0.0` for ODI when `NULL`; shrunk
#'   from hand-set `0.10`/`0.08` after `<= 2024` Tune calibration showed tiny
#'   T20 dew lift and negative ODI `chase_x_dew`).
#' @param swing_beta Conservative log-odds boost to chasing side per unit
#'   `swing_index` (default `0.01`; reduced from hand-set `0.04`).
#' @return Named list with `p_team1`, `p_team2`, `team1_bats_first`,
#'   `chasing_side` (`+1`/`-1`/`0`), `shrunk_chase_rate`, and `toss_logit_shift`.
#' @export
adjust_cricket_prob_for_toss <- function(p_team1_pre,
                                         toss_winner = NA_character_,
                                         toss_decision = NA_character_,
                                         venue_chase_rate = 0.50,
                                         venue_matches = 0L,
                                         dew_index = 0.0,
                                         swing_index = 0.0,
                                         format = c("t20", "odi"),
                                         prior_matches = 20.0,
                                         venue_chase_beta = NULL,
                                         dew_beta = NULL,
                                         swing_beta = 0.01) {
  format <- match.arg(format)
  p0 <- min(1 - 1e-6, max(1e-6, as.numeric(p_team1_pre)))
  z0 <- stats::qlogis(p0)

  tw <- tolower(trimws(as.character(toss_winner %||% NA_character_)))
  td <- tolower(trimws(as.character(toss_decision %||% NA_character_)))
  if (length(tw) == 0L || is.na(tw) || !tw %in% c("team1", "team2") ||
      length(td) == 0L || is.na(td) || !td %in% c("bat", "field", "bowl", "chase")) {
    return(list(
      p_team1 = p0,
      p_team2 = 1.0 - p0,
      team1_bats_first = NA,
      chasing_side = 0L,
      shrunk_chase_rate = 0.50,
      toss_logit_shift = 0.0
    ))
  }

  elected_bat <- identical(td, "bat")
  team1_bats_first <- if (identical(tw, "team1")) elected_bat else !elected_bat
  # +1 if team1 chases (bats second), -1 if team2 chases (team1 bats first)
  chasing_side <- if (team1_bats_first) -1L else 1L

  vc <- if (is.finite(venue_chase_rate)) min(0.85, max(0.15, as.numeric(venue_chase_rate))) else 0.50
  vm <- if (is.finite(venue_matches) && venue_matches > 0) as.numeric(venue_matches) else 0.0
  w_v <- vm / (vm + max(1.0, as.numeric(prior_matches)))
  shrunk_chase <- 0.50 + w_v * (vc - 0.50)

  if (is.null(venue_chase_beta)) venue_chase_beta <- if (format == "odi") 0.05 else 0.107
  if (is.null(dew_beta)) dew_beta <- if (format == "odi") 0.0 else 0.02
  dew_val <- if (is.finite(dew_index)) max(0.0, as.numeric(dew_index)) else 0.0
  swg_val <- if (is.finite(swing_index)) max(0.0, as.numeric(swing_index)) else 0.0

  chase_logit_edge <- as.numeric(venue_chase_beta) * stats::qlogis(shrunk_chase) +
    as.numeric(dew_beta) * dew_val + as.numeric(swing_beta) * swg_val
  shift <- chasing_side * chase_logit_edge
  p1 <- stats::plogis(z0 + shift)

  list(
    p_team1 = p1,
    p_team2 = 1.0 - p1,
    team1_bats_first = team1_bats_first,
    chasing_side = chasing_side,
    shrunk_chase_rate = shrunk_chase,
    toss_logit_shift = shift
  )
}

#' Compute Confirmed-XI vs Expected-XI Strength Delta
#'
#' Compares an announced 11-player XI against a team's expected/prior XI using
#' strictly-causal player rating columns (`bat_col`, `bowl_col`), aggregating
#' the top `top_bat_n` batters and top `top_bowl_n` bowlers in each XI.
#'
#' @param confirmed_xi Character vector of announced `player_id`s.
#' @param expected_xi Character vector of expected/prior `player_id`s.
#' @param player_ratings Data frame with `id_col`, `bat_col`, and `bowl_col`.
#' @param id_col Column name for player IDs (default `"player_id"`).
#' @param bat_col Column name for batting skill/RAA (default `"bat_raa"`).
#' @param bowl_col Column name for bowling skill/RAA (default `"bowl_raa"`).
#' @param top_bat_n Number of top batters averaged (default `6L`).
#' @param top_bowl_n Number of top bowlers averaged (default `5L`).
#' @return Named list with `delta_bat`, `delta_bowl`, `n_changes`, `ins`, `outs`.
#' @export
compute_confirmed_xi_delta <- function(confirmed_xi,
                                       expected_xi,
                                       player_ratings,
                                       id_col = "player_id",
                                       bat_col = "bat_raa",
                                       bowl_col = "bowl_raa",
                                       top_bat_n = 6L,
                                       top_bowl_n = 5L) {
  c_ids <- unique(as.character(confirmed_xi[!is.na(confirmed_xi)]))
  e_ids <- unique(as.character(expected_xi[!is.na(expected_xi)]))
  if (length(c_ids) == 0L || length(e_ids) == 0L || is.null(player_ratings) || nrow(player_ratings) == 0L) {
    return(list(delta_bat = 0.0, delta_bowl = 0.0, n_changes = 0L, ins = character(), outs = character()))
  }

  pr <- data.table::as.data.table(player_ratings)
  ids <- as.character(pr[[id_col]])
  bat_v <- suppressWarnings(as.numeric(pr[[bat_col]]))
  bwl_v <- suppressWarnings(as.numeric(pr[[bowl_col]]))
  bat_map <- stats::setNames(ifelse(is.finite(bat_v), bat_v, 0.0), ids)
  bwl_map <- stats::setNames(ifelse(is.finite(bwl_v), bwl_v, 0.0), ids)

  score_xi <- function(xi) {
    bv <- unname(bat_map[xi]); bv[is.na(bv)] <- 0.0
    wv <- unname(bwl_map[xi]); wv[is.na(wv)] <- 0.0
    list(
      bat = mean(utils::head(sort(bv, decreasing = TRUE), min(length(bv), as.integer(top_bat_n)))),
      bowl = mean(utils::head(sort(wv, decreasing = TRUE), min(length(wv), as.integer(top_bowl_n))))
    )
  }

  sc_c <- score_xi(c_ids)
  sc_e <- score_xi(e_ids)
  ins <- setdiff(c_ids, e_ids)
  outs <- setdiff(e_ids, c_ids)

  list(
    delta_bat = sc_c$bat - sc_e$bat,
    delta_bowl = sc_c$bowl - sc_e$bowl,
    n_changes = length(ins),
    ins = ins,
    outs = outs
  )
}

#' Re-Price Cricket Match (and Optional 1st-Innings Totals) at T-15m Post-Toss
#'
#' Combines a pre-toss win probability with toss/venue/weather adjustments
#' ([adjust_cricket_prob_for_toss()]) and confirmed-XI strength deltas
#' ([compute_confirmed_xi_delta()]) in log-odds space. Optionally prices coherent
#' 1st-innings and Powerplay totals via [price_cricket_innings_totals()] when
#' `base_innings_runs` is supplied.
#'
#' @param p_team1_pre Pre-toss win probability for `team1` in `(0, 1)`.
#' @param toss_winner,toss_decision Passed to [adjust_cricket_prob_for_toss()].
#' @param venue_chase_rate,venue_matches,dew_index,swing_index Passed to
#'   [adjust_cricket_prob_for_toss()].
#' @param xi_delta_team1_bat,xi_delta_team1_bowl Confirmed-minus-expected XI
#'   batting and bowling strength deltas for `team1` (default `0.0`).
#' @param xi_delta_team2_bat,xi_delta_team2_bowl Same for `team2` (default `0.0`).
#' @param xi_bat_beta,xi_bowl_beta Log-odds slope per unit batting/bowling XI
#'   RAA delta (default `0.35` each).
#' @param xi_age_diff Optional Playing XI mean age difference in years
#'   (`mean_age_team1 - mean_age_team2`, default `0.0`). Applied ONLY for
#'   `format = "t20"`.
#' @param xi_age_beta Calibrated log-odds slope per year of `xi_age_diff` in T20
#'   (default `-0.0070`, capped to `[-0.10, +0.10]`; calibrated strictly on
#'   `<= 2024` Tune OOS in `eval_t15m_post_toss_xi_holdout.R`, replacing
#'   over-shifting hand-set `-0.045`).
#' @param b2b_diff Optional back-to-back turnaround fatigue indicator
#'   (`is_b2b_team1 - is_b2b_team2` where `rest_days <= 2`, in `{-1, 0, +1}`,
#'   or `NA_real_` when rest days are unavailable).
#' @param b2b_beta Calibrated log-odds penalty per unit `b2b_diff` (default
#'   `NULL` -> `-0.0275` for T20, `-0.0292` for ODI; calibrated strictly on
#'   `<= 2024` Tune OOS in `eval_t15m_post_toss_xi_holdout.R`, replacing
#'   over-shifting hand-set `-0.095`).
#' @param venue_chase_beta,dew_beta,swing_beta Optional calibrated toss/weather
#'   slopes forwarded to [adjust_cricket_prob_for_toss()].
#' @param format `"t20"` or `"odi"`.
#' @param base_innings_runs Optional expected 1st-innings runs at this venue;
#'   when provided, computes coherent 1st-innings/PP totals via
#'   [price_cricket_innings_totals()].
#' @param ... Additional arguments forwarded to [price_cricket_innings_totals()].
#' @return Named list with `p_team1`, `p_team2`, `fair_odds_1`, `fair_odds_2`,
#'   `team1_bats_first`, `toss_logit_shift`, `xi_logit_shift`,
#'   `context_logit_shift`, `total_logit_shift`, and optional `innings_totals`.
#' @export
reprice_cricket_post_toss <- function(p_team1_pre,
                                      toss_winner = NA_character_,
                                      toss_decision = NA_character_,
                                      venue_chase_rate = 0.50,
                                      venue_matches = 0L,
                                      dew_index = 0.0,
                                      swing_index = 0.0,
                                      xi_delta_team1_bat = 0.0,
                                      xi_delta_team1_bowl = 0.0,
                                      xi_delta_team2_bat = 0.0,
                                      xi_delta_team2_bowl = 0.0,
                                      xi_bat_beta = 0.35,
                                      xi_bowl_beta = 0.35,
                                      xi_age_diff = 0.0,
                                      xi_age_beta = -0.0070,
                                      b2b_diff = 0.0,
                                      b2b_beta = NULL,
                                      venue_chase_beta = NULL,
                                      dew_beta = NULL,
                                      swing_beta = 0.01,
                                      format = c("t20", "odi"),
                                      base_innings_runs = NULL,
                                      ...) {
  format <- match.arg(format)
  p0 <- min(1 - 1e-6, max(1e-6, as.numeric(p_team1_pre)))
  z0 <- stats::qlogis(p0)

  t_adj <- adjust_cricket_prob_for_toss(
    p_team1_pre = p0,
    toss_winner = toss_winner,
    toss_decision = toss_decision,
    venue_chase_rate = venue_chase_rate,
    venue_matches = venue_matches,
    dew_index = dew_index,
    swing_index = swing_index,
    format = format,
    venue_chase_beta = venue_chase_beta,
    dew_beta = dew_beta,
    swing_beta = swing_beta
  )

  d_bat <- (as.numeric(xi_delta_team1_bat) - as.numeric(xi_delta_team2_bat))
  d_bwl <- (as.numeric(xi_delta_team1_bowl) - as.numeric(xi_delta_team2_bowl))
  xi_shift <- xi_bat_beta * d_bat + xi_bowl_beta * d_bwl

  age_v <- if (!is.null(xi_age_diff) && is.finite(xi_age_diff) && format == "t20") {
    max(-6.0, min(6.0, as.numeric(xi_age_diff)))
  } else {
    0.0
  }
  b2b_v <- if (!is.null(b2b_diff) && is.finite(b2b_diff)) {
    max(-1.0, min(1.0, as.numeric(b2b_diff)))
  } else {
    0.0
  }
  b2b_slope <- if (is.null(b2b_beta)) (if (format == "odi") -0.0292 else -0.0275) else as.numeric(b2b_beta)
  ctx_shift <- max(-0.10, min(0.10, as.numeric(xi_age_beta) * age_v)) + b2b_slope * b2b_v

  tot_shift <- t_adj$toss_logit_shift + xi_shift + ctx_shift
  p1 <- stats::plogis(z0 + tot_shift)
  p2 <- 1.0 - p1

  innings_totals <- NULL
  if (!is.null(base_innings_runs) && is.finite(base_innings_runs) && exists("price_cricket_innings_totals", mode = "function")) {
    innings_totals <- price_cricket_innings_totals(
      base_runs = as.numeric(base_innings_runs),
      dew_index = dew_index,
      swing_index = swing_index,
      format = format,
      ...
    )
  }

  list(
    p_team1 = p1,
    p_team2 = p2,
    fair_odds_1 = 1.0 / p1,
    fair_odds_2 = 1.0 / p2,
    team1_bats_first = t_adj$team1_bats_first,
    chasing_side = t_adj$chasing_side,
    shrunk_chase_rate = t_adj$shrunk_chase_rate,
    toss_logit_shift = t_adj$toss_logit_shift,
    xi_logit_shift = xi_shift,
    context_logit_shift = ctx_shift,
    total_logit_shift = tot_shift,
    innings_totals = innings_totals
  )
}

#' Compute Strictly Pre-Match Local Start Hour, Day/Night Flag & Night-Dew Index
#'
#' Converts UTC fixture `start_time` (ISO-8601 string, e.g. from
#' `cricinfo.fixtures`) and venue `longitude` (from `main.venue_coordinates`)
#' into local solar start hour, a format-specific `is_night` indicator
#' (`local_hr >= 16.5 | local_hr < 4.0` for T20; `local_hr >= 12.0 | local_hr < 4.0`
#' for Day/Night ODI), and the standardized evening-dew index
#' `dew_night_idx = is_night * z(humidity_mean)` (validated OOS on T20
#' `2022-2026`: `chase_x_dew` GLM `z = +2.14`, `p = 0.032`; Weather+Night
#' subgroup `dLL = -0.00325`).
#'
#' @param start_time Character or POSIXct vector of UTC start timestamps
#'   (e.g. `"2025-04-12T14:00:00.000Z"`).
#' @param longitude Numeric vector of venue longitudes in degrees east (`[-180, 180]`).
#' @param humidity_mean Optional numeric vector of daily mean relative humidity
#'   in `%` (e.g. from `main.venue_weather_daily`).
#' @param format Match format: `"t20"` (default) or `"odi"`.
#' @param hum_center Reference mean humidity for z-scoring (default `70.0`).
#' @param hum_scale Reference SD of humidity for z-scoring (default `15.0`).
#' @return A `data.frame` with `local_start_hour`, `is_night`, `z_humidity`,
#'   and `dew_night_idx`.
#' @export
compute_dew_night_index <- function(start_time,
                                    longitude,
                                    humidity_mean = NA_real_,
                                    format = c("t20", "odi"),
                                    hum_center = 70.0,
                                    hum_scale = 15.0) {
  format <- match.arg(format)
  n <- max(length(start_time), length(longitude), length(humidity_mean))
  st <- rep_len(as.character(start_time), n)
  lon <- rep_len(as.numeric(longitude), n)
  hum <- rep_len(as.numeric(humidity_mean), n)

  utc_hr <- ifelse(
    !is.na(st) & nchar(st) >= 16L,
    suppressWarnings(as.numeric(substr(st, 12L, 13L)) + as.numeric(substr(st, 15L, 16L)) / 60.0),
    NA_real_
  )
  local_hr <- ifelse(is.finite(utc_hr) & is.finite(lon), (utc_hr + lon / 15.0) %% 24.0, NA_real_)
  night_thr <- if (format == "t20") 16.5 else 12.0
  is_night <- ifelse(is.finite(local_hr), as.numeric(local_hr >= night_thr | local_hr < 4.0), NA_real_)
  sc <- max(1e-3, as.numeric(hum_scale))
  z_hum <- ifelse(is.finite(hum), (hum - as.numeric(hum_center)) / sc, 0.0)
  dew_night_idx <- ifelse(is.finite(is_night), is_night * z_hum, 0.0)

  data.frame(
    local_start_hour = local_hr,
    is_night = is_night,
    z_humidity = z_hum,
    dew_night_idx = dew_night_idx
  )
}
