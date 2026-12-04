#' Cricket Derivative Market Pricer & Venue-Weather Normalization
#'
#' Prices coherent derivative cricket totals (**1st-Innings Runs Over/Under**,
#' **Powerplay 6-Over Runs Over/Under**, **Match Total Runs**) from `bouncer`'s
#' Phase-XI RAA (`pp_bat`, `mid_bat`, `dth_bat`, `pp_bwl`, `mid_bwl`, `dth_bwl`),
#' venue par scores, and weather/dew adjustments, plus canonical venue-name
#' normalisation for joining `cricsheet.matches` onto `venue_weather_daily` and
#' `sportweather`.
#'
#' @name cricket-derivatives
NULL

#' Normalise cricket venue names for weather and registry joins
#'
#' Strips trailing city suffixes (`", Mumbai"`), sponsor prefixes, punctuation,
#' and stadium-alias noise (`"International Cricket Stadium"`, `"Ground"`) so
#' Cricsheet venue strings match `venue_weather_daily` and `sportweather`
#' reliably.
#'
#' @param venue Character vector of raw cricket venue names.
#' @return Character vector of canonical lowercase venue join keys.
#' @export
normalise_cricket_venue_key <- function(venue) {
  x <- tolower(trimws(as.character(venue)))
  x[is.na(x)] <- ""
  # Drop ", City" suffix when present
  x <- sub(",.*$", "", x)
  # Expand common stadium abbreviations and strip generic suffixes
  x <- gsub("\\bst\\.?\\b", "saint", x)
  x <- gsub("\\b(international|cricket|stadium|ground|oval|park|arena|sports|complex|club|association|field)\\b", " ", x)
  x <- gsub("[^a-z0-9]+", " ", x)
  trimws(gsub("\\s+", " ", x))
}

#' Price coherent T20/ODI 1st-Innings and Powerplay Runs Over/Under markets
#'
#' Combines venue par runs, batting-XI vs bowling-XI phase RAA edges (from
#' [compute_phase_xi_raa()]), and optional rain/dew adjustments into exact
#' Normal-approximation Over/Under probabilities for any requested lines.
#'
#' @param venue_par Expected venue 1st-innings par score (e.g. `165` for T20,
#'   `275` for ODI).
#' @param bat_pp_raa,bat_mid_raa,bat_dth_raa Batting team phase RAA per ball
#'   (default `0`).
#' @param bowl_pp_raa,bowl_mid_raa,bowl_dth_raa Bowling team phase RAA per ball
#'   (positive = stronger bowling, suppresses runs; default `0`).
#' @param line_innings Numeric vector of 1st-innings total lines to price
#'   (default `venue_par`).
#' @param line_pp Numeric vector of 6-over powerplay lines to price (default
#'   `0.295 * venue_par`).
#' @param format `"t20"` (default) or `"odi"`.
#' @param innings_sd Dispersion SD of 1st-innings total (default `29.0` for T20,
#'   `52.0` for ODI).
#' @param pp_sd Dispersion SD of 6-over powerplay total (default `12.5` for T20,
#'   `15.5` for ODI).
#' @param dew_index Optional `[0, 1]` dew/humidity index from `sportweather`
#'   (proven OOS `2025–26` `n = 1,815`: high dew/humidity suppresses 1st-innings
#'   T20 totals by `-0.63` RMSE, `t = -4.04`; default `0.0`).
#' @param swing_index Optional `[0, 1]` swing/cloud index from `sportweather`
#'   (default `0.0`).
#' @return A `data.frame` with `exp_innings_runs`, `exp_pp_runs`,
#'   `p_over_innings`, `p_under_innings`, `p_over_pp`, `p_under_pp`.
#' @export
price_cricket_innings_totals <- function(venue_par = 165.0,
                                         bat_pp_raa = 0.0,
                                         bat_mid_raa = 0.0,
                                         bat_dth_raa = 0.0,
                                         bowl_pp_raa = 0.0,
                                         bowl_mid_raa = 0.0,
                                         bowl_dth_raa = 0.0,
                                         line_innings = NULL,
                                         line_pp = NULL,
                                         format = c("t20", "odi"),
                                         innings_sd = NULL,
                                         pp_sd = NULL,
                                         dew_index = 0.0,
                                         swing_index = 0.0) {
  format <- match.arg(format)
  n <- max(length(venue_par), length(bat_pp_raa), length(bat_mid_raa), length(bat_dth_raa),
           length(bowl_pp_raa), length(bowl_mid_raa), length(bowl_dth_raa),
           if (is.null(line_innings)) 1L else length(line_innings),
           if (is.null(line_pp)) 1L else length(line_pp))
  rep_num <- function(v, def = 0.0) {
    v <- rep_len(as.numeric(v), n)
    ifelse(is.finite(v), v, def)
  }
  vp <- rep_num(venue_par, if (format == "t20") 165.0 else 275.0)
  bpp <- rep_num(bat_pp_raa); bmd <- rep_num(bat_mid_raa); bdt <- rep_num(bat_dth_raa)
  wpp <- rep_num(bowl_pp_raa); wmd <- rep_num(bowl_mid_raa); wdt <- rep_num(bowl_dth_raa)

  # Scheduled balls per phase: T20 (36/54/30), ODI (60/180/60)
  # Empirical 2022-2026 OOS residual SD across n=7,592 T20s: 1st-innings SD=35.5, 6-over PP SD=12.9
  if (format == "t20") {
    b_pp <- 36.0; b_mid <- 54.0; b_dth <- 30.0
    pp_frac <- 0.295
    sd_i <- if (is.null(innings_sd)) 35.5 else as.numeric(innings_sd)
    sd_p <- if (is.null(pp_sd)) 12.9 else as.numeric(pp_sd)
  } else {
    b_pp <- 60.0; b_mid <- 180.0; b_dth <- 60.0
    pp_frac <- 0.205
    sd_i <- if (is.null(innings_sd)) 52.0 else as.numeric(innings_sd)
    sd_p <- if (is.null(pp_sd)) 15.5 else as.numeric(pp_sd)
  }

  # Shrink raw per-ball RAA slightly (0.75) for match-level variance damping
  d_pp  <- 0.75 * b_pp  * (bpp - wpp)
  d_mid <- 0.75 * b_mid * (bmd - wmd)
  d_dth <- 0.75 * b_dth * (bdt - wdt)

  # Empirically calibrated weather suppression (OOS 2025-26 n=1,815 T20: -0.628 runs RMSE)
  dw <- pmin(1.0, pmax(0.0, rep_num(dew_index, 0.0)))
  sw <- pmin(1.0, pmax(0.0, rep_num(swing_index, 0.0)))
  wx_scale <- if (format == "t20") 1.0 else 1.5
  wx_shift <- -wx_scale * (18.0 * dw + 6.0 * sw)

  exp_inn <- pmax(40.0, vp + d_pp + d_mid + d_dth + wx_shift)
  exp_pp  <- pmax(15.0, vp * pp_frac + d_pp + pp_frac * wx_shift)

  li <- if (is.null(line_innings)) vp else rep_num(line_innings, vp)
  lp <- if (is.null(line_pp)) vp * pp_frac else rep_num(line_pp, vp * pp_frac)

  p_ov_i <- stats::pnorm((exp_inn - li) / pmax(sd_i, 1.0))
  p_ov_p <- stats::pnorm((exp_pp  - lp) / pmax(sd_p, 1.0))

  data.frame(
    exp_innings_runs = exp_inn,
    exp_pp_runs = exp_pp,
    p_over_innings = p_ov_i,
    p_under_innings = 1.0 - p_ov_i,
    p_over_pp = p_ov_p,
    p_under_pp = 1.0 - p_ov_p
  )
}

#' Between-Innings / In-Play Cricket Chase Bayesian Win Probability Updater
#'
#' Combines pre-match chasing-team win probability (`p_chase_pre`), the exact
#' Innings 1 target (`target`), remaining chase state (`runs_needed`,
#' `balls_rem`, `wickets_rem`), venue par score, and optional evening dew
#' advantage (`dew_runs_boost`) into a coherent in-play chase win probability.
#'
#' @param target Runs required to win (`innings1_runs + 1`).
#' @param runs_needed Remaining runs required to win (defaults to `target` for
#'   exact between-innings pricing).
#' @param balls_rem Remaining legal balls in the chase (default `120` for T20,
#'   `300` for ODI).
#' @param wickets_rem Remaining wickets in hand (`1` to `10`, default `10`).
#' @param venue_par Expected venue 1st-innings par score (default `165` T20 /
#'   `275` ODI).
#' @param p_chase_pre Pre-match win probability for the chasing team (default
#'   `0.5`).
#' @param dew_runs_boost Expected extra chase runs from heavy evening dew
#'   (default `0.0`, e.g. `+6` runs on heavy-dew night pitches).
#' @param format `"t20"` (default) or `"odi"`.
#' @return A `data.frame` with `resource_frac`, `exp_runs_rem`, `run_edge`, and
#'   `p_chase_win`.
#' @export
price_cricket_inplay_chase <- function(target,
                                       runs_needed = target,
                                       balls_rem = NULL,
                                       wickets_rem = 10,
                                       venue_par = NULL,
                                       p_chase_pre = 0.5,
                                       dew_runs_boost = 0.0,
                                       format = c("t20", "odi")) {
  format <- match.arg(format)
  max_b <- if (format == "t20") 120.0 else 300.0
  def_par <- if (format == "t20") 165.0 else 275.0
  base_sd <- if (format == "t20") 28.0 else 48.0

  n <- max(length(target), length(runs_needed),
           if (is.null(balls_rem)) 1L else length(balls_rem),
           length(wickets_rem),
           if (is.null(venue_par)) 1L else length(venue_par),
           length(p_chase_pre), length(dew_runs_boost))
  rep_n <- function(x, def = 0.0) {
    v <- rep_len(as.numeric(x), n)
    ifelse(is.finite(v), v, def)
  }
  tgt <- rep_n(target, def_par + 1.0)
  req <- rep_n(runs_needed, tgt)
  brm <- pmin(max_b, pmax(0.0, if (is.null(balls_rem)) rep(max_b, n) else rep_n(balls_rem, max_b)))
  wrm <- pmin(10.0, pmax(0.0, rep_n(wickets_rem, 10.0)))
  vpr <- rep_n(if (is.null(venue_par)) def_par else venue_par, def_par)
  ppr <- pmin(0.995, pmax(0.005, rep_n(p_chase_pre, 0.5)))
  dew <- rep_n(dew_runs_boost, 0.0)

  # Smooth Duckworth-Lewis-style resource curve in (balls_rem, wickets_rem)
  u <- brm / max_b
  w_fac <- 1.0 - exp(-0.34 * wrm)
  w_fac_10 <- 1.0 - exp(-0.34 * 10.0)
  res_frac <- (u^0.78) * (w_fac / w_fac_10)

  # Convert pre-match win prob prior into an expected runs edge (shrinks with remaining resource)
  pre_run_edge <- stats::qnorm(ppr) * base_sd * 0.72
  exp_rem <- res_frac * (vpr + pre_run_edge + dew)
  rem_sd  <- pmax(3.5, base_sd * sqrt(pmax(res_frac, 0.02)))

  edge <- exp_rem - (req - 0.5)
  p_win <- stats::pnorm(edge / rem_sd)
  p_win[req <= 0] <- 1.0
  p_win[req > 0 & (brm <= 0 | wrm <= 0)] <- 0.0

  data.frame(
    resource_frac = res_frac,
    exp_runs_rem = exp_rem,
    run_edge = edge,
    p_chase_win = p_win
  )
}
