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
                                         pp_sd = NULL) {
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
  if (format == "t20") {
    b_pp <- 36.0; b_mid <- 54.0; b_dth <- 30.0
    pp_frac <- 0.295
    sd_i <- if (is.null(innings_sd)) 29.0 else as.numeric(innings_sd)
    sd_p <- if (is.null(pp_sd)) 12.5 else as.numeric(pp_sd)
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

  exp_inn <- pmax(40.0, vp + d_pp + d_mid + d_dth)
  exp_pp  <- pmax(15.0, vp * pp_frac + d_pp)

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
