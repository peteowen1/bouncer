# Dual-Track In-Match Win Probability (wp_neutral + wp_full)
#
# Bouncer's base in-match models (predict_win_probability /
# predict_win_probability_batch / build_cricsheet_win_probability /
# build_cricinfo_win_probability) are strictly scoreboard + momentum + venue
# models with zero pre-match team strength inputs. That makes them ideal as
# `wp_neutral` for fair ball-level player WPA attribution (underdogs and
# favourites receive identical credit in identical scoreboard states).
#
# For live match forecasting, `wp_full` combines `wp_neutral` with strictly
# pre-match team strength (`pre_match_wp` or `main.team_elo` `elo_before`
# difference) via a continuous resource-damped logit offset:
#
#   logit(wp_full) = logit(wp_neutral) + prior_scale * R_match^decay_exponent * logit(pre_match_wp)
#
# where R_match in [0, 1] is the continuous remaining match resource fraction:
#   - Innings 1: R_match = 0.5 * (1 + R_inn) in [0.5, 1.0]
#   - Innings 2: R_match = 0.5 * R_inn       in [0.0, 0.5]
#   - R_inn(u, v) = u^0.75 * v^0.50 (balls remaining fraction u, wickets in hand v)
#
# Key invariants:
#   1. Strictly causal: uses pre-match strength known before ball 1 only.
#   2. Continuous across Innings 1 -> Innings 2 break (R_match = 0.5 on both sides).
#   3. Exact neutrality when pre_match_wp == 0.5 (or elo_diff == 0): wp_full == wp_neutral.
#   4. Exact terminal preservation: when wp_neutral in {0, 1} or chase resources hit 0,
#      prior weight is 0 and wp_full == wp_neutral identically (zero endgame distortion).
#   5. Strictly OOS verified (2024-2026 Cricsheet, Elo divisors calibrated <=2023):
#      - T20 (n = 1,075,437 balls, 4,632 matches): LL 0.47323 -> 0.36385 (-0.10938, SE 0.00544)
#      - ODI (n = 551,376 balls, 1,033 matches):   LL 0.53887 -> 0.47162 (-0.06725, SE 0.00843)

# Strictly pre-2024 (<= 2023-12-31) logistic-calibrated Elo divisors for
# `main.team_elo.elo_before` (which uses shrinkage/propagation so T20/ODI
# rating spreads are narrower than standard 400-scale Elo).
.WP_DUAL_TRACK_ELO_DIVISORS <- c(
  t20  = 184.1,
  odi  = 336.5,
  test = 400.0
)


#' Convert Pre-Match Team Elo Difference to Win Probability
#'
#' Maps strictly pre-match Elo difference (`elo_batting_first - elo_chasing`)
#' to a calibrated pre-match win probability in `(0, 1)` for the side batting
#' first. Defaults use format-specific logistic divisors calibrated strictly on
#' pre-2024 (`<= 2023-12-31`) `main.team_elo` `elo_before` snapshots so that
#' `logit(pre_match_wp)` has unit calibration slope at ball 0.
#'
#' @param elo_diff Numeric vector. Pre-match Elo difference
#'   (`elo_batting_first - elo_chasing`).
#' @param format Character. Match format: `"t20"`, `"odi"`, or `"test"`.
#' @param elo_divisor Optional positive numeric scalar overriding the default
#'   format-specific Elo divisor (`184.1` for T20, `336.5` for ODI, `400.0` for
#'   Test). Pass `400` if supplying standard unshrunk Elo ratings.
#'
#' @return Numeric vector of pre-match win probabilities for the batting-first
#'   side, preserving `NA` inputs.
#'
#' @export
#' @examples
#' elo_diff_to_pre_match_wp(c(-200, 0, 200), format = "t20")
#' elo_diff_to_pre_match_wp(c(-200, 0, 200), format = "odi")
elo_diff_to_pre_match_wp <- function(elo_diff,
                                     format = c("t20", "odi", "test"),
                                     elo_divisor = NULL) {
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))
  if (is.null(elo_divisor)) {
    elo_divisor <- unname(.WP_DUAL_TRACK_ELO_DIVISORS[[format]])
  }
  if (!is.numeric(elo_divisor) || length(elo_divisor) != 1L ||
      !is.finite(elo_divisor) || elo_divisor <= 0) {
    cli::cli_abort("{.arg elo_divisor} must be a single positive finite number.")
  }
  d <- as.numeric(elo_diff)
  1 / (1 + 10^(-d / elo_divisor))
}


#' Remaining Match Resource Fraction for Dual-Track Win Probability
#'
#' Computes a smooth, continuous remaining match resource fraction
#' \eqn{R_{\text{match}}(s) \in [0, 1]} across a two-innings limited-overs match:
#' \itemize{
#'   \item Innings 1: \eqn{R_{\text{match}} = 0.5 \cdot (1 + R_{\text{inn}}) \in [0.5, 1.0]}
#'     (1.0 at ball 0, 0.5 at the innings break).
#'   \item Innings 2: \eqn{R_{\text{match}} = 0.5 \cdot R_{\text{inn}} \in [0.0, 0.5]}
#'     (0.5 at chase start, 0.0 when balls or wickets are exhausted).
#' }
#' where \eqn{R_{\text{inn}}(u, v) = u^{0.75} v^{0.50}} combines remaining balls
#' fraction \eqn{u} and wickets-in-hand fraction \eqn{v}.
#'
#' @param innings Integer vector (`1` or `2`).
#' @param balls_remaining Optional numeric vector of balls left in the current
#'   innings. Computed from `overs` if `NULL`.
#' @param wickets_in_hand Optional numeric vector of wickets remaining (`0..10`).
#'   Computed from `wickets` if `NULL`; defaults to `10` (balls-only decay) if
#'   neither is supplied.
#' @param overs Optional numeric vector of overs bowled in cricket notation
#'   (e.g., `12.4` = 12 overs, 4 balls). Used when `balls_remaining` is `NULL`.
#' @param wickets Optional numeric vector of wickets fallen (`0..10`). Used when
#'   `wickets_in_hand` is `NULL`.
#' @param format Character. `"t20"` or `"odi"`.
#'
#' @return Numeric vector in `[0, 1]` of the same length as `innings`.
#'
#' @export
#' @examples
#' # Ball 0 of T20 -> 1.0; innings break -> 0.5; end of chase -> 0.0
#' wp_match_resource_remaining(
#'   innings = c(1L, 1L, 2L, 2L),
#'   overs   = c(0.0, 20.0, 0.0, 20.0),
#'   wickets = c(0L, 6L, 0L, 7L),
#'   format  = "t20"
#' )
wp_match_resource_remaining <- function(innings,
                                        balls_remaining = NULL,
                                        wickets_in_hand = NULL,
                                        overs = NULL,
                                        wickets = NULL,
                                        format = c("t20", "odi")) {
  format <- match.arg(tolower(format), choices = c("t20", "odi"))
  inn <- as.integer(innings)
  n <- length(inn)
  if (n == 0L) return(numeric(0L))
  if (any(!inn %in% c(1L, 2L), na.rm = TRUE)) {
    cli::cli_abort("{.arg innings} must contain only 1 or 2.")
  }

  max_balls <- get_max_balls(format)

  if (is.null(balls_remaining)) {
    if (is.null(overs)) {
      cli::cli_abort("Supply either {.arg balls_remaining} or {.arg overs}.")
    }
    bb <- overs_to_balls(rep_len(as.numeric(overs), n))
    br <- pmax(0, pmin(max_balls, max_balls - bb))
  } else {
    br <- pmax(0, pmin(max_balls, rep_len(as.numeric(balls_remaining), n)))
  }

  u <- br / max_balls

  if (is.null(wickets_in_hand) && is.null(wickets)) {
    r_inn <- u^0.75
  } else {
    wih <- if (!is.null(wickets_in_hand)) {
      rep_len(as.numeric(wickets_in_hand), n)
    } else {
      10 - rep_len(as.numeric(wickets), n)
    }
    v <- pmax(0, pmin(10, wih)) / 10
    r_inn <- (u^0.75) * (v^0.50)
  }

  r_match <- ifelse(inn == 1L, 0.5 * (1 + r_inn), 0.5 * r_inn)
  pmax(0, pmin(1, r_match))
}


#' Combine Neutral In-Match WP with Pre-Match Team Strength (`wp_full`)
#'
#' Produces the player/team-strength-aware live win probability (`wp_full`) by
#' adding a resource-damped pre-match log-odds offset onto the scoreboard-only
#' neutral win probability (`wp_neutral`):
#' \deqn{\operatorname{logit}(\text{wp\_full}) = \operatorname{logit}(\text{wp\_neutral}) +
#'   \text{prior\_scale} \cdot R_{\text{match}}^{\text{decay\_exponent}} \cdot
#'   \operatorname{logit}(\text{pre\_match\_wp})}
#'
#' Strictly causal (uses only pre-match strength known before ball 1). Terminal
#' states (`wp_neutral <= 0`, `wp_neutral >= 1`, or 2nd-innings states with
#' `runs_needed <= 0`, `balls_remaining <= 0`, or `wickets_in_hand <= 0`) are
#' preserved identically (`wp_full == wp_neutral`, zero endgame distortion).
#'
#' @param wp_neutral Numeric vector in `[0, 1]`. Scoreboard/venue-only win
#'   probability for the batting-first team.
#' @param innings Integer vector (`1` or `2`).
#' @param pre_match_wp Optional numeric vector in `(0, 1)`. Pre-match win
#'   probability for the batting-first team. Takes precedence over `elo_diff`
#'   when both are provided.
#' @param elo_diff Optional numeric vector (`elo_batting_first - elo_chasing`).
#'   Converted via [elo_diff_to_pre_match_wp()] when `pre_match_wp` is `NULL`.
#' @param balls_remaining Optional numeric vector of balls remaining in the
#'   current innings.
#' @param wickets_in_hand Optional numeric vector of wickets in hand (`0..10`).
#' @param overs Optional numeric vector of overs bowled in cricket notation.
#' @param wickets Optional numeric vector of wickets fallen (`0..10`).
#' @param format Character. `"t20"` or `"odi"`.
#' @param elo_divisor Optional positive numeric Elo divisor forwarded to
#'   [elo_diff_to_pre_match_wp()].
#' @param prior_scale Non-negative numeric scalar (default `1.0`). Overall
#'   log-odds weight on `pre_match_wp` at ball 0 (`R_match = 1`).
#' @param decay_exponent Positive numeric scalar (default `0.5`, corresponding
#'   to \eqn{\sqrt{R_{\text{match}}}} Brownian-bridge variance scaling).
#' @param runs_needed Optional numeric vector (2nd innings). Rows with
#'   `innings == 2` and `runs_needed <= 0` are treated as terminal.
#'
#' @return Numeric vector of `wp_full` probabilities for the batting-first team.
#'
#' @export
#' @examples
#' # Strong favourite (pre_match_wp = 0.75) vs neutral scoreboard 0.50:
#' # Large shift in Inn 1 over 1, smoothly damped by Inn 2 death overs.
#' compute_wp_full(
#'   wp_neutral   = c(0.50, 0.50, 0.50, 0.50),
#'   innings      = c(1L,   1L,   2L,   2L),
#'   pre_match_wp = 0.75,
#'   overs        = c(0.0,  19.0, 5.0,  19.3),
#'   wickets      = c(0L,   6L,   2L,   7L),
#'   format       = "t20"
#' )
compute_wp_full <- function(wp_neutral,
                            innings,
                            pre_match_wp = NULL,
                            elo_diff = NULL,
                            balls_remaining = NULL,
                            wickets_in_hand = NULL,
                            overs = NULL,
                            wickets = NULL,
                            format = c("t20", "odi"),
                            elo_divisor = NULL,
                            prior_scale = 1.0,
                            decay_exponent = 0.5,
                            runs_needed = NULL) {
  format <- match.arg(tolower(format), choices = c("t20", "odi"))
  wp_n <- as.numeric(wp_neutral)
  n <- length(wp_n)
  if (n == 0L) return(numeric(0L))

  if (!is.numeric(prior_scale) || length(prior_scale) != 1L ||
      !is.finite(prior_scale) || prior_scale < 0) {
    cli::cli_abort("{.arg prior_scale} must be a single finite number >= 0.")
  }
  if (!is.numeric(decay_exponent) || length(decay_exponent) != 1L ||
      !is.finite(decay_exponent) || decay_exponent <= 0) {
    cli::cli_abort("{.arg decay_exponent} must be a single positive finite number.")
  }

  inn <- rep_len(as.integer(innings), n)

  # Resolve pre-match prior probability; absent prior -> exact wp_neutral
  if (is.null(pre_match_wp) && is.null(elo_diff)) {
    return(wp_n)
  }
  p_pre <- if (!is.null(pre_match_wp)) {
    rep_len(as.numeric(pre_match_wp), n)
  } else {
    elo_diff_to_pre_match_wp(rep_len(as.numeric(elo_diff), n),
                             format = format, elo_divisor = elo_divisor)
  }

  r_match <- wp_match_resource_remaining(
    innings         = inn,
    balls_remaining = balls_remaining,
    wickets_in_hand = wickets_in_hand,
    overs           = overs,
    wickets         = wickets,
    format          = format
  )

  # Identify terminal / unadjustable rows so endgame scoreboard dominates exactly
  eps_term <- 1e-6
  is_term <- !is.finite(wp_n) | !is.finite(p_pre) |
    wp_n <= eps_term | wp_n >= (1 - eps_term) |
    (inn == 2L & r_match <= 0)

  if (!is.null(runs_needed)) {
    rn <- rep_len(as.numeric(runs_needed), n)
    is_term <- is_term | (inn == 2L & is.finite(rn) & rn <= 0)
  }

  out <- wp_n
  adj <- which(!is_term)
  if (length(adj) > 0L && prior_scale > 0) {
    p_pre_c <- pmin(1 - 1e-4, pmax(1e-4, p_pre[adj]))
    wp_n_c  <- pmin(1 - eps_term, pmax(eps_term, wp_n[adj]))
    w <- prior_scale * (r_match[adj]^decay_exponent)
    logit_full <- stats::qlogis(wp_n_c) + w * stats::qlogis(p_pre_c)
    out[adj] <- stats::plogis(logit_full)
  }

  out
}


#' Predict Dual-Track Win Probability (`wp_neutral` and `wp_full`)
#'
#' Convenience wrapper around [predict_win_probability()] that returns both the
#' scoreboard-only neutral win probability (`wp_neutral`, used for fair player
#' WPA attribution) and the pre-match-strength-informed live win probability
#' (`wp_full`, used for live match forecasting).
#'
#' Existing callers of [predict_win_probability()] are unaffected.
#'
#' @inheritParams predict_win_probability
#' @param pre_match_wp Optional scalar in `(0, 1)`. Pre-match win probability
#'   for the batting-first team.
#' @param elo_diff Optional scalar (`elo_batting_first - elo_chasing`). Used
#'   when `pre_match_wp` is `NULL`.
#' @param elo_divisor Optional positive Elo divisor forwarded to
#'   [elo_diff_to_pre_match_wp()].
#' @param prior_scale Numeric scalar >= 0 (default `1.0`).
#' @param decay_exponent Numeric scalar > 0 (default `0.5`).
#'
#' @return A `bouncer_win_prob` object with `win_prob` (equal to `wp_full`),
#'   `wp_neutral`, `wp_full`, `pre_match_wp`, `resource_remaining`,
#'   `prior_weight`, and all fields from [predict_win_probability()].
#'
#' @export
#' @examples
#' \dontrun{
#' predict_win_probability_dual_track(
#'   current_score = 45, wickets = 1, overs = 6.0, innings = 1,
#'   format = "t20", pre_match_wp = 0.72
#' )
#' }
predict_win_probability_dual_track <- function(current_score,
                                               wickets,
                                               overs,
                                               innings,
                                               target = NULL,
                                               format = "t20",
                                               pre_match_wp = NULL,
                                               elo_diff = NULL,
                                               elo_divisor = NULL,
                                               prior_scale = 1.0,
                                               decay_exponent = 0.5,
                                               venue_stats = NULL,
                                               models = NULL,
                                               recent_balls = NULL,
                                               gender = "male",
                                               is_knockout = 0L) {
  format <- match.arg(tolower(format), choices = c("t20", "odi"))
  base <- predict_win_probability(
    current_score = current_score,
    wickets       = wickets,
    overs         = overs,
    innings       = innings,
    target        = target,
    format        = format,
    venue_stats   = venue_stats,
    models        = models,
    recent_balls  = recent_balls,
    gender        = gender,
    is_knockout   = is_knockout
  )

  p_pre_resolved <- if (!is.null(pre_match_wp)) {
    as.numeric(pre_match_wp)
  } else if (!is.null(elo_diff)) {
    elo_diff_to_pre_match_wp(elo_diff, format = format, elo_divisor = elo_divisor)
  } else {
    0.5
  }

  r_match <- wp_match_resource_remaining(
    innings = innings,
    overs   = overs,
    wickets = wickets,
    format  = format
  )
  rn <- if (innings == 2L && !is.null(target)) target - current_score else NULL

  wp_f <- compute_wp_full(
    wp_neutral     = base$win_prob,
    innings        = innings,
    pre_match_wp   = if (is.null(pre_match_wp) && is.null(elo_diff)) NULL else p_pre_resolved,
    overs          = overs,
    wickets        = wickets,
    format         = format,
    prior_scale    = prior_scale,
    decay_exponent = decay_exponent,
    runs_needed    = rn
  )

  base$wp_neutral         <- base$win_prob
  base$wp_full            <- wp_f
  base$win_prob           <- wp_f
  base$pre_match_wp       <- p_pre_resolved
  base$resource_remaining <- r_match
  base$prior_weight       <- if (is.null(pre_match_wp) && is.null(elo_diff)) 0 else prior_scale * (r_match^decay_exponent)
  base
}


#' Append Dual-Track `wp_full` Columns to a Delivery WP Table
#'
#' Takes a delivery-level win probability data frame (e.g. from
#' [build_cricsheet_win_probability()] or [build_cricinfo_win_probability()])
#' whose existing `win_prob_before`/`win_prob_after`/`delta_wp` represent
#' scoreboard-only `wp_neutral`, joins optional match-level pre-match strength
#' (`pre_match_wp` or `elo_diff`), and appends `wp_full_before`,
#' `wp_full_after`, and `delta_wp_full` without mutating the existing neutral
#' columns.
#'
#' @param wp_dt `data.frame` or `data.table` containing `win_prob_before`,
#'   `win_prob_after`, `innings_number` (or `innings`), `over_number` (or
#'   `over`), `ball_number` (or `ball`), and optionally `wickets_fallen` /
#'   `wickets`, `is_wicket`, `pre_match_wp`, `elo_diff`, and `match_id`.
#' @param pre_match_dt Optional match-level `data.frame` keyed by `match_id`
#'   supplying `pre_match_wp` and/or `elo_diff`.
#' @param format Character. `"t20"` or `"odi"`.
#' @param elo_divisor Optional positive numeric Elo divisor.
#' @param prior_scale Numeric scalar >= 0 (default `1.0`).
#' @param decay_exponent Numeric scalar > 0 (default `0.5`).
#'
#' @return A `data.table` copy of `wp_dt` with `wp_neutral_before`,
#'   `wp_neutral_after`, `wp_full_before`, `wp_full_after`, `delta_wp_full`,
#'   and `pre_match_wp` added.
#'
#' @export
add_wp_full_column <- function(wp_dt,
                               pre_match_dt = NULL,
                               format = c("t20", "odi"),
                               elo_divisor = NULL,
                               prior_scale = 1.0,
                               decay_exponent = 0.5) {
  format <- match.arg(tolower(format), choices = c("t20", "odi"))
  stopifnot(is.data.frame(wp_dt))
  dt <- data.table::copy(data.table::as.data.table(wp_dt))

  if (!is.null(pre_match_dt)) {
    pm <- data.table::as.data.table(pre_match_dt)
    keep <- intersect(c("match_id", "pre_match_wp", "elo_diff"), names(pm))
    if (!"match_id" %in% keep || !"match_id" %in% names(dt)) {
      cli::cli_abort("Both {.arg wp_dt} and {.arg pre_match_dt} must contain {.field match_id}.")
    }
    pm_sub <- unique(pm[, ..keep], by = "match_id")
    drop_old <- intersect(setdiff(keep, "match_id"), names(dt))
    if (length(drop_old)) dt[, (drop_old) := NULL]
    dt <- merge(dt, pm_sub, by = "match_id", all.x = TRUE, sort = FALSE)
  }

  n <- nrow(dt)
  if (n == 0L) {
    dt[, `:=`(
      wp_neutral_before = numeric(0L),
      wp_neutral_after  = numeric(0L),
      wp_full_before    = numeric(0L),
      wp_full_after     = numeric(0L),
      delta_wp_full     = numeric(0L),
      pre_match_wp      = numeric(0L)
    )]
    return(dt[])
  }

  nms <- names(dt)
  inn_col <- if ("innings_number" %in% nms) "innings_number" else "innings"
  ov_col  <- if ("over_number" %in% nms) "over_number" else "over"
  bl_col  <- if ("ball_number" %in% nms) "ball_number" else "ball"
  req_missing <- setdiff(c("win_prob_before", "win_prob_after", inn_col, ov_col, bl_col), nms)
  if (length(req_missing)) {
    cli::cli_abort("{.arg wp_dt} is missing required column{?s}: {.field {req_missing}}.")
  }

  max_balls <- get_max_balls(format)
  inn <- as.integer(dt[[inn_col]])
  ov  <- as.integer(dt[[ov_col]])
  bl  <- pmin(as.integer(dt[[bl_col]]), 6L)

  balls_after  <- pmin(max_balls, pmax(0L, ov * 6L + bl))
  is_illegal <- (if ("wides" %in% nms) !is.na(dt$wides) & dt$wides > 0 else rep(FALSE, n)) |
    (if ("noballs" %in% nms) !is.na(dt$noballs) & dt$noballs > 0 else rep(FALSE, n))
  balls_before <- pmax(0L, balls_after - as.integer(!is_illegal))

  br_after  <- pmax(0L, max_balls - balls_after)
  br_before <- pmax(0L, max_balls - balls_before)

  wkt_after <- if ("wickets_fallen" %in% nms) {
    as.integer(dt$wickets_fallen)
  } else if ("wickets" %in% nms) {
    as.integer(dt$wickets)
  } else {
    NULL
  }
  wkt_before <- if (!is.null(wkt_after)) {
    iw <- if ("is_wicket" %in% nms) as.integer(as.logical(dt$is_wicket)) else 0L
    if (anyNA(iw)) iw[is.na(iw)] <- 0L
    pmax(0L, wkt_after - iw)
  } else {
    NULL
  }

  p_pre <- if ("pre_match_wp" %in% nms) {
    as.numeric(dt$pre_match_wp)
  } else if ("elo_diff" %in% nms) {
    elo_diff_to_pre_match_wp(dt$elo_diff, format = format, elo_divisor = elo_divisor)
  } else {
    rep(NA_real_, n)
  }

  wp_f_before <- compute_wp_full(
    wp_neutral      = dt$win_prob_before,
    innings         = inn,
    pre_match_wp    = p_pre,
    balls_remaining = br_before,
    wickets         = wkt_before,
    format          = format,
    prior_scale     = prior_scale,
    decay_exponent  = decay_exponent
  )
  wp_f_after <- compute_wp_full(
    wp_neutral      = dt$win_prob_after,
    innings         = inn,
    pre_match_wp    = p_pre,
    balls_remaining = br_after,
    wickets         = wkt_after,
    format          = format,
    prior_scale     = prior_scale,
    decay_exponent  = decay_exponent
  )

  dt[, `:=`(
    wp_neutral_before = as.numeric(win_prob_before),
    wp_neutral_after  = as.numeric(win_prob_after),
    wp_full_before    = wp_f_before,
    wp_full_after     = wp_f_after,
    delta_wp_full     = wp_f_after - wp_f_before,
    pre_match_wp      = p_pre
  )]

  dt[]
}
