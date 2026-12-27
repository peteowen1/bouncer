# Dual-Track In-Match Win Probability (wp_neutral + wp_full)
#
# Bouncer's base in-match models (predict_win_probability /
# predict_win_probability_batch / predict_test_win_probability /
# build_cricsheet_win_probability / build_cricinfo_win_probability /
# build_cricinfo_test_win_probability) are strictly scoreboard + momentum + venue
# models with zero pre-match team strength inputs. That makes them ideal as
# `wp_neutral` for fair ball-level player WPA attribution (underdogs and
# favourites receive identical credit in identical scoreboard states).
#
# For live match forecasting, `wp_full` combines `wp_neutral` with strictly
# pre-match team strength (`pre_match_wp` or `main.team_elo` `elo_before`
# difference) via a continuous resource-damped logit offset:
#
#   Limited-overs (T20 / ODI):
#     logit(wp_full) = logit(wp_neutral) + prior_scale * R_match^decay_exponent * logit(pre_match_wp)
#   where R_match in [0, 1] is the continuous remaining match resource fraction:
#     - Innings 1: R_match = 0.5 * (1 + R_inn) in [0.5, 1.0]
#     - Innings 2: R_match = 0.5 * R_inn       in [0.0, 0.5]
#     - R_inn(u, v) = u^0.75 * v^0.50 (balls remaining fraction u, wickets in hand v)
#
#   Test / Multi-Day (3-way win / draw / loss decomposition):
#     p_result_neutral          = 1 - p_draw_neutral
#     p_t1_given_res_neutral    = p_team1_win_neutral / p_result_neutral
#     logit(p_t1_given_res_full) = logit(p_t1_given_res_neutral)
#                                  + prior_scale * R_test^decay_exponent * logit(pre_match_p_t1_given_res)
#     [optional pre-match draw/weather prior:]
#     logit(p_result_full)      = logit(p_result_neutral)
#                                  + draw_prior_scale * R_test^draw_decay_exponent
#                                    * (logit(1 - pre_match_p_draw) - logit(1 - base_p_draw))
#     p_team1_win_full = p_result_full * p_t1_given_res_full
#     p_draw_full      = 1 - p_result_full
#     p_team2_win_full = p_result_full * (1 - p_t1_given_res_full)
#     wp_full          = p_team1_win_full + 0.5 * p_draw_full
#   where R_test = u_time * v_match in [0, 1] (so R_test^0.5 = sqrt(u_time * v_match)):
#     - u_time  = clamp(overs_remaining / max_overs, 0, 1)  (default max_overs = 450)
#     - v_match = clamp(((4 - innings) * 10 + wickets_in_hand) / 40, 0, 1)
#
# Key invariants (all formats):
#   1. Strictly causal: uses pre-match strength known before ball 1 only.
#   2. Continuous across innings breaks (T20/ODI: 0.5; Test all-outs: 0.75/0.50/0.25).
#   3. Exact neutrality when pre_match_wp == 0.5 (or elo_diff == 0): wp_full == wp_neutral.
#   4. Exact 3-way simplex preservation for Test: p_team1_win + p_draw + p_team2_win == 1.
#   5. Exact terminal preservation: when scoreboard is terminal or resources hit 0,
#      prior weight is 0 and wp_full == wp_neutral identically (zero endgame distortion).

# Strictly pre-2024 (<= 2023-12-31) logistic-calibrated Elo divisors for
# `main.team_elo.elo_before` (which uses shrinkage/propagation so rating
# spreads differ from standard 400-scale Elo across formats & tiers).
.WP_DUAL_TRACK_ELO_DIVISORS <- c(
  t20       = 184.1,
  odi       = 336.5,
  test      = 294.2,
  test_club = 116.8
)


#' Convert Pre-Match Team Elo Difference to Win Probability
#'
#' Maps strictly pre-match Elo difference (`elo_batting_first - elo_chasing`)
#' to a calibrated pre-match win probability in `(0, 1)` for the side batting
#' first (or conditional `P(team1_win | result)` for Test cricket). Defaults
#' use format-specific logistic divisors calibrated strictly on pre-2024
#' (`<= 2023-12-31`) `main.team_elo` snapshots so that `logit(pre_match_wp)`
#' has unit calibration slope at ball 0.
#'
#' @param elo_diff Numeric vector. Pre-match Elo difference
#'   (`elo_batting_first - elo_chasing`).
#' @param format Character. Match format: `"t20"`, `"odi"`, or `"test"`.
#' @param elo_divisor Optional positive numeric scalar overriding the default
#'   format-specific Elo divisor (`184.1` for T20, `336.5` for ODI, `294.2` for
#'   international Test, `116.8` for club/domestic first-class when
#'   `team_type = "club"`). Pass `400` if supplying standard unshrunk Elo ratings.
#' @param team_type Optional character scalar or vector (`"international"` or
#'   `"club"`). Used when `format = "test"` and `elo_divisor` is `NULL` to
#'   distinguish international Test (`294.2`) from domestic multi-day / FC
#'   (`116.8`) Elo scales.
#'
#' @return Numeric vector of pre-match win probabilities for the batting-first
#'   side, preserving `NA` inputs.
#'
#' @export
#' @examples
#' elo_diff_to_pre_match_wp(c(-200, 0, 200), format = "t20")
#' elo_diff_to_pre_match_wp(c(-200, 0, 200), format = "odi")
#' elo_diff_to_pre_match_wp(c(-200, 0, 200), format = "test")
elo_diff_to_pre_match_wp <- function(elo_diff,
                                     format = c("t20", "odi", "test"),
                                     elo_divisor = NULL,
                                     team_type = NULL) {
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))
  d <- as.numeric(elo_diff)
  n <- length(d)
  if (n == 0L) return(numeric(0L))

  if (is.null(elo_divisor)) {
    if (format == "test" && !is.null(team_type)) {
      tt <- tolower(as.character(rep_len(team_type, n)))
      div_vec <- ifelse(
        !is.na(tt) & tt == "club",
        unname(.WP_DUAL_TRACK_ELO_DIVISORS[["test_club"]]),
        unname(.WP_DUAL_TRACK_ELO_DIVISORS[["test"]])
      )
    } else {
      div_vec <- rep(unname(.WP_DUAL_TRACK_ELO_DIVISORS[[format]]), n)
    }
  } else {
    if (!is.numeric(elo_divisor) || length(elo_divisor) != 1L ||
        !is.finite(elo_divisor) || elo_divisor <= 0) {
      cli::cli_abort("{.arg elo_divisor} must be a single positive finite number.")
    }
    div_vec <- rep(as.numeric(elo_divisor), n)
  }

  1 / (1 + 10^(-d / div_vec))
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


#' Remaining Test Match Resource Fraction for Dual-Track Win Probability
#'
#' Computes a smooth, continuous remaining match resource fraction
#' \eqn{R_{\text{test}}(s) \in [0, 1]} across a 4-innings, 450-over Test match
#' by combining the two clocks that can end a Test match:
#' \deqn{R_{\text{test}} = u_{\text{time}} \cdot v_{\text{match}}}
#' where:
#' \itemize{
#'   \item \eqn{u_{\text{time}} = \mathrm{clamp}(\text{overs\_remaining} / \text{max\_overs}, 0, 1)}
#'     is the fraction of the 5-day / 450-over budget remaining.
#'   \item \eqn{v_{\text{match}} = \mathrm{clamp}(((4 - \text{innings}) \cdot 10 + \text{wickets\_in\_hand}) / 40, 0, 1)}
#'     is the fraction of the 40 match wickets remaining.
#' }
#' Exact invariants: `1.0` at ball 0 of Innings 1; continuous across every
#' all-out innings break (`0.75` at 1->2, `0.50` at 2->3, `0.25` at 3->4 for
#' fixed `u_time`); and `0.0` at Day 5 stumps (`overs_remaining == 0`) or when
#' the 4th innings is bowled out (`innings == 4` and `wickets_in_hand == 0`).
#'
#' @param innings Integer vector (`1..4`).
#' @param overs_remaining Optional numeric vector of overs left in the match
#'   out of `max_overs`. Computed from `cum_overs` if `NULL`.
#' @param wickets_in_hand Optional numeric vector of wickets in hand in the
#'   current innings (`0..10`). Computed from `wickets` if `NULL`; defaults to
#'   `10` if neither is provided.
#' @param cum_overs Optional numeric vector of cumulative match overs bowled
#'   so far. Used when `overs_remaining` is `NULL`.
#' @param wickets Optional numeric vector of wickets fallen in the current
#'   innings (`0..10`). Used when `wickets_in_hand` is `NULL`.
#' @param max_overs Positive numeric scalar (default `450`, matching 5 days x
#'   90 overs).
#'
#' @return Numeric vector in `[0, 1]` of the same length as `innings`.
#'
#' @export
#' @examples
#' # Ball 0 -> 1.0; Inn 1 all-out -> exact continuity with Inn 2 start; Day 5 end -> 0.0
#' wp_test_resource_remaining(
#'   innings         = c(1L,  1L,  2L,  4L,  4L),
#'   overs_remaining = c(450, 350, 350, 30,  0),
#'   wickets         = c(0L,  10L, 0L,  10L, 4L)
#' )
wp_test_resource_remaining <- function(innings,
                                       overs_remaining = NULL,
                                       wickets_in_hand = NULL,
                                       cum_overs = NULL,
                                       wickets = NULL,
                                       max_overs = 450) {
  inn <- as.integer(innings)
  n <- length(inn)
  if (n == 0L) return(numeric(0L))
  if (any(!inn %in% 1:4, na.rm = TRUE)) {
    cli::cli_abort("{.arg innings} must contain only values in 1..4.")
  }
  if (!is.numeric(max_overs) || length(max_overs) != 1L ||
      !is.finite(max_overs) || max_overs <= 0) {
    cli::cli_abort("{.arg max_overs} must be a single positive finite number.")
  }

  if (is.null(overs_remaining)) {
    if (is.null(cum_overs)) {
      cli::cli_abort("Supply either {.arg overs_remaining} or {.arg cum_overs}.")
    }
    ov_rem <- pmax(0, pmin(max_overs, max_overs - rep_len(as.numeric(cum_overs), n)))
  } else {
    ov_rem <- pmax(0, pmin(max_overs, rep_len(as.numeric(overs_remaining), n)))
  }
  u_time <- ov_rem / max_overs

  if (is.null(wickets_in_hand) && is.null(wickets)) {
    wih <- rep(10.0, n)
  } else if (!is.null(wickets_in_hand)) {
    wih <- pmax(0, pmin(10, rep_len(as.numeric(wickets_in_hand), n)))
  } else {
    wih <- pmax(0, pmin(10, 10 - rep_len(as.numeric(wickets), n)))
  }

  v_match <- pmax(0, pmin(1, ((4 - inn) * 10 + wih) / 40))
  pmax(0, pmin(1, u_time * v_match))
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


#' Combine Neutral 3-Way Test WP with Pre-Match Team Strength (`wp_full`)
#'
#' Emits BOTH Track A (`wp_neutral`: 100% team-blind scoreboard/venue 3-way
#' probabilities for fair player Test WPA) and Track B (`wp_full`: pre-match
#' team-strength-informed 3-way probabilities for live Test match forecasting).
#'
#' Decomposes neutral 3-way probabilities into \eqn{P(\text{result})} and
#' \eqn{P(\text{team1\_win} \mid \text{result})}, applies a resource-damped
#' pre-match log-odds shift to \eqn{P(\text{team1\_win} \mid \text{result})}
#' (plus an optional pre-match draw/weather log-odds shift to
#' \eqn{P(\text{result})} when `pre_match_p_draw` is supplied), and recombines
#' onto the exact 3-way probability simplex
#' (`p_team1_win + p_draw + p_team2_win == 1`).
#'
#' Strictly causal (uses only pre-match strength known before ball 1) with
#' exact terminal preservation (`prior_weight = 0` when match resources hit 0,
#' 4th-innings chase finishes, 4th-innings all-out, or 3rd-innings innings defeat).
#'
#' @param p_team1_win_neutral Numeric vector in `[0, 1]`. Neutral probability
#'   that Team 1 (batting first) wins.
#' @param p_draw_neutral Numeric vector in `[0, 1]`. Neutral draw probability.
#' @param p_team2_win_neutral Optional numeric vector in `[0, 1]`. Computed as
#'   `pmax(0, 1 - p_team1_win_neutral - p_draw_neutral)` when `NULL`.
#' @param innings Integer vector (`1..4`).
#' @param overs_remaining Optional numeric vector of overs remaining in the
#'   match out of `max_overs`.
#' @param wickets_in_hand Optional numeric vector of wickets in hand (`0..10`).
#' @param cum_overs Optional numeric vector of cumulative match overs bowled.
#' @param wickets Optional numeric vector of wickets fallen in current innings (`0..10`).
#' @param pre_match_p_team1_given_result Optional numeric vector in `(0, 1)`.
#'   Pre-match conditional win probability `P(team1_win | result)`. Takes
#'   precedence over `pre_match_p_team1`/`pre_match_p_team2` and `elo_diff`.
#' @param pre_match_p_team1 Optional numeric vector. Pre-match unconditional
#'   `P(team1_win)` (paired with `pre_match_p_team2`).
#' @param pre_match_p_team2 Optional numeric vector. Pre-match unconditional
#'   `P(team2_win)` (paired with `pre_match_p_team1`).
#' @param pre_match_p_draw Optional numeric vector in `(0, 1)`. Optional
#'   pre-match draw prior (e.g. from weather/pitch draw model). When `NULL`,
#'   `p_draw_full == p_draw_neutral` identically.
#' @param base_p_draw Optional numeric vector in `(0, 1)` giving the baseline
#'   draw rate against which `pre_match_p_draw` is contrasted (defaults to
#'   `0.25` when `pre_match_p_draw` is supplied without `base_p_draw`).
#' @param elo_diff Optional numeric vector (`elo_team1_bat_first - elo_team2`).
#'   Converted via [elo_diff_to_pre_match_wp()] when explicit pre-match
#'   probabilities are `NULL`.
#' @param team_type Optional character scalar/vector (`"international"` or
#'   `"club"`) forwarded to [elo_diff_to_pre_match_wp()].
#' @param elo_divisor Optional positive numeric Elo divisor forwarded to
#'   [elo_diff_to_pre_match_wp()].
#' @param prior_scale Non-negative numeric scalar (default `1.0`). Overall
#'   log-odds weight on pre-match team strength at ball 0 (`R_test = 1`).
#' @param decay_exponent Positive numeric scalar (default `0.5`, corresponding
#'   to \eqn{\sqrt{R_{\text{test}}}} Brownian-bridge scaling calibrated on
#'   `<= 2023` Test matches).
#' @param draw_prior_scale Non-negative numeric scalar (default `1.0`). Weight
#'   on optional `pre_match_p_draw` log-odds shift.
#' @param draw_decay_exponent Positive numeric scalar (default `0.5`). Resource
#'   damping exponent for optional `pre_match_p_draw` shift.
#' @param max_overs Positive numeric scalar (default `450`).
#' @param runs_needed Optional numeric vector (4th innings). Rows with
#'   `innings == 4` and `runs_needed <= 0` are treated as terminal.
#' @param team1_lead Optional numeric vector (`team1_runs - team2_runs`). Used
#'   with `batting_is_team1` to detect 3rd-innings innings-defeat terminal states.
#' @param batting_is_team1 Optional logical/integer vector (`1`/`TRUE` if Team 1
#'   is currently batting).
#'
#' @return A `data.table` with columns `p_team1_win_neutral`, `p_draw_neutral`,
#'   `p_team2_win_neutral`, `wp_neutral`, `p_team1_win_full`, `p_draw_full`,
#'   `p_team2_win_full`, `wp_full`, `p_result_neutral`, `p_result_full`,
#'   `resource_remaining`, and `prior_weight`.
#'
#' @export
#' @examples
#' compute_test_wp_full(
#'   p_team1_win_neutral = c(0.38, 0.40, 0.55),
#'   p_draw_neutral      = c(0.24, 0.20, 0.15),
#'   innings             = c(1L,   2L,   4L),
#'   overs_remaining     = c(445,  290,  25),
#'   wickets             = c(0L,   4L,   7L),
#'   elo_diff            = 180
#' )
compute_test_wp_full <- function(p_team1_win_neutral,
                                 p_draw_neutral,
                                 p_team2_win_neutral = NULL,
                                 innings,
                                 overs_remaining = NULL,
                                 wickets_in_hand = NULL,
                                 cum_overs = NULL,
                                 wickets = NULL,
                                 pre_match_p_team1_given_result = NULL,
                                 pre_match_p_team1 = NULL,
                                 pre_match_p_team2 = NULL,
                                 pre_match_p_draw = NULL,
                                 base_p_draw = NULL,
                                 elo_diff = NULL,
                                 team_type = NULL,
                                 elo_divisor = NULL,
                                 prior_scale = 1.0,
                                 decay_exponent = 0.5,
                                 draw_prior_scale = 1.0,
                                 draw_decay_exponent = 0.5,
                                 max_overs = 450,
                                 runs_needed = NULL,
                                 team1_lead = NULL,
                                 batting_is_team1 = NULL) {
  p1_n <- as.numeric(p_team1_win_neutral)
  pd_n <- as.numeric(p_draw_neutral)
  n <- length(p1_n)
  if (n == 0L) {
    return(data.table::data.table(
      p_team1_win_neutral = numeric(0L), p_draw_neutral = numeric(0L),
      p_team2_win_neutral = numeric(0L), wp_neutral = numeric(0L),
      p_team1_win_full = numeric(0L), p_draw_full = numeric(0L),
      p_team2_win_full = numeric(0L), wp_full = numeric(0L),
      p_result_neutral = numeric(0L), p_result_full = numeric(0L),
      resource_remaining = numeric(0L), prior_weight = numeric(0L)
    ))
  }
  pd_n <- rep_len(pd_n, n)
  p2_n <- if (is.null(p_team2_win_neutral)) {
    pmax(0, 1 - p1_n - pd_n)
  } else {
    rep_len(as.numeric(p_team2_win_neutral), n)
  }

  # Normalize neutral 3-way simplex cleanly (guard minor floating-point drift)
  p1_n <- pmax(0, p1_n)
  pd_n <- pmax(0, pd_n)
  p2_n <- pmax(0, p2_n)
  s_n <- p1_n + pd_n + p2_n
  ok_s <- is.finite(s_n) & s_n > 0
  p1_n[ok_s] <- p1_n[ok_s] / s_n[ok_s]
  pd_n[ok_s] <- pd_n[ok_s] / s_n[ok_s]
  p2_n[ok_s] <- p2_n[ok_s] / s_n[ok_s]

  if (!is.numeric(prior_scale) || length(prior_scale) != 1L ||
      !is.finite(prior_scale) || prior_scale < 0) {
    cli::cli_abort("{.arg prior_scale} must be a single finite number >= 0.")
  }
  if (!is.numeric(decay_exponent) || length(decay_exponent) != 1L ||
      !is.finite(decay_exponent) || decay_exponent <= 0) {
    cli::cli_abort("{.arg decay_exponent} must be a single positive finite number.")
  }
  if (!is.numeric(draw_prior_scale) || length(draw_prior_scale) != 1L ||
      !is.finite(draw_prior_scale) || draw_prior_scale < 0) {
    cli::cli_abort("{.arg draw_prior_scale} must be a single finite number >= 0.")
  }
  if (!is.numeric(draw_decay_exponent) || length(draw_decay_exponent) != 1L ||
      !is.finite(draw_decay_exponent) || draw_decay_exponent <= 0) {
    cli::cli_abort("{.arg draw_decay_exponent} must be a single positive finite number.")
  }

  inn <- rep_len(as.integer(innings), n)
  r_test <- wp_test_resource_remaining(
    innings         = inn,
    overs_remaining = overs_remaining,
    wickets_in_hand = wickets_in_hand,
    cum_overs       = cum_overs,
    wickets         = wickets,
    max_overs       = max_overs
  )

  p_res_n <- pmax(0, pmin(1, p1_n + p2_n))
  p_t1_cond_n <- ifelse(p_res_n > 1e-12, p1_n / p_res_n, 0.5)
  wp_n <- p1_n + 0.5 * pd_n

  # Resolve conditional pre-match strength prior P(team1_win | result)
  p_pre_cond <- rep(NA_real_, n)
  if (!is.null(pre_match_p_team1_given_result)) {
    p_pre_cond <- rep_len(as.numeric(pre_match_p_team1_given_result), n)
  } else if (!is.null(pre_match_p_team1) && !is.null(pre_match_p_team2)) {
    pp1 <- rep_len(as.numeric(pre_match_p_team1), n)
    pp2 <- rep_len(as.numeric(pre_match_p_team2), n)
    denom <- pp1 + pp2
    p_pre_cond <- ifelse(is.finite(denom) & denom > 0, pp1 / denom, NA_real_)
  } else if (!is.null(elo_diff)) {
    p_pre_cond <- elo_diff_to_pre_match_wp(
      rep_len(as.numeric(elo_diff), n),
      format      = "test",
      elo_divisor = elo_divisor,
      team_type   = team_type
    )
  }

  # Identify terminal states where scoreboard outcome is already decided
  eps_term <- 1e-6
  is_term <- !ok_s |
    p1_n >= (1 - eps_term) |
    p2_n >= (1 - eps_term) |
    pd_n >= (1 - eps_term) |
    r_test <= 0

  if (!is.null(runs_needed)) {
    rn <- rep_len(as.numeric(runs_needed), n)
    is_term <- is_term | (inn == 4L & is.finite(rn) & rn <= 0)
  }
  w_chk <- if (!is.null(wickets)) {
    rep_len(as.numeric(wickets), n)
  } else if (!is.null(wickets_in_hand)) {
    10 - rep_len(as.numeric(wickets_in_hand), n)
  } else {
    NULL
  }
  if (!is.null(w_chk)) {
    is_term <- is_term | (inn == 4L & is.finite(w_chk) & w_chk >= 10)
    if (!is.null(team1_lead) && !is.null(batting_is_team1)) {
      tl <- rep_len(as.numeric(team1_lead), n)
      bt1 <- as.logical(rep_len(batting_is_team1, n))
      inn3_defeat <- inn == 3L & is.finite(w_chk) & w_chk >= 10 & is.finite(tl) &
        ((bt1 & tl < 0) | (!bt1 & tl > 0))
      is_term <- is_term | inn3_defeat
    }
  }

  # Track B conditional winner probability
  p_t1_cond_f <- p_t1_cond_n
  w_vec <- rep(0.0, n)
  adj_cond <- which(!is_term & is.finite(p_pre_cond) & p_res_n > eps_term &
                      p_t1_cond_n > eps_term & p_t1_cond_n < (1 - eps_term))
  if (length(adj_cond) > 0L && prior_scale > 0) {
    w_c <- prior_scale * (r_test[adj_cond]^decay_exponent)
    w_vec[adj_cond] <- w_c
    p_pre_c <- pmin(1 - 1e-4, pmax(1e-4, p_pre_cond[adj_cond]))
    p_n_c   <- pmin(1 - eps_term, pmax(eps_term, p_t1_cond_n[adj_cond]))
    p_t1_cond_f[adj_cond] <- stats::plogis(stats::qlogis(p_n_c) + w_c * stats::qlogis(p_pre_c))
  }

  # Optional Track B pre-match draw/weather prior shift on P(result)
  p_res_f <- p_res_n
  if (!is.null(pre_match_p_draw) && draw_prior_scale > 0) {
    p_dr_pre <- rep_len(as.numeric(pre_match_p_draw), n)
    p_dr_base <- if (is.null(base_p_draw)) rep(0.25, n) else rep_len(as.numeric(base_p_draw), n)
    adj_dr <- which(!is_term & is.finite(p_dr_pre) & is.finite(p_dr_base) &
                      p_res_n > eps_term & p_res_n < (1 - eps_term))
    if (length(adj_dr) > 0L) {
      w_d <- draw_prior_scale * (r_test[adj_dr]^draw_decay_exponent)
      r_pre_c  <- pmin(1 - 1e-4, pmax(1e-4, 1 - p_dr_pre[adj_dr]))
      r_base_c <- pmin(1 - 1e-4, pmax(1e-4, 1 - p_dr_base[adj_dr]))
      r_n_c    <- pmin(1 - eps_term, pmax(eps_term, p_res_n[adj_dr]))
      p_res_f[adj_dr] <- stats::plogis(
        stats::qlogis(r_n_c) + w_d * (stats::qlogis(r_pre_c) - stats::qlogis(r_base_c))
      )
    }
  }

  # Exact simplex reconstruction (and bit-exact identity on terminal / unadjusted rows)
  p1_f <- p_res_f * p_t1_cond_f
  pd_f <- 1 - p_res_f
  p2_f <- p_res_f * (1 - p_t1_cond_f)

  keep_exact <- is_term | ((!is.finite(p_pre_cond) | prior_scale == 0) &
                             (is.null(pre_match_p_draw) | draw_prior_scale == 0))
  if (any(keep_exact)) {
    p1_f[keep_exact]    <- p1_n[keep_exact]
    pd_f[keep_exact]    <- pd_n[keep_exact]
    p2_f[keep_exact]    <- p2_n[keep_exact]
    p_res_f[keep_exact] <- p_res_n[keep_exact]
    w_vec[keep_exact]   <- 0.0
  }

  wp_f <- p1_f + 0.5 * pd_f

  data.table::data.table(
    p_team1_win_neutral = p1_n,
    p_draw_neutral      = pd_n,
    p_team2_win_neutral = p2_n,
    wp_neutral          = wp_n,
    p_team1_win_full    = p1_f,
    p_draw_full         = pd_f,
    p_team2_win_full    = p2_f,
    wp_full             = wp_f,
    p_result_neutral    = p_res_n,
    p_result_full       = p_res_f,
    resource_remaining  = r_test,
    prior_weight        = w_vec
  )
}


#' Predict Dual-Track Win Probability (`wp_neutral` and `wp_full`)
#'
#' Convenience wrapper around [predict_win_probability()] (for T20 / ODI / Test)
#' that returns BOTH the scoreboard-only neutral win probability (`wp_neutral`,
#' used for fair player WPA attribution) and the pre-match-strength-informed
#' live win probability (`wp_full`, used for live match forecasting).
#'
#' For `format = "test"`, returns both neutral and full 3-way probabilities
#' (`p_team1_win_neutral`, `p_draw_neutral`, `p_team2_win_neutral`, `wp_neutral`
#' alongside `p_team1_win_full`, `p_draw_full`, `p_team2_win_full`, `wp_full`)
#' preserving the exact 3-way simplex (`p_t1 + p_draw + p_t2 == 1`).
#'
#' Existing callers of [predict_win_probability()] are unaffected.
#'
#' @inheritParams predict_win_probability
#' @param pre_match_wp Optional scalar in `(0, 1)`. Pre-match win probability
#'   for the batting-first team (for Test, conditional `P(team1_win | result)`).
#' @param elo_diff Optional scalar (`elo_batting_first - elo_chasing`). Used
#'   when `pre_match_wp` (and `pre_match_p_team1`/`pre_match_p_team2`) is `NULL`.
#' @param elo_divisor Optional positive Elo divisor forwarded to
#'   [elo_diff_to_pre_match_wp()].
#' @param prior_scale Numeric scalar >= 0 (default `1.0`).
#' @param decay_exponent Numeric scalar > 0 (default `0.5`).
#' @param pre_match_p_team1 Optional scalar (Test). Unconditional pre-match
#'   `P(team1_win)`.
#' @param pre_match_p_team2 Optional scalar (Test). Unconditional pre-match
#'   `P(team2_win)`.
#' @param pre_match_p_draw Optional scalar (Test). Pre-match draw/weather prior.
#' @param base_p_draw Optional scalar (Test). Baseline draw rate for contrasting
#'   `pre_match_p_draw` (defaults to `0.25`).
#' @param team_type Optional character (Test): `"international"` or `"club"`.
#' @param max_overs Positive numeric scalar (Test, default `450`).
#'
#' @return A `bouncer_win_prob` object with `win_prob` (equal to `wp_full`),
#'   `wp_neutral`, `wp_full`, `pre_match_wp`, `resource_remaining`,
#'   `prior_weight`, and all fields from [predict_win_probability()] (plus the
#'   full 3-way neutral/full breakdown when `format = "test"`).
#'
#' @export
#' @examples
#' \dontrun{
#' predict_win_probability_dual_track(
#'   current_score = 45, wickets = 1, overs = 6.0, innings = 1,
#'   format = "t20", pre_match_wp = 0.72
#' )
#' predict_win_probability_dual_track(
#'   current_score = 180, wickets = 3, overs = 55.0, innings = 1,
#'   format = "test", elo_diff = 150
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
                                               match_state = NULL,
                                               models = NULL,
                                               recent_balls = NULL,
                                               gender = "male",
                                               is_knockout = 0L,
                                               pre_match_p_team1 = NULL,
                                               pre_match_p_team2 = NULL,
                                               pre_match_p_draw = NULL,
                                               base_p_draw = NULL,
                                               team_type = NULL,
                                               max_overs = 450) {
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))

  if (format == "test") {
    # Ensure Track A is 100% neutral (strip any pre-match priors from match_state)
    ms_neutral <- match_state
    if (!is.null(ms_neutral)) {
      ms_neutral$pre_match_p_team1_given_result <- NULL
      ms_neutral$pre_match_p_team1 <- NULL
      ms_neutral$pre_match_p_team2 <- NULL
    }
    base <- predict_test_win_probability(
      current_score     = current_score,
      wickets           = wickets,
      overs             = overs,
      innings           = innings,
      target            = target,
      venue_stats       = venue_stats,
      match_state       = ms_neutral,
      models            = models,
      pre_match_p_team1 = NULL
    )

    completed <- match_state$completed_innings %||% list()
    comp_overs <- if (length(completed) > 0L) {
      sum(vapply(completed, function(x) as.numeric(x$overs %||% 90), numeric(1)))
    } else {
      0
    }
    cum_ov <- comp_overs + floor(as.numeric(overs))
    ov_rem <- max(0, max_overs - cum_ov)
    rn <- if (innings == 4L && !is.null(base$target)) max(0, base$target - current_score) else NULL

    dt_res <- compute_test_wp_full(
      p_team1_win_neutral            = base$team1_win,
      p_draw_neutral                 = base$draw_prob,
      p_team2_win_neutral            = base$team2_win,
      innings                        = innings,
      overs_remaining                = ov_rem,
      wickets                        = wickets,
      pre_match_p_team1_given_result = pre_match_wp,
      pre_match_p_team1              = pre_match_p_team1,
      pre_match_p_team2              = pre_match_p_team2,
      pre_match_p_draw               = pre_match_p_draw,
      base_p_draw                    = base_p_draw,
      elo_diff                       = elo_diff,
      team_type                      = team_type,
      elo_divisor                    = elo_divisor,
      prior_scale                    = prior_scale,
      decay_exponent                 = decay_exponent,
      max_overs                      = max_overs,
      runs_needed                    = rn
    )

    p_pre_resolved <- if (!is.null(pre_match_wp)) {
      as.numeric(pre_match_wp)
    } else if (!is.null(pre_match_p_team1) && !is.null(pre_match_p_team2) &&
               (pre_match_p_team1 + pre_match_p_team2) > 0) {
      as.numeric(pre_match_p_team1) / (as.numeric(pre_match_p_team1) + as.numeric(pre_match_p_team2))
    } else if (!is.null(elo_diff)) {
      elo_diff_to_pre_match_wp(elo_diff, format = "test", elo_divisor = elo_divisor, team_type = team_type)
    } else {
      0.5
    }

    base$p_team1_win_neutral <- dt_res$p_team1_win_neutral[1L]
    base$p_draw_neutral      <- dt_res$p_draw_neutral[1L]
    base$p_team2_win_neutral <- dt_res$p_team2_win_neutral[1L]
    base$wp_neutral          <- dt_res$wp_neutral[1L]
    base$p_team1_win_full    <- dt_res$p_team1_win_full[1L]
    base$p_draw_full         <- dt_res$p_draw_full[1L]
    base$p_team2_win_full    <- dt_res$p_team2_win_full[1L]
    base$wp_full             <- dt_res$wp_full[1L]
    base$team1_win           <- dt_res$p_team1_win_full[1L]
    base$draw_prob           <- dt_res$p_draw_full[1L]
    base$team2_win           <- dt_res$p_team2_win_full[1L]
    base$p_result            <- dt_res$p_result_full[1L]
    base$win_prob            <- dt_res$wp_full[1L]
    base$pre_match_wp        <- p_pre_resolved
    base$resource_remaining  <- dt_res$resource_remaining[1L]
    base$prior_weight        <- dt_res$prior_weight[1L]
    return(base)
  }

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


#' Append Dual-Track 3-Way `wp_full` Columns to a Test Delivery WP Table
#'
#' Takes a delivery-level Test win probability data frame (such as output from
#' [build_cricinfo_test_win_probability()] or Cricsheet Test scoring) carrying
#' neutral 3-way probabilities (`p_team1_win`, `p_draw`, `p_team2_win`), joins
#' optional match-level pre-match strength (`elo_diff`, `pre_match_wp` /
#' `pre_match_p_team1_given_result`, `pre_match_p_draw`, `team_type`), and
#' appends BOTH Track A (`*_neutral`, `wp_neutral`) and Track B (`*_full`,
#' `wp_full`) columns without mutating existing neutral columns.
#'
#' @param wp_dt `data.frame` or `data.table` containing `p_team1_win`,
#'   `p_draw`, `innings_number` (or `innings`), and `overs_remaining` (or
#'   `cum_overs`, or `over_number`/`over` from which cumulative overs are
#'   derived per match). Optionally includes `p_team2_win`, `wickets_fallen` /
#'   `wickets`, `wickets_in_hand`, `runs_needed`, `team1_lead`,
#'   `batting_is_team1`, `team_type`, `match_id`.
#' @param pre_match_dt Optional match-level `data.frame` keyed by `match_id`
#'   supplying any of `elo_diff`, `pre_match_p_team1_given_result`,
#'   `pre_match_wp`, `pre_match_p_team1`, `pre_match_p_team2`,
#'   `pre_match_p_draw`, `base_p_draw`, `team_type`.
#' @param elo_divisor Optional positive numeric Elo divisor.
#' @param prior_scale Non-negative numeric scalar (default `1.0`).
#' @param decay_exponent Positive numeric scalar (default `0.5`).
#' @param draw_prior_scale Non-negative numeric scalar (default `1.0`).
#' @param draw_decay_exponent Positive numeric scalar (default `0.5`).
#' @param max_overs Positive numeric scalar (default `450`).
#'
#' @return A `data.table` copy of `wp_dt` with `p_team1_win_neutral`,
#'   `p_draw_neutral`, `p_team2_win_neutral`, `wp_neutral`,
#'   `p_team1_win_full`, `p_draw_full`, `p_team2_win_full`, `wp_full`,
#'   `resource_remaining`, and `prior_weight` appended.
#'
#' @export
add_test_wp_full_columns <- function(wp_dt,
                                     pre_match_dt = NULL,
                                     elo_divisor = NULL,
                                     prior_scale = 1.0,
                                     decay_exponent = 0.5,
                                     draw_prior_scale = 1.0,
                                     draw_decay_exponent = 0.5,
                                     max_overs = 450) {
  stopifnot(is.data.frame(wp_dt))
  dt <- data.table::copy(data.table::as.data.table(wp_dt))

  if (!is.null(pre_match_dt)) {
    pm <- data.table::as.data.table(pre_match_dt)
    pm_cols <- c("match_id", "elo_diff", "pre_match_p_team1_given_result",
                 "pre_match_wp", "pre_match_p_team1", "pre_match_p_team2",
                 "pre_match_p_draw", "base_p_draw", "team_type")
    keep <- intersect(pm_cols, names(pm))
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
      p_team1_win_neutral = numeric(0L), p_draw_neutral = numeric(0L),
      p_team2_win_neutral = numeric(0L), wp_neutral = numeric(0L),
      p_team1_win_full = numeric(0L), p_draw_full = numeric(0L),
      p_team2_win_full = numeric(0L), wp_full = numeric(0L),
      resource_remaining = numeric(0L), prior_weight = numeric(0L)
    )]
    return(dt[])
  }

  nms <- names(dt)
  inn_col <- if ("innings_number" %in% nms) "innings_number" else "innings"
  req_missing <- setdiff(c("p_team1_win", "p_draw", inn_col), nms)
  if (length(req_missing)) {
    cli::cli_abort("{.arg wp_dt} is missing required column{?s}: {.field {req_missing}}.")
  }

  inn <- as.integer(dt[[inn_col]])
  ov_rem <- if ("overs_remaining" %in% nms) {
    as.numeric(dt$overs_remaining)
  } else if ("cum_overs" %in% nms) {
    pmax(0, max_overs - as.numeric(dt$cum_overs))
  } else {
    ov_col <- if ("over_number" %in% nms) "over_number" else if ("over" %in% nms) "over" else NULL
    if (is.null(ov_col)) {
      cli::cli_abort("{.arg wp_dt} must supply {.field overs_remaining}, {.field cum_overs}, or {.field over_number}/{.field over}.")
    }
    # Derive completed-innings overs per match cleanly if match_id exists
    ov_cur <- as.numeric(dt[[ov_col]])
    if ("match_id" %in% nms) {
      tmp <- data.table::data.table(match_id = dt$match_id, inn = inn, ov = ov_cur)
      im <- tmp[, .(max_ov = max(ov, na.rm = TRUE)), by = .(match_id, inn)]
      data.table::setorderv(im, c("match_id", "inn"))
      im[, prev_ov := data.table::shift(cumsum(max_ov), 1L, fill = 0), by = match_id]
      tmp <- merge(tmp, im[, .(match_id, inn, prev_ov)], by = c("match_id", "inn"), all.x = TRUE, sort = FALSE)
      pmax(0, max_overs - (tmp$prev_ov + ov_cur))
    } else {
      pmax(0, max_overs - ((inn - 1L) * 85 + ov_cur))
    }
  }

  wih <- if ("wickets_in_hand" %in% nms) as.numeric(dt$wickets_in_hand) else NULL
  wkt <- if (is.null(wih)) {
    if ("wickets_fallen" %in% nms) as.numeric(dt$wickets_fallen)
    else if ("wickets" %in% nms) as.numeric(dt$wickets)
    else NULL
  } else NULL

  p_pre_cond <- if ("pre_match_p_team1_given_result" %in% nms) {
    dt$pre_match_p_team1_given_result
  } else if ("pre_match_wp" %in% nms) {
    dt$pre_match_wp
  } else NULL

  res <- compute_test_wp_full(
    p_team1_win_neutral            = dt$p_team1_win,
    p_draw_neutral                 = dt$p_draw,
    p_team2_win_neutral            = if ("p_team2_win" %in% nms) dt$p_team2_win else NULL,
    innings                        = inn,
    overs_remaining                = ov_rem,
    wickets_in_hand                = wih,
    wickets                        = wkt,
    pre_match_p_team1_given_result = p_pre_cond,
    pre_match_p_team1              = if ("pre_match_p_team1" %in% nms) dt$pre_match_p_team1 else NULL,
    pre_match_p_team2              = if ("pre_match_p_team2" %in% nms) dt$pre_match_p_team2 else NULL,
    pre_match_p_draw               = if ("pre_match_p_draw" %in% nms) dt$pre_match_p_draw else NULL,
    base_p_draw                    = if ("base_p_draw" %in% nms) dt$base_p_draw else NULL,
    elo_diff                       = if ("elo_diff" %in% nms) dt$elo_diff else NULL,
    team_type                      = if ("team_type" %in% nms) dt$team_type else NULL,
    elo_divisor                    = elo_divisor,
    prior_scale                    = prior_scale,
    decay_exponent                 = decay_exponent,
    draw_prior_scale               = draw_prior_scale,
    draw_decay_exponent            = draw_decay_exponent,
    max_overs                      = max_overs,
    runs_needed                    = if ("runs_needed" %in% nms) dt$runs_needed else NULL,
    team1_lead                     = if ("team1_lead" %in% nms) dt$team1_lead else NULL,
    batting_is_team1               = if ("batting_is_team1" %in% nms) dt$batting_is_team1 else NULL
  )

  dt[, `:=`(
    p_team1_win_neutral = res$p_team1_win_neutral,
    p_draw_neutral      = res$p_draw_neutral,
    p_team2_win_neutral = res$p_team2_win_neutral,
    wp_neutral          = res$wp_neutral,
    p_team1_win_full    = res$p_team1_win_full,
    p_draw_full         = res$p_draw_full,
    p_team2_win_full    = res$p_team2_win_full,
    wp_full             = res$wp_full,
    resource_remaining  = res$resource_remaining,
    prior_weight        = res$prior_weight
  )]

  dt[]
}
