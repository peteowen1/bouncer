#' Dual-Track Cricket Ball-Outcome Model & Impact Ratings (`xruns_geo`/`xwkt_geo` vs `xruns_full`/`xwkt_full`)
#'
#' Implements the `MODELING-PLAYBOOK.md` Section 11 Dual-Track in-game modeling
#' convention for ball-by-ball cricket (T20, ODI & Test):
#' \itemize{
#'   \item **Track A (`xruns_geo`, `xwkt_geo`):** Strictly player-blind ball
#'     context model (innings, over, ball, phase, wickets in hand, score/RRR
#'     pressure, venue/league causal par, format, gender, club/intl, tier,
#'     free-hit, era). Contains ZERO batter, bowler, or team identity features,
#'     making its residuals (`actual_runs - xruns_geo`, `xwkt_geo - is_wicket`)
#'     clean, unabsorbed player credit for Impact Ratings.
#'   \item **Track B (`xruns_full`, `xwkt_full`):** Anchors on strictly
#'     out-of-fold Track A (`base_margin = xruns_geo_oof` for runs,
#'     `base_margin = logit(xwkt_geo_oof)` for wickets) and adds strictly causal
#'     pre-match (`< match_date`) batter and bowler skills, hierarchical
#'     phase-specific (Powerplay / Middle / Death) skills, causal pace-vs-spin
#'     matchup skills, and tier-conditioned cold-start debutant priors with
#'     Bayesian shrinkage.
#' }
#'
#' @name ball-outcome-dual-track
NULL

utils::globalVariables(c(
  "..keep_cols", "..m_cols", "actual_runs", "approx_day", "ball", "ball_age",
  "balls", "balls_bowled_pre", "bat_dth_balls", "bat_dth_raa_100",
  "bat_eff_balls", "bat_form_runs", "bat_impact_100", "bat_innings",
  "bat_mid_balls", "bat_mid_raa_100", "bat_phase_runs_skill",
  "bat_phase_wkt_skill", "bat_pp_balls", "bat_pp_raa_100", "bat_raa_runs_100",
  "bat_raa_total", "bat_runs_skill", "bat_spin_matchup_runs",
  "bat_vs_kind_runs_skill", "bat_vs_kind_wkt_skill", "bat_vs_pace_balls",
  "bat_vs_pace_raa_100", "bat_vs_pace_runs", "bat_vs_spin_balls",
  "bat_vs_spin_raa_100", "bat_vs_spin_runs", "bat_waa_100", "bat_wkt_skill",
  "batter_id", "batting_score_pre", "batting_team", "bowl_balls",
  "bowl_dth_balls", "bowl_dth_raa_100", "bowl_impact_100", "bowl_innings",
  "bowl_mid_balls", "bowl_mid_raa_100", "bowl_pp_balls", "bowl_pp_raa_100",
  "bowl_raa_runs_100", "bowl_raa_total", "bowl_waa_100", "bowler_id",
  "bowler_kind", "bowler_spin_prob", "bowling_score_pre", "bowling_team",
  "bwl_eff_balls", "bwl_form_runs", "bwl_phase_runs_skill",
  "bwl_phase_wkt_skill", "bwl_runs_skill", "bwl_wkt_skill", "cold_prior_runs",
  "cold_prior_wkt", "completed_overs_pre", "country", "crr_pre", "cum_balls",
  "cum_mid", "cum_nb", "cum_open", "cum_overs_pre", "cum_r", "cum_st", "cum_w",
  "cum_wd", "cum_wk", "d_num", "decay_fac", "delivery_id", "era_year",
  "event_tier", "full_name", "gender", "gender_male", "innings", "is_club",
  "is_free_hit", "is_free_hit_int", "is_knockout", "is_wicket", "join_date",
  "league_avg_runs", "league_avg_wicket", "match_date", "match_id",
  "match_overs_elapsed", "match_year", "matches", "mid_over_balls", "noballs",
  "open_over_balls", "over", "overs_left", "period_date", "phase",
  "phase_death", "phase_id", "phase_middle", "phase_new_ball",
  "phase_old_ball", "phase_powerplay", "player_id", "player_name", "prev_d",
  "raa_geo", "raa_runs", "raa_runs_geo", "rrr_pressure", "runs_batter",
  "runs_difference", "runs_extras", "s_n", "s_r", "s_w", "stumpings", "sum_r",
  "sum_w", "target_runs", "team", "team_type", "total_runs", "waa_wkt",
  "waa_wkt_geo", "wickets", "wickets_fallen", "wickets_in_hand", "wickets_pre",
  "wides", "xruns_full", "xruns_geo", "xwkt_full", "xwkt_geo",
  "bat_delta_wp", "bat_opp_qual_100", "bat_raa_ball", "bat_raa_run_adj",
  "bat_sum_lw", "bat_waa_adj", "bat_wpa_adj", "bat_wpa_total",
  "bowl_opp_qual_100", "bowl_raa_ball", "bowl_raa_run_adj", "bowl_sum_lw",
  "bowl_waa_adj", "bowl_wpa_adj", "bowl_wpa_total", "lam_ball", "lambda_sit",
  "opp_bat_qual", "opp_bwl_qual", "waa_bwl_sign", "wicket_kind",
  "wpa_bat", "wpa_bwl_sign",
  "batter_runs_before_ball", "batter_balls_before_ball",
  "is_45_49", "is_50_59", "is_90_99", "is_100_109", ".orig_row", ".rb_tmp", ".bf_tmp",
  "nb_extra_pen", "fh_ev_pen", "bowl_nb_total_pen"
))

# Track A feature column names (100% player-blind ball context)
.DUAL_TRACK_A_COLS <- c(
  "innings", "over", "ball", "overs_left",
  "phase_powerplay", "phase_middle", "phase_death",
  "wickets_in_hand", "runs_difference", "rrr_pressure", "crr_pre",
  "gender_male", "is_club", "is_knockout", "event_tier",
  "is_free_hit_int", "era_year",
  "league_avg_runs", "league_avg_wicket"
)

# Test-specific Track A feature column names (100% player-blind ball context)
.DUAL_TRACK_A_COLS_TEST <- c(
  "innings", "over", "ball", "ball_age",
  "match_overs_elapsed", "approx_day", "overs_left",
  "phase_new_ball", "phase_middle", "phase_old_ball",
  "wickets_in_hand", "runs_difference", "rrr_pressure", "crr_pre",
  "gender_male", "is_club", "is_knockout", "event_tier",
  "era_year", "league_avg_runs", "league_avg_wicket"
)

# Track B feature column names (causal player/phase/pace-spin + minimal moderators)
.DUAL_TRACK_B_COLS <- c(
  "bat_runs_skill", "bat_wkt_skill", "bat_form_runs",
  "bwl_runs_skill", "bwl_wkt_skill", "bwl_form_runs",
  "bat_phase_runs_skill", "bat_phase_wkt_skill",
  "bwl_phase_runs_skill", "bwl_phase_wkt_skill",
  "bat_vs_pace_runs", "bat_vs_spin_runs",
  "bat_vs_kind_runs_skill", "bat_vs_kind_wkt_skill",
  "bat_spin_matchup_runs", "bowler_spin_prob",
  "matchup_runs_add", "matchup_runs_kind", "matchup_wkt_add",
  "cold_prior_runs", "cold_prior_wkt",
  "bat_log_balls", "bwl_log_balls",
  "bat_shrink_w", "bwl_shrink_w",
  "phase_id", "innings", "wickets_in_hand", "overs_left",
  "is_free_hit_int", "gender_male", "is_club"
)

# White-ball causal batter-in-innings & milestone state columns (Track B ONLY; never Track A)
.DUAL_TRACK_B_MILESTONE_COLS <- c(
  "batter_runs_before_ball", "batter_balls_before_ball",
  "is_45_49", "is_50_59", "is_90_99", "is_100_109"
)

.DUAL_TRACK_B_COLS_TEST <- c(.DUAL_TRACK_B_COLS, "ball_age")

.dt_track_a_cols <- function(format) {
  if (format == "test") .DUAL_TRACK_A_COLS_TEST else .DUAL_TRACK_A_COLS
}

.dt_track_b_cols <- function(format) {
  if (format == "test") .DUAL_TRACK_B_COLS_TEST else c(.DUAL_TRACK_B_COLS, .DUAL_TRACK_B_MILESTONE_COLS)
}

.DUAL_TRACK_DEFAULT_LAMBDA <- c(t20 = 10.5, odi = 18.0, test = 33.0)

.dt_clip_prob <- function(p, eps = 1e-5) {
  pmin(1.0 - eps, pmax(eps, as.numeric(p)))
}

# Physically scale binary:logistic min_child_weight by Bernoulli Hessian
# p_bar * (1 - p_bar). Raw mcw_a = 150 is 150 balls for reg:squarederror
# (Hessian = 1), but >= 5,357 balls in ODI (p_bar ~ 0.028) and >= 30,000 balls
# at free-hit p ~ 0.005, freezing rare-event free-hit wicket leaves.
.dt_hessian_mcw_wkt <- function(mcw, y_wkt) {
  p_bar <- mean(as.numeric(y_wkt), na.rm = TRUE)
  if (!is.finite(p_bar) || p_bar <= 0.0 || p_bar >= 1.0) return(2L)
  max(2L, as.integer(round(as.numeric(mcw) * p_bar * (1.0 - p_bar))))
}

.dt_format_defaults <- function(format) {
  if (format == "t20") {
    list(
      max_balls = 120L, pp_max = 5L, mid_max = 14L,
      default_runs = 1.25, default_wkt = 0.052,
      k_bat_runs = 180.0, k_bat_wkt = 240.0,
      k_bwl_runs = 180.0, k_bwl_wkt = 240.0,
      half_life_slow = 730.0, half_life_fast = 365.0,
      k_phase = 100.0, k_kind = 100.0,
      phase_names = c("powerplay", "middle", "death"),
      lambda_wkt = unname(.DUAL_TRACK_DEFAULT_LAMBDA["t20"])
    )
  } else if (format == "odi") {
    list(
      max_balls = 300L, pp_max = 9L, mid_max = 39L,
      default_runs = 0.85, default_wkt = 0.028,
      k_bat_runs = 260.0, k_bat_wkt = 340.0,
      k_bwl_runs = 260.0, k_bwl_wkt = 340.0,
      half_life_slow = 730.0, half_life_fast = 365.0,
      k_phase = 100.0, k_kind = 100.0,
      phase_names = c("powerplay", "middle", "death"),
      lambda_wkt = unname(.DUAL_TRACK_DEFAULT_LAMBDA["odi"])
    )
  } else {
    list(
      max_balls = 2700L, pp_max = 19L, mid_max = 59L,
      default_runs = 0.52, default_wkt = 0.017,
      k_bat_runs = 450.0, k_bat_wkt = 600.0,
      k_bwl_runs = 450.0, k_bwl_wkt = 600.0,
      half_life_slow = 1095.0, half_life_fast = 540.0,
      k_phase = 150.0, k_kind = 150.0,
      phase_names = c("new_ball", "middle", "old_ball"),
      lambda_wkt = unname(.DUAL_TRACK_DEFAULT_LAMBDA["test"])
    )
  }
}

# Exact O(N) vectorized continuous-time exponential decay accumulation per entity.
# Given daily sums (entity, match_date, n, r, w), returns end-of-day decayed state
# (entity, match_date, s_n, s_r, s_w) so a rolling join on join_date = t - 1
# followed by * exp(-lam * (t - prev_d)) yields exact continuous decay with zero
# same-day leakage and zero float64 overflow.
.causal_daily_decayed_state <- function(daily_dt, key_cols, half_life_days) {
  dt <- data.table::copy(daily_dt)
  if (nrow(dt) == 0L) {
    dt[, `:=`(s_n = numeric(0L), s_r = numeric(0L), s_w = numeric(0L), prev_d = numeric(0L))]
    return(dt)
  }
  lam <- log(2.0) / as.numeric(half_life_days)
  data.table::setorderv(dt, c(key_cols, "match_date"))
  dt[, d_num := as.numeric(match_date)]
  # Shift relative to each entity's first active date so max exponent stays tiny (~10-15)
  dt[, `:=`(
    s_n = {
      d0 <- d_num[1L]
      dt_rel <- d_num - d0
      ef <- exp(lam * dt_rel)
      cumsum(as.numeric(balls) * ef) * exp(-lam * dt_rel)
    },
    s_r = {
      d0 <- d_num[1L]
      dt_rel <- d_num - d0
      ef <- exp(lam * dt_rel)
      cumsum(as.numeric(sum_r) * ef) * exp(-lam * dt_rel)
    },
    s_w = {
      d0 <- d_num[1L]
      dt_rel <- d_num - d0
      ef <- exp(lam * dt_rel)
      cumsum(as.numeric(sum_w) * ef) * exp(-lam * dt_rel)
    }
  ), by = key_cols]
  dt[, prev_d := d_num]
  keep <- c(key_cols, "match_date", "prev_d", "s_n", "s_r", "s_w")
  out <- dt[, ..keep]
  data.table::setkeyv(out, c(key_cols, "match_date"))
  out
}

# Roll-join strictly pre-match (< match_date, exclusive = TRUE) or inclusive (<= match_date)
.roll_decayed_lookup <- function(state_dt, query_dt, key_cols, half_life_days, exclusive = TRUE) {
  lam <- log(2.0) / as.numeric(half_life_days)
  q <- data.table::copy(query_dt)
  q[, join_date := if (exclusive) match_date - 1L else match_date]
  on_cols <- stats::setNames(c(key_cols, "join_date"), c(key_cols, "match_date"))
  j <- state_dt[q, roll = TRUE, on = on_cols]
  # Restore target match_date from q (state_dt[q] keeps join_date in match_date slot)
  j[, match_date := q$match_date]
  gap <- pmax(0.0, as.numeric(j$match_date) - j$prev_d)
  fac <- ifelse(is.finite(gap), exp(-lam * gap), 0.0)
  j[, `:=`(
    eff_n = ifelse(is.finite(s_n), s_n * fac, 0.0),
    eff_r = ifelse(is.finite(s_r), s_r * fac, 0.0),
    eff_w = ifelse(is.finite(s_w), s_w * fac, 0.0)
  )]
  j
}


#' Prepare Strictly Pre-Delivery Features for Dual-Track Ball-Outcome Modeling
#'
#' Standardizes raw Cricsheet ball-by-ball rows into a leak-free pre-delivery
#' `data.table` containing all Track A context features (`innings`, `over`,
#' `ball`, `overs_left`, `phase_*`, `wickets_in_hand`, `runs_difference`,
#' `rrr_pressure`, `crr_pre`, `gender_male`, `is_club`, `is_knockout`,
#' `event_tier`, `is_free_hit_int`, `era_year`, `league_avg_runs`,
#' `league_avg_wicket`). Strictly zero batter, bowler, or team identity columns
#' enter Track A.
#'
#' @param deliveries Data frame or `data.table` of deliveries.
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @return A `data.table` with standardized pre-delivery Track A features and
#'   metadata preserved for downstream Track B skill joins.
#' @export
prepare_ball_dual_track_features <- function(deliveries, format = c("t20", "odi", "test")) {
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))
  cfg <- .dt_format_defaults(format)
  dt <- data.table::copy(data.table::as.data.table(deliveries))
  n <- nrow(dt)
  if (n == 0L) return(dt)

  nms <- names(dt)
  req <- c("innings", "over", "ball")
  miss <- setdiff(req, nms)
  if (length(miss) > 0L) {
    cli::cli_abort("deliveries is missing required column{?s}: {.field {miss}}.")
  }

  dt[, `:=`(
    innings = as.integer(innings),
    over    = as.integer(over),
    ball    = pmax(1L, pmin(10L, as.integer(ball)))
  )]

  if ("match_date" %in% nms) {
    dt[, match_date := as.Date(match_date)]
    dt[, match_year := as.integer(format(match_date, "%Y"))]
    dt[, era_year   := as.numeric(match_year) + (as.numeric(format(match_date, "%j")) - 1.0) / 365.25]
  } else {
    dt[, match_date := as.Date("2025-01-01")]
    dt[, match_year := 2025L]
    dt[, era_year   := 2025.0]
  }

  # Target columns (optional at pure inference time)
  if ("runs_batter" %in% nms) {
    dt[, runs_batter := as.numeric(runs_batter)]
  } else if ("actual_runs" %in% nms) {
    dt[, runs_batter := as.numeric(actual_runs)]
  }
  if ("runs_extras" %in% nms) {
    dt[, runs_extras := ifelse(is.finite(as.numeric(runs_extras)), as.numeric(runs_extras), 0.0)]
  } else {
    dt[, runs_extras := 0.0]
  }
  if ("is_wicket" %in% nms) {
    dt[, is_wicket := as.integer(as.logical(is_wicket))]
    dt[is.na(is_wicket), is_wicket := 0L]
  }

  # Strictly pre-delivery wickets_pre & wickets_in_hand
  if ("wickets_pre" %in% nms) {
    dt[, wickets_pre := pmax(0L, pmin(9L, as.integer(wickets_pre)))]
  } else if ("wickets_fallen" %in% nms) {
    iw <- if ("is_wicket" %in% names(dt)) dt$is_wicket else rep(0L, n)
    dt[, wickets_pre := pmax(0L, pmin(9L, as.integer(wickets_fallen) - iw))]
  } else if ("wickets_in_hand" %in% nms) {
    dt[, wickets_pre := pmax(0L, pmin(9L, 10L - as.integer(wickets_in_hand)))]
  } else {
    dt[, wickets_pre := 0L]
  }
  dt[, wickets_in_hand := 10L - wickets_pre]

  # Strictly pre-delivery score & pressure features
  if ("batting_score_pre" %in% nms) {
    dt[, batting_score_pre := pmax(0.0, as.numeric(batting_score_pre))]
  } else if ("total_runs" %in% nms) {
    rb <- if ("runs_batter" %in% names(dt)) ifelse(is.finite(dt$runs_batter), dt$runs_batter, 0.0) else rep(0.0, n)
    dt[, batting_score_pre := pmax(0.0, as.numeric(total_runs) - (rb + runs_extras))]
  } else {
    dt[, batting_score_pre := 0.0]
  }

  if ("bowling_score_pre" %in% nms) {
    dt[, bowling_score_pre := pmax(0.0, as.numeric(bowling_score_pre))]
  } else if ("bowling_score" %in% nms) {
    dt[, bowling_score_pre := pmax(0.0, as.numeric(bowling_score))]
  } else if ("target_runs" %in% nms) {
    dt[, bowling_score_pre := data.table::fifelse(innings == 2L & is.finite(target_runs),
                                                  pmax(0.0, as.numeric(target_runs) - 1.0), 0.0)]
  } else if ("runs_difference" %in% nms) {
    dt[, bowling_score_pre := pmax(0.0, batting_score_pre - as.numeric(runs_difference))]
  } else {
    dt[, bowling_score_pre := 0.0]
  }

  if (!("runs_difference" %in% nms)) {
    dt[, runs_difference := batting_score_pre - bowling_score_pre]
  } else {
    dt[, runs_difference := as.numeric(runs_difference)]
  }

  if (format == "test") {
    dt[, ball_age := as.integer(pmax(0L, over) %% 80L)]
    dt[, balls_bowled_pre := pmax(0L, over * 6L + pmin(ball, 6L) - 1L)]
    if ("match_overs_elapsed" %in% nms) {
      dt[, match_overs_elapsed := pmax(0.0, as.numeric(match_overs_elapsed))]
    } else if ("cum_overs_pre" %in% nms) {
      dt[, match_overs_elapsed := pmax(0.0, as.numeric(cum_overs_pre))]
    } else if ("completed_overs_pre" %in% nms) {
      dt[, match_overs_elapsed := pmax(0.0, as.numeric(completed_overs_pre) + over + (pmin(ball, 6L) - 1L) / 6.0)]
    } else {
      dt[, match_overs_elapsed := pmax(0.0, (pmax(1L, innings) - 1L) * 85.0 + over + (pmin(ball, 6L) - 1L) / 6.0)]
    }
    dt[, approx_day := pmin(5.0, floor(match_overs_elapsed / 90.0) + 1.0)]
    dt[, overs_left := pmax(1.0 / 6.0, 450.0 - match_overs_elapsed)]
    if (!("target_runs" %in% nms)) {
      dt[, target_runs := data.table::fifelse(
        innings == 4L & is.finite(runs_difference) & runs_difference < 0,
        batting_score_pre - runs_difference + 1.0,
        NA_real_
      )]
    } else {
      dt[, target_runs := as.numeric(target_runs)]
    }
    dt[, rrr_pressure := data.table::fifelse(
      innings == 4L & is.finite(target_runs),
      pmin(18.0, pmax(0.0, (target_runs - batting_score_pre) / overs_left)),
      0.0
    )]
    dt[, crr_pre := data.table::fifelse(
      balls_bowled_pre > 0L,
      pmin(15.0, batting_score_pre / (balls_bowled_pre / 6.0)),
      0.0
    )]
    dt[, `:=`(
      phase = data.table::fifelse(
        ball_age <= cfg$pp_max, "new_ball",
        data.table::fifelse(ball_age <= cfg$mid_max, "middle", "old_ball")
      ),
      phase_new_ball  = as.integer(ball_age <= cfg$pp_max),
      phase_middle    = as.integer(ball_age > cfg$pp_max & ball_age <= cfg$mid_max),
      phase_old_ball  = as.integer(ball_age > cfg$mid_max),
      phase_powerplay = as.integer(ball_age <= cfg$pp_max),
      phase_death     = as.integer(ball_age > cfg$mid_max),
      phase_id        = data.table::fifelse(ball_age <= cfg$pp_max, 1L,
                        data.table::fifelse(ball_age <= cfg$mid_max, 2L, 3L))
    )]
  } else {
    dt[, balls_bowled_pre := pmin(cfg$max_balls - 1L, pmax(0L, over * 6L + pmin(ball, 6L) - 1L))]
    dt[, overs_left       := pmax(1.0 / 6.0, (cfg$max_balls - balls_bowled_pre) / 6.0)]
    dt[, target_runs      := data.table::fifelse(innings == 2L & bowling_score_pre > 0, bowling_score_pre + 1.0, NA_real_)]
    dt[, rrr_pressure     := data.table::fifelse(
      innings == 2L & is.finite(target_runs),
      pmin(36.0, pmax(0.0, (target_runs - batting_score_pre) / overs_left)),
      0.0
    )]
    dt[, crr_pre := data.table::fifelse(
      balls_bowled_pre > 0L,
      pmin(24.0, batting_score_pre / (balls_bowled_pre / 6.0)),
      0.0
    )]

    # Match phase (matches compute_phase_xi_raa() boundaries exactly)
    dt[, `:=`(
      phase = data.table::fifelse(
        over <= cfg$pp_max, "powerplay",
        data.table::fifelse(over <= cfg$mid_max, "middle", "death")
      ),
      phase_powerplay = as.integer(over <= cfg$pp_max),
      phase_middle    = as.integer(over > cfg$pp_max & over <= cfg$mid_max),
      phase_death     = as.integer(over > cfg$mid_max),
      phase_id        = data.table::fifelse(over <= cfg$pp_max, 1L,
                        data.table::fifelse(over <= cfg$mid_max, 2L, 3L))
    )]
  }

  # Context flags
  dt[, gender_male := if ("gender" %in% nms) as.integer(tolower(as.character(gender)) != "female") else 1L]
  dt[, is_club     := if ("team_type" %in% nms) as.integer(tolower(as.character(team_type)) == "club") else 0L]
  dt[, is_knockout := if ("is_knockout" %in% nms) as.integer(ifelse(is.na(is_knockout), 0L, as.integer(is_knockout))) else 0L]
  dt[, event_tier  := if ("event_tier" %in% nms) as.numeric(ifelse(is.finite(as.numeric(event_tier)), as.numeric(event_tier), 3.0)) else 3.0]
  dt[, is_free_hit_int := if (format == "test") {
    0L
  } else if ("is_free_hit" %in% nms) {
    fh_raw <- ifelse(is.na(is_free_hit), FALSE, as.logical(is_free_hit))
    if ("match_date" %in% nms) {
      fh_raw <- fh_raw & !is.na(match_date) & (match_date >= .FREE_HIT_LAW_START_DATE)
    }
    as.integer(fh_raw)
  } else {
    0L
  }]

  # Causal venue/league par features (neutral fallback if absent)
  if (!("league_avg_runs" %in% nms)) {
    dt[, league_avg_runs := cfg$default_runs]
  } else {
    dt[, league_avg_runs := ifelse(is.finite(as.numeric(league_avg_runs)), as.numeric(league_avg_runs), cfg$default_runs)]
  }
  if (!("league_avg_wicket" %in% nms)) {
    dt[, league_avg_wicket := cfg$default_wkt]
  } else {
    dt[, league_avg_wicket := ifelse(is.finite(as.numeric(league_avg_wicket)), as.numeric(league_avg_wicket), cfg$default_wkt)]
  }

  # Strictly pre-delivery batter-in-innings score, balls faced, and milestone state flags
  # (used ONLY in white-ball Track B; Track A remains 100% player-blind).
  has_br <- "batter_runs_before_ball" %in% nms
  has_bb <- "batter_balls_before_ball" %in% nms
  if (has_br) {
    dt[, batter_runs_before_ball := ifelse(is.finite(as.numeric(batter_runs_before_ball)),
                                           pmax(0.0, as.numeric(batter_runs_before_ball)), 0.0)]
  }
  if (has_bb) {
    dt[, batter_balls_before_ball := ifelse(is.finite(as.numeric(batter_balls_before_ball)),
                                            pmax(0.0, as.numeric(batter_balls_before_ball)), 0.0)]
  }
  if (!has_br || !has_bb) {
    if (all(c("match_id", "batter_id") %in% nms) && ("runs_batter" %in% names(dt))) {
      dt[, .orig_row := seq_len(n)]
      ord_cols <- c("match_id", "innings", "over", "ball",
                    if ("delivery_id" %in% nms) "delivery_id" else ".orig_row")
      data.table::setorderv(dt, ord_cols)
      dt[, .rb_tmp := ifelse(is.finite(as.numeric(runs_batter)), pmax(0.0, as.numeric(runs_batter)), 0.0)]
      dt[, .bf_tmp := if ("wides" %in% nms) as.numeric(is.na(wides) | as.numeric(wides) == 0) else 1.0]
      if (!has_br) {
        dt[, batter_runs_before_ball := cumsum(.rb_tmp) - .rb_tmp, by = .(match_id, innings, batter_id)]
      }
      if (!has_bb) {
        dt[, batter_balls_before_ball := cumsum(.bf_tmp) - .bf_tmp, by = .(match_id, innings, batter_id)]
      }
      dt[, c(".rb_tmp", ".bf_tmp") := NULL]
      data.table::setorder(dt, .orig_row)
      dt[, .orig_row := NULL]
    } else {
      if (!has_br) dt[, batter_runs_before_ball := 0.0]
      if (!has_bb) dt[, batter_balls_before_ball := 0.0]
    }
  }
  dt[, `:=`(
    is_45_49   = as.numeric(batter_runs_before_ball >= 45.0 & batter_runs_before_ball <= 49.0),
    is_50_59   = as.numeric(batter_runs_before_ball >= 50.0 & batter_runs_before_ball <= 59.0),
    is_90_99   = as.numeric(batter_runs_before_ball >= 90.0 & batter_runs_before_ball <= 99.0),
    is_100_109 = as.numeric(batter_runs_before_ball >= 100.0 & batter_runs_before_ball <= 109.0)
  )]

  dt[]
}


#' Compute Strictly Causal Pre-Match Ball-Level Player, Phase & Pace/Spin Skills
#'
#' Builds the strictly pre-match (`< match_date`) skill features required by
#' Track B (`xruns_full`, `xwkt_full`) from OOF Track A expectations
#' (`xruns_geo`, `xwkt_geo`). Guarantees zero same-match or future leakage:
#' \enumerate{
#'   \item **Causal Bowler Pace-vs-Spin Classification:** Runs
#'     [infer_bowler_spin_prob()] strictly on cumulative prior deliveries
#'     (`< match_date`).
#'   \item **Tier-Conditioned Cold-Start Debutant Prior:** Computes expanding
#'     prior residuals per `(gender_male, is_club, event_tier)` shrunk toward 0.
#'   \item **Two-Horizon Exponentially-Decayed Batter & Bowler Skills:**
#'     Combines structural (`half_life_slow = 730d`) and form
#'     (`half_life_fast = 365d`) decayed residuals with Empirical-Bayes shrinkage
#'     toward the cold-start prior.
#'   \item **Hierarchical Phase & Pace-vs-Spin Matchup Skills:** Shrinks each
#'     player's Powerplay / Middle / Death and vs-Pace / vs-Spin splits toward
#'     that player's own overall causal skill.
#' }
#'
#' @param deliveries Prepared delivery `data.table` from
#'   [prepare_ball_dual_track_features()] containing `match_date`, `batter_id`,
#'   `bowler_id`, `phase`, `runs_batter`, `is_wicket`, `gender_male`, `is_club`,
#'   `event_tier`, and optionally `wicket_kind`, `noballs`, `wides`.
#' @param xruns_geo Numeric vector of strictly player-blind Track A expected
#'   runs (OOF for training rows).
#' @param xwkt_geo Numeric vector of strictly player-blind Track A expected
#'   wicket probabilities (OOF for training rows).
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param half_life_slow Structural decay half-life in days (`NULL` resolves to
#'   `730` for T20/ODI and `1095` for Test).
#' @param half_life_fast Recent-form decay half-life in days (`NULL` resolves to
#'   `365` for T20/ODI and `540` for Test).
#' @param k_phase Hierarchical shrinkage pseudo-balls for phase splits (`NULL`
#'   resolves to `100` for T20/ODI and `150` for Test).
#' @param k_kind Hierarchical shrinkage pseudo-balls for pace/spin splits
#'   (`NULL` resolves to `100` for T20/ODI and `150` for Test).
#' @param k_prior Shrinkage pseudo-balls for tier cold-start prior (default `5000`).
#' @param history_deliveries Optional separate historical deliveries `data.table`
#'   (with `xruns_geo` & `xwkt_geo`) to accumulate state from when scoring a
#'   separate target `deliveries` frame. When `NULL`, state is built causally
#'   from `deliveries` itself (strictly `< match_date`).
#' @return A `data.table` aligned row-for-row with `deliveries` containing all
#'   Track B causal skill columns.
#' @export
compute_causal_ball_skill_state <- function(deliveries,
                                            xruns_geo,
                                            xwkt_geo,
                                            format = c("t20", "odi", "test"),
                                            half_life_slow = NULL,
                                            half_life_fast = NULL,
                                            k_phase = NULL,
                                            k_kind = NULL,
                                            k_prior = 5000.0,
                                            history_deliveries = NULL) {
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))
  cfg <- .dt_format_defaults(format)
  if (is.null(half_life_slow)) half_life_slow <- cfg$half_life_slow
  if (is.null(half_life_fast)) half_life_fast <- cfg$half_life_fast
  if (is.null(k_phase))        k_phase        <- cfg$k_phase
  if (is.null(k_kind))         k_kind         <- cfg$k_kind

  q_dt <- data.table::copy(data.table::as.data.table(deliveries))
  n_q <- nrow(q_dt)
  if (n_q == 0L) return(data.table::data.table())
  q_dt[, .row_id := seq_len(n_q)]
  q_dt[, `:=`(
    match_date = as.Date(match_date),
    batter_id  = as.character(batter_id),
    bowler_id  = as.character(bowler_id),
    phase      = as.character(phase)
  )]

  if (is.null(history_deliveries)) {
    h_dt <- data.table::copy(q_dt)
    h_dt[, `:=`(
      xruns_geo = as.numeric(xruns_geo),
      xwkt_geo  = .dt_clip_prob(xwkt_geo)
    )]
  } else {
    h_dt <- data.table::copy(data.table::as.data.table(history_deliveries))
    h_dt[, `:=`(
      match_date = as.Date(match_date),
      batter_id  = as.character(batter_id),
      bowler_id  = as.character(bowler_id),
      phase      = as.character(phase)
    )]
  }

  # Only rows with finite OOF Track A expectations and actual outcomes feed history
  h_dt <- h_dt[is.finite(xruns_geo) & is.finite(xwkt_geo) &
                 is.finite(runs_batter) & is.finite(is_wicket)]
  h_dt[, `:=`(
    raa_runs = as.numeric(runs_batter) - as.numeric(xruns_geo),
    waa_wkt  = as.numeric(xwkt_geo) - as.numeric(is_wicket)
  )]

  # ---- 1. Strictly Causal (< match_date) Bowler Pace-vs-Spin Classification ----
  open_lim <- if (format == "t20") 1L else if (format == "odi") 5L else 15L
  mid_lo   <- if (format == "t20") 6L else if (format == "odi") 11L else 20L
  mid_hi   <- if (format == "t20") 14L else if (format == "odi") 39L else 79L

  has_wk <- "wicket_kind" %in% names(h_dt)
  has_nb <- "noballs" %in% names(h_dt)
  has_wd <- "wides" %in% names(h_dt)

  bwl_sig_day <- h_dt[!is.na(bowler_id), .(
    balls = .N,
    wickets = sum(is_wicket),
    stumpings = if (has_wk) sum(tolower(as.character(wicket_kind)) == "stumped", na.rm = TRUE) else 0L,
    open_over_balls = if (format == "test") sum((over %% 80L) <= open_lim) else sum(over <= open_lim),
    mid_over_balls  = if (format == "test") sum((over %% 80L) >= mid_lo & (over %% 80L) <= mid_hi) else sum(over >= mid_lo & over <= mid_hi),
    noballs = if (has_nb) sum(noballs > 0, na.rm = TRUE) else 0L,
    wides   = if (has_wd) sum(wides > 0, na.rm = TRUE) else 0L
  ), by = .(bowler_id, match_date)]

  data.table::setorderv(bwl_sig_day, c("bowler_id", "match_date"))
  bwl_sig_day[, `:=`(
    cum_balls = cumsum(as.numeric(balls)),
    cum_wk    = cumsum(as.numeric(wickets)),
    cum_st    = cumsum(as.numeric(stumpings)),
    cum_open  = cumsum(as.numeric(open_over_balls)),
    cum_mid   = cumsum(as.numeric(mid_over_balls)),
    cum_nb    = cumsum(as.numeric(noballs)),
    cum_wd    = cumsum(as.numeric(wides))
  ), by = bowler_id]

  if (nrow(bwl_sig_day) > 0L) {
    sp_res <- infer_bowler_spin_prob(
      bwl_sig_day[, .(
        bowler_id = bowler_id,
        balls = cum_balls,
        wickets = cum_wk,
        stumpings = cum_st,
        open_over_balls = cum_open,
        mid_over_balls = cum_mid,
        noballs = cum_nb,
        wides = cum_wd
      )],
      min_balls = 30L
    )
    bwl_sig_day[, `:=`(
      bowler_spin_prob = sp_res$spin_prob,
      bowler_kind      = sp_res$inferred_style
    )]
  } else {
    bwl_sig_day[, `:=`(bowler_spin_prob = numeric(0L), bowler_kind = character(0L))]
  }

  bwl_sp_state <- bwl_sig_day[, .(bowler_id, match_date, bowler_spin_prob, bowler_kind)]
  data.table::setkeyv(bwl_sp_state, c("bowler_id", "match_date"))

  # Join strictly pre-match bowler_spin_prob onto BOTH history (for causal batter-vs-kind!) and query
  attach_spin <- function(target_dt) {
    ub <- unique(target_dt[, .(bowler_id, match_date)])
    ub[, join_date := match_date - 1L]
    jb <- bwl_sp_state[ub, roll = TRUE, on = .(bowler_id, match_date = join_date)]
    jb[, match_date := ub$match_date]
    jb[is.na(bowler_spin_prob), `:=`(bowler_spin_prob = stats::plogis(-0.50), bowler_kind = "pace")]
    jb[, .(bowler_id, match_date, bowler_spin_prob, bowler_kind)]
  }

  h_sp <- attach_spin(h_dt)
  h_dt <- merge(h_dt, h_sp, by = c("bowler_id", "match_date"), all.x = TRUE, sort = FALSE)
  h_dt[is.na(bowler_spin_prob), `:=`(bowler_spin_prob = stats::plogis(-0.50), bowler_kind = "pace")]

  q_sp <- attach_spin(q_dt)
  q_dt <- merge(q_dt, q_sp, by = c("bowler_id", "match_date"), all.x = TRUE, sort = FALSE)
  q_dt[is.na(bowler_spin_prob), `:=`(bowler_spin_prob = stats::plogis(-0.50), bowler_kind = "pace")]

  # ---- 2. Strictly Causal Cold-Start Debutant Prior by (gender, is_club, event_tier) ----
  pr_day <- h_dt[, .(
    balls = .N,
    sum_r = sum(raa_runs),
    sum_w = sum(waa_wkt)
  ), by = .(gender_male, is_club, event_tier, match_date)]
  data.table::setorderv(pr_day, c("gender_male", "is_club", "event_tier", "match_date"))
  pr_day[, `:=`(
    cum_balls = cumsum(as.numeric(balls)),
    cum_r     = cumsum(as.numeric(sum_r)),
    cum_w     = cumsum(as.numeric(sum_w))
  ), by = .(gender_male, is_club, event_tier)]
  pr_day[, `:=`(
    cold_prior_runs = cum_r / (cum_balls + k_prior),
    cold_prior_wkt  = cum_w / (cum_balls + k_prior)
  )]
  pr_state <- pr_day[, .(gender_male, is_club, event_tier, match_date, cold_prior_runs, cold_prior_wkt)]
  data.table::setkeyv(pr_state, c("gender_male", "is_club", "event_tier", "match_date"))

  uq_pr <- unique(q_dt[, .(gender_male, is_club, event_tier, match_date)])
  uq_pr[, join_date := match_date - 1L]
  jq_pr <- pr_state[uq_pr, roll = TRUE, on = .(gender_male, is_club, event_tier, match_date = join_date)]
  jq_pr[, match_date := uq_pr$match_date]
  jq_pr[is.na(cold_prior_runs), `:=`(cold_prior_runs = 0.0, cold_prior_wkt = 0.0)]
  q_dt <- merge(q_dt, jq_pr[, .(gender_male, is_club, event_tier, match_date, cold_prior_runs, cold_prior_wkt)],
                by = c("gender_male", "is_club", "event_tier", "match_date"), all.x = TRUE, sort = FALSE)

  # ---- 3. Two-Horizon Causal Batter & Bowler Overall Skills ----
  bat_day <- h_dt[!is.na(batter_id), .(
    balls = .N, sum_r = sum(raa_runs), sum_w = sum(waa_wkt)
  ), by = .(batter_id, match_date)]
  bwl_day <- h_dt[!is.na(bowler_id), .(
    balls = .N, sum_r = sum(raa_runs), sum_w = sum(-waa_wkt)
  ), by = .(bowler_id, match_date)]

  bat_slow_st <- .causal_daily_decayed_state(bat_day, "batter_id", half_life_slow)
  bat_fast_st <- .causal_daily_decayed_state(bat_day, "batter_id", half_life_fast)
  bwl_slow_st <- .causal_daily_decayed_state(bwl_day, "bowler_id", half_life_slow)
  bwl_fast_st <- .causal_daily_decayed_state(bwl_day, "bowler_id", half_life_fast)

  uq_bat <- unique(q_dt[, .(batter_id, match_date)])
  j_bat_s <- .roll_decayed_lookup(bat_slow_st, uq_bat, "batter_id", half_life_slow)
  j_bat_f <- .roll_decayed_lookup(bat_fast_st, uq_bat, "batter_id", half_life_fast)
  bat_ov <- data.table::data.table(
    batter_id      = j_bat_s$batter_id,
    match_date     = j_bat_s$match_date,
    bat_eff_balls  = j_bat_s$eff_n,
    bat_eff_r      = j_bat_s$eff_r,
    bat_eff_w      = j_bat_s$eff_w,
    bat_fast_n     = j_bat_f$eff_n,
    bat_fast_r     = j_bat_f$eff_r
  )

  uq_bwl <- unique(q_dt[, .(bowler_id, match_date)])
  j_bwl_s <- .roll_decayed_lookup(bwl_slow_st, uq_bwl, "bowler_id", half_life_slow)
  j_bwl_f <- .roll_decayed_lookup(bwl_fast_st, uq_bwl, "bowler_id", half_life_fast)
  bwl_ov <- data.table::data.table(
    bowler_id      = j_bwl_s$bowler_id,
    match_date     = j_bwl_s$match_date,
    bwl_eff_balls  = j_bwl_s$eff_n,
    bwl_eff_r      = j_bwl_s$eff_r,
    bwl_eff_w      = j_bwl_s$eff_w,
    bwl_fast_n     = j_bwl_f$eff_n,
    bwl_fast_r     = j_bwl_f$eff_r
  )

  q_dt <- merge(q_dt, bat_ov, by = c("batter_id", "match_date"), all.x = TRUE, sort = FALSE)
  q_dt <- merge(q_dt, bwl_ov, by = c("bowler_id", "match_date"), all.x = TRUE, sort = FALSE)

  q_dt[, `:=`(
    bat_runs_skill = (bat_eff_r + cfg$k_bat_runs * cold_prior_runs) / (bat_eff_balls + cfg$k_bat_runs),
    bat_wkt_skill  = (bat_eff_w + cfg$k_bat_wkt  * cold_prior_wkt)  / (bat_eff_balls + cfg$k_bat_wkt),
    bwl_runs_skill = (bwl_eff_r + cfg$k_bwl_runs * cold_prior_runs) / (bwl_eff_balls + cfg$k_bwl_runs),
    bwl_wkt_skill  = (bwl_eff_w - cfg$k_bwl_wkt  * cold_prior_wkt)  / (bwl_eff_balls + cfg$k_bwl_wkt)
  )]
  # Form skill shrunk hierarchically toward structural skill
  q_dt[, `:=`(
    bat_form_runs = (bat_fast_r + 120.0 * bat_runs_skill) / (bat_fast_n + 120.0),
    bwl_form_runs = (bwl_fast_r + 120.0 * bwl_runs_skill) / (bwl_fast_n + 120.0)
  )]

  # ---- 4. Strictly Causal Phase-Specific (PP / Middle / Death) Hierarchical Skills ----
  bat_ph_day <- h_dt[!is.na(batter_id), .(
    balls = .N, sum_r = sum(raa_runs), sum_w = sum(waa_wkt)
  ), by = .(batter_id, phase, match_date)]
  bwl_ph_day <- h_dt[!is.na(bowler_id), .(
    balls = .N, sum_r = sum(raa_runs), sum_w = sum(-waa_wkt)
  ), by = .(bowler_id, phase, match_date)]

  bat_ph_st <- .causal_daily_decayed_state(bat_ph_day, c("batter_id", "phase"), half_life_slow)
  bwl_ph_st <- .causal_daily_decayed_state(bwl_ph_day, c("bowler_id", "phase"), half_life_slow)

  uq_bat_ph <- unique(q_dt[, .(batter_id, phase, match_date)])
  j_bat_ph  <- .roll_decayed_lookup(bat_ph_st, uq_bat_ph, c("batter_id", "phase"), half_life_slow)
  uq_bwl_ph <- unique(q_dt[, .(bowler_id, phase, match_date)])
  j_bwl_ph  <- .roll_decayed_lookup(bwl_ph_st, uq_bwl_ph, c("bowler_id", "phase"), half_life_slow)

  q_dt <- merge(q_dt, j_bat_ph[, .(batter_id, phase, match_date, bp_n = eff_n, bp_r = eff_r, bp_w = eff_w)],
                by = c("batter_id", "phase", "match_date"), all.x = TRUE, sort = FALSE)
  q_dt <- merge(q_dt, j_bwl_ph[, .(bowler_id, phase, match_date, wp_n = eff_n, wp_r = eff_r, wp_w = eff_w)],
                by = c("bowler_id", "phase", "match_date"), all.x = TRUE, sort = FALSE)

  q_dt[, `:=`(
    bat_phase_runs_skill = (bp_r + k_phase * bat_runs_skill) / (bp_n + k_phase),
    bat_phase_wkt_skill  = (bp_w + k_phase * bat_wkt_skill)  / (bp_n + k_phase),
    bwl_phase_runs_skill = (wp_r + k_phase * bwl_runs_skill) / (wp_n + k_phase),
    bwl_phase_wkt_skill  = (wp_w + k_phase * bwl_wkt_skill)  / (wp_n + k_phase)
  )]

  # ---- 5. Strictly Causal Pace-vs-Spin Matchup Hierarchical Skills ----
  bat_kd_day <- h_dt[!is.na(batter_id), .(
    balls = .N, sum_r = sum(raa_runs), sum_w = sum(waa_wkt)
  ), by = .(batter_id, bowler_kind, match_date)]
  bat_kd_st <- .causal_daily_decayed_state(bat_kd_day, c("batter_id", "bowler_kind"), half_life_slow)

  # Look up BOTH vs-pace and vs-spin for every (batter_id, match_date)
  uq_bp <- unique(q_dt[, .(batter_id, match_date)])
  uq_bp_pace <- data.table::copy(uq_bp)[, bowler_kind := "pace"]
  uq_bp_spin <- data.table::copy(uq_bp)[, bowler_kind := "spin"]
  j_pace <- .roll_decayed_lookup(bat_kd_st, uq_bp_pace, c("batter_id", "bowler_kind"), half_life_slow)
  j_spin <- .roll_decayed_lookup(bat_kd_st, uq_bp_spin, c("batter_id", "bowler_kind"), half_life_slow)

  bat_kd_lu <- data.table::data.table(
    batter_id  = j_pace$batter_id,
    match_date = j_pace$match_date,
    pace_n = j_pace$eff_n, pace_r = j_pace$eff_r, pace_w = j_pace$eff_w,
    spin_n = j_spin$eff_n, spin_r = j_spin$eff_r, spin_w = j_spin$eff_w
  )
  q_dt <- merge(q_dt, bat_kd_lu, by = c("batter_id", "match_date"), all.x = TRUE, sort = FALSE)

  q_dt[, `:=`(
    bat_vs_pace_runs = (pace_r + k_kind * bat_runs_skill) / (pace_n + k_kind),
    bat_vs_spin_runs = (spin_r + k_kind * bat_runs_skill) / (spin_n + k_kind),
    bat_vs_pace_wkt  = (pace_w + k_kind * bat_wkt_skill)  / (pace_n + k_kind),
    bat_vs_spin_wkt  = (spin_w + k_kind * bat_wkt_skill)  / (spin_n + k_kind)
  )]
  q_dt[, `:=`(
    bat_vs_kind_runs_skill = data.table::fifelse(bowler_kind == "spin", bat_vs_spin_runs, bat_vs_pace_runs),
    bat_vs_kind_wkt_skill  = data.table::fifelse(bowler_kind == "spin", bat_vs_spin_wkt, bat_vs_pace_wkt),
    bat_spin_matchup_runs  = bowler_spin_prob * bat_vs_spin_runs + (1.0 - bowler_spin_prob) * bat_vs_pace_runs
  )]

  # ---- 6. Matchup Composites & Epistemic Certainty ----
  q_dt[, `:=`(
    matchup_runs_add  = bat_phase_runs_skill + bwl_phase_runs_skill,
    matchup_runs_kind = bat_spin_matchup_runs + bwl_phase_runs_skill,
    matchup_wkt_add   = bwl_phase_wkt_skill - bat_phase_wkt_skill,
    bat_log_balls     = log1p(pmax(0.0, bat_eff_balls)),
    bwl_log_balls     = log1p(pmax(0.0, bwl_eff_balls)),
    bat_shrink_w      = bat_eff_balls / (bat_eff_balls + cfg$k_bat_runs),
    bwl_shrink_w      = bwl_eff_balls / (bwl_eff_balls + cfg$k_bwl_runs)
  )]

  # Ensure white-ball milestone state columns exist if caller bypassed prepare_ball_dual_track_features()
  if (format != "test") {
    for (mc in .DUAL_TRACK_B_MILESTONE_COLS) {
      if (!(mc %in% names(q_dt))) q_dt[, (mc) := 0.0]
    }
  }

  data.table::setorder(q_dt, .row_id)
  keep_cols <- c(.dt_track_b_cols(format), "bowler_kind", "bat_eff_balls", "bwl_eff_balls")
  keep_cols <- unique(intersect(keep_cols, names(q_dt)))
  q_dt[, ..keep_cols][]
}


#' Fit Dual-Track Cricket Ball-Outcome Model (Track A + Anchored Track B)
#'
#' Trains Track A (`xruns_geo`, `xwkt_geo`) strictly on player-blind context
#' features, generates chronological expanding-year out-of-fold (OOF) Track A
#' predictions inside `train_dt` (preventing any in-sample residual leakage),
#' builds strictly causal pre-match batter/bowler/phase/pace-spin skills, and
#' trains Track B (`xruns_full`, `xwkt_full`) anchored via `base_margin` on
#' OOF Track A.
#'
#' @param train_dt Prepared `data.table` from [prepare_ball_dual_track_features()].
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param oof_start_year First calendar year included in chronological OOF Track B
#'   training (default `2016L`; earlier years serve as Track A warm-up & causal
#'   player skill history). Automatically adapts for small synthetic datasets.
#' @param nrounds_a Boosting rounds for Track A heads (default `220L`).
#' @param nrounds_b Boosting rounds for Track B anchored heads (default `180L`).
#' @param nthread Number of CPU threads for XGBoost (default `4L`).
#' @param seed Random seed (default `42L`).
#' @return An object of class `"ball_outcome_dual_track"`.
#' @export
fit_ball_outcome_dual_track <- function(train_dt,
                                        format = c("t20", "odi", "test"),
                                        oof_start_year = 2016L,
                                        nrounds_a = 220L,
                                        nrounds_b = 180L,
                                        nthread = 4L,
                                        seed = 42L) {
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    cli::cli_abort("Package {.pkg xgboost} is required for fit_ball_outcome_dual_track().")
  }
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))
  dt <- prepare_ball_dual_track_features(train_dt, format = format)
  dt <- dt[is.finite(runs_batter) & is.finite(is_wicket)]
  if (nrow(dt) < 100L) {
    cli::cli_abort("Need at least 100 deliveries to fit ball_outcome_dual_track.")
  }

  track_a_cols <- .dt_track_a_cols(format)
  track_b_cols <- .dt_track_b_cols(format)

  xa_all <- as.matrix(dt[, track_a_cols, with = FALSE])
  storage.mode(xa_all) <- "double"
  y_runs <- as.numeric(dt$runs_batter)
  y_wkt  <- as.numeric(dt$is_wicket)

  mcw_a <- max(10, min(150, floor(nrow(dt) / 500)))
  mcw_wkt_a <- .dt_hessian_mcw_wkt(mcw_a, y_wkt)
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

  # 1. Strictly Chronological Expanding-Year OOF Predictions for Track A
  yrs <- sort(unique(dt$match_year))
  oof_xr <- rep(NA_real_, nrow(dt))
  oof_xw <- rep(NA_real_, nrow(dt))

  if (length(yrs) >= 3L && sum(dt$match_year < oof_start_year) >= 500L) {
    # Expanding chronological folds per year >= oof_start_year
    eval_yrs <- yrs[yrs >= oof_start_year]
    # Also score warm-up years via 2-fold chronological/match-grouped split so early skills have OOF residuals
    warm_idx <- which(dt$match_year < oof_start_year)
    if (length(warm_idx) >= 200L) {
      um_w <- unique(dt$match_id[warm_idx])
      set.seed(seed)
      grp_w <- sample(rep(1:2, length.out = length(um_w)))
      for (g in 1:2) {
        m_va <- um_w[grp_w == g]
        iv <- warm_idx[dt$match_id[warm_idx] %in% m_va]
        it <- setdiff(warm_idx, iv)
        if (length(it) < 50L || length(iv) == 0L) next
        mr <- xgboost::xgb.train(params_ra, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_runs[it]),
                                 nrounds = max(60L, as.integer(nrounds_a * 0.6)), verbose = 0L)
        mw <- xgboost::xgb.train(params_wa, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_wkt[it]),
                                 nrounds = max(60L, as.integer(nrounds_a * 0.6)), verbose = 0L)
        oof_xr[iv] <- pmin(6.0, pmax(0.0, stats::predict(mr, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE]))))
        oof_xw[iv] <- .dt_clip_prob(stats::predict(mw, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE])))
      }
    }
    for (yr in eval_yrs) {
      it <- which(dt$match_year < yr)
      iv <- which(dt$match_year == yr)
      if (length(it) < 200L || length(iv) == 0L) next
      mr <- xgboost::xgb.train(params_ra, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_runs[it]),
                               nrounds = as.integer(nrounds_a), verbose = 0L)
      mw <- xgboost::xgb.train(params_wa, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_wkt[it]),
                               nrounds = as.integer(nrounds_a), verbose = 0L)
      oof_xr[iv] <- pmin(6.0, pmax(0.0, stats::predict(mr, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE]))))
      oof_xw[iv] <- .dt_clip_prob(stats::predict(mw, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE])))
    }
  } else {
    # Small/single-year fallback (e.g. unit tests): strictly match-grouped 3-fold OOF
    um <- unique(dt$match_id)
    set.seed(seed)
    k_f <- min(3L, length(um))
    if (k_f >= 2L) {
      grp <- sample(rep(seq_len(k_f), length.out = length(um)))
      for (g in seq_len(k_f)) {
        m_va <- um[grp == g]
        iv <- which(dt$match_id %in% m_va)
        it <- setdiff(seq_len(nrow(dt)), iv)
        if (length(it) < 20L || length(iv) == 0L) next
        mr <- xgboost::xgb.train(params_ra, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_runs[it]),
                                 nrounds = as.integer(nrounds_a), verbose = 0L)
        mw <- xgboost::xgb.train(params_wa, xgboost::xgb.DMatrix(xa_all[it, , drop = FALSE], label = y_wkt[it]),
                                 nrounds = as.integer(nrounds_a), verbose = 0L)
        oof_xr[iv] <- pmin(6.0, pmax(0.0, stats::predict(mr, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE]))))
        oof_xw[iv] <- .dt_clip_prob(stats::predict(mw, xgboost::xgb.DMatrix(xa_all[iv, , drop = FALSE])))
      }
    }
  }

  # 2. Fit Full Track A on all training rows (for scoring future test deliveries)
  runs_a <- xgboost::xgb.train(params_ra, xgboost::xgb.DMatrix(xa_all, label = y_runs),
                               nrounds = as.integer(nrounds_a), verbose = 0L)
  wkt_a  <- xgboost::xgb.train(params_wa, xgboost::xgb.DMatrix(xa_all, label = y_wkt),
                               nrounds = as.integer(nrounds_a), verbose = 0L)

  # Fill any remaining NA OOF rows (only possible on tiny synthetic data with 1 match)
  if (anyNA(oof_xr)) {
    oof_xr[is.na(oof_xr)] <- pmin(6.0, pmax(0.0, stats::predict(runs_a, xgboost::xgb.DMatrix(xa_all[is.na(oof_xr), , drop = FALSE]))))
  }
  if (anyNA(oof_xw)) {
    oof_xw[is.na(oof_xw)] <- .dt_clip_prob(stats::predict(wkt_a, xgboost::xgb.DMatrix(xa_all[is.na(oof_xw), , drop = FALSE])))
  }

  # 3. Compute Strictly Causal Pre-Match Skills Using OOF Track A Residuals
  sk_tr <- compute_causal_ball_skill_state(
    deliveries = dt,
    xruns_geo  = oof_xr,
    xwkt_geo   = oof_xw,
    format     = format
  )

  # 4. Fit Track B Anchored on OOF Track A via base_margin
  b_keep <- which(dt$match_year >= oof_start_year)
  if (length(b_keep) < 100L) b_keep <- seq_len(nrow(dt))

  xb_tr <- as.matrix(sk_tr[b_keep, track_b_cols, with = FALSE])
  storage.mode(xb_tr) <- "double"
  xb_tr[!is.finite(xb_tr)] <- 0.0

  dtr_rb <- xgboost::xgb.DMatrix(xb_tr, label = y_runs[b_keep])
  xgboost::setinfo(dtr_rb, "base_margin", as.numeric(oof_xr[b_keep]))

  dtr_wb <- xgboost::xgb.DMatrix(xb_tr, label = y_wkt[b_keep])
  xgboost::setinfo(dtr_wb, "base_margin", stats::qlogis(.dt_clip_prob(oof_xw[b_keep])))

  mcw_b <- max(20, min(300, floor(length(b_keep) / 500)))
  params_rb <- list(
    objective = "reg:squarederror", tree_method = "hist",
    max_depth = 4L, eta = 0.03, subsample = 0.8, colsample_bytree = 0.8,
    min_child_weight = mcw_b, lambda = 30.0, alpha = 2.0,
    nthread = as.integer(nthread), seed = as.integer(seed)
  )
  params_wb <- list(
    objective = "binary:logistic", tree_method = "hist",
    max_depth = 4L, eta = 0.03, subsample = 0.8, colsample_bytree = 0.8,
    min_child_weight = mcw_b, lambda = 30.0, alpha = 2.0,
    nthread = as.integer(nthread), seed = as.integer(seed)
  )

  runs_b <- xgboost::xgb.train(params_rb, dtr_rb, nrounds = as.integer(nrounds_b), verbose = 0L)
  wkt_b  <- xgboost::xgb.train(params_wb, dtr_wb, nrounds = as.integer(nrounds_b), verbose = 0L)

  structure(
    list(
      format        = format,
      runs_a        = runs_a,
      wkt_a         = wkt_a,
      runs_b        = runs_b,
      wkt_b         = wkt_b,
      track_a_cols  = track_a_cols,
      track_b_cols  = track_b_cols,
      n_train_a     = nrow(dt),
      n_train_b     = length(b_keep),
      mcw_runs_a    = mcw_a,
      mcw_wkt_a     = mcw_wkt_a,
      max_train_date = max(dt$match_date, na.rm = TRUE),
      oof_xruns_geo = oof_xr,
      oof_xwkt_geo  = oof_xw
    ),
    class = "ball_outcome_dual_track"
  )
}


#' Predict Dual-Track Ball Outcomes (`xruns_geo`/`xwkt_geo` & `xruns_full`/`xwkt_full`)
#'
#' Scores deliveries with both Track A (strictly player-blind context) and
#' Track B (anchored on Track A via `base_margin` plus strictly causal pre-match
#' batter/bowler/phase/pace-spin skills).
#'
#' @param object Fitted `"ball_outcome_dual_track"` object from
#'   [fit_ball_outcome_dual_track()].
#' @param newdata Data frame or `data.table` of deliveries to score.
#' @param skill_state Optional pre-computed `data.table` from
#'   [compute_causal_ball_skill_state()] aligned row-for-row with `newdata`.
#'   When `NULL`, neutral zero-skill fallback is used if `history_deliveries`
#'   is also `NULL`.
#' @param history_deliveries Optional historical deliveries `data.table` with
#'   `xruns_geo` and `xwkt_geo` used to compute strictly causal pre-match skills
#'   for `newdata` when `skill_state` is `NULL`.
#' @return A `data.table` aligned with `newdata` containing `xruns_geo`,
#'   `xwkt_geo`, `xruns_full`, `xwkt_full`, `phase`, and (when actuals are
#'   present) Track A residuals `raa_runs_geo`, `waa_wkt_geo`, and `raa_geo`.
#' @export
predict_ball_outcome_dual_track <- function(object,
                                            newdata,
                                            skill_state = NULL,
                                            history_deliveries = NULL) {
  if (!inherits(object, "ball_outcome_dual_track")) {
    cli::cli_abort("{.arg object} must be of class 'ball_outcome_dual_track'.")
  }
  cfg <- .dt_format_defaults(object$format)
  dt <- prepare_ball_dual_track_features(newdata, format = object$format)
  n <- nrow(dt)
  if (n == 0L) return(data.table::data.table())

  # Track A predictions (100% player-blind)
  xa <- as.matrix(dt[, object$track_a_cols, with = FALSE])
  storage.mode(xa) <- "double"
  dma <- xgboost::xgb.DMatrix(xa)
  xr_geo <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(object$runs_a, dma))))
  xw_geo <- .dt_clip_prob(stats::predict(object$wkt_a, dma))

  # Resolve causal Track B skill state
  if (is.null(skill_state)) {
    if (!is.null(history_deliveries)) {
      skill_state <- compute_causal_ball_skill_state(
        deliveries = dt,
        xruns_geo  = xr_geo,
        xwkt_geo   = xw_geo,
        format     = object$format,
        history_deliveries = history_deliveries
      )
    } else {
      # Neutral debutant fallback if caller passes no history or skill_state
      skill_state <- data.table::as.data.table(matrix(0.0, nrow = n, ncol = length(object$track_b_cols)))
      data.table::setnames(skill_state, object$track_b_cols)
      for (cc in intersect(c("phase_id", "innings", "wickets_in_hand", "overs_left",
                             "is_free_hit_int", "gender_male", "is_club", "ball_age",
                             .DUAL_TRACK_B_MILESTONE_COLS),
                           intersect(object$track_b_cols, names(dt)))) {
        skill_state[, (cc) := as.numeric(dt[[cc]])]
      }
      skill_state[, bowler_spin_prob := stats::plogis(-0.50)]
    }
  } else {
    # Defensively attach any Track B context/milestone columns missing from a caller-supplied skill_state
    miss_b <- setdiff(object$track_b_cols, names(skill_state))
    if (length(miss_b) > 0L) {
      skill_state <- data.table::copy(data.table::as.data.table(skill_state))
      for (cc in miss_b) {
        skill_state[, (cc) := if (cc %in% names(dt)) as.numeric(dt[[cc]]) else 0.0]
      }
    }
  }

  xb <- as.matrix(skill_state[, object$track_b_cols, with = FALSE])
  storage.mode(xb) <- "double"
  xb[!is.finite(xb)] <- 0.0

  dmb_r <- xgboost::xgb.DMatrix(xb)
  xgboost::setinfo(dmb_r, "base_margin", xr_geo)
  xr_full <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(object$runs_b, dmb_r))))

  dmb_w <- xgboost::xgb.DMatrix(xb)
  xgboost::setinfo(dmb_w, "base_margin", stats::qlogis(xw_geo))
  xw_full <- .dt_clip_prob(stats::predict(object$wkt_b, dmb_w))

  # Exact Track A free-hit counterfactuals on eligible white-ball no-balls (~0.4% of rows)
  # so build_cricket_impact_ratings() charges bowlers the exact causal Free-Hit EV jump.
  xr_fh_nb <- rep(NA_real_, n)
  xr_nm_nb <- rep(NA_real_, n)
  xw_fh_nb <- rep(NA_real_, n)
  xw_nm_nb <- rep(NA_real_, n)
  if (object$format %in% c("t20", "odi") &&
      ("is_free_hit_int" %in% object$track_a_cols) &&
      ("noballs" %in% names(dt))) {
    nb_v <- as.numeric(dt$noballs)
    w_nb <- which(is.finite(nb_v) & nb_v > 0 &
                    !is.na(dt$match_date) & dt$match_date >= .FREE_HIT_LAW_START_DATE)
    if (length(w_nb) > 0L) {
      xa_fh <- xa[w_nb, , drop = FALSE]
      xa_nm <- xa[w_nb, , drop = FALSE]
      xa_fh[, "is_free_hit_int"] <- 1.0
      xa_nm[, "is_free_hit_int"] <- 0.0
      dma_fh <- xgboost::xgb.DMatrix(xa_fh)
      dma_nm <- xgboost::xgb.DMatrix(xa_nm)
      xr_fh_nb[w_nb] <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(object$runs_a, dma_fh))))
      xr_nm_nb[w_nb] <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(object$runs_a, dma_nm))))
      xw_fh_nb[w_nb] <- .dt_clip_prob(stats::predict(object$wkt_a, dma_fh))
      xw_nm_nb[w_nb] <- .dt_clip_prob(stats::predict(object$wkt_a, dma_nm))
    }
  }

  out <- data.table::data.table(
    delivery_id = if ("delivery_id" %in% names(dt)) as.character(dt$delivery_id) else as.character(seq_len(n)),
    match_id    = if ("match_id" %in% names(dt)) as.character(dt$match_id) else rep(NA_character_, n),
    match_date  = dt$match_date,
    innings     = dt$innings,
    phase       = dt$phase,
    xruns_geo   = xr_geo,
    xwkt_geo    = xw_geo,
    xruns_full  = xr_full,
    xwkt_full   = xw_full,
    xruns_fh     = xr_fh_nb,
    xruns_normal = xr_nm_nb,
    xwkt_fh      = xw_fh_nb,
    xwkt_normal  = xw_nm_nb
  )

  if ("runs_batter" %in% names(dt) && "is_wicket" %in% names(dt)) {
    out[, `:=`(
      actual_runs  = as.numeric(dt$runs_batter),
      is_wicket    = as.integer(dt$is_wicket),
      raa_runs_geo = as.numeric(dt$runs_batter) - xr_geo,
      waa_wkt_geo  = xw_geo - as.integer(dt$is_wicket)
    )]
    out[, raa_geo := raa_runs_geo + cfg$lambda_wkt * waa_wkt_geo]
  }
  out[]
}


#' Evaluate Dual-Track Ball Outcomes Overall and by Phase (Match-Clustered CIs)
#'
#' Computes exact RMSE / MAE (runs) and LogLoss / Brier (wickets) plus mean
#' calibration for Track A (`geo`) vs Track B (`full`), overall and broken down
#' by Powerplay / Middle / Death, with match-clustered paired bootstrap 95% CIs.
#'
#' @param scored_dt `data.table` / `data.frame` containing `match_id`, `phase`,
#'   `actual_runs` (or `runs_batter`), `is_wicket`, `xruns_geo`, `xwkt_geo`,
#'   `xruns_full`, `xwkt_full`.
#' @param n_boot Integer number of match-clustered bootstrap replicates (default `400L`).
#' @param seed Random seed for bootstrap reproducibility (default `42L`).
#' @return A list with `overall` (1-row `data.table` with metrics + 95% CIs)
#'   and `by_phase` (`data.table` by Powerplay / Middle / Death).
#' @export
evaluate_ball_outcome_dual_track <- function(scored_dt, n_boot = 400L, seed = 42L) {
  dt <- data.table::as.data.table(scored_dt)
  yr <- if ("actual_runs" %in% names(dt)) as.numeric(dt$actual_runs) else as.numeric(dt$runs_batter)
  yw <- as.numeric(dt$is_wicket)
  ra <- as.numeric(dt$xruns_geo)
  rb <- as.numeric(dt$xruns_full)
  wa <- .dt_clip_prob(dt$xwkt_geo)
  wb <- .dt_clip_prob(dt$xwkt_full)

  calc_slice <- function(idx, label, do_boot = FALSE, boot_seed = seed) {
    yri <- yr[idx]; ywi <- yw[idx]
    rai <- ra[idx]; rbi <- rb[idx]
    wai <- wa[idx]; wbi <- wb[idx]
    ll_a <- -(ywi * log(wai) + (1.0 - ywi) * log(1.0 - wai))
    ll_b <- -(ywi * log(wbi) + (1.0 - ywi) * log(1.0 - wbi))
    br_a <- (ywi - wai)^2
    br_b <- (ywi - wbi)^2
    se_a <- (yri - rai)^2
    se_b <- (yri - rbi)^2
    res <- data.table::data.table(
      slice            = label,
      n_balls          = length(idx),
      n_matches        = data.table::uniqueN(dt$match_id[idx]),
      rmse_geo         = sqrt(mean(se_a)),
      rmse_full        = sqrt(mean(se_b)),
      delta_rmse       = sqrt(mean(se_b)) - sqrt(mean(se_a)),
      mae_geo          = mean(abs(yri - rai)),
      mae_full         = mean(abs(yri - rbi)),
      logloss_geo      = mean(ll_a),
      logloss_full     = mean(ll_b),
      delta_logloss    = mean(ll_b) - mean(ll_a),
      brier_geo        = mean(br_a),
      brier_full       = mean(br_b),
      delta_brier      = mean(br_b) - mean(br_a),
      mean_actual_runs = mean(yri),
      mean_xruns_geo   = mean(rai),
      mean_xruns_full  = mean(rbi),
      mean_actual_wkt  = mean(ywi),
      mean_xwkt_geo    = mean(wai),
      mean_xwkt_full   = mean(wbi)
    )
    if (do_boot && n_boot > 0L && "match_id" %in% names(dt) && res$n_matches >= 5L) {
      m_agg <- data.table::data.table(
        match_id = dt$match_id[idx],
        se_a = se_a, se_b = se_b, ll_a = ll_a, ll_b = ll_b, br_a = br_a, br_b = br_b
      )[, .(
        n = .N,
        sse_a = sum(se_a), sse_b = sum(se_b),
        sll_a = sum(ll_a), sll_b = sum(ll_b),
        sbr_a = sum(br_a), sbr_b = sum(br_b)
      ), by = match_id]
      nm <- nrow(m_agg)
      set.seed(boot_seed)
      d_rmse_b <- numeric(n_boot)
      d_ll_b   <- numeric(n_boot)
      d_br_b   <- numeric(n_boot)
      for (b in seq_len(n_boot)) {
        ii <- sample.int(nm, nm, replace = TRUE)
        tot_n <- sum(m_agg$n[ii])
        d_rmse_b[b] <- sqrt(sum(m_agg$sse_b[ii]) / tot_n) - sqrt(sum(m_agg$sse_a[ii]) / tot_n)
        d_ll_b[b]   <- (sum(m_agg$sll_b[ii]) - sum(m_agg$sll_a[ii])) / tot_n
        d_br_b[b]   <- (sum(m_agg$sbr_b[ii]) - sum(m_agg$sbr_a[ii])) / tot_n
      }
      res[, `:=`(
        delta_rmse_ci_lo    = unname(stats::quantile(d_rmse_b, 0.025)),
        delta_rmse_ci_hi    = unname(stats::quantile(d_rmse_b, 0.975)),
        delta_logloss_ci_lo = unname(stats::quantile(d_ll_b, 0.025)),
        delta_logloss_ci_hi = unname(stats::quantile(d_ll_b, 0.975)),
        delta_brier_ci_lo   = unname(stats::quantile(d_br_b, 0.025)),
        delta_brier_ci_hi   = unname(stats::quantile(d_br_b, 0.975))
      )]
    }
    res
  }

  overall <- calc_slice(seq_len(nrow(dt)), "ALL", do_boot = TRUE, boot_seed = seed)

  phases <- intersect(c("powerplay", "new_ball", "middle", "death", "old_ball"), unique(dt$phase))
  by_phase <- data.table::rbindlist(lapply(seq_along(phases), function(i) {
    ph <- phases[i]
    calc_slice(which(dt$phase == ph), ph, do_boot = TRUE, boot_seed = seed + i)
  }), fill = TRUE)

  by_innings <- if ("innings" %in% names(dt)) {
    inns <- sort(unique(dt$innings[is.finite(dt$innings)]))
    data.table::rbindlist(lapply(seq_along(inns), function(i) {
      inn_i <- inns[i]
      calc_slice(which(dt$innings == inn_i), paste0("innings_", inn_i), do_boot = TRUE, boot_seed = seed + 100L + i)
    }), fill = TRUE)
  } else {
    data.table::data.table()
  }

  list(overall = overall[], by_phase = by_phase[], by_innings = by_innings[])
}


#' Build Cricket Batting & Bowling Impact Ratings (Leaderboard & Chronological Trajectory)
#'
#' Aggregates strictly **Track A (`xruns_geo`, `xwkt_geo`)** residuals into:
#' \enumerate{
#'   \item `current`: Current leaderboard (`cricket_impact_ratings`) with
#'     EB-shrunk Batting RAA/100 balls + Wicket-Preservation + Total Batting
#'     Impact/100, Bowling RAA/100 balls + Wicket-Taking + Total Bowling
#'     Impact/100, Powerplay / Middle / Death splits, Pace / Spin splits,
#'     format (`T20`/`ODI`), gender, team/country, matches, and balls.
#'   \item `weekly`: Strictly causal month-end chronological trajectory
#'     (`cricket_impact_ratings_weekly`) for top active players using only
#'     deliveries `<= period_date`.
#' }
#'
#' @param scored_balls `data.table` / `data.frame` containing `match_id`,
#'   `match_date`, `batter_id`, `bowler_id`, `batting_team`, `bowling_team`,
#'   `gender`, `phase`, `actual_runs` (or `runs_batter`), `is_wicket`,
#'   `xruns_geo`, `xwkt_geo`, and optionally `bowler_kind`, `bowler_spin_prob`,
#'   `event_tier`.
#' @param player_meta Optional `data.frame` with `player_id`, `player_name`,
#'   `full_name`, `country`.
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param as_of_date Reference date for current recency-decayed snapshot
#'   (defaults to `max(match_date)`).
#' @param half_life_days Exponential recency half-life in days (`NULL` resolves
#'   to `730` for T20/ODI and `1095` for Test).
#' @param min_balls_rank Minimum raw balls faced/bowled to receive a qualified
#'   leaderboard rank (default `300L`).
#' @param weekly_start_date Earliest month-end date in `weekly` trajectory
#'   (default `"2018-01-01"`).
#' @param top_n_weekly Number of top batters and top bowlers per gender to
#'   include in `weekly` trajectory (default `120L`).
#' @param opponent_adjust Logical. When `TRUE`, applies gauge-centered exact
#'   sparse two-way batter x bowler fixed effects (`.fit_two_way_matrix_v3()`)
#'   per gender to adjust runs, wickets, and optional `bat_delta_wp` for the
#'   exact opponents faced, and adds `bat_opp_qual_100` / `bowl_opp_qual_100`
#'   columns. Default `FALSE` (preserves strict backward compatibility).
#' @param use_situational_lambda Logical. When `TRUE`, prices wicket value with
#'   state-dependent situational `lambda(state)` (via a supplied `lambda_sit`
#'   column or `fit_situational_lambda()`/`lookup_situational_lambda()` when
#'   innings state columns exist), fixing flat-lambda inflation on late-order
#'   wickets. Default `FALSE`.
#' @param opp_prior_balls Numeric. Ridge prior in balls for two-way opponent
#'   effect estimation when `opponent_adjust = TRUE` (default `60`).
#' @param charge_noball_penalty Logical. When `TRUE` (default) and `noballs` is
#'   present on `scored_balls`, charges the bowler `-noballs` on all no-balls
#'   and additionally charges the causal Free-Hit EV jump
#'   `-(xruns_fh - xruns_normal + lambda * (xwkt_normal - xwkt_fh))` on
#'   white-ball (`format %in% c("t20", "odi")`) no-balls on/after `2007-10-01`,
#'   closing the bowler no-ball evasion loop while keeping free-hit deliveries
#'   scored against free-hit expectations (zero unearned batter free-hit RAA).
#' @return A list with `current` and `weekly` `data.table`s (browser-safe types,
#'   zero NaN/Inf).
#' @export
build_cricket_impact_ratings <- function(scored_balls,
                                         player_meta = NULL,
                                         format = c("t20", "odi", "test"),
                                         as_of_date = NULL,
                                         half_life_days = NULL,
                                         min_balls_rank = 300L,
                                         weekly_start_date = "2018-01-01",
                                         top_n_weekly = 120L,
                                         opponent_adjust = FALSE,
                                         use_situational_lambda = FALSE,
                                         opp_prior_balls = 60,
                                         charge_noball_penalty = TRUE) {
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))
  cfg <- .dt_format_defaults(format)
  if (is.null(half_life_days)) half_life_days <- cfg$half_life_slow
  ph1 <- cfg$phase_names[1L]
  ph2 <- cfg$phase_names[2L]
  ph3 <- cfg$phase_names[3L]
  fmt_lbl <- toupper(format)
  dt <- data.table::copy(data.table::as.data.table(scored_balls))
  if (nrow(dt) == 0L) {
    return(list(current = data.table::data.table(), weekly = data.table::data.table()))
  }

  dt[, `:=`(
    match_date = as.Date(match_date),
    batter_id  = as.character(batter_id),
    bowler_id  = as.character(bowler_id),
    gender     = tolower(as.character(gender)),
    phase      = as.character(phase),
    actual_runs = if ("actual_runs" %in% names(dt)) as.numeric(actual_runs) else as.numeric(runs_batter),
    is_wicket   = as.integer(is_wicket),
    xruns_geo   = as.numeric(xruns_geo),
    xwkt_geo    = .dt_clip_prob(xwkt_geo)
  )]
  dt <- dt[is.finite(actual_runs) & is.finite(is_wicket) & is.finite(xruns_geo) & is.finite(xwkt_geo)]
  dt[, `:=`(
    raa_runs = actual_runs - xruns_geo,
    waa_wkt  = xwkt_geo - is_wicket
  )]

  # Situational wicket valuation lambda(state) when requested
  if (isTRUE(use_situational_lambda)) {
    if ("lambda_sit" %in% names(dt) && all(is.finite(dt$lambda_sit))) {
      dt[, lam_ball := as.numeric(lambda_sit)]
    } else if (all(c("total_runs", "wickets_fallen") %in% names(dt))) {
      dt[, lam_ball := cfg$lambda_wkt]
      for (gn in unique(dt$gender)) {
        idx_g <- which(dt$gender == gn)
        sub_g <- dt[idx_g]
        lam_obj <- tryCatch(
          fit_situational_lambda(format = format, gender = gn, deliveries = sub_g),
          error = function(e) NULL
        )
        if (!is.null(lam_obj)) {
          dt$lam_ball[idx_g] <- lookup_situational_lambda(sub_g, lam_obj)
        }
      }
    } else {
      dt[, lam_ball := cfg$lambda_wkt]
    }
  } else {
    dt[, lam_ball := cfg$lambda_wkt]
  }
  dt[!is.finite(lam_ball) | lam_ball <= 0, lam_ball := cfg$lambda_wkt]

  # Exclude non-bowler dismissals (run-out / retired) from bowler wicket credit when wicket_kind exists
  non_bowl_wkts <- c("run out", "retired hurt", "retired not out", "retired not out (hurt)",
                     "retired out", "obstructing the field", "handled the ball",
                     "hit the ball twice", "not out")
  if ("wicket_kind" %in% names(dt)) {
    wk_low <- tolower(data.table::fifelse(is.na(dt$wicket_kind), "", as.character(dt$wicket_kind)))
    is_nbw <- (dt$is_wicket == 1L) & (wk_low %in% non_bowl_wkts)
    dt[, waa_bwl_sign := data.table::fifelse(is_nbw, 0.0, waa_wkt)]
    if (any(is_nbw)) {
      dt[, waa_bwl_sign := waa_bwl_sign + mean(waa_wkt - waa_bwl_sign, na.rm = TRUE)]
    }
  } else {
    dt[, waa_bwl_sign := waa_wkt]
  }

  has_wpa <- "bat_delta_wp" %in% names(dt) && any(is.finite(dt$bat_delta_wp))
  if (has_wpa) {
    dt[, wpa_bat := data.table::fifelse(is.finite(bat_delta_wp), as.numeric(bat_delta_wp), 0.0)]
    if ("wicket_kind" %in% names(dt)) {
      dt[, wpa_bwl_sign := data.table::fifelse(is_nbw, 0.0, wpa_bat)]
      if (any(is_nbw)) dt[, wpa_bwl_sign := wpa_bwl_sign + mean(wpa_bat - wpa_bwl_sign, na.rm = TRUE)]
    } else {
      dt[, wpa_bwl_sign := wpa_bat]
    }
  } else {
    dt[, `:=`(wpa_bat = 0.0, wpa_bwl_sign = 0.0)]
  }

  # Optional exact sparse two-way batter x bowler opponent adjustment (gauge-centered)
  dt[, `:=`(
    bat_raa_run_adj  = raa_runs,
    bat_waa_adj      = waa_wkt,
    bowl_raa_run_adj = -raa_runs,
    bowl_waa_adj     = -waa_bwl_sign,
    bat_wpa_adj      = wpa_bat,
    bowl_wpa_adj     = -wpa_bwl_sign,
    opp_bat_qual     = 0.0,
    opp_bwl_qual     = 0.0
  )]

  if (isTRUE(opponent_adjust)) {
    for (gn in unique(dt$gender)) {
      idx_g <- which(dt$gender == gn & !is.na(dt$batter_id) & !is.na(dt$bowler_id))
      if (length(idx_g) < 10L) next
      Y_tw <- cbind(
        run = dt$raa_runs[idx_g],
        waa = dt$waa_wkt[idx_g],
        sit = dt$raa_runs[idx_g] + dt$lam_ball[idx_g] * dt$waa_wkt[idx_g],
        wpa = dt$wpa_bat[idx_g]
      )
      eff <- .fit_two_way_matrix_v3(
        dt$batter_id[idx_g], dt$bowler_id[idx_g], Y_tw,
        prior_balls = opp_prior_balls, iterations = 30L
      )
      bi <- data.table::chmatch(dt$batter_id[idx_g], rownames(eff$batter))
      wi <- data.table::chmatch(dt$bowler_id[idx_g], rownames(eff$bowler))

      # Gauge-center batter & bowler effects to ball-weighted mean 0 before multiplying by lam_ball
      for (col_nm in colnames(Y_tw)) {
        eff$batter[, col_nm] <- eff$batter[, col_nm] - mean(eff$batter[bi, col_nm])
        eff$bowler[, col_nm] <- eff$bowler[, col_nm] - mean(eff$bowler[wi, col_nm])
      }

      oe_bwl_r <- eff$bowler[wi, "run"]; oe_bwl_r[is.na(oe_bwl_r)] <- 0.0
      oe_bwl_w <- eff$bowler[wi, "waa"]; oe_bwl_w[is.na(oe_bwl_w)] <- 0.0
      oe_bwl_s <- eff$bowler[wi, "sit"]; oe_bwl_s[is.na(oe_bwl_s)] <- 0.0
      oe_bwl_p <- eff$bowler[wi, "wpa"]; oe_bwl_p[is.na(oe_bwl_p)] <- 0.0

      oe_bat_r <- eff$batter[bi, "run"]; oe_bat_r[is.na(oe_bat_r)] <- 0.0
      oe_bat_w <- eff$batter[bi, "waa"]; oe_bat_w[is.na(oe_bat_w)] <- 0.0
      oe_bat_s <- eff$batter[bi, "sit"]; oe_bat_s[is.na(oe_bat_s)] <- 0.0
      oe_bat_p <- eff$batter[bi, "wpa"]; oe_bat_p[is.na(oe_bat_p)] <- 0.0

      dt$bat_raa_run_adj[idx_g]  <- dt$raa_runs[idx_g] - oe_bwl_r
      dt$bat_waa_adj[idx_g]      <- dt$waa_wkt[idx_g]  - oe_bwl_w
      dt$bowl_raa_run_adj[idx_g] <- -(dt$raa_runs[idx_g] - oe_bat_r)
      dt$bowl_waa_adj[idx_g]     <- -(dt$waa_bwl_sign[idx_g] - oe_bat_w)
      dt$bat_wpa_adj[idx_g]      <- dt$wpa_bat[idx_g] - oe_bwl_p
      dt$bowl_wpa_adj[idx_g]     <- -(dt$wpa_bwl_sign[idx_g] - oe_bat_p)
      dt$opp_bat_qual[idx_g]     <- oe_bat_s
      dt$opp_bwl_qual[idx_g]     <- -oe_bwl_s
    }
  }

  # Bowler No-Ball + Causal Free-Hit EV attribution:
  # Charge bowler -(noballs + fh_ev) on white-ball no-balls (>= 2007-10-01) and
  # -noballs on pre-law / Test no-balls, while keeping the free-hit ball itself
  # scored against free-hit expectations (bat_raa_run_adj untouched).
  if (isTRUE(charge_noball_penalty) && "noballs" %in% names(dt)) {
    nb_raw <- as.numeric(dt$noballs)
    nb_raw[!is.finite(nb_raw) | nb_raw < 0.0] <- 0.0
    dt[, nb_extra_pen := nb_raw]
    dt[, fh_ev_pen := .compute_noball_free_hit_ev(
      dt = dt,
      format = format,
      lambda_vec = dt$lam_ball
    )]
    dt[, bowl_nb_total_pen := nb_extra_pen + fh_ev_pen]
    dt[, bowl_raa_run_adj := bowl_raa_run_adj - bowl_nb_total_pen]
  } else {
    dt[, `:=`(nb_extra_pen = 0.0, fh_ev_pen = 0.0, bowl_nb_total_pen = 0.0)]
  }

  dt[, `:=`(
    bat_raa_ball  = bat_raa_run_adj  + lam_ball * bat_waa_adj,
    bowl_raa_ball = bowl_raa_run_adj + lam_ball * bowl_waa_adj
  )]
  if (isTRUE(opponent_adjust)) {
    dt[, `:=`(
      bat_raa_ball  = bat_raa_ball  - mean(bat_raa_ball, na.rm = TRUE),
      bowl_raa_ball = bowl_raa_ball - mean(bowl_raa_ball, na.rm = TRUE),
      bat_wpa_adj   = bat_wpa_adj   - mean(bat_wpa_adj, na.rm = TRUE),
      bowl_wpa_adj  = bowl_wpa_adj  - mean(bowl_wpa_adj, na.rm = TRUE)
    ), by = gender]
  }
  dt[, raa_total := bat_raa_ball]

  if (!("bowler_kind" %in% names(dt))) {
    dt[, bowler_kind := "pace"]
  } else {
    dt[, bowler_kind := ifelse(is.na(bowler_kind) | !nzchar(bowler_kind), "pace", tolower(as.character(bowler_kind)))]
  }
  if (!("bowler_spin_prob" %in% names(dt))) {
    dt[, bowler_spin_prob := data.table::fifelse(bowler_kind == "spin", 0.9, 0.1)]
  }
  if (!("event_tier" %in% names(dt))) {
    dt[, event_tier := 2.0]
  }

  ref_date <- if (is.null(as_of_date)) max(dt$match_date, na.rm = TRUE) else as.Date(as_of_date)
  dt <- dt[match_date <= ref_date]
  lam <- log(2.0) / as.numeric(half_life_days)
  dt[, w_rec := exp(-lam * pmax(0.0, as.numeric(ref_date - match_date)))]

  # ---- 1. Current Snapshot Leaderboard ----
  bat_all <- dt[!is.na(batter_id), .(
    bat_matches    = as.integer(data.table::uniqueN(match_id)),
    bat_balls      = as.integer(.N),
    bat_eff_balls  = sum(w_rec),
    bat_sum_r      = sum(w_rec * bat_raa_run_adj),
    bat_sum_w      = sum(w_rec * bat_waa_adj),
    bat_sum_lw     = sum(w_rec * lam_ball * bat_waa_adj),
    bat_raa_total  = sum(bat_raa_ball),
    bat_wpa_total  = sum(bat_wpa_adj),
    bat_opp_qual_100 = 100.0 * mean(opp_bwl_qual, na.rm = TRUE),
    bat_tier       = stats::weighted.mean(event_tier, w_rec, na.rm = TRUE),
    bat_last_date  = max(match_date),
    bat_team       = batting_team[which.max(match_date)],
    # Phase splits (PP/Mid/Death for T20/ODI; New Ball/Middle/Old Ball for Test)
    bat_pp_balls   = as.integer(sum(phase == ph1)),
    bat_pp_eff     = sum(w_rec[phase == ph1]),
    bat_pp_sum     = sum((w_rec * bat_raa_ball)[phase == ph1]),
    bat_mid_balls  = as.integer(sum(phase == ph2)),
    bat_mid_eff    = sum(w_rec[phase == ph2]),
    bat_mid_sum    = sum((w_rec * bat_raa_ball)[phase == ph2]),
    bat_dth_balls  = as.integer(sum(phase == ph3)),
    bat_dth_eff    = sum(w_rec[phase == ph3]),
    bat_dth_sum    = sum((w_rec * bat_raa_ball)[phase == ph3]),
    # Pace vs Spin splits
    bat_vs_pace_balls = as.integer(sum(bowler_kind == "pace")),
    bat_vs_pace_eff   = sum(w_rec[bowler_kind == "pace"]),
    bat_vs_pace_sum   = sum((w_rec * bat_raa_ball)[bowler_kind == "pace"]),
    bat_vs_spin_balls = as.integer(sum(bowler_kind == "spin")),
    bat_vs_spin_eff   = sum(w_rec[bowler_kind == "spin"]),
    bat_vs_spin_sum   = sum((w_rec * bat_raa_ball)[bowler_kind == "spin"])
  ), by = .(player_id = batter_id, gender)]

  bat_all[, `:=`(
    bat_raa_runs_100    = 100.0 * bat_sum_r / (bat_eff_balls + cfg$k_bat_runs),
    bat_waa_100         = 100.0 * bat_sum_w / (bat_eff_balls + cfg$k_bat_wkt)
  )]
  if (isTRUE(use_situational_lambda)) {
    bat_all[, bat_impact_100 := bat_raa_runs_100 + 100.0 * bat_sum_lw / (bat_eff_balls + cfg$k_bat_wkt)]
  } else {
    bat_all[, bat_impact_100 := bat_raa_runs_100 + cfg$lambda_wkt * bat_waa_100]
  }
  bat_all[, `:=`(
    bat_pp_raa_100      = 100.0 * (bat_pp_sum      + 80.0 * (bat_impact_100 / 100.0)) / (bat_pp_eff      + 80.0),
    bat_mid_raa_100     = 100.0 * (bat_mid_sum     + 80.0 * (bat_impact_100 / 100.0)) / (bat_mid_eff     + 80.0),
    bat_dth_raa_100     = 100.0 * (bat_dth_sum     + 80.0 * (bat_impact_100 / 100.0)) / (bat_dth_eff     + 80.0),
    bat_vs_pace_raa_100 = 100.0 * (bat_vs_pace_sum + 80.0 * (bat_impact_100 / 100.0)) / (bat_vs_pace_eff + 80.0),
    bat_vs_spin_raa_100 = 100.0 * (bat_vs_spin_sum + 80.0 * (bat_impact_100 / 100.0)) / (bat_vs_spin_eff + 80.0)
  )]
  bat_all[, bat_spin_pace_diff := bat_vs_spin_raa_100 - bat_vs_pace_raa_100]

  bowl_all <- dt[!is.na(bowler_id), .(
    bowl_matches   = as.integer(data.table::uniqueN(match_id)),
    bowl_balls     = as.integer(.N),
    bowl_eff_balls = sum(w_rec),
    bowl_sum_r     = sum(w_rec * bowl_raa_run_adj),
    bowl_sum_w     = sum(w_rec * bowl_waa_adj),
    bowl_sum_lw    = sum(w_rec * lam_ball * bowl_waa_adj),
    bowl_raa_total = sum(bowl_raa_ball),
    bowl_wpa_total = sum(bowl_wpa_adj),
    bowl_opp_qual_100 = 100.0 * mean(opp_bat_qual, na.rm = TRUE),
    bowl_tier      = stats::weighted.mean(event_tier, w_rec, na.rm = TRUE),
    bowl_last_date = max(match_date),
    bowl_team      = bowling_team[which.max(match_date)],
    bowler_spin_prob = stats::weighted.mean(bowler_spin_prob, w_rec, na.rm = TRUE),
    bowl_pp_balls  = as.integer(sum(phase == ph1)),
    bowl_pp_eff    = sum(w_rec[phase == ph1]),
    bowl_pp_sum    = sum((w_rec * bowl_raa_ball)[phase == ph1]),
    bowl_mid_balls = as.integer(sum(phase == ph2)),
    bowl_mid_eff   = sum(w_rec[phase == ph2]),
    bowl_mid_sum   = sum((w_rec * bowl_raa_ball)[phase == ph2]),
    bowl_dth_balls = as.integer(sum(phase == ph3)),
    bowl_dth_eff   = sum(w_rec[phase == ph3]),
    bowl_dth_sum   = sum((w_rec * bowl_raa_ball)[phase == ph3])
  ), by = .(player_id = bowler_id, gender)]

  bowl_all[, `:=`(
    bowl_raa_runs_100 = 100.0 * bowl_sum_r / (bowl_eff_balls + cfg$k_bwl_runs),
    bowl_waa_100      = 100.0 * bowl_sum_w / (bowl_eff_balls + cfg$k_bwl_wkt)
  )]
  if (isTRUE(use_situational_lambda)) {
    bowl_all[, bowl_impact_100 := bowl_raa_runs_100 + 100.0 * bowl_sum_lw / (bowl_eff_balls + cfg$k_bwl_wkt)]
  } else {
    bowl_all[, bowl_impact_100 := bowl_raa_runs_100 + cfg$lambda_wkt * bowl_waa_100]
  }
  bowl_all[, `:=`(
    bowl_pp_raa_100  = 100.0 * (bowl_pp_sum  + 80.0 * (bowl_impact_100 / 100.0)) / (bowl_pp_eff  + 80.0),
    bowl_mid_raa_100 = 100.0 * (bowl_mid_sum + 80.0 * (bowl_impact_100 / 100.0)) / (bowl_mid_eff + 80.0),
    bowl_dth_raa_100 = 100.0 * (bowl_dth_sum + 80.0 * (bowl_impact_100 / 100.0)) / (bowl_dth_eff + 80.0),
    bowler_style     = data.table::fifelse(bowler_spin_prob >= 0.5, "spin", "pace")
  )]

  # Merge batting & bowling into unified leaderboard
  cur <- merge(
    bat_all[, .(player_id, gender, bat_matches, bat_balls, bat_eff_balls,
                bat_raa_runs_100, bat_waa_100, bat_impact_100, bat_raa_total,
                bat_wpa_total, bat_opp_qual_100,
                bat_pp_raa_100, bat_mid_raa_100, bat_dth_raa_100,
                bat_pp_balls, bat_mid_balls, bat_dth_balls,
                bat_vs_pace_raa_100, bat_vs_spin_raa_100,
                bat_vs_pace_balls, bat_vs_spin_balls, bat_spin_pace_diff,
                bat_tier, bat_last_date, bat_team)],
    bowl_all[, .(player_id, gender, bowl_matches, bowl_balls, bowl_eff_balls,
                 bowl_raa_runs_100, bowl_waa_100, bowl_impact_100, bowl_raa_total,
                 bowl_wpa_total, bowl_opp_qual_100,
                 bowl_pp_raa_100, bowl_mid_raa_100, bowl_dth_raa_100,
                 bowl_pp_balls, bowl_mid_balls, bowl_dth_balls,
                 bowler_style, bowler_spin_prob,
                 bowl_tier, bowl_last_date, bowl_team)],
    by = c("player_id", "gender"), all = TRUE
  )

  # Fill NAs cleanly (zero NaN/Inf)
  int_cols <- c("bat_matches", "bat_balls", "bat_pp_balls", "bat_mid_balls", "bat_dth_balls",
                "bat_vs_pace_balls", "bat_vs_spin_balls",
                "bowl_matches", "bowl_balls", "bowl_pp_balls", "bowl_mid_balls", "bowl_dth_balls")
  for (cc in int_cols) cur[is.na(get(cc)), (cc) := 0L]

  num_cols <- c("bat_eff_balls", "bat_raa_runs_100", "bat_waa_100", "bat_impact_100", "bat_raa_total",
                "bat_wpa_total", "bat_opp_qual_100",
                "bat_pp_raa_100", "bat_mid_raa_100", "bat_dth_raa_100",
                "bat_vs_pace_raa_100", "bat_vs_spin_raa_100", "bat_spin_pace_diff",
                "bowl_eff_balls", "bowl_raa_runs_100", "bowl_waa_100", "bowl_impact_100", "bowl_raa_total",
                "bowl_wpa_total", "bowl_opp_qual_100",
                "bowl_pp_raa_100", "bowl_mid_raa_100", "bowl_dth_raa_100")
  for (cc in num_cols) cur[!is.finite(get(cc)), (cc) := 0.0]

  cur[, `:=`(
    format          = fmt_lbl,
    matches         = as.integer(pmax(bat_matches, bowl_matches)),
    last_match_date = data.table::fifelse(
      !is.na(bat_last_date) & !is.na(bowl_last_date), pmax(bat_last_date, bowl_last_date),
      data.table::fifelse(!is.na(bat_last_date), bat_last_date, bowl_last_date)
    ),
    team            = data.table::fifelse(!is.na(bat_team) & (is.na(bowl_last_date) | (!is.na(bat_last_date) & bat_last_date >= bowl_last_date)),
                                          bat_team, bowl_team),
    tier_level      = data.table::fifelse(
      (bat_eff_balls + bowl_eff_balls) > 0,
      (bat_eff_balls * ifelse(is.finite(bat_tier), bat_tier, 2.5) +
         bowl_eff_balls * ifelse(is.finite(bowl_tier), bowl_tier, 2.5)) / (bat_eff_balls + bowl_eff_balls),
      2.5
    ),
    role_primary    = data.table::fifelse(
      bat_balls >= 100L & bowl_balls >= 100L, "allrounder",
      data.table::fifelse(bat_balls >= bowl_balls, "batter", "bowler")
    ),
    bowler_style    = data.table::fifelse(bowl_balls >= 30L, bowler_style, NA_character_),
    bowler_spin_prob = data.table::fifelse(bowl_balls >= 30L & is.finite(bowler_spin_prob), bowler_spin_prob, NA_real_)
  )]

  # Join player metadata (name, full_name, country)
  if (!is.null(player_meta) && nrow(player_meta) > 0L) {
    pm <- unique(data.table::as.data.table(player_meta), by = "player_id")
    pm[, player_id := as.character(player_id)]
    pm_keep <- intersect(c("player_id", "player_name", "full_name", "country"), names(pm))
    cur <- merge(cur, pm[, ..pm_keep], by = "player_id", all.x = TRUE, sort = FALSE)
  }
  if (!("player_name" %in% names(cur))) cur[, player_name := player_id]
  if (!("full_name" %in% names(cur)))   cur[, full_name := player_name]
  if (!("country" %in% names(cur)))     cur[, country := team]
  cur[is.na(player_name) | !nzchar(player_name), player_name := player_id]
  cur[is.na(full_name)   | !nzchar(full_name),   full_name   := player_name]
  cur[is.na(country)     | !nzchar(country),     country     := team]

  # Qualified leaderboard ranks within (format, gender)
  cur[, `:=`(bat_rank = NA_integer_, bowl_rank = NA_integer_)]
  for (gn in unique(cur$gender)) {
    ib <- which(cur$gender == gn & cur$bat_balls >= min_balls_rank & cur$bat_eff_balls >= 100.0)
    if (length(ib) > 0L) {
      ord_b <- ib[order(-cur$bat_impact_100[ib])]
      cur$bat_rank[ord_b] <- seq_along(ord_b)
    }
    iw <- which(cur$gender == gn & cur$bowl_balls >= min_balls_rank & cur$bowl_eff_balls >= 100.0)
    if (length(iw) > 0L) {
      ord_w <- iw[order(-cur$bowl_impact_100[iw])]
      cur$bowl_rank[ord_w] <- seq_along(ord_w)
    }
  }

  cur[, c("bat_matches", "bowl_matches", "bat_tier", "bowl_tier",
          "bat_last_date", "bowl_last_date", "bat_team", "bowl_team") := NULL]

  # Round numeric columns cleanly for compact browser-safe parquets
  for (cc in c("bat_eff_balls", "bowl_eff_balls", "bat_raa_runs_100", "bat_waa_100",
               "bat_impact_100", "bat_raa_total", "bat_wpa_total", "bat_opp_qual_100",
               "bat_pp_raa_100", "bat_mid_raa_100",
               "bat_dth_raa_100", "bat_vs_pace_raa_100", "bat_vs_spin_raa_100",
               "bat_spin_pace_diff", "bowl_raa_runs_100", "bowl_waa_100",
               "bowl_impact_100", "bowl_raa_total", "bowl_wpa_total", "bowl_opp_qual_100",
               "bowl_pp_raa_100",
               "bowl_mid_raa_100", "bowl_dth_raa_100", "tier_level", "bowler_spin_prob")) {
    if (cc %in% names(cur)) cur[, (cc) := round(as.numeric(get(cc)), 4L)]
  }
  data.table::setorderv(cur, c("gender", "bat_rank", "bowl_rank"), na.last = TRUE)

  # ---- 2. Chronological Causal Monthly Trajectory (`weekly`) for Top Players ----
  top_ids <- unique(c(
    cur[!is.na(bat_rank)  & bat_rank  <= top_n_weekly, player_id],
    cur[!is.na(bowl_rank) & bowl_rank <= top_n_weekly, player_id]
  ))
  # Fallback for small synthetic tests
  if (length(top_ids) == 0L) {
    top_ids <- utils::head(cur[order(-(bat_balls + bowl_balls)), player_id], min(20L, nrow(cur)))
  }

  w_start <- max(as.Date(weekly_start_date), min(dt$match_date, na.rm = TRUE))
  if (w_start > ref_date) w_start <- ref_date
  # Monthly grid (last day of each month from w_start to ref_date)
  m_starts <- seq(as.Date(format(w_start, "%Y-%m-01")),
                  as.Date(format(ref_date, "%Y-%m-01")), by = "month")
  period_dates <- unique(pmin(ref_date, seq(m_starts[1L], by = "month", length.out = length(m_starts) + 1L)[-1L] - 1L))

  dt_top_bat <- dt[batter_id %in% top_ids]
  dt_top_bwl <- dt[bowler_id %in% top_ids]

  # Precompute exact daily decayed states per player (strictly <= period_date via roll = TRUE)
  bat_d <- dt_top_bat[, .(balls = .N, sum_r = sum(bat_raa_run_adj), sum_w = sum(bat_waa_adj)),
                      by = .(player_id = batter_id, gender, match_date)]
  bwl_d <- dt_top_bwl[, .(balls = .N, sum_r = sum(bowl_raa_run_adj), sum_w = sum(bowl_waa_adj)),
                      by = .(player_id = bowler_id, gender, match_date)]
  bat_ph_d <- dt_top_bat[, .(balls = .N, sum_r = sum(bat_raa_ball), sum_w = 0.0),
                         by = .(player_id = batter_id, gender, phase, match_date)]
  bwl_ph_d <- dt_top_bwl[, .(balls = .N, sum_r = sum(bowl_raa_ball), sum_w = 0.0),
                         by = .(player_id = bowler_id, gender, phase, match_date)]
  bat_kd_d <- dt_top_bat[, .(balls = .N, sum_r = sum(bat_raa_ball), sum_w = 0.0),
                         by = .(player_id = batter_id, gender, bowler_kind, match_date)]

  # Cumulative raw balls per (player, match_date)
  data.table::setorderv(bat_d, c("player_id", "gender", "match_date"))
  bat_d[, cum_raw_b := cumsum(as.integer(balls)), by = .(player_id, gender)]
  data.table::setorderv(bwl_d, c("player_id", "gender", "match_date"))
  bwl_d[, cum_raw_w := cumsum(as.integer(balls)), by = .(player_id, gender)]

  bat_st    <- .causal_daily_decayed_state(bat_d,    c("player_id", "gender"), half_life_days)
  bwl_st    <- .causal_daily_decayed_state(bwl_d,    c("player_id", "gender"), half_life_days)
  bat_ph_st <- .causal_daily_decayed_state(bat_ph_d, c("player_id", "gender", "phase"), half_life_days)
  bwl_ph_st <- .causal_daily_decayed_state(bwl_ph_d, c("player_id", "gender", "phase"), half_life_days)
  bat_kd_st <- .causal_daily_decayed_state(bat_kd_d, c("player_id", "gender", "bowler_kind"), half_life_days)

  # Build (player_id, gender, period_date) grid for active windows only
  pl_span <- cur[player_id %in% top_ids, .(player_id, gender, player_name, team, country, last_match_date)]
  first_dt <- rbind(
    dt_top_bat[, .(first_date = min(match_date)), by = .(player_id = batter_id, gender)],
    dt_top_bwl[, .(first_date = min(match_date)), by = .(player_id = bowler_id, gender)]
  )[, .(first_date = min(first_date)), by = .(player_id, gender)]
  pl_span <- merge(pl_span, first_dt, by = c("player_id", "gender"), all.x = TRUE)

  grid <- pl_span[, {
    pd <- period_dates[period_dates >= first_date & period_dates <= last_match_date]
    if (length(pd) == 0L) pd <- last_match_date
    .(period_date = pd)
  }, by = .(player_id, gender, player_name, team, country)]

  # Snapshot includes all matches <= period_date (exclusive = FALSE)
  q_w <- grid[, .(player_id, gender, match_date = period_date)]
  jb_w <- .roll_decayed_lookup(bat_st, q_w, c("player_id", "gender"), half_life_days, exclusive = FALSE)
  jw_w <- .roll_decayed_lookup(bwl_st, q_w, c("player_id", "gender"), half_life_days, exclusive = FALSE)

  # Raw cumulative balls as of period_date
  bat_raw_lu <- bat_d[, .(player_id, gender, match_date, cum_raw_b)]
  data.table::setkeyv(bat_raw_lu, c("player_id", "gender", "match_date"))
  jb_raw <- bat_raw_lu[grid[, .(player_id, gender, pd = period_date)], roll = TRUE,
                       on = .(player_id, gender, match_date = pd)]
  bwl_raw_lu <- bwl_d[, .(player_id, gender, match_date, cum_raw_w)]
  data.table::setkeyv(bwl_raw_lu, c("player_id", "gender", "match_date"))
  jw_raw <- bwl_raw_lu[grid[, .(player_id, gender, pd = period_date)], roll = TRUE,
                       on = .(player_id, gender, match_date = pd)]

  grid[, `:=`(
    format           = fmt_lbl,
    season_year      = as.integer(format(period_date, "%Y")),
    bat_balls_cum    = as.integer(ifelse(is.na(jb_raw$cum_raw_b), 0L, jb_raw$cum_raw_b)),
    bowl_balls_cum   = as.integer(ifelse(is.na(jw_raw$cum_raw_w), 0L, jw_raw$cum_raw_w)),
    bat_raa_runs_100 = 100.0 * jb_w$eff_r / (jb_w$eff_n + cfg$k_bat_runs),
    bat_waa_100      = 100.0 * jb_w$eff_w / (jb_w$eff_n + cfg$k_bat_wkt),
    bowl_raa_runs_100 = 100.0 * jw_w$eff_r / (jw_w$eff_n + cfg$k_bwl_runs),
    bowl_waa_100      = 100.0 * jw_w$eff_w / (jw_w$eff_n + cfg$k_bwl_wkt)
  )]
  grid[, `:=`(
    bat_impact_100  = bat_raa_runs_100  + cfg$lambda_wkt * bat_waa_100,
    bowl_impact_100 = bowl_raa_runs_100 + cfg$lambda_wkt * bowl_waa_100
  )]

  # Attach phase & pace/spin splits cleanly to weekly grid
  ph_tags <- stats::setNames(c("pp", "mid", "dth"), c(ph1, ph2, ph3))
  for (ph in c(ph1, ph2, ph3)) {
    tag <- unname(ph_tags[[ph]])
    qb <- data.table::copy(q_w)[, phase := ph]
    jbp <- .roll_decayed_lookup(bat_ph_st, qb, c("player_id", "gender", "phase"), half_life_days, exclusive = FALSE)
    jwp <- .roll_decayed_lookup(bwl_ph_st, qb, c("player_id", "gender", "phase"), half_life_days, exclusive = FALSE)
    grid[, (paste0("bat_", tag, "_raa_100")) :=
           100.0 * (jbp$eff_r + 80.0 * (bat_impact_100 / 100.0)) / (jbp$eff_n + 80.0)]
    grid[, (paste0("bowl_", tag, "_raa_100")) :=
           100.0 * (jwp$eff_r + 80.0 * (bowl_impact_100 / 100.0)) / (jwp$eff_n + 80.0)]
  }
  for (kd in c("pace", "spin")) {
    qk <- data.table::copy(q_w)[, bowler_kind := kd]
    jbk <- .roll_decayed_lookup(bat_kd_st, qk, c("player_id", "gender", "bowler_kind"), half_life_days, exclusive = FALSE)
    grid[, (paste0("bat_vs_", kd, "_raa_100")) :=
           100.0 * (jbk$eff_r + 80.0 * (bat_impact_100 / 100.0)) / (jbk$eff_n + 80.0)]
  }

  for (cc in grep("_100$", names(grid), value = TRUE)) {
    grid[, (cc) := round(as.numeric(get(cc)), 4L)]
  }
  data.table::setorderv(grid, c("gender", "player_id", "period_date"))

  list(current = cur[], weekly = grid[])
}


#' Aggregate Strictly Causal Dual-Track Phase & Pace/Spin XI Features for Match Models
#'
#' Aggregates strictly causal (`< match_date`) exponentially-decayed Track A
#' ball residuals (split into runs RAA, wicket preservation/taking WAA,
#' Powerplay / Middle / Death phases, and Pace-vs-Spin matchup edge) onto each
#' team's named XI (`squads`), producing clean match-level team differentials
#' for pre-match T20/ODI models.
#'
#' @param scored_balls `data.table` / `data.frame` containing `match_date`,
#'   `batter_id`, `bowler_id`, `phase`, `actual_runs` (or `runs_batter`),
#'   `is_wicket`, `xruns_geo`, `xwkt_geo`, and `bowler_kind` (causal!).
#' @param squads `data.table` / `data.frame` with `match_id`, `team`, `opponent`,
#'   `player_id`, `match_date`.
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param half_life_days Recency half-life in days (`NULL` resolves to `730`
#'   for T20/ODI and `1095` for Test).
#' @param pseudo_phase Shrinkage pseudo-balls for phase splits (default `80`).
#' @param pseudo_kind Shrinkage pseudo-balls for pace/spin splits (default `60`).
#' @return A `data.table` keyed by `(match_id, team)` with causal XI aggregates:
#'   `dt_bat_pp`, `dt_bat_mid`, `dt_bat_dth`, `dt_bwl_pp`, `dt_bwl_mid`,
#'   `dt_bwl_dth`, `dt_bat_wkt_pres`, `dt_bwl_wkt_take`, `dt_bat_matchup_edge`,
#'   and `dt_opp_spin_share`.
#' @export
aggregate_dual_track_xi_features <- function(scored_balls,
                                             squads,
                                             format = c("t20", "odi", "test"),
                                             half_life_days = NULL,
                                             pseudo_phase = 80.0,
                                             pseudo_kind = 60.0) {
  format <- match.arg(tolower(format), choices = c("t20", "odi", "test"))
  cfg <- .dt_format_defaults(format)
  if (is.null(half_life_days)) half_life_days <- cfg$half_life_slow
  ph1 <- cfg$phase_names[1L]
  ph2 <- cfg$phase_names[2L]
  ph3 <- cfg$phase_names[3L]
  br <- data.table::copy(data.table::as.data.table(scored_balls))
  sq <- data.table::copy(data.table::as.data.table(squads))
  if (nrow(br) == 0L || nrow(sq) == 0L) return(data.table::data.table())

  br[, `:=`(
    match_date  = as.Date(match_date),
    batter_id   = as.character(batter_id),
    bowler_id   = as.character(bowler_id),
    phase       = as.character(phase),
    actual_runs = if ("actual_runs" %in% names(br)) as.numeric(actual_runs) else as.numeric(runs_batter),
    is_wicket   = as.integer(is_wicket),
    xruns_geo   = as.numeric(xruns_geo),
    xwkt_geo    = .dt_clip_prob(xwkt_geo)
  )]
  br <- br[is.finite(actual_runs) & is.finite(is_wicket) & is.finite(xruns_geo) & is.finite(xwkt_geo)]
  br[, `:=`(
    raa_runs  = actual_runs - xruns_geo,
    waa_wkt   = xwkt_geo - is_wicket,
    raa_total = (actual_runs - xruns_geo) + cfg$lambda_wkt * (xwkt_geo - is_wicket)
  )]
  if (!("bowler_kind" %in% names(br))) br[, bowler_kind := "pace"]
  br[is.na(bowler_kind) | !nzchar(bowler_kind), bowler_kind := "pace"]

  sq[, `:=`(
    match_date = as.Date(match_date),
    player_id  = as.character(player_id)
  )]
  # Bridge ESPN numeric <-> Cricsheet hex8 IDs when squads and scored_balls use different schemes
  sq_aligned <- align_player_id_schemes(
    sq$player_id,
    c(br$batter_id, br$bowler_id),
    context = "aggregate_dual_track_xi_features squads vs scored_balls"
  )
  if (isTRUE(attr(sq_aligned, "bridged"))) {
    sq[, player_id := as.character(sq_aligned)]
  }

  # 1. Overall decayed batter & bowler states
  bat_ov_d <- br[!is.na(batter_id), .(balls = .N, sum_r = sum(raa_total), sum_w = sum(waa_wkt)),
                 by = .(player_id = batter_id, match_date)]
  bwl_ov_d <- br[!is.na(bowler_id), .(balls = .N, sum_r = sum(-raa_total), sum_w = sum(-waa_wkt)),
                 by = .(player_id = bowler_id, match_date)]
  bat_ov_st <- .causal_daily_decayed_state(bat_ov_d, "player_id", half_life_days)
  bwl_ov_st <- .causal_daily_decayed_state(bwl_ov_d, "player_id", half_life_days)

  uq_sq <- unique(sq[, .(player_id, match_date)])
  jb_ov <- .roll_decayed_lookup(bat_ov_st, uq_sq, "player_id", half_life_days)
  jw_ov <- .roll_decayed_lookup(bwl_ov_st, uq_sq, "player_id", half_life_days)
  ov_lu <- data.table::data.table(
    player_id    = jb_ov$player_id,
    match_date   = jb_ov$match_date,
    bat_ov_rate  = jb_ov$eff_r / (jb_ov$eff_n + cfg$k_bat_runs),
    bat_wkt_rate = jb_ov$eff_w / (jb_ov$eff_n + cfg$k_bat_wkt),
    bwl_ov_rate  = jw_ov$eff_r / (jw_ov$eff_n + cfg$k_bwl_runs),
    bwl_wkt_rate = jw_ov$eff_w / (jw_ov$eff_n + cfg$k_bwl_wkt),
    bwl_eff_n    = jw_ov$eff_n
  )

  # 2. Phase-specific decayed states (hierarchically shrunk toward player's overall rate)
  bat_ph_d <- br[!is.na(batter_id), .(balls = .N, sum_r = sum(raa_total), sum_w = 0.0),
                 by = .(player_id = batter_id, phase, match_date)]
  bwl_ph_d <- br[!is.na(bowler_id), .(balls = .N, sum_r = sum(-raa_total), sum_w = 0.0),
                 by = .(player_id = bowler_id, phase, match_date)]
  bat_ph_st <- .causal_daily_decayed_state(bat_ph_d, c("player_id", "phase"), half_life_days)
  bwl_ph_st <- .causal_daily_decayed_state(bwl_ph_d, c("player_id", "phase"), half_life_days)

  ph_tags <- stats::setNames(c("pp", "mid", "dth"), c(ph1, ph2, ph3))
  for (ph in c(ph1, ph2, ph3)) {
    tag <- unname(ph_tags[[ph]])
    q_ph <- data.table::copy(uq_sq)[, phase := ph]
    jbp <- .roll_decayed_lookup(bat_ph_st, q_ph, c("player_id", "phase"), half_life_days)
    jwp <- .roll_decayed_lookup(bwl_ph_st, q_ph, c("player_id", "phase"), half_life_days)
    ov_lu[, (paste0("bat_", tag)) := (jbp$eff_r + pseudo_phase * bat_ov_rate) / (jbp$eff_n + pseudo_phase)]
    ov_lu[, (paste0("bwl_", tag)) := (jwp$eff_r + pseudo_phase * bwl_ov_rate) / (jwp$eff_n + pseudo_phase)]
  }

  # 3. Pace-vs-Spin decayed states (batter vs kind + bowler spin workload)
  bat_kd_d <- br[!is.na(batter_id), .(balls = .N, sum_r = sum(raa_total), sum_w = 0.0),
                 by = .(player_id = batter_id, bowler_kind, match_date)]
  bwl_kd_d <- br[!is.na(bowler_id), .(balls = .N, sum_r = 0.0, sum_w = 0.0),
                 by = .(player_id = bowler_id, bowler_kind, match_date)]
  bat_kd_st <- .causal_daily_decayed_state(bat_kd_d, c("player_id", "bowler_kind"), half_life_days)
  bwl_kd_st <- .causal_daily_decayed_state(bwl_kd_d, c("player_id", "bowler_kind"), half_life_days)

  for (kd in c("pace", "spin")) {
    q_kd <- data.table::copy(uq_sq)[, bowler_kind := kd]
    jbk <- .roll_decayed_lookup(bat_kd_st, q_kd, c("player_id", "bowler_kind"), half_life_days)
    jwk <- .roll_decayed_lookup(bwl_kd_st, q_kd, c("player_id", "bowler_kind"), half_life_days)
    ov_lu[, (paste0("bat_vs_", kd)) := (jbk$eff_r + pseudo_kind * bat_ov_rate) / (jbk$eff_n + pseudo_kind)]
    ov_lu[, (paste0("bwl_n_", kd))  := jwk$eff_n]
  }

  sq_j <- merge(sq, ov_lu, by = c("player_id", "match_date"), all.x = TRUE, sort = FALSE)
  for (cc in setdiff(names(ov_lu), c("player_id", "match_date"))) {
    sq_j[!is.finite(get(cc)), (cc) := 0.0]
  }

  # Aggregate per (match_id, team)
  top_k_mean <- function(v, k) mean(utils::head(sort(v, decreasing = TRUE), k))
  team_agg <- sq_j[, .(
    dt_bat_pp       = top_k_mean(bat_pp,  5L),
    dt_bat_mid      = top_k_mean(bat_mid, 5L),
    dt_bat_dth      = top_k_mean(bat_dth, 5L),
    dt_bwl_pp       = top_k_mean(bwl_pp,  5L),
    dt_bwl_mid      = top_k_mean(bwl_mid, 5L),
    dt_bwl_dth      = top_k_mean(bwl_dth, 5L),
    dt_bat_wkt_pres = top_k_mean(bat_wkt_rate, 6L),
    dt_bwl_wkt_take = top_k_mean(bwl_wkt_rate, 5L),
    dt_bat_vs_pace  = top_k_mean(bat_vs_pace, 6L),
    dt_bat_vs_spin  = top_k_mean(bat_vs_spin, 6L),
    dt_bwl_spin_sh  = {
      tot <- sum(bwl_n_pace + bwl_n_spin)
      if (tot > 0) sum(bwl_n_spin) / tot else 0.38
    }
  ), by = .(match_id, team)]

  # Project batting XI vs opponent bowling spin share if opponent column is present
  if ("opponent" %in% names(sq)) {
    opp_map <- unique(sq[, .(match_id, team, opponent)])
    team_agg <- merge(team_agg, opp_map, by = c("match_id", "team"), all.x = TRUE)
    opp_spin <- team_agg[, .(match_id, opponent = team, dt_opp_spin_share = dt_bwl_spin_sh)]
    team_agg <- merge(team_agg, opp_spin, by = c("match_id", "opponent"), all.x = TRUE)
    team_agg[!is.finite(dt_opp_spin_share), dt_opp_spin_share := 0.38]
    team_agg[, dt_bat_matchup_edge := dt_opp_spin_share * dt_bat_vs_spin + (1.0 - dt_opp_spin_share) * dt_bat_vs_pace]
    team_agg[, opponent := NULL]
  } else {
    team_agg[, `:=`(dt_opp_spin_share = 0.38, dt_bat_matchup_edge = 0.38 * dt_bat_vs_spin + 0.62 * dt_bat_vs_pace)]
  }

  team_agg[]
}
