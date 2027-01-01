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
#' @param swing_beta Retired log-odds boost to chasing side per unit
#'   `swing_index` (default `0.0`; retired from hand-set `0.04` / `0.01` after
#'   strict pre-2027 OOS audit showed zero chasing asymmetry under cloud cover
#'   across 2,761 weather-matched matches and statistically significant ODI
#'   OOS log-loss gain when set to `0.0`: `-0.00292`, 95% CI `[-0.00564, -0.00009]`,
#'   `p = 0.0461`). Retained as an explicit argument for backward compatibility
#'   and ablation only.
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
                                         swing_beta = 0.0) {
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
#' @param event_name Optional tournament/competition name used by
#'   [is_franchise_t20_match()] to route Franchise T20 matches into the
#'   locked-OOS `A3_Hybrid` engine while fencing off Associate and Women's
#'   International T20Is.
#' @param team1,team2 Optional team names used by [is_franchise_t20_match()].
#' @param team_type Optional team type (`"club"`, `"franchise"`, or
#'   `"international"`) passed to [is_franchise_t20_match()].
#' @param gender Optional match gender (`"male"` or `"female"`) passed to
#'   [is_franchise_t20_match()] and `A3_Hybrid`.
#' @param is_franchise_t20 Optional logical override for Franchise T20
#'   eligibility. When `NULL` (default), inferred via
#'   [is_franchise_t20_match()] when any metadata (`event_name`, `team1`,
#'   `team2`, `team_type`) is provided, and `FALSE` otherwise (preserving 100%
#'   backwards compatibility for legacy callers).
#' @param xi_confirmed Logical indicating whether both confirmed Playing XIs
#'   are available (default `FALSE`). For Franchise T20 matches with toss and
#'   confirmed XIs (or `a3_features` / `a3_model`), activates the `A3_Hybrid`
#'   engine (`t20_model_engine = "a3_hybrid_clean_xi_post_toss"`).
#' @param venue_chase_eb Optional centered empirical-Bayes venue chase logit
#'   (`qlogis(p_eb) - qlogis(p0)`) for `A3_Hybrid`. When `NULL`, derived from
#'   `venue_chase_rate` and `venue_matches`.
#' @param ev45_chase_eb Optional 45-day within-tournament empirical-Bayes chase
#'   logit for `A3_Hybrid` (default `0.0`).
#' @param is_night Numeric night-match flag (`1` = night, `0` = day; default
#'   `0.0`) for `A3_Hybrid`.
#' @param humidity_mean Optional mean relative humidity (`%`) for the
#'   `A3_Hybrid` `chase_night_hum` interaction (default `NA_real_`).
#' @param xi_turnover_diff Optional confirmed-XI turnover differential
#'   (`turnover_team1 - turnover_team2`; default `0.0`) for `A3_Hybrid`.
#' @param a3_features Optional single-row data frame or named list of Stage-2
#'   `A3_Hybrid` Confirmed-XI + post-toss features (from
#'   [compute_t20_confirmed_xi_features()] or live feature pipeline).
#' @param a3_model Optional fitted `"t20_a3_hybrid"` model object from
#'   [fit_t20_franchise_post_toss_model()] / [load_t20_a3_hybrid()].
#' @param use_a3_hybrid Logical (default `TRUE`). Set `FALSE` to force the
#'   legacy post-toss shift even on Franchise T20 matches.
#' @param odi_pool Optional explicit ODI pool (`"M_intl_FM"`, `"F_intl"`,
#'   `"M_intl_Assoc"`, `"club"`). When `NULL` (default) and `format == "odi"`,
#'   inferred via [classify_odi_pool()] whenever match metadata (`event_name`,
#'   `team1`, `team2`, `team_type`) or `odi_features` is supplied; legacy calls
#'   without ODI metadata remain bit-for-bit identical.
#' @param is_dew_belt Optional numeric dew-belt indicator (`1` = evening
#'   dew-belt country, `0` = non-dew-belt; default `NULL`, inferred from
#'   `country` via [is_cricket_dew_belt_country()] when supplied, else `0.0`).
#' @param country Optional host country name used to infer `is_dew_belt` for
#'   ODI `A1_LinPhys_PT` post-toss shifts.
#' @param odi_features Optional single-row data frame or named list of ODI
#'   `A1_LinPhys_PT` features (including `zs2_ed` / `zs2_ed_shr` and
#'   Confirmed-XI `pr2` differentials) for full-model scoring.
#' @param use_odi_a1 Logical (default `TRUE`). Set `FALSE` to force the legacy
#'   ODI post-toss shift even when ODI metadata or `odi_pool` is supplied.
#' @param ... Additional arguments forwarded to [price_cricket_innings_totals()].
#' @return Named list with `p_team1`, `p_team2`, `fair_odds_1`, `fair_odds_2`,
#'   `team1_bats_first`, `chasing_side`, `shrunk_chase_rate`,
#'   `toss_logit_shift`, `xi_logit_shift`, `context_logit_shift`,
#'   `total_logit_shift`, `is_franchise_t20`, `t20_model_engine`,
#'   `odi_pool`, `is_full_member_odi`, `odi_model_engine`, and optional
#'   `innings_totals`.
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
                                      swing_beta = 0.0,
                                      format = c("t20", "odi"),
                                      base_innings_runs = NULL,
                                      event_name = NULL,
                                      team1 = NULL,
                                      team2 = NULL,
                                      team_type = NULL,
                                      gender = NULL,
                                      is_franchise_t20 = NULL,
                                      xi_confirmed = FALSE,
                                      venue_chase_eb = NULL,
                                      ev45_chase_eb = 0.0,
                                      is_night = 0.0,
                                      humidity_mean = NA_real_,
                                      xi_turnover_diff = 0.0,
                                      a3_features = NULL,
                                      a3_model = NULL,
                                      use_a3_hybrid = TRUE,
                                      odi_pool = NULL,
                                      is_dew_belt = NULL,
                                      country = NULL,
                                      odi_features = NULL,
                                      use_odi_a1 = TRUE,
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

  # Determine Franchise T20 eligibility (fences off Associates & Women's Intl T20Is)
  is_fran <- FALSE
  if (identical(format, "t20")) {
    if (!is.null(is_franchise_t20) && length(is_franchise_t20) == 1L && !is.na(is_franchise_t20)) {
      is_fran <- isTRUE(as.logical(is_franchise_t20))
    } else if (!is.null(event_name) || !is.null(team1) || !is.null(team2) || !is.null(team_type)) {
      is_fran <- isTRUE(is_franchise_t20_match(
        event_name = event_name,
        team1 = team1,
        team2 = team2,
        team_type = team_type,
        match_type = "T20",
        gender = gender
      ))
    }
  }

  # Determine ODI pool & A1_LinPhys_PT eligibility (legacy calls without metadata stay bit-for-bit identical)
  odi_pool_val <- NA_character_
  is_fm_odi <- FALSE
  has_odi_meta <- !is.null(odi_pool) || !is.null(odi_features) ||
    !is.null(event_name) || !is.null(team1) || !is.null(team2) || !is.null(team_type)
  if (identical(format, "odi") && has_odi_meta) {
    valid_odi_pools <- c("M_intl_FM", "F_intl", "M_intl_Assoc", "club")
    if (!is.null(odi_pool) && length(odi_pool) == 1L && !is.na(odi_pool) && as.character(odi_pool) %in% valid_odi_pools) {
      odi_pool_val <- as.character(odi_pool)
    } else {
      odi_pool_val <- classify_odi_pool(
        event_name = event_name,
        team1 = team1,
        team2 = team2,
        team_type = team_type,
        gender = gender
      )[1L]
    }
    is_fm_odi <- identical(odi_pool_val, "M_intl_FM")
  }

  has_toss <- !is.na(t_adj$team1_bats_first) && abs(t_adj$chasing_side) > 0L
  has_a3_inputs <- isTRUE(xi_confirmed) || !is.null(a3_features) || !is.null(a3_model)
  activate_a3 <- identical(format, "t20") && is_fran && isTRUE(use_a3_hybrid) && has_toss && has_a3_inputs
  activate_odi_a1 <- identical(format, "odi") && has_odi_meta && isTRUE(use_odi_a1) &&
    (has_toss || !is.null(odi_features))

  d_bat <- (as.numeric(xi_delta_team1_bat) - as.numeric(xi_delta_team2_bat))
  d_bwl <- (as.numeric(xi_delta_team1_bowl) - as.numeric(xi_delta_team2_bowl))
  b2b_v <- if (!is.null(b2b_diff) && is.finite(b2b_diff)) {
    max(-1.0, min(1.0, as.numeric(b2b_diff)))
  } else {
    0.0
  }

  odi_engine_label <- NA_character_
  if (activate_a3) {
    a3_params <- get_t20_a3_hybrid_params()
    a3_row <- if (!is.null(a3_features)) {
      data.table::copy(data.table::as.data.table(as.list(a3_features)))
    } else {
      data.table::data.table(match_id = "live_t20")
    }
    if (!("is_club" %in% names(a3_row))) a3_row[, is_club := 1.0]
    if (!("is_female" %in% names(a3_row))) {
      g_l <- tolower(trimws(as.character(gender %||% "male")))
      a3_row[, is_female := as.numeric(g_l %in% c("female", "women", "woman", "f"))]
    }
    if (!("regime3" %in% names(a3_row))) a3_row[, regime3 := "club"]
    if (!("chasing_side" %in% names(a3_row))) a3_row[, chasing_side := as.numeric(t_adj$chasing_side)]
    if (!("has_toss" %in% names(a3_row))) a3_row[, has_toss := TRUE]
    if (!("chase_x_venue_eb" %in% names(a3_row)) && !("venue_chase_eb" %in% names(a3_row))) {
      veb <- if (!is.null(venue_chase_eb) && is.finite(venue_chase_eb)) {
        as.numeric(venue_chase_eb)
      } else {
        stats::qlogis(t_adj$shrunk_chase_rate) - stats::qlogis(0.50)
      }
      a3_row[, venue_chase_eb := veb]
    }
    if (!("chase_x_ev45_chase" %in% names(a3_row)) && !("ev45_chase_eb" %in% names(a3_row))) {
      ev45_v <- if (!is.null(ev45_chase_eb) && is.finite(ev45_chase_eb)) as.numeric(ev45_chase_eb) else 0.0
      a3_row[, ev45_chase_eb := ev45_v]
    }
    if (!("chase_night" %in% names(a3_row)) && !("is_night_clean" %in% names(a3_row)) && !("is_night" %in% names(a3_row))) {
      in_v <- if (!is.null(is_night) && is.finite(is_night)) as.numeric(is_night) else 0.0
      a3_row[, is_night_clean := in_v]
    }
    if (!("chase_night_hum" %in% names(a3_row)) && !("humidity_mean" %in% names(a3_row))) {
      hum_v <- if (!is.null(humidity_mean) && is.finite(humidity_mean)) as.numeric(humidity_mean) else NA_real_
      a3_row[, humidity_mean := hum_v]
    }

    has_full_club_feats <- all(c("pr2_wbat8_diff", "pr2_wbwl6_diff", "dr_t", "dw_t") %in% names(a3_row))
    if (!is.null(a3_model)) {
      pr_a3 <- predict_t20_post_toss_xi_match_odds(a3_row, model = a3_model, mode = "full_model")
      toss_shift <- as.numeric(pr_a3$pt_logit_shift[1L])
      xi_shift   <- as.numeric(pr_a3$eta_pre_toss[1L]) - z0
      ctx_shift  <- 0.0
      tot_shift  <- as.numeric(pr_a3$eta_post_toss[1L]) - z0
      p1         <- as.numeric(pr_a3$pred_win[1L])
    } else if (has_full_club_feats) {
      pr_a3 <- predict_t20_post_toss_xi_match_odds(a3_row, model = NULL, mode = "linear_plus_pt")
      toss_shift <- as.numeric(pr_a3$pt_logit_shift[1L])
      xi_shift   <- as.numeric(pr_a3$eta_pre_toss[1L]) - z0
      ctx_shift  <- 0.0
      tot_shift  <- as.numeric(pr_a3$eta_post_toss[1L]) - z0
      p1         <- as.numeric(pr_a3$pred_win[1L])
    } else {
      pr_a3 <- predict_t20_post_toss_xi_match_odds(
        a3_row, model = NULL, pre_toss_p1 = p0, mode = "post_toss_head"
      )
      toss_shift <- as.numeric(pr_a3$pt_logit_shift[1L])
      xi_shift   <- xi_bat_beta * d_bat + xi_bowl_beta * d_bwl
      turn_v <- if ("xi_turnover_diff" %in% names(a3_row) && is.finite(as.numeric(a3_row$xi_turnover_diff[1L]))) {
        as.numeric(a3_row$xi_turnover_diff[1L])
      } else if (!is.null(xi_turnover_diff) && is.finite(xi_turnover_diff)) {
        as.numeric(xi_turnover_diff)
      } else {
        0.0
      }
      b2b_slope <- if (is.null(b2b_beta)) unname(a3_params$fl_club$b_raw["b2b_diff"]) else as.numeric(b2b_beta)
      turn_slope <- unname(a3_params$fl_club$b_raw["xi_turnover_diff"])
      ctx_shift <- turn_slope * turn_v + b2b_slope * b2b_v
      tot_shift <- toss_shift + xi_shift + ctx_shift
      p1 <- min(1 - 1e-6, max(1e-6, stats::plogis(z0 + tot_shift)))
    }
    p2 <- 1.0 - p1
    engine_label <- "a3_hybrid_clean_xi_post_toss"
  } else if (activate_odi_a1) {
    odi_row <- if (!is.null(odi_features)) {
      data.table::copy(data.table::as.data.table(as.list(odi_features)))
    } else {
      data.table::data.table(match_id = "live_odi")
    }
    if (!("odi_pool" %in% names(odi_row))) odi_row[, odi_pool := odi_pool_val]
    if (!("chasing_side" %in% names(odi_row))) odi_row[, chasing_side := as.numeric(t_adj$chasing_side)]
    if (!("has_toss" %in% names(odi_row))) odi_row[, has_toss := has_toss]
    if (!("chase_x_venue_eb" %in% names(odi_row)) && !("venue_chase_eb" %in% names(odi_row))) {
      veb <- if (!is.null(venue_chase_eb) && is.finite(venue_chase_eb)) {
        as.numeric(venue_chase_eb)
      } else {
        stats::qlogis(t_adj$shrunk_chase_rate) - stats::qlogis(0.50)
      }
      odi_row[, venue_chase_eb := veb]
    }
    if (!("chase_night" %in% names(odi_row)) && !("is_night_clean" %in% names(odi_row)) && !("is_night" %in% names(odi_row))) {
      in_v <- if (!is.null(is_night) && is.finite(is_night)) as.numeric(is_night) else 0.0
      odi_row[, is_night_clean := in_v]
    }
    if (!("chase_x_dew_belt" %in% names(odi_row)) && !("is_dew_belt" %in% names(odi_row))) {
      db_v <- if (!is.null(is_dew_belt) && is.finite(is_dew_belt)) {
        as.numeric(is_dew_belt)
      } else if (!is.null(country) && length(country) >= 1L && !is.na(country[1L])) {
        as.numeric(is_cricket_dew_belt_country(country[1L]))
      } else {
        0.0
      }
      odi_row[, is_dew_belt := db_v]
    }

    has_full_odi_feats <- any(c("zs2_ed", "zs2_ed_shr") %in% names(odi_row))
    if (has_full_odi_feats) {
      pr_odi <- predict_odi_a1_post_toss(odi_row, mode = "full_model")
      toss_shift <- as.numeric(pr_odi$pt_logit_shift[1L])
      xi_shift   <- as.numeric(pr_odi$eta_pre_toss[1L]) - z0
      ctx_shift  <- 0.0
      tot_shift  <- as.numeric(pr_odi$eta_post_toss[1L]) - z0
      p1         <- as.numeric(pr_odi$pred_win[1L])
    } else {
      pr_odi <- predict_odi_a1_post_toss(odi_row, pre_toss_p1 = p0, mode = "post_toss_head")
      toss_shift <- as.numeric(pr_odi$pt_logit_shift[1L])
      xi_shift   <- xi_bat_beta * d_bat + xi_bowl_beta * d_bwl
      b2b_slope  <- if (is.null(b2b_beta)) -0.0292 else as.numeric(b2b_beta)
      ctx_shift  <- b2b_slope * b2b_v
      tot_shift  <- toss_shift + xi_shift + ctx_shift
      p1         <- min(1 - 1e-6, max(1e-6, stats::plogis(z0 + tot_shift)))
    }
    p2 <- 1.0 - p1
    engine_label <- "a1_linphys_zs2_post_toss"
    odi_engine_label <- "a1_linphys_zs2_post_toss"
  } else {
    xi_shift <- xi_bat_beta * d_bat + xi_bowl_beta * d_bwl

    age_v <- if (!is.null(xi_age_diff) && is.finite(xi_age_diff) && format == "t20") {
      max(-6.0, min(6.0, as.numeric(xi_age_diff)))
    } else {
      0.0
    }
    b2b_slope <- if (is.null(b2b_beta)) (if (format == "odi") -0.0292 else -0.0275) else as.numeric(b2b_beta)
    ctx_shift <- max(-0.10, min(0.10, as.numeric(xi_age_beta) * age_v)) + b2b_slope * b2b_v

    toss_shift <- t_adj$toss_logit_shift
    tot_shift <- toss_shift + xi_shift + ctx_shift
    p1 <- stats::plogis(z0 + tot_shift)
    p2 <- 1.0 - p1
    engine_label <- if (identical(format, "odi")) {
      if (has_odi_meta && isTRUE(use_odi_a1)) "a1_linphys_zs2_pending_toss" else "odi_post_toss"
    } else if (is_fran && isTRUE(use_a3_hybrid)) {
      "a3_hybrid_pending_toss_xi"
    } else {
      "legacy_post_toss"
    }
    odi_engine_label <- if (identical(format, "odi")) engine_label else NA_character_
  }

  innings_totals <- NULL
  if (!is.null(base_innings_runs) && is.finite(base_innings_runs) && exists("price_cricket_innings_totals", mode = "function")) {
    innings_totals <- price_cricket_innings_totals(
      venue_par = as.numeric(base_innings_runs),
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
    toss_logit_shift = toss_shift,
    xi_logit_shift = xi_shift,
    context_logit_shift = ctx_shift,
    total_logit_shift = tot_shift,
    is_franchise_t20 = is_fran,
    t20_model_engine = engine_label,
    odi_pool = odi_pool_val,
    is_full_member_odi = is_fm_odi,
    odi_model_engine = odi_engine_label,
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

#' Identify Evening Dew-Belt Cricket Countries
#'
#' Returns a logical vector indicating whether each country belongs to the
#' humid/subtropical evening-dew cricket belt (`India`, `United Arab Emirates`,
#' `Sri Lanka`, `Bangladesh`, `Pakistan`, `Australia`), where floodlit T20
#' chasing behaves distinctly from cool non-dew-belt nights (`England`,
#' `New Zealand`, `South Africa`).
#'
#' @param country Character vector of country names (case-insensitive).
#' @return Logical vector of the same length as `country` (`FALSE` for `NA`).
#' @export
is_cricket_dew_belt_country <- function(country) {
  c_norm <- tolower(trimws(as.character(country)))
  dew_countries <- c(
    "india", "united arab emirates", "uae",
    "sri lanka", "bangladesh", "pakistan", "australia"
  )
  !is.na(c_norm) & (c_norm %in% dew_countries)
}

#' Add Strictly-Causal Day-Night, Dew-Belt & Venue Par/Boundary Profile Features
#'
#' Computes strictly pre-match (`< match_date`) expanding venue chase win rates
#' (pooled and split by Day vs Day-Night), RPO-normalized 1st-innings par score,
#' and historical boundary/six rates, together with orientation-antisymmetric
#' post-toss interaction terms (`chasing_side`, `chase_x_night`,
#' `chase_x_night_dew_belt`, `chase_x_v_dn_lgt`, `chase_x_v_par`,
#' `chase_x_v_bnd`, `chase_x_v_six`).
#'
#' Anti-leakage guarantees:
#' \enumerate{
#'   \item Per-venue statistics are aggregated by `(venue_key, match_date)`
#'     first and rolling-joined on `match_date - 1L`, so neither future matches
#'     nor same-day matches at the same ground can ever leak into a match.
#'   \item All format-level empirical-Bayes baseline priors and z-score
#'     centers/scales are fit strictly on `match_date < fit_cutoff_date` when
#'     `fit_cutoff_date` is provided.
#'   \item All post-toss interaction terms flip sign identically under
#'     `team1 <-> team2` swap and equal `0` when toss is `NA`.
#' }
#'
#' @param data Data frame / `data.table` with at least `match_id`, `match_date`,
#'   `venue`, `team1`, `team2`. Optional columns used when present:
#'   `toss_winner`, `toss_decision`, `outcome_winner`, `chaser_team`,
#'   `start_time`, `longitude`, `country`, `inn1_runs`, `inn1_overs`,
#'   `inn1_wkts`, `legal_balls`, `boundaries`, `sixes`, `humidity_mean`,
#'   `temp_min`, `temp_mean`.
#' @param format Match format: `"odi"` or `"t20"`.
#' @param fit_cutoff_date Optional `Date` (or coercible string). Format priors
#'   and z-score scaling parameters are estimated strictly from rows with
#'   `match_date < fit_cutoff_date`. Defaults to `NULL` (uses all rows).
#' @param prior_chase_n Empirical-Bayes pseudo-matches for pooled venue chase
#'   rate (default `20.0`).
#' @param prior_dn_n Empirical-Bayes pseudo-matches for Day/Night split venue
#'   chase rate (default `15.0`).
#' @param prior_par_n Empirical-Bayes pseudo-matches for venue 1st-innings par
#'   score (default `10.0`).
#' @param prior_balls Empirical-Bayes pseudo-balls for venue boundary/six rates
#'   (default `NULL`: `2500.0` for ODI, `1200.0` for T20).
#' @return A copy of `data` with strictly causal venue, day-night, dew-belt,
#'   par-score, boundary/six, and antisymmetric post-toss interaction columns.
#' @export
add_cricket_venue_dew_features <- function(data,
                                           format = c("odi", "t20"),
                                           fit_cutoff_date = NULL,
                                           prior_chase_n = 20.0,
                                           prior_dn_n = 15.0,
                                           prior_par_n = 10.0,
                                           prior_balls = NULL) {
  format <- match.arg(format)
  dt <- data.table::copy(data.table::as.data.table(data))
  if (nrow(dt) == 0L) {
    return(if (!data.table::is.data.table(data)) as.data.frame(dt) else dt)
  }

  n <- nrow(dt)
  dt[, match_date := as.Date(match_date)]
  data.table::setorderv(dt, c("match_date", "match_id"))

  get_col <- function(nm, default) {
    if (nm %in% names(dt)) dt[[nm]] else rep(default, n)
  }

  vk <- normalise_cricket_venue_key(as.character(get_col("venue", NA_character_)))
  dt[, venue_key := vk]

  st <- as.character(get_col("start_time", NA_character_))
  lon <- suppressWarnings(as.numeric(get_col("longitude", NA_real_)))
  utc_hr <- ifelse(
    !is.na(st) & nchar(st) >= 16L,
    suppressWarnings(as.numeric(substr(st, 12L, 13L)) + as.numeric(substr(st, 15L, 16L)) / 60.0),
    NA_real_
  )
  local_hr <- ifelse(is.finite(utc_hr) & is.finite(lon), (utc_hr + lon / 15.0) %% 24.0, NA_real_)
  night_thr <- if (format == "t20") 16.5 else 11.5
  is_n <- ifelse(is.finite(local_hr), as.numeric(local_hr >= night_thr | local_hr < 4.0), NA_real_)

  country_v <- as.character(get_col("country", NA_character_))
  is_dew <- as.numeric(is_cricket_dew_belt_country(country_v))

  t1 <- as.character(get_col("team1", NA_character_))
  t2 <- as.character(get_col("team2", NA_character_))
  tw <- as.character(get_col("toss_winner", NA_character_))
  td <- tolower(trimws(as.character(get_col("toss_decision", NA_character_))))
  ow <- as.character(get_col("outcome_winner", NA_character_))
  ct <- as.character(get_col("chaser_team", NA_character_))

  # Normalize toss_winner / team names defensively so Women's/aliased names never flip chasing_side
  norm_nm <- function(x) {
    s <- tolower(trimws(as.character(x)))
    s <- sub("\\s+women$", "", s)
    s <- sub("\\s*\\(women\\)$", "", s)
    s
  }
  tw_is_t1 <- !is.na(tw) & ((tw == t1) | (nzchar(norm_nm(tw)) & norm_nm(tw) == norm_nm(t1)))
  tw_is_t2 <- !is.na(tw) & !tw_is_t1 & ((tw == t2) | (nzchar(norm_nm(tw)) & norm_nm(tw) == norm_nm(t2)))

  t1_bats_first <- ifelse(
    !is.na(td) & td %in% c("bat", "field") & (tw_is_t1 | tw_is_t2),
    ifelse(tw_is_t1, td == "bat", td == "field"),
    NA
  )
  chasing_side <- ifelse(is.na(t1_bats_first), 0.0, ifelse(t1_bats_first, -1.0, 1.0))
  toss_field_side <- ifelse(
    !is.na(td) & td == "field",
    ifelse(tw_is_t1, 1.0, ifelse(tw_is_t2, -1.0, 0.0)),
    0.0
  )

  # Derive chaser_team from toss if not explicitly supplied
  chaser_eff <- ifelse(!is.na(ct) & nzchar(ct), ct, ifelse(is.na(t1_bats_first), NA_character_, ifelse(t1_bats_first, t2, t1)))
  chaser_won <- ifelse(!is.na(ow) & nzchar(ow) & !is.na(chaser_eff), as.numeric(chaser_eff == ow), NA_real_)

  inn1_r <- suppressWarnings(as.numeric(get_col("inn1_runs", NA_real_)))
  inn1_o <- suppressWarnings(as.numeric(get_col("inn1_overs", NA_real_)))
  inn1_w <- suppressWarnings(as.numeric(get_col("inn1_wkts", NA_real_)))
  par_runs <- if (format == "odi") {
    ifelse(
      is.finite(inn1_r) & is.finite(inn1_o) & inn1_o >= 20,
      ifelse((is.finite(inn1_w) & inn1_w >= 10) | inn1_o >= 45, inn1_r, inn1_r * (50.0 / inn1_o)^0.85),
      ifelse(is.finite(inn1_r) & !is.finite(inn1_o), inn1_r, NA_real_)
    )
  } else {
    ifelse(
      is.finite(inn1_r) & is.finite(inn1_o) & inn1_o >= 10,
      ifelse((is.finite(inn1_w) & inn1_w >= 10) | inn1_o >= 18, inn1_r, inn1_r * (20.0 / inn1_o)^0.85),
      ifelse(is.finite(inn1_r) & !is.finite(inn1_o), inn1_r, NA_real_)
    )
  }

  lb_v  <- suppressWarnings(as.numeric(get_col("legal_balls", NA_real_)))
  bnd_v <- suppressWarnings(as.numeric(get_col("boundaries", NA_real_)))
  s6_v  <- suppressWarnings(as.numeric(get_col("sixes", NA_real_)))

  work <- data.table::data.table(
    match_id   = dt$match_id,
    match_date = dt$match_date,
    venue_key  = vk,
    is_n       = is_n,
    chaser_won = chaser_won,
    par_runs   = par_runs,
    lb         = ifelse(is.finite(lb_v), lb_v, 0.0),
    bnd        = ifelse(is.finite(bnd_v), bnd_v, 0.0),
    s6         = ifelse(is.finite(s6_v), s6_v, 0.0)
  )

  # Aggregate per (venue_key, match_date) FIRST so same-day matches NEVER see each other
  vd <- work[, .(
    n_c    = sum(!is.na(chaser_won)),
    cw     = sum(chaser_won, na.rm = TRUE),
    n_day  = sum(!is.na(chaser_won) & !is.na(is_n) & is_n == 0),
    cw_day = sum(ifelse(!is.na(chaser_won) & !is.na(is_n) & is_n == 0, chaser_won, 0.0)),
    n_ngt  = sum(!is.na(chaser_won) & !is.na(is_n) & is_n == 1),
    cw_ngt = sum(ifelse(!is.na(chaser_won) & !is.na(is_n) & is_n == 1, chaser_won, 0.0)),
    n_par  = sum(is.finite(par_runs)),
    s_par  = sum(ifelse(is.finite(par_runs), par_runs, 0.0)),
    lb_s   = sum(lb),
    bnd_s  = sum(bnd),
    s6_s   = sum(s6)
  ), by = .(venue_key, match_date)]
  data.table::setorderv(vd, c("venue_key", "match_date"))
  cum_cols <- c("n_c", "cw", "n_day", "cw_day", "n_ngt", "cw_ngt", "n_par", "s_par", "lb_s", "bnd_s", "s6_s")
  for (cc in cum_cols) {
    vd[, (cc) := cumsum(get(cc)), by = venue_key]
  }
  data.table::setkeyv(vd, c("venue_key", "match_date"))

  # Strictly prior (< match_date) rolling join on match_date - 1L
  q_dt <- data.table::data.table(
    row_idx   = seq_len(n),
    venue_key = vk,
    join_date = dt$match_date - 1L
  )
  jv <- vd[q_dt, roll = TRUE, on = .(venue_key, match_date = join_date)]
  data.table::setorderv(jv, "row_idx")
  for (cc in cum_cols) {
    jv[is.na(get(cc)), (cc) := 0.0]
  }

  # Fit baseline priors strictly on < fit_cutoff_date
  in_fit <- if (is.null(fit_cutoff_date)) rep(TRUE, n) else (dt$match_date < as.Date(fit_cutoff_date))
  if (!any(in_fit)) in_fit <- rep(TRUE, n)

  p0_all <- mean(chaser_won[in_fit], na.rm = TRUE)
  p0_day <- mean(chaser_won[in_fit & !is.na(is_n) & is_n == 0], na.rm = TRUE)
  p0_ngt <- mean(chaser_won[in_fit & !is.na(is_n) & is_n == 1], na.rm = TRUE)
  if (!is.finite(p0_all)) p0_all <- 0.50
  if (!is.finite(p0_day)) p0_day <- p0_all
  if (!is.finite(p0_ngt)) p0_ngt <- p0_all

  par0 <- mean(par_runs[in_fit], na.rm = TRUE)
  if (!is.finite(par0)) par0 <- if (format == "odi") 250.0 else 155.0

  lb_tot <- sum(work$lb[in_fit])
  bnd0 <- if (lb_tot > 0) sum(work$bnd[in_fit]) / lb_tot else (if (format == "odi") 0.095 else 0.165)
  six0 <- if (lb_tot > 0) sum(work$s6[in_fit]) / lb_tot else (if (format == "odi") 0.015 else 0.045)

  pb <- if (is.null(prior_balls)) (if (format == "odi") 2500.0 else 1200.0) else as.numeric(prior_balls)
  v_cr_eb     <- (jv$cw + prior_chase_n * p0_all) / (jv$n_c + prior_chase_n)
  v_day_cr_eb <- (jv$cw_day + prior_dn_n * p0_day) / (jv$n_day + prior_dn_n)
  v_ngt_cr_eb <- (jv$cw_ngt + prior_dn_n * p0_ngt) / (jv$n_ngt + prior_dn_n)
  v_par_eb    <- (jv$s_par + prior_par_n * par0) / (jv$n_par + prior_par_n)
  v_bnd_eb    <- (jv$bnd_s + pb * bnd0) / (jv$lb_s + pb)
  v_six_eb    <- (jv$s6_s  + pb * six0) / (jv$lb_s + pb)

  safe_z <- function(x, mask) {
    mu <- mean(x[mask], na.rm = TRUE)
    sdv <- stats::sd(x[mask], na.rm = TRUE)
    if (!is.finite(mu)) mu <- 0.0
    if (!is.finite(sdv) || sdv < 1e-6) sdv <- 1.0
    (x - mu) / sdv
  }

  v_cr_lgt <- stats::qlogis(pmin(0.85, pmax(0.15, v_cr_eb))) - stats::qlogis(p0_all)
  v_dn_cr_lgt <- ifelse(
    is.na(is_n),
    v_cr_lgt,
    ifelse(
      is_n == 1,
      stats::qlogis(pmin(0.85, pmax(0.15, v_ngt_cr_eb))) - stats::qlogis(p0_ngt),
      stats::qlogis(pmin(0.85, pmax(0.15, v_day_cr_eb))) - stats::qlogis(p0_day)
    )
  )
  z_v_par <- safe_z(v_par_eb, in_fit)
  z_v_bnd <- safe_z(v_bnd_eb, in_fit)
  z_v_six <- safe_z(v_six_eb, in_fit)
  is_n0 <- ifelse(is.finite(is_n), is_n, 0.0)

  dt[, `:=`(
    local_start_hour       = local_hr,
    is_night               = is_n,
    is_night_clean         = is_n0,
    is_dew_belt            = is_dew,
    v_prior_n              = jv$n_c,
    v_cr_eb                = v_cr_eb,
    v_day_cr_eb            = v_day_cr_eb,
    v_ngt_cr_eb            = v_ngt_cr_eb,
    v_cr_lgt               = v_cr_lgt,
    v_dn_cr_lgt            = v_dn_cr_lgt,
    v_par_eb               = v_par_eb,
    v_bnd_eb               = v_bnd_eb,
    v_six_eb               = v_six_eb,
    z_v_par                = z_v_par,
    z_v_bnd                = z_v_bnd,
    z_v_six                = z_v_six,
    chasing_side           = chasing_side,
    toss_field_side        = toss_field_side,
    chase_x_night          = chasing_side * is_n0,
    chase_x_night_dew_belt = chasing_side * is_n0 * is_dew,
    chase_x_v_dn_lgt       = chasing_side * v_dn_cr_lgt,
    chase_x_v_par          = chasing_side * z_v_par,
    chase_x_v_bnd          = chasing_side * z_v_bnd,
    chase_x_v_six          = chasing_side * z_v_six
  )]

  if (!data.table::is.data.table(data)) as.data.frame(dt) else dt[]
}

# Internal helper: merge live main.player_rating_v2_snapshots with a pre-cutoff
# unfloored backfill parquet while guaranteeing single-scheme player_id alignment.
.load_pr2_snapshots_with_backfill <- function(fmt,
                                              default_files,
                                              conn = NULL,
                                              backfill_path = NULL,
                                              cutoff_date = as.Date("2023-01-01")) {
  fmt <- tolower(as.character(fmt)[1L])
  own_conn <- is.null(conn)
  if (own_conn) {
    conn <- get_db_connection(read_only = TRUE)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }

  snaps_db <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
           CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
    FROM main.player_rating_v2_snapshots
    WHERE LOWER(format) = '%s'
  ", fmt)))
  snaps_db[, `:=`(
    player_id = as.character(player_id),
    gender    = tolower(as.character(gender)),
    role      = tolower(as.character(role)),
    snap_date = as.Date(snap_date),
    rating    = as.numeric(rating)
  )]

  if (is.null(backfill_path)) {
    bdata <- tryCatch(find_bouncerdata_dir(create = FALSE), error = function(e) NULL)
    if (is.null(bdata) || !dir.exists(bdata)) {
      bdata <- tryCatch({
        p <- conn@driver@dbdir
        if (is.character(p) && length(p) == 1L && nzchar(p) && !identical(p, ":memory:")) {
          dirname(normalizePath(p, winslash = "/", mustWork = FALSE))
        } else NULL
      }, error = function(e) NULL)
    }
    if (!is.null(bdata) && dir.exists(bdata)) {
      cand <- file.path(bdata, "models", default_files)
      hit <- cand[file.exists(cand)]
      if (length(hit) > 0L) backfill_path <- hit[1L]
    }
  }

  parts <- list(snaps_db)
  if (!is.null(backfill_path) && file.exists(backfill_path)) {
    if (!requireNamespace("arrow", quietly = TRUE)) {
      cli::cli_abort("Package {.pkg arrow} is required to read {.path {backfill_path}}.")
    }
    bf <- data.table::as.data.table(arrow::read_parquet(backfill_path))
    bf[, `:=`(
      player_id = as.character(player_id),
      gender    = tolower(as.character(gender)),
      role      = tolower(as.character(role)),
      snap_date = as.Date(snap_date),
      rating    = as.numeric(rating)
    )]
    bf <- bf[snap_date < as.Date(cutoff_date), .(player_id, gender, role, snap_date, rating)]
    # Guarantee single-scheme player_id alignment before combining backfill and DB snapshots
    # (e.g. post-cutover ESPN numeric backfill + legacy hex8 Cricsheet DB snapshots).
    if (nrow(bf) > 0L && nrow(snaps_db) > 0L) {
      db_aligned <- align_player_id_schemes(
        snaps_db$player_id, bf$player_id,
        conn = conn, context = sprintf("load_%s_pr2_snapshots snaps_db -> backfill", fmt)
      )
      if (isTRUE(attr(db_aligned, "bridged"))) {
        snaps_db[, player_id := as.character(db_aligned)]
        parts <- list(bf, snaps_db)
      } else {
        parts <- c(list(bf), parts)
      }
    } else if (nrow(bf) > 0L) {
      parts <- c(list(bf), parts)
    }
  }

  out <- data.table::rbindlist(parts, use.names = TRUE)
  out <- unique(out, by = c("player_id", "gender", "role", "snap_date"), fromLast = TRUE)
  data.table::setorderv(out, c("player_id", "gender", "role", "snap_date"))
  out[]
}

#' Load Strictly-Causal Historical ODI `player_rating_v2` Snapshots with Pre-2023 Backfill
#'
#' Combines live monthly ODI snapshots from `main.player_rating_v2_snapshots`
#' (`2023-01-01+`) with the unfloored pre-2023 historical backfill parquet
#' (`odi_pr2_unfloored_backfill_2003_2022.parquet`, falling back to
#' `odi_pr2_unfloored_backfill_2016_2022.parquet` if present), raising
#' historical ODI `pr2` match coverage from `27.5%` to `>91%`.
#'
#' Consumers MUST join returned snapshots strictly prior to match date
#' (`snap_date <= match_date - 1L`).
#'
#' @param conn Optional open DBI connection to `bouncer.duckdb`. If `NULL`,
#'   opens a read-only connection via [get_db_connection()] and closes it on exit.
#' @param backfill_path Optional explicit path to a pre-2023 ODI backfill parquet.
#'   When `NULL`, searches `bouncerdata/models/` for
#'   `odi_pr2_unfloored_backfill_2003_2022.parquet` then
#'   `odi_pr2_unfloored_backfill_2016_2022.parquet`.
#' @param cutoff_date Date where live DuckDB snapshots take precedence over
#'   backfill rows (default `as.Date("2023-01-01")`).
#' @return A `data.table` with columns `player_id`, `gender`, `role`,
#'   `snap_date`, and `rating`, deduplicated on `(player_id, gender, role, snap_date)`.
#' @export
load_odi_pr2_snapshots <- function(conn = NULL,
                                   backfill_path = NULL,
                                   cutoff_date = as.Date("2023-01-01")) {
  .load_pr2_snapshots_with_backfill(
    fmt = "odi",
    default_files = c(
      "odi_pr2_unfloored_backfill_2003_2022.parquet",
      "odi_pr2_unfloored_backfill_2016_2022.parquet"
    ),
    conn = conn,
    backfill_path = backfill_path,
    cutoff_date = cutoff_date
  )
}

#' Load Strictly-Causal Historical T20 `player_rating_v2` Snapshots with Pre-2023 Backfill
#'
#' Combines live monthly T20 snapshots from `main.player_rating_v2_snapshots`
#' (`2023-01-01+`) with the unfloored pre-2023 historical backfill parquet
#' (`t20_pr2_unfloored_backfill_2010_2022.parquet`, falling back to
#' `t20_pr2_unfloored_backfill_2015_2022.parquet` if present), raising
#' historical `<= 2024` T20 `pr2` match coverage from `27.4%` to `>83%` and
#' aligning `player_id` schemes cleanly before combining.
#'
#' Consumers MUST join returned snapshots strictly prior to match date
#' (`snap_date <= match_date - 1L`).
#'
#' @param conn Optional open DBI connection to `bouncer.duckdb`. If `NULL`,
#'   opens a read-only connection via [get_db_connection()] and closes it on exit.
#' @param backfill_path Optional explicit path to a pre-2023 T20 backfill parquet.
#'   When `NULL`, searches `bouncerdata/models/` for
#'   `t20_pr2_unfloored_backfill_2010_2022.parquet` then
#'   `t20_pr2_unfloored_backfill_2015_2022.parquet`.
#' @param cutoff_date Date where live DuckDB snapshots take precedence over
#'   backfill rows (default `as.Date("2023-01-01")`).
#' @return A `data.table` with columns `player_id`, `gender`, `role`,
#'   `snap_date`, and `rating`, deduplicated on `(player_id, gender, role, snap_date)`.
#' @export
load_t20_pr2_snapshots <- function(conn = NULL,
                                   backfill_path = NULL,
                                   cutoff_date = as.Date("2023-01-01")) {
  .load_pr2_snapshots_with_backfill(
    fmt = "t20",
    default_files = c(
      "t20_pr2_unfloored_backfill_2010_2022.parquet",
      "t20_pr2_unfloored_backfill_2015_2022.parquet"
    ),
    conn = conn,
    backfill_path = backfill_path,
    cutoff_date = cutoff_date
  )
}

#' Strictly Out-of-Sample Calibrated T-15m Post-Toss + Confirmed-XI Offset Head
#'
#' Returns the frozen, orientation-antisymmetric L2-regularised log-odds offset
#' coefficients fit strictly on `< 2025-01-01` (CV across 2022-2024) against the
#' production Cricket v14 pre-toss baseline and verified one-shot on the
#' untouched `2025-2026` holdout vs Betfair Closing:
#' \itemize{
#'   \item **ODI** (`lam_xi = 250`, `lam_toss = 500`): `-0.00884 LL` (`p = 0.0326`)
#'     on Betfair-matched holdout (`n = 209`, Confirmed-XI block) and `-0.00551 LL`
#'     on full holdout (`n = 761`), vs `-0.00062 LL` for legacy hand-set slopes.
#'   \item **T20** (`lam_xi = 250`, `lam_toss = 1000`): `-0.00263 LL` on
#'     Betfair-matched holdout (`n = 749`, 3.2x legacy slopes) and `-0.00102 LL`
#'     on full holdout (`n = 3,269`).
#' }
#'
#' Feature groups:
#' \enumerate{
#'   \item **Confirmed-XI vs Expected-XI delta (`xi_cols`)**: `d_pr2_bat6`,
#'     `d_pr2_bwl5`, `d_pr2_star1_bat`, `d_pr2_star1_bwl`, `d_ph_bat`,
#'     `d_ph_bwl`, `d_spin_x_venue`.
#'   \item **Match context (`context_cols`)**: `xi_age_diff` (T20 only),
#'     `b2b_diff`.
#'   \item **Post-toss / venue / day-night (`toss_cols`)**: `chasing_side`,
#'     `chase_x_v_cr`, `chase_x_v_dn_lgt`, `chase_x_night_dew_belt`,
#'     `chase_x_v_par`.
#' }
#'
#' @param format Match format: `"t20"` or `"odi"`.
#' @param xi_rating_source Character. Player rating backend for Confirmed-vs-Expected
#'   XI deltas: `"v2"` (legacy `player_rating_v2` top-6 bat / top-5 bowl / star-1,
#'   default for backward compatibility) or `"v4_comp"` (clean BOUNCER v4
#'   `bat_rating` top-6 + `bowl_rating` top-5 ONLY — dropping noisy `ovr11`/`fld11`
#'   and `star1`, frozen strictly on `< 2025-01-01`).
#' @return Named list with `format`, `xi_rating_source`, `version`, `beta_raw`
#'   (named numeric vector), `xi_cols`, `context_cols`, `toss_cols`, and
#'   `max_abs_shift`.
#' @export
get_t15m_calibrated_head <- function(format = c("t20", "odi"),
                                     xi_rating_source = c("v2", "v4_comp")) {
  format <- match.arg(format)
  xi_rating_source <- match.arg(xi_rating_source)

  if (identical(xi_rating_source, "v4_comp")) {
    # Frozen < 2025-01-01 dual-ridge betas (lam_xi = 250; lam_toss = 1000 T20 / 500 ODI)
    # fitted on match-fresh clean BOUNCER v4_comp (d_v4_bat6 + d_v4_bwl5 ONLY;
    # NO ovr11, NO fld11, NO star1). Verified one-shot on untouched 2025-2026 holdout:
    # beats v2 on both T20 (-0.00010 full / -0.00051 Betfair) and ODI (-0.00107 full / -0.00219 Betfair).
    if (identical(format, "t20")) {
      beta_raw <- c(
        d_v4_bat6              =  0.09986,
        d_v4_bwl5              =  0.35387,
        d_ph_bat               =  1.50866,
        d_ph_bwl               =  0.68202,
        d_spin_x_venue         =  0.63544,
        xi_age_diff            = -0.00254,
        b2b_diff               = -0.07310,
        chasing_side           =  0.09231,
        chase_x_v_cr           =  0.11103,
        chase_x_v_dn_lgt       =  0.01732,
        chase_x_night_dew_belt = -0.00174,
        chase_x_v_par          = -0.01384
      )
      ctx_cols <- c("xi_age_diff", "b2b_diff")
    } else {
      beta_raw <- c(
        d_v4_bat6              =  0.03542,
        d_v4_bwl5              =  0.11173,
        d_ph_bat               =  1.49566,
        d_ph_bwl               =  2.11609,
        d_spin_x_venue         =  5.89126,
        b2b_diff               = -0.02720,
        chasing_side           =  0.21006,
        chase_x_v_cr           =  0.04253,
        chase_x_v_dn_lgt       = -0.03996,
        chase_x_night_dew_belt = -0.02263,
        chase_x_v_par          = -0.01151
      )
      ctx_cols <- c("b2b_diff")
    }
    return(list(
      format = format,
      xi_rating_source = "v4_comp",
      version = "t15m_dual_ridge_v4_comp_pre2025",
      beta_raw = beta_raw,
      xi_cols = c("d_v4_bat6", "d_v4_bwl5", "d_ph_bat", "d_ph_bwl", "d_spin_x_venue"),
      context_cols = ctx_cols,
      toss_cols = c("chasing_side", "chase_x_v_cr", "chase_x_v_dn_lgt",
                    "chase_x_night_dew_belt", "chase_x_v_par"),
      max_abs_shift = 0.75
    ))
  }

  if (identical(format, "t20")) {
    beta_raw <- c(
      d_pr2_bat6             = -0.04033,
      d_pr2_bwl5             =  0.05429,
      d_pr2_star1_bat        = -0.00212,
      d_pr2_star1_bwl        =  0.03855,
      d_ph_bat               =  1.41849,
      d_ph_bwl               =  0.85568,
      d_spin_x_venue         =  0.69356,
      xi_age_diff            = -0.00438,
      b2b_diff               = -0.06857,
      chasing_side           =  0.08865,
      chase_x_v_cr           =  0.10683,
      chase_x_v_dn_lgt       =  0.01776,
      chase_x_night_dew_belt = -0.00069,
      chase_x_v_par          = -0.01492
    )
    ctx_cols <- c("xi_age_diff", "b2b_diff")
  } else {
    beta_raw <- c(
      d_pr2_bat6             =  0.00607,
      d_pr2_bwl5             =  0.03479,
      d_pr2_star1_bat        =  0.00095,
      d_pr2_star1_bwl        =  0.00783,
      d_ph_bat               =  1.41138,
      d_ph_bwl               =  2.08735,
      d_spin_x_venue         =  6.74151,
      b2b_diff               = -0.02994,
      chasing_side           =  0.21778,
      chase_x_v_cr           =  0.03770,
      chase_x_v_dn_lgt       = -0.04316,
      chase_x_night_dew_belt = -0.02335,
      chase_x_v_par          = -0.01343
    )
    ctx_cols <- c("b2b_diff")
  }

  list(
    format = format,
    xi_rating_source = "v2",
    version = "t15m_dual_ridge_v1_pre2025",
    beta_raw = beta_raw,
    xi_cols = c("d_pr2_bat6", "d_pr2_bwl5", "d_pr2_star1_bat", "d_pr2_star1_bwl",
                "d_ph_bat", "d_ph_bwl", "d_spin_x_venue"),
    context_cols = ctx_cols,
    toss_cols = c("chasing_side", "chase_x_v_cr", "chase_x_v_dn_lgt",
                  "chase_x_night_dew_belt", "chase_x_v_par"),
    max_abs_shift = 0.75
  )
}

#' Score Live T-15m Post-Toss & Confirmed-XI Re-Pricing with Trained Offset Head
#'
#' Applies the strictly OOS-calibrated [get_t15m_calibrated_head()] model to a
#' pre-toss win probability `p_team1_pre` using confirmed-minus-expected XI
#' deltas (`pr2` top-6 bat / top-5 bowl / star-1 bat & bowl, phase RAA bat &
#' bowl, confirmed spin share x venue spin advantage), match context (`xi_age_diff`,
#' `b2b_diff`), and post-toss / venue / day-night / dew-belt interactions.
#'
#' Guarantees:
#' \enumerate{
#'   \item Exact orientation antisymmetry under `team1 <-> team2` swap.
#'   \item Exact zero shift when toss is `NA` and XI/context deltas are zero.
#'   \item Optional net-of-commission EV and probability-edge calculation when
#'     `odds_team1` / `odds_team2` are provided.
#' }
#'
#' @param p_team1_pre Pre-toss win probability for `team1` in `(0, 1)`.
#' @param format Match format (`"t20"` or `"odi"`).
#' @param toss_winner Character (`"team1"`, `"team2"`, or `NA_character_`).
#' @param toss_decision Character (`"bat"`, `"field"`, or `NA_character_`).
#' @param v_cr_lgt Centered empirical-Bayes venue chase logit (`qlogis(v_cr_eb) - qlogis(p0)`).
#' @param v_dn_cr_lgt Centered empirical-Bayes Day/Night split venue chase logit.
#' @param is_night Numeric `1` for night / day-night match, `0` for day match.
#' @param is_dew_belt Numeric `1` for evening dew-belt country, `0` otherwise.
#' @param z_v_par Standardized venue 1st-innings par score.
#' @param d_pr2_bat6,d_pr2_bwl5 Confirmed-minus-expected top-6 batting / top-5
#'   bowling `player_rating_v2` differential (`team1_delta - team2_delta`).
#' @param d_pr2_star1_bat,d_pr2_star1_bwl Confirmed-minus-expected `#1` star
#'   batter / `#1` star bowler `pr2` differential (`team1_delta - team2_delta`).
#' @param d_v4_bat6,d_v4_bwl5 Confirmed-minus-expected top-6 `bat_rating` /
#'   top-5 `bowl_rating` clean BOUNCER `v4_comp` differential
#'   (`team1_delta - team2_delta`; used when `xi_rating_source = "v4_comp"`).
#' @param d_ph_bat,d_ph_bwl Confirmed-minus-expected phase (PP/Mid/Death mean)
#'   batting / bowling RAA differential (`team1_delta - team2_delta`).
#' @param d_spin_x_venue Confirmed-minus-expected XI spin-share differential
#'   multiplied by `venue_spin_adv`.
#' @param xi_age_diff Confirmed-XI mean age differential (`mean_age_1 - mean_age_2`,
#'   applied to T20 only, clamped to `[-6, +6]`).
#' @param b2b_diff Back-to-back fatigue differential (`is_b2b_1 - is_b2b_2` in `{-1, 0, +1}`).
#' @param odds_team1,odds_team2 Optional decimal market odds for `team1` and `team2`.
#' @param commission Exchange commission rate (default `0.0`; pass `0.02` for Betfair).
#' @param xi_rating_source Character. Player rating backend (`"v2"` default for
#'   backward compatibility, or `"v4_comp"` for clean BOUNCER `v4` `bat6 + bwl5`).
#'   Ignored when an explicit `head` object is supplied.
#' @param head Optional custom head object from [get_t15m_calibrated_head()].
#' @return Named list with `p_team1_pre`, `p_team1`, `p_team2`, `fair_odds_1`,
#'   `fair_odds_2`, `delta_pp`, `team1_bats_first`, `chasing_side`,
#'   `toss_logit_shift`, `xi_logit_shift`, `context_logit_shift`,
#'   `total_logit_shift`, `model_version`, `xi_rating_source`, and optional
#'   `market` edge summary.
#' @export
score_cricket_t15m_reprice <- function(p_team1_pre,
                                       format = c("t20", "odi"),
                                       toss_winner = NA_character_,
                                       toss_decision = NA_character_,
                                       v_cr_lgt = 0.0,
                                       v_dn_cr_lgt = 0.0,
                                       is_night = 0.0,
                                       is_dew_belt = 0.0,
                                       z_v_par = 0.0,
                                       d_pr2_bat6 = 0.0,
                                       d_pr2_bwl5 = 0.0,
                                       d_pr2_star1_bat = 0.0,
                                       d_pr2_star1_bwl = 0.0,
                                       d_ph_bat = 0.0,
                                       d_ph_bwl = 0.0,
                                       d_spin_x_venue = 0.0,
                                       xi_age_diff = 0.0,
                                       b2b_diff = 0.0,
                                       odds_team1 = NA_real_,
                                       odds_team2 = NA_real_,
                                       commission = 0.0,
                                       head = NULL,
                                       d_v4_bat6 = 0.0,
                                       d_v4_bwl5 = 0.0,
                                       xi_rating_source = c("v2", "v4_comp")) {
  format <- match.arg(format)
  xi_rating_source <- match.arg(xi_rating_source)
  hd <- if (is.null(head)) {
    get_t15m_calibrated_head(format, xi_rating_source = xi_rating_source)
  } else {
    head
  }

  p0 <- min(1.0 - 1e-6, max(1e-6, as.numeric(p_team1_pre)))
  z0 <- stats::qlogis(p0)

  tw <- tolower(trimws(as.character(toss_winner %||% NA_character_)))
  td <- tolower(trimws(as.character(toss_decision %||% NA_character_)))
  toss_ok <- length(tw) == 1L && !is.na(tw) && tw %in% c("team1", "team2") &&
    length(td) == 1L && !is.na(td) && td %in% c("bat", "field", "bowl", "chase")

  team1_bats_first <- NA
  chasing_side <- 0.0
  if (toss_ok) {
    elected_bat <- identical(td, "bat")
    team1_bats_first <- if (identical(tw, "team1")) elected_bat else !elected_bat
    chasing_side <- if (team1_bats_first) -1.0 else 1.0
  }

  clean_num <- function(x, lo = -Inf, hi = Inf) {
    v <- suppressWarnings(as.numeric(x %||% 0.0))
    if (length(v) == 0L || !is.finite(v[1L])) return(0.0)
    min(hi, max(lo, v[1L]))
  }

  is_n <- clean_num(is_night, 0.0, 1.0)
  is_d <- clean_num(is_dew_belt, 0.0, 1.0)
  feats <- c(
    d_pr2_bat6             = clean_num(d_pr2_bat6, -15.0, 15.0),
    d_pr2_bwl5             = clean_num(d_pr2_bwl5, -15.0, 15.0),
    d_pr2_star1_bat        = clean_num(d_pr2_star1_bat, -20.0, 20.0),
    d_pr2_star1_bwl        = clean_num(d_pr2_star1_bwl, -20.0, 20.0),
    d_v4_bat6              = clean_num(d_v4_bat6, -12.0, 12.0),
    d_v4_bwl5              = clean_num(d_v4_bwl5, -12.0, 12.0),
    d_ph_bat               = clean_num(d_ph_bat, -0.35, 0.35),
    d_ph_bwl               = clean_num(d_ph_bwl, -0.35, 0.35),
    d_spin_x_venue         = clean_num(d_spin_x_venue, -0.25, 0.25),
    xi_age_diff            = if (identical(format, "t20")) clean_num(xi_age_diff, -6.0, 6.0) else 0.0,
    b2b_diff               = clean_num(b2b_diff, -1.0, 1.0),
    chasing_side           = chasing_side,
    chase_x_v_cr           = chasing_side * clean_num(v_cr_lgt, -2.0, 2.0),
    chase_x_v_dn_lgt       = chasing_side * clean_num(v_dn_cr_lgt, -2.0, 2.0),
    chase_x_night_dew_belt = chasing_side * is_n * is_d,
    chase_x_v_par          = chasing_side * clean_num(z_v_par, -3.0, 3.0)
  )

  dot_group <- function(cols) {
    c_use <- intersect(cols, names(hd$beta_raw))
    if (length(c_use) == 0L) return(0.0)
    sum(unname(hd$beta_raw[c_use]) * unname(feats[c_use]))
  }

  xi_sh   <- dot_group(hd$xi_cols)
  ctx_sh  <- dot_group(hd$context_cols)
  toss_sh <- dot_group(hd$toss_cols)
  cap <- as.numeric(hd$max_abs_shift %||% 0.75)
  tot_sh <- min(cap, max(-cap, xi_sh + ctx_sh + toss_sh))

  p1 <- stats::plogis(z0 + tot_sh)
  p2 <- 1.0 - p1

  market_info <- NULL
  o1 <- suppressWarnings(as.numeric(odds_team1))
  o2 <- suppressWarnings(as.numeric(odds_team2))
  comm <- clean_num(commission, 0.0, 0.20)
  if (length(o1) == 1L && is.finite(o1) && o1 > 1.01) {
    imp1 <- if (length(o2) == 1L && is.finite(o2) && o2 > 1.01) {
      (1.0 / o1) / (1.0 / o1 + 1.0 / o2)
    } else {
      1.0 / o1
    }
    imp2 <- if (length(o2) == 1L && is.finite(o2) && o2 > 1.01) 1.0 - imp1 else NA_real_
    ev1 <- p1 * (o1 - 1.0) * (1.0 - comm) - (1.0 - p1)
    ev2 <- if (length(o2) == 1L && is.finite(o2) && o2 > 1.01) p2 * (o2 - 1.0) * (1.0 - comm) - (1.0 - p2) else NA_real_
    market_info <- list(
      odds_team1 = o1,
      odds_team2 = if (is.finite(o2)) o2 else NA_real_,
      commission = comm,
      implied_p1 = round(imp1, 4),
      implied_p2 = if (is.finite(imp2)) round(imp2, 4) else NA_real_,
      edge_team1_pp = round(100.0 * (p1 - imp1), 2),
      edge_team2_pp = if (is.finite(imp2)) round(100.0 * (p2 - imp2), 2) else NA_real_,
      ev_team1_pct = round(100.0 * ev1, 2),
      ev_team2_pct = if (is.finite(ev2)) round(100.0 * ev2, 2) else NA_real_
    )
  }

  list(
    p_team1_pre = p0,
    p_team1 = p1,
    p_team2 = p2,
    fair_odds_1 = 1.0 / p1,
    fair_odds_2 = 1.0 / p2,
    delta_pp = 100.0 * (p1 - p0),
    team1_bats_first = team1_bats_first,
    chasing_side = as.integer(chasing_side),
    toss_logit_shift = toss_sh,
    xi_logit_shift = xi_sh,
    context_logit_shift = ctx_sh,
    total_logit_shift = tot_sh,
    model_version = hd$version,
    xi_rating_source = hd$xi_rating_source %||% xi_rating_source,
    features = as.list(feats),
    market = market_info
  )
}
