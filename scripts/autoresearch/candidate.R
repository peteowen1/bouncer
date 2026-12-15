# ==============================================================================
# candidate.R (EDITABLE during overnight autoresearch)
#
# Contract:
#   fit_candidate(train_df) -> returns an arbitrary fitted model object.
#     - train_df contains ONLY strictly pre-holdout T20 matches (match_year <= 2024).
#     - ZERO market/odds columns are present (Principle 0: market-free).
#     - Available targets: team1_wins (0/1), actual_margin (numeric).
#     - Available features: strictly causal pre-match ELO, Tier Ridge BT,
#       Named-XI player_rating_v2, Phase-XI RAA (PP/Mid/Death), batter-vs-bowler
#       matchups, venue skills, day/night + humidity weather, and post-toss
#       chasing/toss indicators (valid strictly vs Closing prices, NEVER vs Opening).
#
#   predict_candidate(model, test_x) -> returns data.table with columns:
#     match_id, pred_win (numeric in (0,1)), pred_margin (numeric).
#     - test_x has ALL outcome and odds columns stripped.
#     - MUST be strictly row-independent (no transductive test-set peeking;
#       eval_oos.R verifies slice invariance to 1e-8).
#
# Baseline v0: Champion v11/v12 Split Intl/Club Hybrid
#   - Linear-Physics split model (intl lambda=8 hl=5y; club lambda=25 hl=3.5y)
#   - 3-seed Mirrored XGBoost (max_depth=3, eta=0.03, nrounds=220)
#   - Logit blend: w_lin = 0.70 (intl) / 0.50 (club)
# ==============================================================================

.bouncer_mirror_dt <- function(df) {
  out <- data.table::copy(df)
  nm <- names(out)
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) {
      tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp
    }
  }
  for (dc in grep("(_diff$|_eta$|_shrunk$|_side$|_chase$|_x_)", nm, value = TRUE)) {
    if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  }
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_is_home" %in% nm) out[["team1_is_home"]] <- -out[["team1_is_home"]]
  out
}

fit_candidate <- function(train_df) {
  dt <- data.table::copy(train_df)
  clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, as.numeric(p)))
  lgt    <- function(p) stats::qlogis(clip_p(p))

  excl_base <- c(
    "match_id", "match_date", "match_year", "season", "created_at", "team1_wins",
    "actual_margin", "expected_margin", "outcome_winner", "outcome_type",
    "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction",
    "team1", "team2", "t1_m", "t2_m", "team1_id", "team2_id", "event_name", "match_type",
    "gender", "team_type", "venue", "v_m", "seg4", "home_side", "event_month",
    "is_night", "is_night_clean", "has_start_time", "has_wx",
    "humidity_mean", "temp_min", "temp_max", "diurnal_range",
    "chasing_side", "toss_field_side", "chose_to_field",
    "base_pred_win", "base_pred_margin"
  )
  fcols <- setdiff(names(dt)[vapply(dt, is.numeric, logical(1L))], excl_base)

  lin_intl <- intersect(c(
    "elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bowl_economy_diff"
  ), names(dt))

  lin_club <- intersect(c(
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "elo_diff_shrunk",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bowl_economy_diff"
  ), names(dt))

  di <- dt[is_club <= 0.5]
  dc <- dt[is_club > 0.5]
  fit_intl <- fit_cricket_linear_physics(di, lin_intl, segment_col = "is_female", lambda = 8.0, halflife_years = 5.0)
  fit_club <- fit_cricket_linear_physics(dc, lin_club, segment_col = "is_female", lambda = 25.0, halflife_years = 3.5)

  tr_m <- rbind(dt, data.table::copy(.bouncer_mirror_dt(dt))[, team1_wins := 1.0 - team1_wins])
  max_yr <- max(dt$match_year, na.rm = TRUE)
  w_tr <- 0.5^(pmax(0, max_yr - tr_m$match_year) / 4.5)
  dtr <- xgboost::xgb.DMatrix(as.matrix(tr_m[, ..fcols]), label = tr_m$team1_wins, weight = w_tr)

  xgb_models <- lapply(c(42L, 101L, 777L), function(sd_i) {
    xgboost::xgb.train(
      params = list(
        objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
        eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
        min_child_weight = 25, lambda = 8.0, nthread = 8L, seed = sd_i
      ),
      data = dtr, nrounds = 220L, verbose = 0L
    )
  })

  # Fit linear mapping from linear-physics logit to actual_margin on train_df
  p_tr <- rep(0.5, nrow(dt))
  ii <- which(dt$is_club <= 0.5); ci <- which(dt$is_club > 0.5)
  if (length(ii) > 0L) p_tr[ii] <- predict_cricket_linear_physics(fit_intl, dt[ii])
  if (length(ci) > 0L) p_tr[ci] <- predict_cricket_linear_physics(fit_club, dt[ci])
  ok_m <- is.finite(dt$actual_margin)
  m_fit <- stats::lm(y ~ x, data = data.frame(y = dt$actual_margin[ok_m], x = lgt(p_tr[ok_m])))
  m_coef <- stats::coef(m_fit)

  list(
    name       = "baseline_v0_bouncer_v11_split_hybrid",
    fit_intl   = fit_intl,
    fit_club   = fit_club,
    xgb_models = xgb_models,
    fcols      = fcols,
    m_int      = unname(m_coef[1]),
    m_slope    = unname(m_coef[2])
  )
}

predict_candidate <- function(model, test_x) {
  te <- data.table::copy(test_x)
  clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, as.numeric(p)))
  lgt    <- function(p) stats::qlogis(clip_p(p))

  p_lin <- rep(0.5, nrow(te))
  ii <- which(te$is_club <= 0.5)
  ci <- which(te$is_club > 0.5)
  if (length(ii) > 0L) p_lin[ii] <- predict_cricket_linear_physics(model$fit_intl, te[ii])
  if (length(ci) > 0L) p_lin[ci] <- predict_cricket_linear_physics(model$fit_club, te[ci])

  fcols <- model$fcols
  dte1 <- xgboost::xgb.DMatrix(as.matrix(te[, ..fcols]))
  dte2 <- xgboost::xgb.DMatrix(as.matrix(.bouncer_mirror_dt(te)[, ..fcols]))
  p_xgb <- numeric(nrow(te))
  for (m in model$xgb_models) {
    p_xgb <- p_xgb + 0.5 * (stats::predict(m, dte1) + (1.0 - stats::predict(m, dte2))) / length(model$xgb_models)
  }

  w_lin <- ifelse(te$is_club > 0.5, 0.50, 0.70)
  eta <- w_lin * lgt(p_lin) + (1.0 - w_lin) * lgt(p_xgb)
  p_win <- clip_p(stats::plogis(eta))
  pred_margin <- model$m_int + model$m_slope * eta

  data.table::data.table(
    match_id    = as.character(te$match_id),
    pred_win    = p_win,
    pred_margin = as.numeric(pred_margin)
  )
}
