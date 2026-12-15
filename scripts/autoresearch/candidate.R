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
  for (dc in grep("(_diff$|_eta$|_shrunk$|_side$|_chase$|_x_|_advantage$|^bat_advantage_)", nm, value = TRUE)) {
    if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  }
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_is_home" %in% nm) out[["team1_is_home"]] <- -out[["team1_is_home"]]
  out
}

.bouncer_add_phase_asym <- function(df, vrr_mu) {
  out <- data.table::copy(df)
  z0 <- function(x) ifelse(is.finite(x), as.numeric(x), 0.0)
  ppb <- z0(out$pp_bat_diff)
  dtb <- z0(out$dth_bat_diff)
  dtw <- z0(out$dth_bwl_diff)
  vrr <- ifelse(is.finite(out$venue_run_rate_skill), as.numeric(out$venue_run_rate_skill) - vrr_mu, 0.0)
  t1_db <- z0(out$t1_ph_bat_dth); t2_db <- z0(out$t2_ph_bat_dth)
  t1_dw <- z0(out$t1_ph_bwl_dth); t2_dw <- z0(out$t2_ph_bwl_dth)

  out[, `:=`(
    pp_bat_vrr_diff  = ppb * vrr,
    dth_bwl_vrr_diff = dtw * vrr,
    dth_bat_vrr_diff = dtb * vrr,
    dth_syn_diff     = (t1_db * t1_dw) - (t2_db * t2_dw),
    dth_bwl_sq_diff  = sign(dtw) * (dtw^2),
    pp_bat_sq_diff   = sign(ppb) * (ppb^2)
  )]
  out
}

fit_candidate <- function(train_df) {
  dt <- data.table::copy(train_df)
  vrr_ok <- dt$venue_run_rate_skill[is.finite(dt$venue_run_rate_skill)]
  vrr_mu <- if (length(vrr_ok) > 10L) mean(vrr_ok) else 0.0
  dt <- .bouncer_add_phase_asym(dt, vrr_mu)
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
    "elo_diff_result", "rt_eta", "rt_diff",
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "pp_bat_vrr_diff", "dth_bwl_vrr_diff", "dth_bat_vrr_diff",
    "dth_syn_diff", "dth_bwl_sq_diff", "pp_bat_sq_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "form_diff", "h2h_advantage"
  ), names(dt))

  lin_club <- intersect(c(
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff", "elo_diff_shrunk",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "pp_bat_vrr_diff", "dth_bwl_vrr_diff", "dth_bat_vrr_diff",
    "dth_syn_diff", "dth_bwl_sq_diff", "pp_bat_sq_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "form_diff", "h2h_advantage"
  ), names(dt))

  lin_club_no_elo <- setdiff(lin_club, "elo_diff_shrunk")

  di <- dt[is_club <= 0.5]
  dc <- dt[is_club > 0.5]

  # CV-tune lambda_intl on expanding 2021-2024 intl CV
  intl_cv_yrs <- sort(unique(di$match_year[di$match_year >= 2021L & di$match_year <= 2024L]))
  intl_lam_grid <- c(8.0, 20.0, 45.0, 100.0, 220.0)
  intl_cv_ll <- vapply(intl_lam_grid, function(lam_g) {
    ll_v <- numeric(0L)
    for (yr in intl_cv_yrs) {
      tr_i <- di[match_year < yr]; va_i <- di[match_year == yr]
      if (nrow(tr_i) < 100L || nrow(va_i) < 20L) next
      fi_g <- fit_cricket_linear_physics(tr_i, lin_intl, segment_col = "is_female", lambda = lam_g, halflife_years = 5.0)
      pv <- clip_p(predict_cricket_linear_physics(fi_g, va_i))
      yy <- as.numeric(va_i$team1_wins)
      ll_v <- c(ll_v, -(yy * log(pv) + (1.0 - yy) * log(1.0 - pv)))
    }
    mean(ll_v)
  }, numeric(1L))
  best_intl_lam <- intl_lam_grid[which.min(intl_cv_ll)]
  fit_intl <- fit_cricket_linear_physics(di, lin_intl, segment_col = "is_female", lambda = best_intl_lam, halflife_years = 5.0)

  # ---- H2: Franchise Auction Churn Down-Weighting & pr2-active Club Head (<=2024 CV) ----
  # 1) Tune (lambda_club, include_elo) strictly on expanding 2021-2024 club CV
  club_cv_yrs <- sort(unique(dc$match_year[dc$match_year >= 2021L & dc$match_year <= 2024L]))
  club_grid <- expand.grid(
    lam = c(25.0, 60.0, 150.0, 350.0, 700.0),
    use_elo = c(FALSE, TRUE),
    stringsAsFactors = FALSE
  )
  club_cv_ll <- vapply(seq_len(nrow(club_grid)), function(g) {
    lam_g <- club_grid$lam[g]
    cols_g <- if (club_grid$use_elo[g]) lin_club else lin_club_no_elo
    ll_v <- numeric(0L)
    for (yr in club_cv_yrs) {
      tr_c <- dc[match_year < yr]
      va_c <- dc[match_year == yr]
      if (nrow(tr_c) < 100L || nrow(va_c) < 20L) next
      fc_g <- fit_cricket_linear_physics(tr_c, cols_g, segment_col = "is_female", lambda = lam_g, halflife_years = 3.5)
      pv <- clip_p(predict_cricket_linear_physics(fc_g, va_c))
      yy <- as.numeric(va_c$team1_wins)
      ll_v <- c(ll_v, -(yy * log(pv) + (1.0 - yy) * log(1.0 - pv)))
    }
    mean(ll_v)
  }, numeric(1L))
  best_cg <- which.min(club_cv_ll)
  best_club_lam <- club_grid$lam[best_cg]
  best_club_cols <- if (club_grid$use_elo[best_cg]) lin_club else lin_club_no_elo

  # 2) Tune pr2-active club specialist head on strictly causal 2023 -> 2024 club rows
  dc_pr2_23 <- dc[match_year <= 2023L & is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
  dc_pr2_24 <- dc[match_year == 2024L & is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
  best_pr2_lam <- 150.0
  best_pr2_cols <- lin_club_no_elo
  best_alpha_pr2 <- 0.0
  if (nrow(dc_pr2_23) >= 100L && nrow(dc_pr2_24) >= 50L) {
    fc_base_23 <- fit_cricket_linear_physics(dc[match_year <= 2023L], best_club_cols, segment_col = "is_female",
                                             lambda = best_club_lam, halflife_years = 3.5)
    e_base_24 <- lgt(predict_cricket_linear_physics(fc_base_23, dc_pr2_24))
    yy_24 <- as.numeric(dc_pr2_24$team1_wins)
    best_ll_24 <- mean(-(yy_24 * log(clip_p(stats::plogis(e_base_24))) + (1.0 - yy_24) * log(1.0 - clip_p(stats::plogis(e_base_24)))))
    pr2_grid <- expand.grid(lam = c(40.0, 100.0, 250.0, 600.0), use_elo = c(FALSE, TRUE), stringsAsFactors = FALSE)
    for (g in seq_len(nrow(pr2_grid))) {
      cols_p <- if (pr2_grid$use_elo[g]) lin_club else lin_club_no_elo
      fp_23 <- fit_cricket_linear_physics(dc_pr2_23, cols_p, segment_col = "is_female",
                                          lambda = pr2_grid$lam[g], halflife_years = 3.5)
      e_p_24 <- lgt(predict_cricket_linear_physics(fp_23, dc_pr2_24))
      for (al in seq(0.2, 1.0, by = 0.2)) {
        pv <- clip_p(stats::plogis((1.0 - al) * e_base_24 + al * e_p_24))
        ll_val <- mean(-(yy_24 * log(pv) + (1.0 - yy_24) * log(1.0 - pv)))
        if (ll_val < best_ll_24 - 1e-5) {
          best_ll_24 <- ll_val
          best_pr2_lam <- pr2_grid$lam[g]
          best_pr2_cols <- cols_p
          best_alpha_pr2 <- al
        }
      }
    }
  }

  fit_club <- fit_cricket_linear_physics(dc, best_club_cols, segment_col = "is_female",
                                         lambda = best_club_lam, halflife_years = 3.5)
  dc_pr2_all <- dc[is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
  fit_club_pr2 <- if (best_alpha_pr2 > 0 && nrow(dc_pr2_all) >= 100L) {
    fit_cricket_linear_physics(dc_pr2_all, best_pr2_cols, segment_col = "is_female",
                               lambda = best_pr2_lam, halflife_years = 3.5)
  } else NULL

  pred_club_lin <- function(df_c, fc_main, fc_p2, al_p2) {
    e_m <- lgt(predict_cricket_linear_physics(fc_main, df_c))
    if (!is.null(fc_p2) && al_p2 > 0) {
      has_p2 <- is.finite(df_c$pr2_bat6_diff) & is.finite(df_c$pr2_bwl5_diff)
      if (any(has_p2)) {
        e_p <- lgt(predict_cricket_linear_physics(fc_p2, df_c[has_p2]))
        e_m[has_p2] <- (1.0 - al_p2) * e_m[has_p2] + al_p2 * e_p
      }
    }
    clip_p(stats::plogis(e_m))
  }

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

  # ---- Move-37 #2: Split Intl vs Franchise Club Mirrored XGBoost ----
  fcols_club_xgb <- setdiff(fcols, c(
    "elo_diff_result", "elo_diff_roster", "total_advantage",
    "team1_elo_result", "team2_elo_result", "team1_elo_roster", "team2_elo_roster",
    "team1_elo_scaled", "team2_elo_scaled"
  ))

  tr_mi <- rbind(di, data.table::copy(.bouncer_mirror_dt(di))[, team1_wins := 1.0 - team1_wins])
  w_ti <- 0.5^(pmax(0, max_yr - tr_mi$match_year) / 5.0)
  dtr_i <- xgboost::xgb.DMatrix(as.matrix(tr_mi[, ..fcols]), label = tr_mi$team1_wins, weight = w_ti)
  xgb_intl_models <- lapply(c(42L, 101L, 777L), function(sd_i) {
    xgboost::xgb.train(
      params = list(
        objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
        eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
        min_child_weight = 25, lambda = 12.0, nthread = 8L, seed = sd_i
      ),
      data = dtr_i, nrounds = 190L, verbose = 0L
    )
  })

  tr_mc <- rbind(dc, data.table::copy(.bouncer_mirror_dt(dc))[, team1_wins := 1.0 - team1_wins])
  w_tc <- 0.5^(pmax(0, max_yr - tr_mc$match_year) / 3.5)
  dtr_c <- xgboost::xgb.DMatrix(as.matrix(tr_mc[, ..fcols_club_xgb]), label = tr_mc$team1_wins, weight = w_tc)
  xgb_club_models <- lapply(c(42L, 101L, 777L), function(sd_i) {
    xgboost::xgb.train(
      params = list(
        objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
        eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
        min_child_weight = 35, lambda = 15.0, nthread = 8L, seed = sd_i
      ),
      data = dtr_c, nrounds = 180L, verbose = 0L
    )
  })

  # Fit linear mapping from linear-physics logit to actual_margin on train_df
  p_tr <- rep(0.5, nrow(dt))
  ii <- which(dt$is_club <= 0.5); ci <- which(dt$is_club > 0.5)
  if (length(ii) > 0L) p_tr[ii] <- predict_cricket_linear_physics(fit_intl, dt[ii])
  if (length(ci) > 0L) p_tr[ci] <- pred_club_lin(dt[ci], fit_club, fit_club_pr2, best_alpha_pr2)
  ok_m <- is.finite(dt$actual_margin)
  m_fit <- stats::lm(y ~ x, data = data.frame(y = dt$actual_margin[ok_m], x = lgt(p_tr[ok_m])))
  m_coef <- stats::coef(m_fit)

  # ---- H1: Walk-Forward Post-Toss Dew x Day/Night Chasing Offset (<=2024 CV) ----
  hum_ok <- dt$humidity_mean[is.finite(dt$humidity_mean)]
  hum_mu <- if (length(hum_ok) > 10L) mean(hum_ok) else 72.0
  hum_sd <- if (length(hum_ok) > 10L) max(1.0, stats::sd(hum_ok)) else 10.0

  make_dew_X <- function(df_in) {
    cs <- ifelse(is.finite(df_in$chasing_side), as.numeric(df_in$chasing_side), 0.0)
    nt <- ifelse(is.finite(df_in$is_night_clean), as.numeric(df_in$is_night_clean), 0.0)
    tf <- ifelse(is.finite(df_in$toss_field_side), as.numeric(df_in$toss_field_side), 0.0)
    hm <- as.numeric(df_in$humidity_mean)
    zh <- ifelse(is.finite(hm), (hm - hum_mu) / hum_sd, 0.0)
    cbind(
      chase = cs,
      chase_night = cs * nt,
      chase_night_hum = cs * nt * zh,
      toss_field_night = tf * nt
    )
  }

  # Generate strictly expanding OOF base logits on 2020-2024
  cv_years <- sort(unique(dt$match_year[dt$match_year >= 2020L & dt$match_year <= 2024L]))
  oof_list <- vector("list", length(cv_years))
  for (k in seq_along(cv_years)) {
    yr <- cv_years[k]
    tr_k <- dt[match_year < yr]
    va_k <- dt[match_year == yr]
    if (nrow(tr_k) < 200L || nrow(va_k) < 20L) next
    fi_k <- fit_cricket_linear_physics(tr_k[is_club <= 0.5], lin_intl, segment_col = "is_female", lambda = best_intl_lam, halflife_years = 5.0)
    fc_k <- fit_cricket_linear_physics(tr_k[is_club > 0.5],  best_club_cols, segment_col = "is_female", lambda = best_club_lam, halflife_years = 3.5)
    tr_ck_pr2 <- tr_k[is_club > 0.5 & is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
    fc_p2_k <- if (best_alpha_pr2 > 0 && nrow(tr_ck_pr2) >= 100L) {
      fit_cricket_linear_physics(tr_ck_pr2, best_pr2_cols, segment_col = "is_female", lambda = best_pr2_lam, halflife_years = 3.5)
    } else NULL
    pl_v <- rep(0.5, nrow(va_k))
    i_v <- which(va_k$is_club <= 0.5); c_v <- which(va_k$is_club > 0.5)
    if (length(i_v) > 0L) pl_v[i_v] <- predict_cricket_linear_physics(fi_k, va_k[i_v])
    if (length(c_v) > 0L) pl_v[c_v] <- pred_club_lin(va_k[c_v], fc_k, fc_p2_k, best_alpha_pr2)

    tr_mk <- rbind(tr_k, data.table::copy(.bouncer_mirror_dt(tr_k))[, team1_wins := 1.0 - team1_wins])
    w_mk <- 0.5^(pmax(0, (yr - 1L) - tr_mk$match_year) / 4.5)
    dtr_k <- xgboost::xgb.DMatrix(as.matrix(tr_mk[, ..fcols]), label = tr_mk$team1_wins, weight = w_mk)
    xm_k <- xgboost::xgb.train(
      params = list(
        objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
        eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
        min_child_weight = 25, lambda = 8.0, nthread = 8L, seed = 42L
      ),
      data = dtr_k, nrounds = 220L, verbose = 0L
    )
    dv1 <- xgboost::xgb.DMatrix(as.matrix(va_k[, ..fcols]))
    dv2 <- xgboost::xgb.DMatrix(as.matrix(.bouncer_mirror_dt(va_k)[, ..fcols]))
    px_v <- 0.5 * (stats::predict(xm_k, dv1) + (1.0 - stats::predict(xm_k, dv2)))

    # Split intl/club XGBoost OOF
    px_s_v <- rep(0.5, nrow(va_k))
    tr_ik <- tr_k[is_club <= 0.5]; tr_ck <- tr_k[is_club > 0.5]
    if (length(i_v) > 0L && nrow(tr_ik) >= 100L) {
      tr_mik <- rbind(tr_ik, data.table::copy(.bouncer_mirror_dt(tr_ik))[, team1_wins := 1.0 - team1_wins])
      w_mik <- 0.5^(pmax(0, (yr - 1L) - tr_mik$match_year) / 5.0)
      dtr_ik <- xgboost::xgb.DMatrix(as.matrix(tr_mik[, ..fcols]), label = tr_mik$team1_wins, weight = w_mik)
      xm_ik <- xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = 25, lambda = 12.0, nthread = 8L, seed = 42L
        ),
        data = dtr_ik, nrounds = 190L, verbose = 0L
      )
      vi <- va_k[i_v]
      dvi1 <- xgboost::xgb.DMatrix(as.matrix(vi[, ..fcols]))
      dvi2 <- xgboost::xgb.DMatrix(as.matrix(.bouncer_mirror_dt(vi)[, ..fcols]))
      px_s_v[i_v] <- 0.5 * (stats::predict(xm_ik, dvi1) + (1.0 - stats::predict(xm_ik, dvi2)))
    }
    if (length(c_v) > 0L && nrow(tr_ck) >= 100L) {
      tr_mck <- rbind(tr_ck, data.table::copy(.bouncer_mirror_dt(tr_ck))[, team1_wins := 1.0 - team1_wins])
      w_mck <- 0.5^(pmax(0, (yr - 1L) - tr_mck$match_year) / 3.5)
      dtr_ck <- xgboost::xgb.DMatrix(as.matrix(tr_mck[, ..fcols_club_xgb]), label = tr_mck$team1_wins, weight = w_mck)
      xm_ck <- xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = 35, lambda = 15.0, nthread = 8L, seed = 42L
        ),
        data = dtr_ck, nrounds = 180L, verbose = 0L
      )
      vc <- va_k[c_v]
      dvc1 <- xgboost::xgb.DMatrix(as.matrix(vc[, ..fcols_club_xgb]))
      dvc2 <- xgboost::xgb.DMatrix(as.matrix(.bouncer_mirror_dt(vc)[, ..fcols_club_xgb]))
      px_s_v[c_v] <- 0.5 * (stats::predict(xm_ck, dvc1) + (1.0 - stats::predict(xm_ck, dvc2)))
    }

    eta_lin_v <- lgt(pl_v)
    eta_xgb_v <- lgt(px_v)
    eta_xsp_v <- lgt(px_s_v)
    seg4_v <- paste0(ifelse(va_k$is_female > 0.5, "F", "M"), "_", ifelse(va_k$is_club > 0.5, "club", "intl"))
    oof_list[[k]] <- data.table::data.table(
      match_year = va_k$match_year,
      is_club = as.numeric(va_k$is_club),
      seg4 = seg4_v,
      y = as.numeric(va_k$team1_wins),
      eta_lin = as.numeric(eta_lin_v),
      eta_xgb = as.numeric(eta_xgb_v),
      eta_xsp = as.numeric(eta_xsp_v)
    )
    oof_list[[k]] <- cbind(oof_list[[k]], as.data.table(make_dew_X(va_k)))
  }
  oof_dt <- data.table::rbindlist(oof_list)
  dew_cols <- c("chase", "chase_night", "chase_night_hum", "toss_field_night")

  # ---- H3 + Move-37 #2: 4-Segment 3-Learner Logit Temperature & Blend Calibration (2021-2024 CV) ----
  seg_names <- c("M_intl", "F_intl", "M_club", "F_club")
  seg_priors <- list(
    M_intl = c(0.45, 0.35, 0.20),
    F_intl = c(0.45, 0.35, 0.20),
    M_club = c(0.45, 0.30, 0.25),
    F_club = c(0.45, 0.30, 0.25)
  )

  fit_seg_ab <- function(sub_dt, lam_cal) {
    out <- list()
    for (sn in seg_names) {
      p0 <- seg_priors[[sn]]
      sd_s <- sub_dt[seg4 == sn]
      if (nrow(sd_s) < 30L) {
        out[[sn]] <- p0
        next
      }
      el <- sd_s$eta_lin; ex <- sd_s$eta_xgb; es <- sd_s$eta_xsp; yy <- sd_s$y
      elm <- c(el, -el); exm <- c(ex, -ex); esm <- c(es, -es); ym <- c(yy, 1.0 - yy)
      n_obs <- nrow(sd_s)
      obj <- function(ab) {
        et <- pmin(20.0, pmax(-20.0, ab[1] * elm + ab[2] * exm + ab[3] * esm))
        p <- stats::plogis(et)
        -mean(ym * log(pmax(1e-7, p)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - p))) +
          0.5 * (lam_cal / n_obs) * sum((ab - p0)^2)
      }
      gr <- function(ab) {
        et <- pmin(20.0, pmax(-20.0, ab[1] * elm + ab[2] * exm + ab[3] * esm))
        p <- stats::plogis(et)
        d <- (p - ym) / length(ym)
        c(sum(d * elm), sum(d * exm), sum(d * esm)) + (lam_cal / n_obs) * (ab - p0)
      }
      opt <- stats::optim(p0, obj, gr, method = "L-BFGS-B", lower = c(0.0, 0.0, 0.0), upper = c(1.6, 1.6, 1.6))
      out[[sn]] <- opt$par
    }
    out
  }

  apply_seg_ab <- function(df_in, ab_map) {
    et <- numeric(nrow(df_in))
    for (sn in seg_names) {
      idx <- which(df_in$seg4 == sn)
      if (length(idx) > 0L) {
        ab <- ab_map[[sn]]
        et[idx] <- ab[1] * df_in$eta_lin[idx] + ab[2] * df_in$eta_xgb[idx] + ab[3] * df_in$eta_xsp[idx]
      }
    }
    et
  }

  oof_21_24 <- oof_dt[match_year >= 2021L]
  cal_years <- sort(unique(oof_21_24$match_year))
  cal_lam_grid <- c(5.0, 15.0, 40.0, 100.0, 250.0, 600.0, 1e6)
  cal_cv_ll <- vapply(cal_lam_grid, function(lc) {
    ll_all <- numeric(0L)
    for (yr in cal_years) {
      ab_k <- fit_seg_ab(oof_21_24[match_year != yr], lc)
      va_o <- oof_21_24[match_year == yr]
      pv <- clip_p(stats::plogis(apply_seg_ab(va_o, ab_k)))
      ll_all <- c(ll_all, -(va_o$y * log(pv) + (1.0 - va_o$y) * log(1.0 - pv)))
    }
    mean(ll_all)
  }, numeric(1L))
  best_cal_lam <- cal_lam_grid[which.min(cal_cv_ll)]
  seg_ab <- fit_seg_ab(oof_21_24, best_cal_lam)
  oof_dt[, eta_base := apply_seg_ab(oof_dt, seg_ab)]

  fit_dew_beta <- function(sub_dt, lam) {
    X <- as.matrix(sub_dt[, ..dew_cols])
    e0 <- sub_dt$eta_base
    yy <- sub_dt$y
    # Exact antisymmetric mirror
    Xm <- rbind(X, -X)
    em <- c(e0, -e0)
    ym <- c(yy, 1.0 - yy)
    n_obs <- nrow(X)
    obj <- function(b) {
      et <- pmin(20.0, pmax(-20.0, em + as.numeric(Xm %*% b)))
      p <- stats::plogis(et)
      -mean(ym * log(pmax(1e-7, p)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - p))) +
        0.5 * (lam / n_obs) * sum(b^2)
    }
    gr <- function(b) {
      et <- pmin(20.0, pmax(-20.0, em + as.numeric(Xm %*% b)))
      p <- stats::plogis(et)
      as.numeric(crossprod(Xm, p - ym)) / length(ym) + (lam / n_obs) * b
    }
    stats::optim(rep(0.0, ncol(X)), obj, gr, method = "BFGS")$par
  }

  # Year-blocked CV over 2020-2024 to select lambda_dew
  lam_grid <- c(5, 15, 40, 100, 250, 600, 2000, 1e6)
  cv_ll <- vapply(lam_grid, function(lam) {
    ll_all <- numeric(0L)
    for (yr in cv_years) {
      tr_o <- oof_dt[match_year != yr]
      va_o <- oof_dt[match_year == yr]
      b_k <- fit_dew_beta(tr_o, lam)
      et_v <- va_o$eta_base + as.numeric(as.matrix(va_o[, ..dew_cols]) %*% b_k)
      pv <- clip_p(stats::plogis(et_v))
      ll_all <- c(ll_all, -(va_o$y * log(pv) + (1.0 - va_o$y) * log(1.0 - pv)))
    }
    mean(ll_all)
  }, numeric(1L))
  best_lam <- lam_grid[which.min(cv_ll)]
  dew_beta <- fit_dew_beta(oof_dt, best_lam)
  names(dew_beta) <- dew_cols

  list(
    name            = "m2_split_xgb_intl_club",
    fit_intl        = fit_intl,
    fit_club        = fit_club,
    fit_club_pr2    = fit_club_pr2,
    alpha_pr2       = best_alpha_pr2,
    xgb_models      = xgb_models,
    xgb_intl_models = xgb_intl_models,
    xgb_club_models = xgb_club_models,
    fcols           = fcols,
    fcols_club_xgb  = fcols_club_xgb,
    seg_ab          = seg_ab,
    cal_lam         = best_cal_lam,
    vrr_mu          = vrr_mu,
    m_int           = unname(m_coef[1]),
    m_slope         = unname(m_coef[2]),
    hum_mu          = hum_mu,
    hum_sd          = hum_sd,
    dew_beta        = dew_beta,
    dew_lam         = best_lam
  )
}

predict_candidate <- function(model, test_x) {
  te <- .bouncer_add_phase_asym(data.table::copy(test_x), model$vrr_mu)
  clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, as.numeric(p)))
  lgt    <- function(p) stats::qlogis(clip_p(p))

  p_lin <- rep(0.5, nrow(te))
  ii <- which(te$is_club <= 0.5)
  ci <- which(te$is_club > 0.5)
  if (length(ii) > 0L) p_lin[ii] <- predict_cricket_linear_physics(model$fit_intl, te[ii])
  if (length(ci) > 0L) {
    te_c <- te[ci]
    e_m <- lgt(predict_cricket_linear_physics(model$fit_club, te_c))
    if (!is.null(model$fit_club_pr2) && model$alpha_pr2 > 0) {
      has_p2 <- is.finite(te_c$pr2_bat6_diff) & is.finite(te_c$pr2_bwl5_diff)
      if (any(has_p2)) {
        e_p <- lgt(predict_cricket_linear_physics(model$fit_club_pr2, te_c[has_p2]))
        e_m[has_p2] <- (1.0 - model$alpha_pr2) * e_m[has_p2] + model$alpha_pr2 * e_p
      }
    }
    p_lin[ci] <- clip_p(stats::plogis(e_m))
  }

  fcols <- model$fcols
  te_mir <- .bouncer_mirror_dt(te)
  dte1 <- xgboost::xgb.DMatrix(as.matrix(te[, ..fcols]))
  dte2 <- xgboost::xgb.DMatrix(as.matrix(te_mir[, ..fcols]))
  p_xgb <- numeric(nrow(te))
  for (m in model$xgb_models) {
    p_xgb <- p_xgb + 0.5 * (stats::predict(m, dte1) + (1.0 - stats::predict(m, dte2))) / length(model$xgb_models)
  }

  p_xsp <- rep(0.5, nrow(te))
  if (length(ii) > 0L) {
    di1 <- xgboost::xgb.DMatrix(as.matrix(te[ii, ..fcols]))
    di2 <- xgboost::xgb.DMatrix(as.matrix(te_mir[ii, ..fcols]))
    pi_s <- numeric(length(ii))
    for (m in model$xgb_intl_models) {
      pi_s <- pi_s + 0.5 * (stats::predict(m, di1) + (1.0 - stats::predict(m, di2))) / length(model$xgb_intl_models)
    }
    p_xsp[ii] <- pi_s
  }
  if (length(ci) > 0L) {
    fc_x <- model$fcols_club_xgb
    dc1 <- xgboost::xgb.DMatrix(as.matrix(te[ci, ..fc_x]))
    dc2 <- xgboost::xgb.DMatrix(as.matrix(te_mir[ci, ..fc_x]))
    pc_s <- numeric(length(ci))
    for (m in model$xgb_club_models) {
      pc_s <- pc_s + 0.5 * (stats::predict(m, dc1) + (1.0 - stats::predict(m, dc2))) / length(model$xgb_club_models)
    }
    p_xsp[ci] <- pc_s
  }

  eta_lin <- lgt(p_lin)
  eta_xgb <- lgt(p_xgb)
  eta_xsp <- lgt(p_xsp)
  seg4_te <- paste0(ifelse(te$is_female > 0.5, "F", "M"), "_", ifelse(te$is_club > 0.5, "club", "intl"))
  eta <- numeric(nrow(te))
  for (sn in names(model$seg_ab)) {
    idx <- which(seg4_te == sn)
    if (length(idx) > 0L) {
      ab <- model$seg_ab[[sn]]
      eta[idx] <- ab[1] * eta_lin[idx] + ab[2] * eta_xgb[idx] + ab[3] * eta_xsp[idx]
    }
  }

  cs <- ifelse(is.finite(te$chasing_side), as.numeric(te$chasing_side), 0.0)
  nt <- ifelse(is.finite(te$is_night_clean), as.numeric(te$is_night_clean), 0.0)
  tf <- ifelse(is.finite(te$toss_field_side), as.numeric(te$toss_field_side), 0.0)
  hm <- as.numeric(te$humidity_mean)
  zh <- ifelse(is.finite(hm), (hm - model$hum_mu) / model$hum_sd, 0.0)
  X_dew <- cbind(cs, cs * nt, cs * nt * zh, tf * nt)
  eta <- eta + as.numeric(X_dew %*% model$dew_beta)

  p_win <- clip_p(stats::plogis(eta))
  pred_margin <- model$m_int + model$m_slope * eta

  data.table::data.table(
    match_id    = as.character(te$match_id),
    pred_win    = p_win,
    pred_margin = as.numeric(pred_margin)
  )
}
