test_that("calc_prop_probabilities satisfies monotonicity, [0,1] bounds, and ZINB mean preservation", {
  mu_grid <- c(0, 0.01, 1.5, 10, 25, 45, 90)
  for (k in c(0.4, 0.85, 3.0, 25.0)) {
    for (p0 in c(0.0, 0.08, 0.22)) {
      probs <- calc_prop_probabilities(mu_grid, size = k, thresholds = c(20L, 30L, 50L), pi0 = p0)
      expect_true(is.matrix(probs))
      expect_equal(colnames(probs), c("p_20plus", "p_30plus", "p_50plus"))
      expect_true(all(is.finite(probs)))
      expect_true(all(probs >= 0.0 & probs <= 1.0))
      # Strict monotonicity across ascending thresholds
      expect_true(all(probs[, "p_50plus"] <= probs[, "p_30plus"] + 1e-12))
      expect_true(all(probs[, "p_30plus"] <= probs[, "p_20plus"] + 1e-12))
      # Zero mean produces zero probability for any positive threshold
      expect_equal(unname(probs[1L, ]), c(0.0, 0.0, 0.0))
    }
  }

  # Wicket thresholds monotonicity
  wprobs <- calc_prop_probabilities(c(0.5, 1.2, 2.4), size = 4.0, thresholds = c(1L, 2L, 3L))
  expect_true(all(wprobs[, "p_3plus"] <= wprobs[, "p_2plus"]))
  expect_true(all(wprobs[, "p_2plus"] <= wprobs[, "p_1plus"]))
  expect_true(all(wprobs >= 0.0 & wprobs <= 1.0))

  # Mean-preserving ZINB check: E[X] = sum_{m=1..Inf} P(X >= m) == mu
  mu_test <- 24.0
  k_test <- 0.90
  pi0_test <- 0.12
  tail_probs <- calc_prop_probabilities(rep(mu_test, 1L), size = k_test, thresholds = 1:500, pi0 = pi0_test)
  expect_equal(sum(tail_probs), mu_test, tolerance = 1e-3)
})


test_that("fit_count_dispersion and negbin_log_loss behave properly on synthetic NegBin data", {
  set.seed(42)
  n <- 3000L
  mu_true <- stats::runif(n, 8, 40)
  k_true <- 1.2
  y <- stats::rnbinom(n, size = k_true, mu = mu_true)

  disp <- fit_count_dispersion(y, mu_true, allow_zi = FALSE, min_k = 0.25, max_k = 50.0)
  expect_true(is.finite(disp$size))
  expect_equal(disp$pi0, 0.0)
  expect_true(abs(disp$size - k_true) < 0.25)

  ll_good <- negbin_log_loss(y, mu_true, size = disp$size)
  ll_bad  <- negbin_log_loss(y, rep(mean(y), n), size = disp$size)
  expect_true(is.finite(ll_good) && is.finite(ll_bad))
  expect_lt(ll_good, ll_bad)
})


# Helper to construct deterministic synthetic cricket dataset for causal & sensitivity tests
make_synthetic_cricket_data <- function(n_matches = 60L, seed = 101L) {
  set.seed(seed)
  dates <- as.Date("2024-01-01") + seq_len(n_matches) * 3L
  venues <- c("FlatGround", "BowlerBowl", "NeutralPark")
  teams <- c("Alpha", "Beta", "Gamma", "Delta")
  bat_rows <- list()
  bowl_rows <- list()

  for (m in seq_len(n_matches)) {
    mid <- sprintf("M%03d", m)
    dt <- dates[m]
    ven <- venues[(m - 1L) %% length(venues) + 1L]
    v_run_eff <- if (ven == "FlatGround") 0.30 else if (ven == "BowlerBowl") -0.25 else 0.0
    v_wkt_eff <- if (ven == "FlatGround") -0.015 else if (ven == "BowlerBowl") 0.020 else 0.0
    v_bnd_eff <- if (ven == "FlatGround") 0.20 else if (ven == "BowlerBowl") 0.10 else 0.15

    t1 <- teams[(m - 1L) %% 4L + 1L]
    t2 <- teams[(m) %% 4L + 1L]

    for (inn in 1:2) {
      bteam <- if (inn == 1L) t1 else t2
      wteam <- if (inn == 1L) t2 else t1
      # 7 batters per innings
      for (pos in 1:7) {
        pid <- sprintf("%s_B%d", bteam, pos)
        skill_rpb <- 1.35 - 0.05 * (pos - 1) + (if (bteam == "Alpha") 0.12 else 0.0)
        opp_r_eff <- if (wteam == "Delta") 0.18 else if (wteam == "Beta") -0.15 else 0.0
        exp_b <- max(4.0, (26.0 - 2.6 * (pos - 1)) * (1.0 - 5.0 * v_wkt_eff) * (if (inn == 2L && pos >= 6L) 0.75 else 1.0))
        bf <- max(1L, stats::rnbinom(1L, size = 3.0, mu = exp_b))
        rpb_real <- max(0.3, skill_rpb + v_run_eff + opp_r_eff)
        runs <- stats::rpois(1L, lambda = bf * rpb_real)
        bnd_rate <- max(0.03, v_bnd_eff + 0.04 * (rpb_real - 1.2))
        bnds <- min(runs %/% 4L, stats::rpois(1L, lambda = bf * bnd_rate))

        bat_rows[[length(bat_rows) + 1L]] <- data.table::data.table(
          match_id = mid, match_date = dt, innings = inn,
          team = bteam, opponent = wteam, venue = ven,
          player_id = pid, batting_position = pos,
          balls_faced = bf, runs = runs, boundaries = bnds,
          dismissed = as.integer(stats::runif(1L) < 0.75),
          bat_raa_run = runs - 1.22 * bf,
          bat_waa = 0.05 * bf - 0.75,
          venue_run_rate = v_run_eff,
          venue_wicket_rate = v_wkt_eff,
          venue_boundary_rate = v_bnd_eff,
          opp_bowl_runs_skill = opp_r_eff,
          opp_bowl_wkt_skill = -0.05 * opp_r_eff,
          own_bat_runs_skill = if (bteam == "Alpha") 0.12 else 0.0,
          comp_tier = 1L, is_international = 0L, is_home = as.integer(inn == 1L)
        )
      }

      # 5 bowlers per innings
      for (k in 1:5) {
        pid <- sprintf("%s_W%d", wteam, k)
        style <- if (k <= 3L) "rfm" else "ob"
        ov <- if (k <= 4L) 4.0 else 3.0
        pp_o <- if (k <= 2L) 2.0 else 0.0
        death_o <- if (k %in% c(1L, 3L)) 2.0 else 0.0
        mid_o <- max(0.0, ov - pp_o - death_o)
        exp_w <- ov * (0.34 + 6.0 * v_wkt_eff + 0.12 * (death_o / ov))
        wkts <- stats::rpois(1L, lambda = max(0.1, exp_w))
        exp_rc <- ov * (8.0 + 4.5 * v_run_eff + 1.2 * (death_o / ov))
        rc <- stats::rpois(1L, lambda = max(2.0, exp_rc))

        bowl_rows[[length(bowl_rows) + 1L]] <- data.table::data.table(
          match_id = mid, match_date = dt, innings = inn,
          team = wteam, opponent = bteam, venue = ven,
          player_id = pid, bowling_style = style,
          balls_bowled = as.integer(ov * 6L),
          runs_conceded = rc, wickets = wkts,
          pp_overs = pp_o, mid_overs = mid_o, death_overs = death_o,
          bowl_raa_run = 8.0 * ov - rc,
          bowl_waa = wkts - 0.35 * ov,
          venue_run_rate = v_run_eff,
          venue_wicket_rate = v_wkt_eff,
          venue_boundary_rate = v_bnd_eff,
          opp_bat_runs_skill = if (bteam == "Alpha") 0.12 else 0.0,
          opp_bat_wkt_skill = 0.0,
          comp_tier = 1L, is_international = 0L, is_home = as.integer(inn == 2L)
        )
      }
    }
  }

  list(
    batting = data.table::rbindlist(bat_rows),
    bowling = data.table::rbindlist(bowl_rows)
  )
}


test_that("build_player_forecast_features enforces strict zero-leak causal ordering", {
  syn <- make_synthetic_cricket_data(n_matches = 25L, seed = 202L)
  # Strip pre-supplied skills so internal causal team & venue rolling features are also verified
  bat_base <- data.table::copy(syn$batting)[, !c("venue_run_rate", "venue_wicket_rate", "venue_boundary_rate",
                                                 "opp_bowl_runs_skill", "opp_bowl_wkt_skill", "own_bat_runs_skill"), with = FALSE]
  bowl_base <- data.table::copy(syn$bowling)[, !c("venue_run_rate", "venue_wicket_rate", "venue_boundary_rate",
                                                  "opp_bat_runs_skill", "opp_bat_wkt_skill"), with = FALSE]

  f_orig <- build_player_forecast_features(bat_base, bowl_base, format = "t20")

  # Perturb FUTURE matches on the final 5 dates drastically
  cutoff_dt <- sort(unique(bat_base$match_date))[20L]
  bat_pert <- data.table::copy(bat_base)
  bowl_pert <- data.table::copy(bowl_base)
  bat_pert[match_date > cutoff_dt, `:=`(runs = 500L, balls_faced = 100L, boundaries = 80L)]
  bowl_pert[match_date > cutoff_dt, `:=`(wickets = 10L, runs_conceded = 200L)]

  f_pert <- build_player_forecast_features(bat_pert, bowl_pert, format = "t20")

  # Every causal feature on dates <= cutoff_dt MUST be bit-for-bit identical!
  bat_cols <- c(
    "eb_rpb", "eb_balls_per_inn", "eb_boundary_rate", "eb_survival_rate",
    "eb_bat_raa_pb", "eb_bat_waa_pb", "recent10_runs", "recent10_balls",
    "venue_run_rate", "venue_wicket_rate", "venue_boundary_rate",
    "opp_bowl_runs_skill", "opp_bowl_wkt_skill", "own_bat_runs_skill",
    "baseline_career_runs", "baseline_last10_runs", "baseline_slot_runs"
  )
  b1 <- f_orig$batting[match_date <= cutoff_dt, ..bat_cols]
  b2 <- f_pert$batting[match_date <= cutoff_dt, ..bat_cols]
  expect_equal(b1, b2, tolerance = 0)

  bowl_cols <- c(
    "eb_wkts_per_over", "eb_overs_per_match", "eb_econ",
    "pp_over_share", "mid_over_share", "death_over_share",
    "venue_run_rate", "venue_wicket_rate", "venue_pace_spin_wkt_diff",
    "opp_bat_runs_skill", "opp_bat_wkt_skill",
    "baseline_career_wickets", "baseline_last10_wickets", "baseline_role_wickets"
  )
  w1 <- f_orig$bowling[match_date <= cutoff_dt, ..bowl_cols]
  w2 <- f_pert$bowling[match_date <= cutoff_dt, ..bowl_cols]
  expect_equal(w1, w2, tolerance = 0)
})


test_that("fitted forecaster respects train_cutoff, batting-order sensitivity, venue sensitivity, and prop monotonicity", {
  syn <- make_synthetic_cricket_data(n_matches = 70L, seed = 303L)
  feats <- build_player_forecast_features(syn$batting, syn$bowling, format = "t20")

  cutoff_dt <- sort(unique(feats$batting$match_date))[55L]
  model <- fit_player_stat_forecaster(
    bat_features = feats$batting,
    bowl_features = feats$bowling,
    format = "t20",
    train_cutoff = cutoff_dt
  )
  expect_s3_class(model, "bouncer_player_stat_forecaster")
  expect_equal(model$batting$n_train, nrow(feats$batting[match_date <= cutoff_dt]))
  expect_equal(model$bowling$n_train, nrow(feats$bowling[match_date <= cutoff_dt]))

  # Predict on untouched holdout
  oos_bat <- feats$batting[match_date > cutoff_dt]
  oos_bowl <- feats$bowling[match_date > cutoff_dt]
  preds <- predict_player_stat_forecasts(model, bat_features = oos_bat, bowl_features = oos_bowl)

  expect_true(all(is.finite(preds$batting$pred_runs) & preds$batting$pred_runs > 0))
  expect_true(all(is.finite(preds$batting$pred_boundaries) & preds$batting$pred_boundaries > 0))
  expect_true(all(preds$batting$p_runs_50plus <= preds$batting$p_runs_30plus + 1e-12))
  expect_true(all(preds$batting$p_runs_30plus <= preds$batting$p_runs_20plus + 1e-12))
  expect_true(all(preds$bowling$p_wickets_3plus <= preds$bowling$p_wickets_2plus + 1e-12))
  expect_true(all(preds$bowling$p_wickets_2plus <= preds$bowling$p_wickets_1plus + 1e-12))

  # 1. Batting-order sensitivity: identical player at #1 (opener) vs #7 (finisher)
  template_bat <- data.table::copy(oos_bat[1L])
  template_bat[, `:=`(
    eb_rpb = 1.25, eb_boundary_rate = 0.15, eb_balls_per_inn = 18.0,
    eb_exp_balls_surv = 22.0, recent10_balls = 18.0, recent10_rpb_diff = 0.0,
    eb_bat_raa_pb = 0.05, eb_bat_waa_pb = 0.0, bat_pos_shift = 0.0,
    venue_run_rate = 0.0, venue_wicket_rate = 0.0, venue_boundary_rate = 0.15,
    opp_bowl_runs_skill = 0.0, opp_bowl_wkt_skill = 0.0, own_bat_runs_skill = 0.0,
    innings = 1L, is_chase = 0L
  )]
  opener_row <- data.table::copy(template_bat)[, `:=`(batting_position = 1L, bat_pos_clamped = 1L, bat_slot = "TOP3")]
  finisher_row <- data.table::copy(template_bat)[, `:=`(batting_position = 7L, bat_pos_clamped = 7L, bat_slot = "FIN7P")]

  p_ord <- predict_player_stat_forecasts(model, bat_features = rbind(opener_row, finisher_row))$batting
  expect_gt(p_ord$pred_balls[1L], p_ord$pred_balls[2L])
  expect_gt(p_ord$pred_runs[1L], p_ord$pred_runs[2L])
  expect_gt(p_ord$p_runs_30plus[1L], p_ord$p_runs_30plus[2L])
  expect_gt(p_ord$p_runs_50plus[1L], p_ord$p_runs_50plus[2L])

  # 2. Venue sensitivity: flat high-scoring ground vs bowler-friendly ground
  flat_bat <- data.table::copy(opener_row)[, `:=`(
    venue_run_rate = 0.30, venue_wicket_rate = -0.015, venue_boundary_rate = 0.21
  )]
  green_bat <- data.table::copy(opener_row)[, `:=`(
    venue_run_rate = -0.25, venue_wicket_rate = 0.020, venue_boundary_rate = 0.09
  )]
  p_ven_bat <- predict_player_stat_forecasts(model, bat_features = rbind(flat_bat, green_bat))$batting
  expect_gt(p_ven_bat$pred_runs[1L], p_ven_bat$pred_runs[2L])
  expect_gt(p_ven_bat$pred_boundaries[1L], p_ven_bat$pred_boundaries[2L])

  # Bowler venue sensitivity: flat ground yields higher economy/runs conceded; bowler-friendly yields more wickets
  template_bowl <- data.table::copy(oos_bowl[1L])
  template_bowl[, `:=`(
    eb_wkts_per_over = 0.36, eb_overs_per_match = 3.8, eb_econ = 8.0,
    recent10_overs = 3.8, recent10_econ_diff = 0.0,
    pp_over_share = 0.25, death_over_share = 0.25, bowler_style_group = "pace",
    opp_bat_runs_skill = 0.0, opp_bat_wkt_skill = 0.0, is_defending = 0L
  )]
  flat_bowl <- data.table::copy(template_bowl)[, `:=`(
    venue_run_rate = 0.30, venue_wicket_rate = -0.015, venue_boundary_rate = 0.21
  )]
  green_bowl <- data.table::copy(template_bowl)[, `:=`(
    venue_run_rate = -0.25, venue_wicket_rate = 0.020, venue_boundary_rate = 0.09
  )]
  p_ven_bowl <- predict_player_stat_forecasts(model, bowl_features = rbind(flat_bowl, green_bowl))$bowling
  expect_gt(p_ven_bowl$pred_runs_conceded[1L], p_ven_bowl$pred_runs_conceded[2L])
  expect_gt(p_ven_bowl$pred_economy[1L], p_ven_bowl$pred_economy[2L])
  expect_gt(p_ven_bowl$pred_wickets[2L], p_ven_bowl$pred_wickets[1L])
})


test_that("bottom-up XI team total aggregation and hybrid blend work cleanly", {
  xi <- data.table::data.table(
    match_id = rep(c("M1", "M2"), each = 11L),
    innings = 1L,
    team = rep(c("StrongXI", "WeakXI"), each = 11L),
    batting_position = rep(1:11, times = 2L),
    pred_runs = c(seq(36, 6, length.out = 11L), seq(22, 4, length.out = 11L))
  )
  bu <- predict_bottom_up_team_total(xi, format = "t20")
  expect_equal(nrow(bu), 2L)
  expect_gt(bu[team == "StrongXI", bottom_up_total], bu[team == "WeakXI", bottom_up_total])
  expect_true(all(bu$bottom_up_total > bu$bottom_up_batter_runs))

  set.seed(7)
  n <- 100L
  td <- stats::rnorm(n, 165, 15)
  bu_v <- td + stats::rnorm(n, -5, 12)
  actual <- 0.55 * (bu_v + 5) + 0.45 * td + stats::rnorm(n, 0, 18)
  hfit <- fit_team_total_hybrid(data.frame(actual_total = actual, bottom_up_total = bu_v, top_down_total = td))
  expect_true(hfit$w_bottom_up >= 0.0 && hfit$w_bottom_up <= 1.0)
  hpred <- predict_team_total_hybrid(hfit, bu_v, td)
  expect_equal(length(hpred), n)
  expect_true(all(is.finite(hpred)))
})


test_that("BOUNCER v4.1 unconditional exposure (v4_exp_bat_balls / v4_exp_bowl_balls) is strictly causal and improves exposure sensitivity", {
  syn <- make_synthetic_cricket_data(n_matches = 60L, seed = 404L)
  # Build full squad appearances (11 players per team, including non-batting/non-bowling matches)
  sq <- unique(rbind(
    syn$batting[, .(match_id, match_date, player_id)],
    syn$bowling[, .(match_id, match_date, player_id)]
  ))

  f_orig <- build_player_forecast_features(
    syn$batting, syn$bowling, format = "t20", squad_appearances = sq
  )
  expect_true(all(c("v4_exp_bat_balls", "has_v4_exp_bat") %in% names(f_orig$batting)))
  expect_true(all(c("v4_exp_bowl_balls", "has_v4_exp_bowl", "v4_exp_bowl_overs") %in% names(f_orig$bowling)))
  expect_true(all(f_orig$batting$has_v4_exp_bat == 1L))
  expect_true(all(f_orig$bowling$has_v4_exp_bowl == 1L))

  # Zero-leakage check: drastically perturb future matches after cutoff_dt
  cutoff_dt <- sort(unique(syn$batting$match_date))[45L]
  bat_pert <- data.table::copy(syn$batting)
  bowl_pert <- data.table::copy(syn$bowling)
  bat_pert[match_date > cutoff_dt, balls_faced := 90L]
  bowl_pert[match_date > cutoff_dt, balls_bowled := 24L]

  f_pert <- build_player_forecast_features(
    bat_pert, bowl_pert, format = "t20", squad_appearances = sq
  )
  expect_equal(
    f_orig$batting[match_date <= cutoff_dt, v4_exp_bat_balls],
    f_pert$batting[match_date <= cutoff_dt, v4_exp_bat_balls],
    tolerance = 0
  )
  expect_equal(
    f_orig$bowling[match_date <= cutoff_dt, v4_exp_bowl_balls],
    f_pert$bowling[match_date <= cutoff_dt, v4_exp_bowl_balls],
    tolerance = 0
  )

  # Model fit & predict with v4_exp features wired in
  model <- fit_player_stat_forecaster(
    bat_features = f_orig$batting,
    bowl_features = f_orig$bowling,
    format = "t20",
    train_cutoff = cutoff_dt
  )
  expect_true("log_v4_exp_bat" %in% names(stats::coef(model$batting$fit_balls)))
  expect_true("v4_exp_bowl_overs" %in% names(stats::coef(model$bowling$fit_overs)))

  preds <- predict_player_stat_forecasts(
    model,
    bat_features = f_orig$batting[match_date > cutoff_dt],
    bowl_features = f_orig$bowling[match_date > cutoff_dt]
  )
  expect_true(all(is.finite(preds$batting$pred_runs) & preds$batting$pred_runs > 0))
  expect_true(all(is.finite(preds$bowling$pred_overs) & preds$bowling$pred_overs >= 0.5))
  expect_true(all(is.finite(preds$bowling$pred_economy) & preds$bowling$pred_economy > 0))
})
