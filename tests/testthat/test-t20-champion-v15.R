# Tests for T20 v15 Champion Model & Mirrored Feature Antisymmetry

test_that("mirror_cricket_match_features negates all *_advantage, *_diff*, *_eta, *_side, and swaps team pairs", {
  df <- data.table::data.table(
    match_id = c("m1", "m2"),
    team1 = c("India", "Mumbai Indians"),
    team2 = c("Australia", "Chennai Super Kings"),
    t1_m = c("India", "Mumbai Indians"),
    t2_m = c("Australia", "Chennai Super Kings"),
    team1_elo_result = c(1650, 1520),
    team2_elo_result = c(1500, 1580),
    team1_elo_roster = c(1620, 1540),
    team2_elo_roster = c(1510, 1560),
    team1_elo_scaled = c(1.5, 0.2),
    team2_elo_scaled = c(0.0, 0.8),
    team1_form = c(0.8, 0.4),
    team2_form = c(0.4, 0.6),
    t1_ph_bat_dth = c(0.12, -0.04),
    t2_ph_bat_dth = c(-0.03, 0.09),
    t1_ph_bwl_dth = c(0.08, 0.02),
    t2_ph_bwl_dth = c(-0.05, -0.01),
    t1_prior_g = c(40, 12),
    t2_prior_g = c(35, 25),
    # Antisymmetric diff columns (including non-trailing _diff_result / _diff_roster / _diff_shrunk)
    elo_diff_result = c(150, -60),
    elo_diff_roster = c(110, -20),
    elo_diff_shrunk = c(150, -26.7),
    form_diff = c(0.4, -0.2),
    bat_scoring_diff = c(0.08, -0.05),
    bat_scoring_top5_diff = c(0.10, -0.03),
    bat_survival_diff = c(0.02, -0.01),
    bowl_economy_diff = c(0.06, -0.04),
    bowl_economy_top5_diff = c(0.07, -0.02),
    bowl_strike_diff = c(0.01, -0.02),
    team_runs_skill_diff = c(0.05, -0.03),
    team_wicket_skill_diff = c(0.03, -0.01),
    pr2_bat6_diff = c(1.2, -0.8),
    pr2_bwl5_diff = c(0.9, -0.5),
    pr2_comp_diff = c(1.065, -0.665),
    pp_bat_diff = c(0.04, -0.02),
    dth_bat_diff = c(0.15, -0.13),
    dth_bwl_diff = c(0.13, 0.03),
    rt_diff = c(0.6, -0.3),
    rt_eta = c(0.7, -0.3),
    kal_diff = c(0.5, -0.2),
    kal_eta = c(0.45, -0.18),
    # The 5 previously missed antisymmetric advantage columns
    total_advantage = c(0.55, -0.23),
    h2h_advantage = c(0.25, -0.15),
    overall_bat_advantage = c(0.09, -0.04),
    overall_bowl_advantage = c(0.065, -0.03),
    bat_advantage_high_scoring = c(0.12, -0.07),
    # Sides, interactions, and margins
    home_side = c(1, -1),
    team1_is_home = c(1, -1),
    chasing_side = c(1, -1),
    toss_field_side = c(1, 0),
    chase_x_night = c(1, 0),
    chase_x_night_dew_belt = c(1, 0),
    predicted_margin = c(18.5, -9.2),
    # Complement probability columns
    team1_h2h_win_pct = c(0.75, 0.35),
    kal_p = c(0.61, 0.45),
    # Strictly symmetric context columns (must NOT flip sign)
    venue_run_rate_skill = c(0.4, -0.2),
    venue_avg_score = c(175, 152),
    match_quality = c(75, 50),
    elo_form_interaction = c(0.6, 0.12),
    is_club = c(0, 1),
    is_female = c(0, 1),
    is_night_clean = c(1, 0),
    humidity_mean = c(78, 62),
    team1_wins = c(1, 0)
  )

  mir <- mirror_cricket_match_features(df, flip_target = TRUE)
  expect_true(data.table::is.data.table(mir))

  # Exact team swaps
  expect_equal(mir$team1, df$team2)
  expect_equal(mir$team2, df$team1)
  expect_equal(mir$t1_m, df$t2_m)
  expect_equal(mir$t2_m, df$t1_m)
  expect_equal(mir$team1_elo_result, df$team2_elo_result)
  expect_equal(mir$team2_elo_result, df$team1_elo_result)
  expect_equal(mir$t1_ph_bat_dth, df$t2_ph_bat_dth)
  expect_equal(mir$t2_ph_bat_dth, df$t1_ph_bat_dth)
  expect_equal(mir$t1_prior_g, df$t2_prior_g)
  expect_equal(mir$t2_prior_g, df$t1_prior_g)

  # Exact antisymmetry for ALL *_advantage, bat_advantage_*, and *_diff* columns
  anti_cols <- c(
    "total_advantage", "h2h_advantage", "overall_bat_advantage",
    "overall_bowl_advantage", "bat_advantage_high_scoring",
    "elo_diff_result", "elo_diff_roster", "elo_diff_shrunk",
    "form_diff", "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff",
    "pp_bat_diff", "dth_bat_diff", "dth_bwl_diff",
    "rt_diff", "rt_eta", "kal_diff", "kal_eta",
    "home_side", "team1_is_home", "chasing_side", "toss_field_side",
    "chase_x_night", "chase_x_night_dew_belt", "predicted_margin"
  )
  for (col in anti_cols) {
    expect_equal(mir[[col]], -df[[col]], tolerance = 1e-15, info = paste("Failed antisymmetry on", col))
  }

  # Complement probabilities & flipped target
  expect_equal(mir$team1_h2h_win_pct, 1.0 - df$team1_h2h_win_pct, tolerance = 1e-15)
  expect_equal(mir$kal_p, 1.0 - df$kal_p, tolerance = 1e-15)
  expect_equal(mir$team1_wins, 1.0 - df$team1_wins, tolerance = 1e-15)

  # Strictly symmetric features unchanged
  sym_cols <- c(
    "venue_run_rate_skill", "venue_avg_score", "match_quality",
    "elo_form_interaction", "is_club", "is_female", "is_night_clean", "humidity_mean"
  )
  for (col in sym_cols) {
    expect_equal(mir[[col]], df[[col]], tolerance = 1e-15, info = paste("Symmetric column mutated:", col))
  }

  # Exact involution: mirror(mirror(df)) == df
  dbl <- mirror_cricket_match_features(mir, flip_target = TRUE)
  expect_equal(dbl, df, tolerance = 1e-15)

  # Default flip_target = FALSE keeps team1_wins unchanged and preserves data.frame class
  mir_df <- mirror_cricket_match_features(as.data.frame(df))
  expect_false(data.table::is.data.table(mir_df))
  expect_equal(mir_df$team1_wins, df$team1_wins)
})


test_that("add_cricket_phase_asymmetry_features computes exact antisymmetric H4 nonlinearities", {
  df <- data.table::data.table(
    pp_bat_diff = c(0.10, -0.05),
    dth_bat_diff = c(0.08, -0.12),
    dth_bwl_diff = c(-0.06, 0.04),
    t1_ph_bat_dth = c(0.11, -0.02),
    t2_ph_bat_dth = c(0.03, 0.10),
    t1_ph_bwl_dth = c(-0.02, 0.05),
    t2_ph_bwl_dth = c(0.04, 0.01),
    venue_run_rate_skill = c(0.50, -0.30)
  )
  out <- add_cricket_phase_asymmetry_features(df, vrr_mu = 0.10)
  expect_equal(attr(out, "vrr_mu"), 0.10)
  expect_equal(out$pp_bat_vrr_diff, df$pp_bat_diff * (df$venue_run_rate_skill - 0.10), tolerance = 1e-15)
  expect_equal(out$dth_syn_diff,
               (df$t1_ph_bat_dth * df$t1_ph_bwl_dth) - (df$t2_ph_bat_dth * df$t2_ph_bwl_dth),
               tolerance = 1e-15)
  expect_equal(out$dth_bwl_sq_diff, sign(df$dth_bwl_diff) * (df$dth_bwl_diff^2), tolerance = 1e-15)

  # Antisymmetry under mirroring
  out_mir <- add_cricket_phase_asymmetry_features(mirror_cricket_match_features(df), vrr_mu = 0.10)
  for (cc in c("pp_bat_vrr_diff", "dth_bwl_vrr_diff", "dth_bat_vrr_diff",
               "dth_syn_diff", "dth_bwl_sq_diff", "pp_bat_sq_diff")) {
    expect_equal(out_mir[[cc]], -out[[cc]], tolerance = 1e-15)
  }
})


test_that("fit_cricket_t20_v15 and predict_cricket_t20_v15 enforce antisymmetry, pre-toss zero offset, and RDS serialization", {
  skip_if_not_installed("xgboost")
  set.seed(20261215L)

  n <- 320L
  is_cl <- rep(c(0, 1), each = n / 2L)
  is_fm <- rep(c(0, 1), times = n / 2L)
  elo1 <- 1500 + rnorm(n, 0, 90)
  elo2 <- 1500 + rnorm(n, 0, 90)
  elo_diff <- elo1 - elo2
  pr2_b6 <- rnorm(n, 0, 1.0)
  pr2_b5 <- rnorm(n, 0, 1.0)
  bat_sc <- rnorm(n, 0, 0.08)
  bwl_ec <- rnorm(n, 0, 0.08)
  form_d <- rnorm(n, 0, 0.25)
  h2h_adv <- rnorm(n, 0, 0.20)
  home_s <- sample(c(-1, 0, 1), n, TRUE)
  chase_s <- sample(c(-1, 1), n, TRUE)
  is_ngt <- sample(c(0, 1), n, TRUE)
  tf_s <- ifelse(chase_s == 1, 1, -1) * sample(c(0, 1), n, TRUE)
  hum <- rnorm(n, 72, 10)
  vrr <- rnorm(n, 0, 0.25)
  t1_db <- rnorm(n, 0, 0.06); t2_db <- rnorm(n, 0, 0.06)
  t1_dw <- rnorm(n, 0, 0.06); t2_dw <- rnorm(n, 0, 0.06)

  eta_true <- ifelse(
    is_cl == 0,
    0.009 * elo_diff + 0.45 * pr2_b6 + 0.35 * pr2_b5 + 0.20 * home_s + 0.18 * chase_s * is_ngt,
    0.70 * pr2_b6 + 0.55 * pr2_b5 + 0.20 * home_s + 0.18 * chase_s * is_ngt
  )
  y <- as.integer(runif(n) < stats::plogis(eta_true))
  dates <- as.Date("2020-01-01") + seq_len(n) * 5L

  df <- data.table::data.table(
    match_id = sprintf("t20_%04d", seq_len(n)),
    match_date = dates,
    match_year = as.integer(format(dates, "%Y")),
    is_club = is_cl,
    is_female = is_fm,
    team1_elo_result = elo1,
    team2_elo_result = elo2,
    elo_diff_result = elo_diff,
    elo_diff_shrunk = ifelse(is_cl == 1, 0.5 * elo_diff, elo_diff),
    pr2_bat6_diff = pr2_b6,
    pr2_bwl5_diff = pr2_b5,
    pr2_comp_diff = 0.55 * pr2_b6 + 0.45 * pr2_b5,
    bat_scoring_diff = bat_sc,
    bat_scoring_top5_diff = bat_sc * 1.1,
    bowl_economy_diff = bwl_ec,
    bowl_economy_top5_diff = bwl_ec * 1.1,
    overall_bat_advantage = bat_sc * 1.05,
    overall_bowl_advantage = bwl_ec * 1.05,
    total_advantage = (elo_diff / 100 + bat_sc + bwl_ec) / 3,
    bat_advantage_high_scoring = bat_sc * vrr,
    form_diff = form_d,
    h2h_advantage = h2h_adv,
    team1_is_home = home_s,
    venue_run_rate_skill = vrr,
    t1_ph_bat_dth = t1_db,
    t2_ph_bat_dth = t2_db,
    t1_ph_bwl_dth = t1_dw,
    t2_ph_bwl_dth = t2_dw,
    pp_bat_diff = rnorm(n, 0, 0.05),
    dth_bat_diff = t1_db - t2_db,
    dth_bwl_diff = t1_dw - t2_dw,
    chasing_side = chase_s,
    is_night_clean = is_ngt,
    toss_field_side = tf_s,
    humidity_mean = hum,
    actual_margin = 25 * eta_true + rnorm(n, 0, 15),
    team1_wins = y
  )

  fit <- fit_cricket_t20_v15(df, seeds = 42L, nthread = 2L, min_cv_rows = 500L)
  expect_s3_class(fit, "cricket_t20_v15")

  # Test slice with both Intl and Club, Male and Female
  te <- df[c(1L, 2L, 161L, 162L), !c("team1_wins", "actual_margin")]

  # 1. Exact orientation antisymmetry on post-toss matches
  p1 <- predict_cricket_t20_v15(fit, te)
  p2 <- predict_cricket_t20_v15(fit, mirror_cricket_match_features(te))
  expect_equal(p1$pred_win + p2$pred_win, rep(1.0, nrow(te)), tolerance = 1e-12)
  expect_equal(p1$eta_pre_toss + p2$eta_pre_toss, rep(0.0, nrow(te)), tolerance = 1e-12)
  expect_equal(p1$dew_offset + p2$dew_offset, rep(0.0, nrow(te)), tolerance = 1e-12)

  # 2. Slice invariance (single row vs batch)
  p_single <- predict_cricket_t20_v15(fit, te[3L])
  expect_equal(p_single$pred_win, p1$pred_win[3L], tolerance = 1e-12)
  expect_equal(p_single$pred_margin, p1$pred_margin[3L], tolerance = 1e-12)

  # 3. Pre-toss clean degradation: when chasing_side & toss_field_side are NA/0, dew_offset == 0.0
  te_pre <- data.table::copy(te)
  te_pre[, `:=`(chasing_side = NA_real_, toss_field_side = NA_real_)]
  p_pre <- predict_cricket_t20_v15(fit, te_pre)
  expect_equal(p_pre$dew_offset, rep(0.0, nrow(te_pre)), tolerance = 1e-15)
  expect_equal(p_pre$eta_pre_toss, p1$eta_pre_toss, tolerance = 1e-12)

  # 4. RDS save/load round-trip via UBJ raw serialization
  tmp_rds <- tempfile(fileext = ".rds")
  on.exit(unlink(tmp_rds), add = TRUE)
  save_cricket_t20_v15(fit, tmp_rds)
  fit_loaded <- load_cricket_t20_v15(tmp_rds)
  p_loaded <- predict_cricket_t20_v15(fit_loaded, te)
  expect_equal(p_loaded$pred_win, p1$pred_win, tolerance = 1e-12)
  expect_equal(p_loaded$pred_margin, p1$pred_margin, tolerance = 1e-12)
})
