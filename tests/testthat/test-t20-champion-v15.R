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


test_that("canonicalize_cricket_franchise and M_club zero-sum Elo preserve causality, rename continuity, and non-M_club invariance", {
  expect_identical(
    canonicalize_cricket_franchise(c(
      "Royal Challengers Bangalore",
      "Kings XI Punjab",
      "Delhi Daredevils",
      "Rising Pune Supergiants",
      "Dambulla Aura",
      "Dambulla Sixers",
      "B-Love Kandy",
      "Chennai Super Kings",
      NA_character_
    )),
    c(
      "Royal Challengers Bengaluru",
      "Punjab Kings",
      "Delhi Capitals",
      "Rising Pune Supergiant",
      "Dambulla Franchise",
      "Dambulla Franchise",
      "Kandy Franchise",
      "Chennai Super Kings",
      NA_character_
    )
  )

  # Build synthetic history with: rename (RCB Bangalore -> Bengaluru), >90d layoff regression,
  # same-day doubleheader causality, plus F_club and M_intl rows that must NOT change
  df <- data.table::data.table(
    match_id = c("m1", "m2", "m3", "m4", "m5", "m6", "m7"),
    match_date = as.Date(c(
      "2023-04-01", "2023-04-01", "2023-04-05", "2024-03-22",
      "2024-03-25", "2024-03-25", "2024-03-26"
    )),
    t1_m = c(
      "Royal Challengers Bangalore", "Delhi Daredevils", "Kings XI Punjab",
      "Royal Challengers Bengaluru", "India", "Mumbai Indians", "Royal Challengers Bengaluru"
    ),
    t2_m = c(
      "Chennai Super Kings", "Chennai Super Kings", "Royal Challengers Bangalore",
      "Chennai Super Kings", "Australia", "Delhi Capitals", "Punjab Kings"
    ),
    is_club   = c(1, 1, 1, 1, 0, 1, 1),
    is_female = c(0, 0, 0, 0, 0, 1, 0),
    team1_elo_result = c(1900, 1400, 1450, 1500, 1777, 1888, 1500),
    team2_elo_result = c(1800, 1800, 1900, 1950, 1666, 1777, 1450),
    team1_elo_roster = c(1900, 1400, 1450, 1500, 1777, 1888, 1500),
    team2_elo_roster = c(1800, 1800, 1900, 1950, 1666, 1777, 1450),
    elo_diff_result  = c(100, -400, -450, -450, 111, 111, 50),
    elo_diff_roster  = c(100, -400, -450, -450, 111, 111, 50),
    t1_prior_g = c(10, 10, 10, 0, 50, 40, 0),
    t2_prior_g = c(10, 10, 10, 10, 50, 40, 10),
    min_tm_g   = c(10, 10, 10, 0, 50, 40, 0),
    elo_diff_shrunk = c(40, -160, -180, 0, 111, 111, 0),
    team1_elo_scaled = c(4, -1, -0.5, 0, 2.77, 3.88, 0),
    team2_elo_scaled = c(3, 3, 4, 4.5, 1.66, 2.77, -0.5),
    team1_roster_scaled = c(4, -1, -0.5, 0, 2.77, 3.88, 0),
    team2_roster_scaled = c(3, 3, 4, 4.5, 1.66, 2.77, -0.5),
    bat_scoring_diff = rep(0.05, 7),
    bowl_economy_diff = rep(-0.02, 7),
    total_advantage = rep(0.1, 7),
    team1_wins = c(1, 0, 0, 1, 1, 0, 0)
  )

  res <- compute_mens_club_elo_zero_sum(df, K = 20.0, season_regress = 0.35, gap_days = 90.0)

  # Same-day date-batching: CSK starts at 1500 in BOTH m1 and m2 on 2023-04-01
  expect_equal(res$e2[1], 1500.0, tolerance = 1e-12)
  expect_equal(res$e2[2], 1500.0, tolerance = 1e-12)
  expect_equal(res$g2[1], 0.0)
  expect_equal(res$g2[2], 0.0)

  # Exact zero-sum invariant without lazy off-season regression (and exact -0.875 drift
  # when RCB/PBKS have entered 2024 while DD (-10) has not yet played its 2024 opener)
  res_noreg <- compute_mens_club_elo_zero_sum(df, K = 20.0, season_regress = 0.0, gap_days = 90.0)
  expect_equal(mean(res_noreg$state$rating), 1500.0, tolerance = 1e-12)
  expect_equal(mean(res$state$rating), 1500.0 - 0.875, tolerance = 1e-10)

  # Rename continuity: RCB Bengaluru on 2024-03-22 carries RCB Bangalore's regressed rating & 2 prior games
  expect_equal(res$g1[4], 2.0)
  p_pbks_m3 <- 1.0 / (1.0 + 10.0^((1510.0 - 1500.0) / 400.0))
  rcb_after_m3 <- 1510.0 + 20.0 * p_pbks_m3
  expect_equal(res$e1[4], 1500.0 + 0.65 * (rcb_after_m3 - 1500.0), tolerance = 1e-10)
  expect_true(res$e1[4] > 1500.0)

  # Apply strictly touches M_club and leaves M_intl (m5) and F_club (m6) bit-for-bit intact
  out <- apply_mens_club_elo_zero_sum(df, elo_res = res)
  expect_equal(out$team1_elo_result[5:6], df$team1_elo_result[5:6], tolerance = 1e-15)
  expect_equal(out$team2_elo_result[5:6], df$team2_elo_result[5:6], tolerance = 1e-15)
  expect_equal(out$elo_diff_result[5:6],  df$elo_diff_result[5:6],  tolerance = 1e-15)
  expect_equal(out$elo_diff_shrunk[5:6],  df$elo_diff_shrunk[5:6],  tolerance = 1e-15)
  expect_equal(out$total_advantage[5:6],  df$total_advantage[5:6],  tolerance = 1e-15)

  # Exact team-swap antisymmetry when serving from elo_state
  fx <- df[c(4, 5, 6, 7), !c("team1_wins")]
  fx_sw <- mirror_cricket_match_features(fx)
  a1 <- apply_mens_club_elo_zero_sum(fx, elo_state = res$state)
  a2 <- apply_mens_club_elo_zero_sum(fx_sw, elo_state = res$state)
  expect_equal(a1$elo_diff_result[c(1, 4)], -a2$elo_diff_result[c(1, 4)], tolerance = 1e-12)
  expect_equal(a1$elo_diff_shrunk[c(1, 4)], -a2$elo_diff_shrunk[c(1, 4)], tolerance = 1e-12)
  expect_equal(a1$team1_elo_scaled[c(1, 4)], a2$team2_elo_scaled[c(1, 4)], tolerance = 1e-12)
  expect_equal(a1$team1_elo_result[c(2, 3)], fx$team1_elo_result[c(2, 3)], tolerance = 1e-15)

  # Perturbing future m7 result must NOT change earlier pre-match ratings
  df_pert <- data.table::copy(df)
  df_pert[7, team1_wins := 1]
  res_pert <- compute_mens_club_elo_zero_sum(df_pert, K = 20.0, season_regress = 0.35, gap_days = 90.0)
  expect_equal(res$e1, res_pert$e1, tolerance = 1e-15)
  expect_equal(res$ed, res_pert$ed, tolerance = 1e-15)
})


test_that("fit_cricket_t20_v15 persists mens_club_elo_state with exact antisymmetry and slice invariance", {
  skip_if_not_installed("xgboost")
  set.seed(20261231L)
  n <- 160L
  clubs <- c("Royal Challengers Bangalore", "Chennai Super Kings", "Punjab Kings", "Delhi Capitals")
  clubs_new <- c("Royal Challengers Bengaluru", "Chennai Super Kings", "Kings XI Punjab", "Delhi Daredevils")
  t1 <- sample(clubs, n, TRUE)
  t2 <- sample(clubs, n, TRUE)
  same <- t1 == t2
  t2[same] <- ifelse(t1[same] == "Chennai Super Kings", "Punjab Kings", "Chennai Super Kings")
  dates <- as.Date("2022-01-01") + seq_len(n) * 4L

  df <- data.table::data.table(
    match_id = sprintf("mc_%03d", seq_len(n)),
    match_date = dates,
    match_year = as.integer(format(dates, "%Y")),
    t1_m = ifelse(seq_len(n) > 120L, clubs_new[match(t1, clubs)], t1),
    t2_m = ifelse(seq_len(n) > 120L, clubs_new[match(t2, clubs)], t2),
    is_club = rep(1, n),
    is_female = rep(0, n),
    team1_elo_result = rep(1500, n),
    team2_elo_result = rep(1500, n),
    elo_diff_result = rnorm(n, 0, 200),
    elo_diff_shrunk = rnorm(n, 0, 120),
    t1_prior_g = rep(0, n),
    t2_prior_g = rep(0, n),
    min_tm_g = rep(0, n),
    pr2_bat6_diff = rnorm(n, 0, 0.8),
    pr2_bwl5_diff = rnorm(n, 0, 0.8),
    pr2_comp_diff = rnorm(n, 0, 0.8),
    bat_scoring_diff = rnorm(n, 0, 0.05),
    bowl_economy_diff = rnorm(n, 0, 0.05),
    total_advantage = rnorm(n, 0, 0.2),
    team1_is_home = sample(c(-1, 0, 1), n, TRUE),
    chasing_side = rep(0, n),
    toss_field_side = rep(0, n),
    is_night_clean = rep(0, n),
    humidity_mean = rep(70, n),
    actual_margin = rnorm(n, 0, 25),
    team1_wins = sample(c(0, 1), n, TRUE)
  )

  fit <- fit_cricket_t20_v15(df, seeds = 42L, nthread = 1L, min_cv_rows = 500L)
  expect_true(data.table::is.data.table(fit$mens_club_elo_state))
  expect_equal(nrow(fit$mens_club_elo_state), 4L)
  expect_equal(mean(fit$mens_club_elo_state$rating), 1500.0, tolerance = 1e-12)

  te <- df[c(151L, 152L), !c("team1_wins", "actual_margin")]
  p1 <- predict_cricket_t20_v15(fit, te)
  p2 <- predict_cricket_t20_v15(fit, mirror_cricket_match_features(te))
  expect_equal(p1$pred_win + p2$pred_win, c(1.0, 1.0), tolerance = 1e-12)
  p_one <- predict_cricket_t20_v15(fit, te[2L])
  expect_equal(p_one$pred_win, p1$pred_win[2L], tolerance = 1e-12)
})


test_that("Wave 4 M2/M3: seg6 stacker, zero-NA tier-anchored T20I Elo, and linear-first residual XGB preserve <1e-12 symmetry", {
  skip_if_not_installed("xgboost")
  set.seed(20270102L)
  n <- 240L
  # Mix of M_club, F_club, M_intl_fm, F_intl_fm, M_intl_assoc, F_intl_assoc
  segs <- rep(c("M_club", "F_club", "M_intl_fm", "F_intl_fm", "M_intl_assoc", "F_intl_assoc"), each = n %/% 6L)
  is_cl <- as.numeric(segs %in% c("M_club", "F_club"))
  is_fm <- as.numeric(segs %in% c("F_club", "F_intl_fm", "F_intl_assoc"))
  t1 <- ifelse(segs == "M_club", "Mumbai Indians",
        ifelse(segs == "F_club", "Sydney Sixers Women",
        ifelse(segs == "M_intl_fm", "India",
        ifelse(segs == "F_intl_fm", "AUS Women",
        ifelse(segs == "M_intl_assoc", "Nepal", "THA Women")))))
  t2 <- ifelse(segs == "M_club", "Chennai Super Kings",
        ifelse(segs == "F_club", "Melbourne Stars Women",
        ifelse(segs == "M_intl_fm", "Australia",
        ifelse(segs == "F_intl_fm", "SA Women",
        ifelse(segs == "M_intl_assoc", "Uganda", "Rwanda Women")))))
  dates <- as.Date("2020-01-01") + seq_len(n) * 6L

  df <- data.table::data.table(
    match_id = sprintf("w4_%04d", seq_len(n)),
    match_date = dates,
    match_year = as.integer(format(dates, "%Y")),
    t1_m = t1, t2_m = t2,
    is_club = is_cl, is_female = is_fm,
    elo_diff_result = rnorm(n, 0, 120),
    elo_diff_shrunk = rnorm(n, 0, 80),
    kal_eta = rnorm(n, 0, 0.5),
    dr_t = rnorm(n, 0, 0.15),
    dw_t = rnorm(n, 0, 0.15),
    pr2_bat6_diff = rnorm(n, 0, 0.8),
    pr2_bwl5_diff = rnorm(n, 0, 0.8),
    pr2_comp_diff = rnorm(n, 0, 0.8),
    bat_scoring_diff = rnorm(n, 0, 0.06),
    bowl_economy_diff = rnorm(n, 0, 0.06),
    team1_is_home = sample(c(-1, 0, 1), n, TRUE),
    chasing_side = rep(0, n), toss_field_side = rep(0, n),
    is_night_clean = rep(0, n), humidity_mean = rep(70, n),
    actual_margin = rnorm(n, 0, 20),
    team1_wins = sample(c(0, 1), n, TRUE)
  )

  fit <- fit_cricket_t20_v15(df, seeds = 42L, nthread = 1L, min_cv_rows = 500L)
  expect_identical(fit$seg_scheme, "seg6")
  expect_setequal(names(fit$seg_ab), c("M_club", "F_club", "M_intl_fm", "F_intl_fm", "M_intl_assoc", "F_intl_assoc"))
  # Saturated pooled tree weight strictly 0 on intl_assoc!
  expect_equal(fit$seg_ab$M_intl_assoc[2], 0.0, tolerance = 1e-12)
  expect_equal(fit$seg_ab$F_intl_assoc[2], 0.0, tolerance = 1e-12)
  expect_false(is.null(fit$xgb_intl_resid_models))
  expect_true(data.table::is.data.table(fit$intl_elo_state))

  # Unseen FM vs Assoc with NA DB Elo must get tier-anchored 1900 vs 1200 (zero NAs) and exact symmetry
  te_new <- data.table::data.table(
    match_id = c("new_1", "new_2"),
    match_date = as.Date(c("2026-11-15", "2026-11-16")),
    t1_m = c("England", "New Zealand Women"),
    t2_m = c("Mongolia", "Cambodia Women"),
    is_club = c(0, 0),
    is_female = c(0, 1),
    elo_diff_result = c(NA_real_, NA_real_),
    kal_eta = c(1.5, 1.5),
    dr_t = c(0.2, 0.2),
    dw_t = c(0.2, 0.2),
    team1_is_home = c(0, 0)
  )
  p1 <- predict_cricket_t20_v15(fit, te_new)
  p2 <- predict_cricket_t20_v15(fit, mirror_cricket_match_features(te_new))
  expect_true(all(is.finite(p1$pred_win)))
  expect_equal(p1$pred_win + p2$pred_win, c(1.0, 1.0), tolerance = 1e-12)

  # RDS save/load round-trip preserves residual mirrored XGBoost predictions exactly
  tmp_rds <- tempfile(fileext = ".rds")
  on.exit(unlink(tmp_rds), add = TRUE)
  save_cricket_t20_v15(fit, tmp_rds)
  fit_ld <- load_cricket_t20_v15(tmp_rds)
  p_ld <- predict_cricket_t20_v15(fit_ld, te_new)
  expect_equal(p_ld$pred_win, p1$pred_win, tolerance = 1e-12)
})
