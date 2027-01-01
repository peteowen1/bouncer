test_that("fit_cricket_linear_physics enforces exact antisymmetry and tail separation", {
  set.seed(123)
  n <- 400L
  df <- data.frame(
    match_date = as.Date("2020-01-01") + seq_len(n) * 3L,
    is_club = rep(c(0, 1), each = n / 2L),
    elo_diff_result = rnorm(n, 0, 150),
    pr2_bat6_diff = rnorm(n, 0, 1.0),
    spin_x_venue_diff = rnorm(n, 0, 0.5)
  )
  # Strong Intl signal, softer Club signal (mirrors real cricket!)
  eta_true <- ifelse(df$is_club == 0,
                     0.012 * df$elo_diff_result + 0.8 * df$pr2_bat6_diff,
                     0.004 * df$elo_diff_result + 0.3 * df$pr2_bat6_diff)
  df$team1_wins <- as.integer(runif(n) < stats::plogis(eta_true))

  fit <- fit_cricket_linear_physics(
    df,
    feature_cols = c("elo_diff_result", "pr2_bat6_diff", "spin_x_venue_diff"),
    segment_col = "is_club"
  )

  expect_s3_class(fit, "cricket_linear_physics")
  expect_true(all(c("0", "1") %in% names(fit$segments)))

  # Exact orientation antisymmetry: p(X) + p(-X) == 1.0 to machine precision
  nd_pos <- data.frame(is_club = c(0, 1), elo_diff_result = c(300, 150),
                       pr2_bat6_diff = c(1.5, -0.5), spin_x_venue_diff = c(0.4, -0.2))
  nd_neg <- nd_pos
  nd_neg$elo_diff_result <- -nd_pos$elo_diff_result
  nd_neg$pr2_bat6_diff <- -nd_pos$pr2_bat6_diff
  nd_neg$spin_x_venue_diff <- -nd_pos$spin_x_venue_diff

  p_pos <- predict_cricket_linear_physics(fit, nd_pos)
  p_neg <- predict_cricket_linear_physics(fit, nd_neg)
  expect_equal(p_pos + p_neg, c(1.0, 1.0), tolerance = 1e-12)

  # Extreme international mismatch should NOT clip at 0.85
  nd_mismatch <- data.frame(is_club = 0, elo_diff_result = 500, pr2_bat6_diff = 2.0, spin_x_venue_diff = 0)
  expect_gt(predict_cricket_linear_physics(fit, nd_mismatch), 0.92)

  # All-zero / all-NA neutral input predicts exact 0.5
  nd_na <- data.frame(is_club = c(0, 1), elo_diff_result = c(NA, 0),
                      pr2_bat6_diff = c(NA, 0), spin_x_venue_diff = c(NA, 0))
  expect_equal(predict_cricket_linear_physics(fit, nd_na), c(0.5, 0.5), tolerance = 1e-12)
})

test_that("blend_cricket_v9_hybrid and fit_cricket_v9_weights preserve symmetry and bounds", {
  p_lin <- c(0.90, 0.30, 0.50)
  p_xgb <- c(0.80, 0.40, 0.50)
  is_cl <- c(0, 1, 0)

  b1 <- blend_cricket_v9_hybrid(p_lin, p_xgb, is_club = is_cl, w_intl = 0.75, w_club = 0.45)
  b2 <- blend_cricket_v9_hybrid(1 - p_lin, 1 - p_xgb, is_club = is_cl, w_intl = 0.75, w_club = 0.45)
  expect_equal(b1 + b2, c(1, 1, 1), tolerance = 1e-12)
  expect_equal(b1[3], 0.5, tolerance = 1e-12)
  expect_true(b1[1] > p_xgb[1] && b1[1] < p_lin[1])

  set.seed(7)
  n <- 600L
  is_c <- rep(c(0, 1), each = 300L)
  p_true <- stats::plogis(rnorm(n, 0, 1.2))
  y <- as.integer(runif(n) < p_true)
  # Make linear better on intl, xgb better on club
  pl <- ifelse(is_c == 0, p_true, stats::plogis(0.3 * stats::qlogis(p_true)))
  px <- ifelse(is_c == 0, stats::plogis(0.3 * stats::qlogis(p_true)), p_true)
  w <- fit_cricket_v9_weights(y, pl, px, is_club = is_c, min_rows = 100L)
  expect_gt(w$w_intl, 0.65)
  expect_lt(w$w_club, 0.35)
})

test_that("add_cricket_roster_first_features shrinks new franchise Elo and tags seg4", {
  df <- data.frame(
    match_id = c("m1", "m2", "m3"),
    match_date = as.Date(c("2024-03-22", "2024-03-26", "2024-03-30")),
    team1_id = c("LSG_m_c", "LSG_m_c", "IND_f_i"),
    team2_id = c("CSK_m_c", "MI_m_c", "AUS_f_i"),
    is_club = c(1, 1, 0),
    is_female = c(0, 0, 1),
    elo_diff_result = c(-100, -100, -100),
    pr2_bat6_diff = c(2.0, NA, 1.0),
    pr2_bwl5_diff = c(1.0, 2.0, -1.0),
    stringsAsFactors = FALSE
  )
  out <- add_cricket_roster_first_features(df, shrink_games = 15.0)
  # Expansion debut (min_tm_g = 0) shrinks stale club Elo completely to 0!
  expect_equal(out$min_tm_g[1], 0)
  expect_equal(out$elo_diff_shrunk[1], 0)
  # International match is NOT shrunk
  expect_equal(out$elo_diff_shrunk[3], -100)
  expect_equal(out$seg4, c("M_club", "M_club", "F_intl"))
  expect_equal(out$pr2_comp_diff[1], 0.55 * 2.0 + 0.45 * 1.0)
})

test_that("fit_cricket_v11_split and adjust_test_draw_with_weather preserve symmetry and probabilities", {
  set.seed(99)
  n <- 300L
  df <- data.frame(
    match_id = sprintf("m%03d", seq_len(n)),
    match_date = as.Date("2021-01-01") + seq_len(n) * 3L,
    team1_id = paste0("T", sample(1:12, n, TRUE)),
    team2_id = paste0("T", sample(13:24, n, TRUE)),
    is_club = rep(c(0, 1), each = n / 2L),
    is_female = rep(c(0, 1), times = n / 2L),
    elo_diff_result = rnorm(n, 0, 120),
    pr2_bat6_diff = rnorm(n, 0, 1.0),
    pr2_bwl5_diff = rnorm(n, 0, 1.0),
    stringsAsFactors = FALSE
  )
  df <- add_cricket_roster_first_features(df)
  eta <- ifelse(df$is_club == 0, 0.01 * df$elo_diff_result + 0.5 * df$pr2_bat6_diff, 0.8 * df$pr2_bat6_diff)
  df$team1_wins <- as.integer(runif(n) < stats::plogis(eta))

  m11 <- fit_cricket_v11_split(df)
  expect_s3_class(m11, "cricket_v11_split")
  nd <- df[c(1, 200), ]
  p1 <- predict_cricket_v11_split(m11, nd)
  nd_neg <- nd
  for (cc in c("elo_diff_result", "elo_diff_shrunk", "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff")) {
    nd_neg[[cc]] <- -nd[[cc]]
  }
  p2 <- predict_cricket_v11_split(m11, nd_neg)
  expect_equal(p1 + p2, c(1.0, 1.0), tolerance = 1e-12)

  # Test draw weather adjustment preserves sum == 1, centers around climatology (dry down, wet up),
  # and preserves legacy uncentered behavior when baseline_draw_idx = 0
  adj <- adjust_test_draw_with_weather(c(0.50, 0.50), c(0.20, 0.20), c(0.30, 0.30),
                                       rain_5d_mm = c(0, 80), rain_days = c(0, 4))
  expect_equal(adj$p_t1 + adj$p_draw + adj$p_t2, c(1.0, 1.0), tolerance = 1e-12)
  expect_lt(adj$p_draw[1], 0.20)
  expect_gt(adj$p_draw[2], 0.38)
  expect_equal(adj$p_t1[2] / adj$p_t2[2], 0.50 / 0.30, tolerance = 1e-10)

  adj_unc <- adjust_test_draw_with_weather(c(0.50, 0.50), c(0.20, 0.20), c(0.30, 0.30),
                                           rain_5d_mm = c(0, 80), rain_days = c(0, 4),
                                           baseline_draw_idx = 0.0)
  expect_equal(adj_unc$p_draw[1], 0.20, tolerance = 1e-12)
  expect_gt(adj_unc$p_draw[2], 0.45)
})

test_that("add_cricket_adaptive_kalman_features is strictly causal, layoff-adaptive, and symmetric", {
  df <- data.frame(
    match_id = c("m1", "m2", "m3", "m4"),
    match_date = as.Date(c("2024-04-01", "2024-04-05", "2024-04-10", "2025-04-01")),
    team1_id = c("MI__m__c", "MI__m__c", "MI__m__c", "MI__m__c"),
    team2_id = c("CSK__m__c", "CSK__m__c", "CSK__m__c", "CSK__m__c"),
    t1_m = rep("Mumbai Indians", 4),
    t2_m = rep("Chennai Super Kings", 4),
    is_club = rep(1, 4),
    team1_is_home = rep(0, 4),
    team1_wins = c(1, 1, 1, 0),
    stringsAsFactors = FALSE
  )
  out <- add_cricket_adaptive_kalman_features(df)
  # Match 1: strictly pre-match equal priors => kal_diff == 0, kal_p == 0.5
  expect_equal(out$kal_diff[1], 0.0, tolerance = 1e-12)
  expect_equal(out$kal_p[1], 0.5, tolerance = 1e-12)
  # After MI wins m1 and m2, MI rating rises strictly causally on m2 & m3
  expect_gt(out$kal_diff[2], 0.0)
  expect_gt(out$kal_diff[3], out$kal_diff[2])
  # Changing the future label of m4 must NOT change m1..m3 predictions (zero leakage)
  df_flip <- df; df_flip$team1_wins[4] <- 1
  out_flip <- add_cricket_adaptive_kalman_features(df_flip)
  expect_equal(out$kal_p[1:3], out_flip$kal_p[1:3], tolerance = 1e-12)
  # Long 356-day off-season layoff before m4 inflates uncertainty (kal_vsum) & mean-reverts club state
  expect_gt(out$kal_vsum[4], out$kal_vsum[3])
  expect_lt(out$kal_diff[4], out$kal_diff[3])
})


test_that("Wave 4 Clean Kalman strips Women suffix for FM prior (+1.40/-1.40), unifies alias keys, and applies intl tau=1200d", {
  df <- data.frame(
    match_id = c("w1", "w2", "w3", "w4"),
    match_date = as.Date(c("2024-01-01", "2024-01-10", "2024-01-20", "2026-01-20")),
    team1_id = c("sa_w_1", "sa_w_2", "sa_w_3", "sa_w_4"),
    team2_id = c("tha_w_1", "aus_w_1", "tha_w_2", "aus_w_2"),
    t1_m = c("SA Women", "South Africa Women", "South Africa", "SA Women"),
    t2_m = c("THA Women", "AUS Women", "Thailand Women", "Australia"),
    gender = rep("female", 4),
    team_type = rep("international", 4),
    is_club = rep(0, 4),
    is_female = rep(1, 4),
    team1_is_home = rep(0, 4),
    team1_wins = c(1, 1, 1, 0),
    stringsAsFactors = FALSE
  )
  out <- add_cricket_adaptive_kalman_features(df)

  # Match 1: SA Women (FM = +1.40) vs THA Women (Assoc = -1.40) => exact +2.80 prior diff!
  expect_equal(out$kal_diff[1], 2.80, tolerance = 1e-12)
  # Match 2: South Africa Women carries updated state from SA Women (> +1.40) vs AUS Women (+1.40) => > 0!
  expect_gt(out$kal_diff[2], 0.0)
  # Match 3: South Africa (without " Women" suffix) shares the exact same key as SA Women / South Africa Women!
  expect_gt(out$kal_diff[3], 2.80)
  # Match 4 (2-year international layoff, 731 days): gentle mean reversion (tau_rev = 1200d) pulls SA Women closer to +1.40
  # Compare against no international mean-reversion (offseason_tau_intl = Inf)
  out_norev <- add_cricket_adaptive_kalman_features(df, offseason_tau_intl = Inf)
  expect_lt(abs(out$kal_diff[4]), abs(out_norev$kal_diff[4]))
})
