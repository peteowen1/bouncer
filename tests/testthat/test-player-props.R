test_that("price_top_batter returns valid probabilities summing to 1 and respects batting order & skill", {
  xi <- data.frame(
    player_id = paste0("B", 1:11),
    batting_position = 1:11,
    batting_runs_rating = c(1.45, 1.35, 1.50, 1.30, 1.25, 1.15, 1.05, 0.90, 0.75, 0.65, 0.55),
    batting_survival_rate_rating = c(0.955, 0.945, 0.960, 0.945, 0.935, 0.925, 0.915, 0.900, 0.885, 0.875, 0.865),
    stringsAsFactors = FALSE
  )

  for (fmt in c("t20", "odi")) {
    for (mth in c("monte_carlo", "plackett_luce")) {
      res <- price_top_batter(xi, format = fmt, method = mth, n_sim = 4000L, seed = 42L)
      expect_s3_class(res, "data.frame")
      expect_equal(nrow(res), 11L)
      expect_equal(sum(res$win_prob), 1.0, tolerance = 1e-6)
      expect_true(all(res$win_prob >= 0 & res$win_prob <= 1))
      expect_true(all(res$exp_balls >= 0))
      expect_true(all(res$exp_runs >= 0))
      # Top 4 batters must command majority of Top Batter probability
      expect_gt(sum(res$win_prob[1:4]), 0.65)
      # Openers beat #10/#11 by a wide margin
      expect_gt(res$win_prob[1], res$win_prob[10] * 10)
      # Fair odds = 1 / win_prob
      pos_p <- res$win_prob > 1e-9
      expect_equal(res$fair_odds[pos_p], 1.0 / res$win_prob[pos_p], tolerance = 1e-6)
    }
  }
})

test_that("price_top_batter increases win_prob when a batter has higher scoring or survival skill", {
  base_xi <- data.frame(
    player_id = paste0("B", 1:11),
    batting_position = 1:11,
    batting_runs_rating = rep(1.30, 11),
    batting_survival_rate_rating = rep(0.945, 11)
  )
  boosted_xi <- base_xi
  boosted_xi$batting_runs_rating[1] <- 1.65
  boosted_xi$batting_survival_rate_rating[1] <- 0.965

  r_base <- price_top_batter(base_xi, format = "t20", method = "monte_carlo", n_sim = 6000L, seed = 101L)
  r_up   <- price_top_batter(boosted_xi, format = "t20", method = "monte_carlo", n_sim = 6000L, seed = 101L)
  expect_gt(r_up$win_prob[1], r_base$win_prob[1] + 0.08)

  # Deterministic reproducibility with seed
  r_up2 <- price_top_batter(boosted_xi, format = "t20", method = "monte_carlo", n_sim = 6000L, seed = 101L)
  expect_equal(r_up$win_prob, r_up2$win_prob, tolerance = 1e-12)
})

test_that("price_top_batter handles missing ratings, unsorted positions, and higher_sr countback", {
  xi <- data.frame(
    player_id = c("Late", "Opener1", "Opener2", "Mid"),
    batting_position = c(4L, 1L, 2L, 3L),
    batting_runs_rating = c(NA_real_, 1.40, 1.35, NA_real_),
    batting_survival_rate_rating = c(NA_real_, 0.950, NA_real_, 0.940)
  )
  res <- price_top_batter(xi, format = "t20", method = "monte_carlo", n_sim = 2000L,
                          tie_rule = "higher_sr", seed = 7L)
  expect_equal(res$player_id[1:2], c("Opener1", "Opener2"))
  expect_equal(sum(res$win_prob), 1.0, tolerance = 1e-6)
  expect_true(all(is.finite(res$exp_runs)))
})

test_that("price_top_batter supports stochastic batting-order jitter (pos_jitter > 0)", {
  xi <- data.frame(
    player_id = paste0("B", 1:11),
    batting_position = c(1.2, 1.9, 3.1, 4.0, 4.8, 5.7, 6.8, 7.9, 8.9, 9.8, 10.7),
    batting_position_sd = c(0.6, 0.8, 1.2, 1.4, 1.6, 1.6, 1.5, 1.2, 1.0, 0.8, 0.6),
    batting_runs_rating = c(1.40, 1.38, 1.42, 1.35, 1.32, 1.25, 1.15, 0.95, 0.80, 0.70, 0.60),
    batting_survival_rate_rating = c(0.950, 0.945, 0.950, 0.942, 0.938, 0.930, 0.920, 0.900, 0.885, 0.875, 0.865),
    stringsAsFactors = FALSE
  )

  r_det <- price_top_batter(xi, format = "t20", method = "monte_carlo", n_sim = 5000L, pos_jitter = 0.0, seed = 42L)
  r_jit <- price_top_batter(xi, format = "t20", method = "monte_carlo", n_sim = 5000L, pos_jitter = 0.80, seed = 42L)
  r_jit2 <- price_top_batter(xi, format = "t20", method = "monte_carlo", n_sim = 5000L, pos_jitter = 0.80, seed = 42L)

  expect_equal(sum(r_jit$win_prob), 1.0, tolerance = 1e-6)
  expect_true(all(r_jit$win_prob >= 0 & r_jit$win_prob <= 1))
  expect_equal(r_jit$win_prob, r_jit2$win_prob, tolerance = 1e-12)
  # Batting-order uncertainty shifts mass from top-3 to middle-order (pos 4-7)
  expect_gt(sum(r_jit$win_prob[4:7]), sum(r_det$win_prob[4:7]))
})

test_that("price_top_bowler returns valid probabilities, zeroes non-bowlers, and caps team wickets <= 10", {
  xi <- data.frame(
    player_id = paste0("P", 1:11),
    expected_overs = c(0, 0, 0, 0, 0, 2, 2, 4, 4, 4, 4),
    bowling_wickets_rating = c(rep(0.03, 5), 0.040, 0.045, 0.055, 0.060, 0.068, 0.080),
    bowling_runs_conceded_rating = c(rep(1.4, 5), 1.45, 1.35, 1.30, 1.25, 1.20, 1.15)
  )

  for (fmt in c("t20", "odi")) {
    xi_f <- xi
    if (fmt == "odi") xi_f$expected_overs <- xi$expected_overs * 2.5
    for (mth in c("monte_carlo", "plackett_luce")) {
      res <- price_top_bowler(xi_f, format = fmt, method = mth, n_sim = 4000L, seed = 42L)
      expect_equal(nrow(res), 11L)
      expect_equal(sum(res$win_prob), 1.0, tolerance = 1e-6)
      # Pure batters with 0 overs must have exact 0 win_prob and NA fair_odds
      expect_true(all(res$win_prob[1:5] == 0.0))
      expect_true(all(is.na(res$fair_odds[1:5])))
      # Highest wicket-rate frontline bowler (#11) must outrank #8 and part-timer #6
      expect_gt(res$win_prob[11], res$win_prob[8])
      expect_gt(res$win_prob[11], res$win_prob[6])
      # Total expected wickets must respect 10-wicket innings cap
      expect_lte(sum(res$exp_wickets), 10.0001)
    }
  }
})

test_that("price_top_bowler respects economy_countback tie-breaker and validates inputs", {
  # Two identical wicket-rate bowlers with different economy rates
  xi <- data.frame(
    player_id = c("EconStar", "Expensive"),
    expected_overs = c(4, 4),
    bowling_wickets_rating = c(0.060, 0.060),
    bowling_runs_conceded_rating = c(0.95, 1.75)
  )
  r_dh <- price_top_bowler(xi, format = "t20", method = "monte_carlo", n_sim = 8000L,
                           tie_rule = "dead_heat", seed = 99L)
  r_ec <- price_top_bowler(xi, format = "t20", method = "monte_carlo", n_sim = 8000L,
                           tie_rule = "economy_countback", seed = 99L)
  r_ec_det <- price_top_bowler(xi, format = "t20", method = "monte_carlo", n_sim = 8000L,
                               tie_rule = "economy_countback", overs_cv = 0.0, seed = 99L)
  expect_lt(abs(r_dh$win_prob[1] - 0.50), 0.03)
  expect_gt(r_ec$win_prob[1], r_ec$win_prob[2] + 0.05)
  expect_gt(r_ec_det$win_prob[1], r_ec_det$win_prob[2] + 0.08)

  expect_error(price_top_batter(xi[1, , drop = FALSE]), "at least 2")
  expect_error(price_top_bowler(data.frame(player_id = c("A", "B"), expected_overs = c(0, 0))),
               "positive `expected_overs`")
})
