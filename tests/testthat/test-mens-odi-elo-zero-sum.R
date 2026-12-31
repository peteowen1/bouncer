# Unit tests for Men's International ODI Zero-Sum Elo + country aliases

test_that("canonicalize_cricket_country maps known ODI abbreviation aliases cleanly", {
  inp <- c("U.A.E.", "uae", "U.S.A.", "USA", "P.N.G.", "png", "India", NA_character_)
  exp <- c(
    "United Arab Emirates", "United Arab Emirates",
    "United States of America", "United States of America",
    "Papua New Guinea", "Papua New Guinea",
    "India", NA_character_
  )
  expect_identical(canonicalize_cricket_country(inp), exp)
  expect_identical(canonicalize_cricket_country(character(0L)), character(0L))
})

test_that("compute_mens_odi_elo_zero_sum enforces strict < match_date causality, exact zero-sum, and date-aware FM priors", {
  dt <- data.table::data.table(
    match_id = c("m1", "m2", "m3", "m4", "m5"),
    match_date = as.Date(c("2017-06-01", "2017-06-01", "2017-06-25", "2018-06-25", "2018-07-01")),
    t1_m = c("U.A.E.", "India", "Ireland", "Ireland", "India"),
    t2_m = c("United States of America", "Australia", "United Arab Emirates", "Bangladesh", "Zimbabwe"),
    is_club = c(0, 0, 0, 0, 0),
    is_female = c(0, 0, 0, 0, 0),
    home_side = c(0, 1, 0, 0, 1),
    actual_margin = c(20, 40, 50, -10, 80),
    team1_wins = c(1, 1, 1, 0, NA_real_)
  )
  res <- compute_mens_odi_elo_zero_sum(dt, K = 24.0, fm_start = 1750.0, assoc_start = 1250.0,
                                       reg_rate = 0.10, home_adv = 40.0, use_mov = TRUE)

  # Same-day doubleheader m1/m2 use pure starting priors (Ireland pre-2017-06-22 is Assoc = 1250)
  expect_equal(res$e1[1], 1250.0, tolerance = 1e-12)
  expect_equal(res$e2[1], 1250.0, tolerance = 1e-12)
  expect_equal(res$e1[2], 1750.0, tolerance = 1e-12)
  expect_equal(res$e2[2], 1750.0, tolerance = 1e-12)

  # Alias continuity: UAE won m1 so inherits rating > 1250 in m3; Ireland becomes Full Member on 2017-06-22
  expect_gt(res$e2[3], 1250.0)
  expect_equal(res$e1[3], 1750.0, tolerance = 1e-12)

  # Exact zero-sum invariant: sum of final ratings == sum of starting priors of touched teams
  # (holding out m4 inactivity regression, verify directly on reg_rate = 0)
  res0 <- compute_mens_odi_elo_zero_sum(dt, K = 24.0, fm_start = 1750.0, assoc_start = 1250.0,
                                        reg_rate = 0.0, home_adv = 40.0, use_mov = TRUE)
  # m1..m4 touch: UAE(1250), USA(1250), IND(1750), AUS(1750), IRE(1750), BAN(1750)
  expect_equal(sum(res0$state$rating), 2 * 1250.0 + 4 * 1750.0, tolerance = 1e-10)
  expect_equal(nrow(res0$state), 6L)

  # Strict < match_date: flipping future m4 outcome cannot affect m1..m3
  dt_flip <- data.table::copy(dt)
  dt_flip$team1_wins[4] <- 1
  res_flip <- compute_mens_odi_elo_zero_sum(dt_flip)
  expect_equal(res_flip$e1[1:3], res$e1[1:3], tolerance = 1e-15)
  expect_equal(res_flip$e2[1:3], res$e2[1:3], tolerance = 1e-15)

  # Annual inactivity reversion moves Ireland (post-m3 > 1750) 10% back toward 1750 after 1 year
  r_ire_post_m3 <- res$e1[4]
  expected_ire_1y <- 1750.0 + 0.90 * (res0$e1[4] - 1750.0)
  expect_equal(r_ire_post_m3, expected_ire_1y, tolerance = 0.25)

  # Unlabelled row m5 does not mutate state or max_date
  expect_equal(res$max_date, as.Date("2018-06-25"))
  expect_false("zimbabwe" %in% res$state$team_key)
})

test_that("apply_mens_odi_elo_zero_sum touches only M_intl, preserves F_intl/M_club/F_club, and is row-independent antisymmetric", {
  dt <- data.table::data.table(
    match_id = c("m1", "m2", "m3", "m4"),
    match_date = as.Date(c("2024-01-01", "2024-02-01", "2024-02-02", "2024-02-03")),
    t1_m = c("India", "Australia", "Surrey", "England"),
    t2_m = c("South Africa", "England", "Kent", "Australia"),
    is_club = c(0, 0, 1, 0),
    is_female = c(0, 1, 0, 0),
    team1_is_home = c(1, 0, 1, 0),
    team1_elo_result = c(3050, 2100, 1600, 2980),
    team2_elo_result = c(3010, 1950, 1450, 3040),
    elo_diff_result = c(40, 150, 150, -60),
    elo_diff_shrunk = c(40, 150, 100, -60),
    team1_elo_scaled = c(15.5, 6.0, 1.0, 14.8),
    team2_elo_scaled = c(15.1, 4.5, -0.5, 15.4),
    bat_scoring_diff = c(0.1, 0.2, 0.0, -0.1),
    bowl_economy_diff = c(0.05, 0.1, 0.0, 0.0),
    total_advantage = c(0.5, 0.6, 0.5, -0.2),
    team1_wins = c(1, 1, 0, NA_real_)
  )
  comp <- compute_mens_odi_elo_zero_sum(dt)
  out <- apply_mens_odi_elo_zero_sum(dt, elo_res = comp)

  # F_intl (row 2) and M_club (row 3) untouched bit-for-bit
  expect_identical(out[c(2L, 3L), ], dt[c(2L, 3L), ])
  # M_intl updated cleanly from raw 3050/3010 to 1750/1750
  expect_equal(out$team1_elo_result[1], 1750.0, tolerance = 1e-12)
  expect_equal(out$team2_elo_result[1], 1750.0, tolerance = 1e-12)
  expect_equal(out$team1_elo_scaled[1], 2.5, tolerance = 1e-12)

  # Serving-time elo_state lookup: row-independent & exact antisymmetry under team swap
  fx <- data.table::data.table(
    match_id = c("f1", "f2"),
    match_date = as.Date(c("2025-02-01", "2025-02-02")),
    t1_m = c("India", "Zimbabwe"),
    t2_m = c("South Africa", "Bangladesh"),
    is_club = c(0, 0),
    is_female = c(0, 0),
    team1_elo_result = c(3000, 2100),
    team2_elo_result = c(3000, 2900),
    elo_diff_result = c(0, -800)
  )
  fx_sw <- data.table::copy(fx)
  fx_sw[, `:=`(t1_m = fx$t2_m, t2_m = fx$t1_m,
               team1_elo_result = fx$team2_elo_result,
               team2_elo_result = fx$team1_elo_result,
               elo_diff_result = -fx$elo_diff_result)]
  s1 <- apply_mens_odi_elo_zero_sum(fx, elo_state = comp$state)
  s2 <- apply_mens_odi_elo_zero_sum(fx_sw, elo_state = comp$state)
  expect_equal(s1$elo_diff_result, -s2$elo_diff_result, tolerance = 1e-12)
  expect_equal(s1$team1_elo_result[1], s2$team2_elo_result[1], tolerance = 1e-12)
  # Single-row call matches batch call
  s_one <- apply_mens_odi_elo_zero_sum(fx[1L], elo_state = comp$state)
  expect_equal(s_one$elo_diff_result, s1$elo_diff_result[1L], tolerance = 1e-15)

  # Data.frame class preservation & empty input
  out_df <- apply_mens_odi_elo_zero_sum(as.data.frame(dt), elo_res = comp)
  expect_false(data.table::is.data.table(out_df))
  expect_equal(nrow(apply_mens_odi_elo_zero_sum(dt[0L])), 0L)
})
