test_that("normalise_cricket_venue_key collapses Cricsheet city/suffix variants cleanly", {
  expect_equal(
    normalise_cricket_venue_key("Wankhede Stadium, Mumbai"),
    normalise_cricket_venue_key("Wankhede Cricket Ground")
  )
  expect_equal(
    normalise_cricket_venue_key("Melbourne Cricket Ground, Melbourne"),
    normalise_cricket_venue_key("Melbourne Stadium")
  )
  expect_equal(
    normalise_cricket_venue_key("Dubai International Cricket Stadium, Dubai"),
    "dubai"
  )
})

test_that("price_cricket_innings_totals is coherent, monotonic, and phase-sensitive", {
  # Neutral matchup at par line -> exactly 50/50
  d0 <- price_cricket_innings_totals(venue_par = 165, line_innings = 165, line_pp = 165 * 0.295)
  expect_equal(d0$p_over_innings, 0.5, tolerance = 1e-12)
  expect_equal(d0$p_over_pp, 0.5, tolerance = 1e-12)
  expect_equal(d0$p_over_innings + d0$p_under_innings, 1.0, tolerance = 1e-12)

  # Stronger batting XI raises expected score & Over probability; stronger bowling lowers it
  d_bat <- price_cricket_innings_totals(venue_par = 165, bat_pp_raa = 0.15, bat_dth_raa = 0.20, line_innings = 165)
  d_bwl <- price_cricket_innings_totals(venue_par = 165, bowl_pp_raa = 0.15, bowl_dth_raa = 0.20, line_innings = 165)
  expect_gt(d_bat$exp_innings_runs, 165)
  expect_gt(d_bat$p_over_innings, 0.5)
  expect_lt(d_bwl$exp_innings_runs, 165)
  expect_lt(d_bwl$p_over_innings, 0.5)
  # Antisymmetry between equal batting edge and equal bowling edge
  expect_equal(d_bat$p_over_innings, d_bwl$p_under_innings, tolerance = 1e-12)
  # High dew/swing suppresses expected 1st-innings runs & Over prob (OOS -0.63 RMSE)
  d_dew <- price_cricket_innings_totals(venue_par = 165, line_innings = 165, dew_index = 0.7, swing_index = 0.5)
  expect_lt(d_dew$exp_innings_runs, 165)
  expect_lt(d_dew$p_over_innings, 0.5)
})

test_that("compute_batter_bowler_kind_matchups is strictly causal and projects spin/pace edges", {
  br <- data.table::data.table(
    match_date = as.Date(c(rep("2025-01-01", 80), rep("2025-02-01", 40))),
    batter_id  = c(rep("bat_spin_star", 40), rep("bat_pace_star", 40), rep("bat_spin_star", 40)),
    bowler_id  = c(rep("bwl_lao", 40), rep("bwl_fast", 40), rep("bwl_lao", 40)),
    bowler_kind = c(rep("lao", 40), rep("ra_pace", 40), rep("lao", 40)),
    raa        = c(rep(0.40, 40), rep(0.40, 40), rep(-5.0, 40)) # future crash must NOT leak!
  )
  sq <- data.table::data.table(
    match_id   = c("m1", "m1", "m1", "m1"),
    team       = c("TeamA", "TeamA", "TeamB", "TeamB"),
    opponent   = c("TeamB", "TeamB", "TeamA", "TeamA"),
    player_id  = c("bat_spin_star", "bwl_fast", "bat_pace_star", "bwl_lao"),
    match_date = as.Date("2025-01-15")
  )
  res <- compute_batter_bowler_kind_matchups(br, sq, pseudo_balls = 20)
  ra <- res[team == "TeamA"]
  rb <- res[team == "TeamB"]
  # TeamB bowls 100% LAO spin -> TeamA's spin star has positive matchup RAA and opp_spin_share == 1
  expect_equal(ra$opp_spin_share, 1.0, tolerance = 1e-12)
  expect_gt(ra$bat_matchup_raa, 0.10)
  # TeamA bowls 100% pace -> TeamB's pace star has positive matchup RAA and opp_spin_share == 0
  expect_equal(rb$opp_spin_share, 0.0, tolerance = 1e-12)
  expect_gt(rb$bat_matchup_raa, 0.10)
})

test_that("price_cricket_inplay_chase is monotonic in target, wickets, prior, and dew", {
  # Between innings: chasing par target (166 on 165 par) with 50/50 prior -> ~0.5
  c_par <- price_cricket_inplay_chase(target = 166, venue_par = 165, p_chase_pre = 0.5)
  expect_equal(c_par$p_chase_win, 0.5, tolerance = 0.02)

  # Harder target lowers chase prob; stronger pre-match prior & dew raise chase prob
  c_hard <- price_cricket_inplay_chase(target = 210, venue_par = 165, p_chase_pre = 0.5)
  c_fav  <- price_cricket_inplay_chase(target = 166, venue_par = 165, p_chase_pre = 0.75)
  c_dew  <- price_cricket_inplay_chase(target = 166, venue_par = 165, p_chase_pre = 0.5, dew_runs_boost = 10)
  c_wkt  <- price_cricket_inplay_chase(target = 166, runs_needed = 80, balls_rem = 60, wickets_rem = c(9, 4), venue_par = 165)

  expect_lt(c_hard$p_chase_win, 0.15)
  expect_gt(c_fav$p_chase_win, c_par$p_chase_win)
  expect_gt(c_dew$p_chase_win, c_par$p_chase_win)
  expect_gt(c_wkt$p_chase_win[1], c_wkt$p_chase_win[2])
  # Terminal bounds
  expect_equal(price_cricket_inplay_chase(target = 166, runs_needed = 0, balls_rem = 12, wickets_rem = 5)$p_chase_win, 1.0)
  expect_equal(price_cricket_inplay_chase(target = 166, runs_needed = 10, balls_rem = 0, wickets_rem = 5)$p_chase_win, 0.0)
})
