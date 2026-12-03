test_that("compute_phase_xi_raa is strictly causal and computes all 3 phases", {
  br <- data.table::data.table(
    match_date = as.Date(c(rep("2025-01-01", 6), rep("2025-01-10", 6))),
    over_number = c(1L, 2L, 8L, 10L, 17L, 19L, 1L, 2L, 8L, 10L, 17L, 19L),
    batter_id = rep("b1", 12),
    bowler_id = rep("w1", 12),
    raa = c(rep(0.5, 6), rep(-5.0, 6)) # Jan 10 match must NOT leak into Jan 10 pre-match!
  )
  sq <- data.table::data.table(
    match_id = c("m1", "m2"),
    team = c("India", "India"),
    player_id = c("b1", "b1"),
    match_date = as.Date(c("2025-01-01", "2025-01-10"))
  )

  res <- compute_phase_xi_raa(br, sq, pseudo_balls = 8.0)
  # Match 1 has no prior history -> 0
  expect_equal(res[match_id == "m1", ph_bat_pp_top5], 0.0)
  # Match 2 sees ONLY Match 1 (+0.5 * 2 balls / (2 + 8) = +0.10), ignoring Match 2's -5.0!
  expect_equal(res[match_id == "m2", ph_bat_pp_top5], 0.10, tolerance = 1e-10)
  expect_equal(res[match_id == "m2", ph_bat_mid_top5], 0.10, tolerance = 1e-10)
  expect_equal(res[match_id == "m2", ph_bat_dth_top5], 0.10, tolerance = 1e-10)
})

test_that("infer_bowler_spin_prob cleanly separates archetype spin vs pace bowlers", {
  bs <- data.table::data.table(
    bowler_id = c("rashid", "bumrah"),
    balls = c(1000L, 1000L),
    wickets = c(60L, 60L),
    stumpings = c(10L, 0L),
    open_over_balls = c(10L, 350L),
    mid_over_balls = c(800L, 250L),
    noballs = c(1L, 15L),
    wides = c(12L, 38L),
    sweep_balls = c(65L, 2L),
    short_balls = c(40L, 320L),
    hawkeye_balls = c(500L, 500L)
  )
  out <- infer_bowler_spin_prob(bs)
  expect_gt(out[bowler_id == "rashid", spin_prob], 0.95)
  expect_lt(out[bowler_id == "bumrah", spin_prob], 0.05)
  expect_equal(out[bowler_id == "rashid", inferred_style], "spin")
  expect_equal(out[bowler_id == "bumrah", inferred_style], "pace")
})
