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
})
