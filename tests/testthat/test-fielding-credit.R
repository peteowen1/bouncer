test_that("zero-sum conservation holds across all dismissal types and extras", {
  d <- data.table::data.table(
    match_id = "m1",
    innings = 1L,
    batter_id = c("b1", "b2", "b3", "b4", "b5", "b6", "b7", "b8", "b9", "b10", "b11", "b12", "b13", "b14"),
    bowler_id = rep("w1", 14L),
    player_out_id = c(NA, "b2", "b3", "b4", "b5", "b6", "b7", "b8", "ns1", "b10", "b11", NA, NA, NA),
    is_wicket = c(FALSE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, TRUE, FALSE, FALSE, FALSE),
    wicket_kind = c(
      NA, "bowled", "lbw", "hit wicket", "caught and bowled",
      "caught", "stumped", "run out", "run out", "retired hurt",
      "obstructing the field", NA, NA, NA
    ),
    fielder1_id = c(NA, NA, NA, NA, NA, "f_cat", "wk1", "f_ro1", "f_ro1", NA, NA, NA, NA, NA),
    fielder2_id = c(NA, NA, NA, NA, NA, NA, NA, NA, "f_ro2", NA, NA, NA, NA, NA),
    fielder1_is_sub = rep(FALSE, 14L),
    fielder2_is_sub = rep(FALSE, 14L),
    byes = c(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 4L, 0L, 0L),
    legbyes = c(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 2L, 0L),
    wides = c(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 1L),
    noballs = c(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 1L, 0L),
    raa_run = c(2.5, -1.2, -1.1, -1.0, -1.3, -1.2, -1.1, -0.8, -0.5, 0.0, 0.0, -1.2, 3.1, 0.0),
    raa_wicket = c(0.4, -8.6, -8.5, -8.4, -8.7, -8.6, -8.5, -8.2, -8.0, -8.0, -8.0, 0.3, 0.4, 0.0)
  )

  res <- assign_fielding_credit(d, exp_byes_per_ball = 0.005)
  totals <- res[, batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net]
  expect_true(all(abs(totals) < 1e-12))
  expect_true(all(res$keeper_id == "wk1"))
})

test_that("bowled, lbw, hit wicket, caught and bowled give 100% wicket credit to bowler", {
  d <- data.frame(
    match_id = "m_bwl",
    innings = 1L,
    batter_id = c("b1", "b2", "b3", "b4", "b5"),
    bowler_id = rep("w1", 5L),
    player_out_id = c("b1", "b2", "b3", "b4", "b5"),
    is_wicket = TRUE,
    wicket_kind = c("bowled", "lbw", "hit wicket", "caught and bowled", "caught"),
    fielder1_id = c(NA, NA, NA, NA, "w1"), # caught by bowler himself
    fielder2_id = NA_character_,
    fielder1_is_sub = FALSE,
    byes = 0L, legbyes = 0L, wides = 0L, noballs = 0L,
    raa_run = -1.0,
    raa_wicket = -10.0,
    stringsAsFactors = FALSE
  )

  res <- assign_fielding_credit(d, exp_byes_per_ball = 0)
  expect_equal(res$batter_net, rep(-11.0, 5L), tolerance = 1e-12)
  expect_equal(res$bowler_net, rep(11.0, 5L), tolerance = 1e-12)
  expect_equal(res$fielder1_net, rep(0.0, 5L), tolerance = 1e-12)
  expect_equal(res$fielder2_net, rep(0.0, 5L), tolerance = 1e-12)
  expect_equal(res$team_extra_net, rep(0.0, 5L), tolerance = 1e-12)
})

test_that("caught splits 82% bowler / 18% catcher and stumped splits 70% bowler / 30% keeper", {
  d <- data.frame(
    match_id = c("m_cat", "m_st"),
    innings = c(1L, 1L),
    batter_id = c("b1", "b2"),
    bowler_id = c("w1", "w2"),
    player_out_id = c("b1", "b2"),
    is_wicket = c(TRUE, TRUE),
    wicket_kind = c("caught", "stumped"),
    fielder1_id = c("f1", "wk1"),
    fielder2_id = c(NA_character_, NA_character_),
    fielder1_is_sub = c(FALSE, FALSE),
    byes = c(0L, 0L), legbyes = c(0L, 0L), wides = c(0L, 0L), noballs = c(0L, 0L),
    raa_run = c(0.0, 0.0),
    raa_wicket = c(-10.0, -10.0),
    stringsAsFactors = FALSE
  )

  res <- assign_fielding_credit(d, exp_byes_per_ball = 0)

  # Caught: 82% bowler (+8.2), 18% catcher (+1.8)
  expect_equal(res$batter_net[1], -10.0, tolerance = 1e-12)
  expect_equal(res$bowler_net[1], 8.2, tolerance = 1e-12)
  expect_equal(res$fielder1_net[1], 1.8, tolerance = 1e-12)
  expect_equal(res$fielder1_credit_id[1], "f1")

  # Stumped: 70% bowler (+7.0), 30% wicketkeeper (+3.0)
  expect_equal(res$batter_net[2], -10.0, tolerance = 1e-12)
  expect_equal(res$bowler_net[2], 7.0, tolerance = 1e-12)
  expect_equal(res$fielder1_net[2], 3.0, tolerance = 1e-12)
  expect_equal(res$fielder1_credit_id[2], "wk1")
  expect_equal(res$keeper_id[2], "wk1")
})

test_that("run out assigns 0% bowler, 100% fielding (direct or 50/50 relay), and player_out_id blame", {
  d <- data.frame(
    match_id = "m_ro",
    innings = 1L,
    batter_id = c("striker1", "striker2", "striker3"),
    bowler_id = rep("w1", 3L),
    player_out_id = c("non_striker1", NA_character_, "striker3"),
    is_wicket = TRUE,
    wicket_kind = "run out",
    fielder1_id = c("f1", "f1", NA_character_),
    fielder2_id = c("f2", NA_character_, NA_character_),
    fielder1_is_sub = FALSE,
    fielder2_is_sub = FALSE,
    byes = 0L, legbyes = 0L, wides = 0L, noballs = 0L,
    raa_run = c(0.0, 0.0, 0.0),
    raa_wicket = c(-10.0, -8.0, -6.0),
    stringsAsFactors = FALSE
  )

  res <- assign_fielding_credit(d, exp_byes_per_ball = 0)

  # Relay run out of non-striker: 50/50 f1/f2, 0 bowler, blame to non_striker1
  expect_equal(res$batter_credit_id[1], "non_striker1")
  expect_equal(res$batter_net[1], -10.0, tolerance = 1e-12)
  expect_equal(res$bowler_net[1], 0.0, tolerance = 1e-12)
  expect_equal(res$fielder1_net[1], 5.0, tolerance = 1e-12)
  expect_equal(res$fielder2_net[1], 5.0, tolerance = 1e-12)
  expect_equal(res$fielder1_credit_id[1], "f1")
  expect_equal(res$fielder2_credit_id[1], "f2")

  # Direct hit run out with missing player_out_id falls back to batter_id
  expect_equal(res$batter_credit_id[2], "striker2")
  expect_equal(res$bowler_net[2], 0.0, tolerance = 1e-12)
  expect_equal(res$fielder1_net[2], 8.0, tolerance = 1e-12)
  expect_equal(res$fielder2_net[2], 0.0, tolerance = 1e-12)

  # Run out with no recorded fielder goes to team_extra_net
  expect_equal(res$bowler_net[3], 0.0, tolerance = 1e-12)
  expect_equal(res$fielder1_net[3], 0.0, tolerance = 1e-12)
  expect_equal(res$team_extra_net[3], 6.0, tolerance = 1e-12)

  totals <- res[, batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net]
  expect_true(all(abs(totals) < 1e-12))
})

test_that("substitute fielders route to team_extra_net by default and can be toggled", {
  d <- data.frame(
    match_id = "m_sub",
    innings = 1L,
    batter_id = c("b1", "b2"),
    bowler_id = c("w1", "w1"),
    player_out_id = c("b1", "b2"),
    is_wicket = c(TRUE, TRUE),
    wicket_kind = c("caught", "run out"),
    fielder1_id = c("sub_p1", "sub_p1"),
    fielder2_id = c(NA_character_, "reg_p2"),
    fielder1_is_sub = c(TRUE, TRUE),
    fielder2_is_sub = c(FALSE, FALSE),
    byes = 0L, legbyes = 0L, wides = 0L, noballs = 0L,
    raa_run = c(0.0, 0.0),
    raa_wicket = c(-10.0, -10.0),
    stringsAsFactors = FALSE
  )

  # Default: sub credit routed to team_extra_net
  res_default <- assign_fielding_credit(d, exp_byes_per_ball = 0)
  expect_equal(res_default$fielder1_net[1], 0.0, tolerance = 1e-12)
  expect_equal(res_default$team_extra_net[1], 1.8, tolerance = 1e-12)
  expect_true(is.na(res_default$fielder1_credit_id[1]))

  # Relay where fielder1 is sub, fielder2 is regular XI player
  expect_equal(res_default$fielder1_net[2], 0.0, tolerance = 1e-12)
  expect_equal(res_default$team_extra_net[2], 5.0, tolerance = 1e-12)
  expect_equal(res_default$fielder2_net[2], 5.0, tolerance = 1e-12)
  expect_equal(res_default$fielder2_credit_id[2], "reg_p2")

  # Opt-in credit_sub_fielders = TRUE
  res_sub <- assign_fielding_credit(d, exp_byes_per_ball = 0, credit_sub_fielders = TRUE)
  expect_equal(res_sub$fielder1_net[1], 1.8, tolerance = 1e-12)
  expect_equal(res_sub$fielder1_credit_id[1], "sub_p1")
  expect_equal(res_sub$team_extra_net[1], 0.0, tolerance = 1e-12)
  expect_equal(res_sub$fielder1_net[2], 5.0, tolerance = 1e-12)
  expect_equal(res_sub$fielder2_net[2], 5.0, tolerance = 1e-12)
})

test_that("byes blame identifiable keeper vs expected byes, and fall back to team fielding otherwise", {
  # Innings 1 has identifiable keeper via stumping; Innings 2 has no identifiable keeper
  d <- data.frame(
    match_id = c("m1", "m1", "m1", "m1"),
    innings = c(1L, 1L, 1L, 2L),
    batter_id = c("b1", "b2", "b3", "b4"),
    bowler_id = c("w1", "w1", "w1", "w2"),
    player_out_id = c("b1", NA, NA, NA),
    is_wicket = c(TRUE, FALSE, FALSE, FALSE),
    wicket_kind = c("stumped", NA, NA, NA),
    fielder1_id = c("wk1", NA, NA, NA),
    fielder2_id = NA_character_,
    fielder1_is_sub = FALSE,
    byes = c(0L, 4L, 0L, 4L),
    legbyes = 0L, wides = 0L, noballs = 0L,
    raa_run = 0.0,
    raa_wicket = c(-10.0, 0.0, 0.0, 0.0),
    stringsAsFactors = FALSE
  )

  exp_b <- 0.005
  res <- assign_fielding_credit(d, exp_byes_per_ball = exp_b)

  # Ball 1 (stumped + 0 byes): wk1 gets 3.0 stumping + 0.005 clean bye credit
  expect_equal(res$keeper_id[1], "wk1")
  expect_equal(res$fielder1_net[1], 3.0 + exp_b, tolerance = 1e-12)
  expect_equal(res$team_extra_net[1], -exp_b, tolerance = 1e-12)

  # Ball 2 (4 byes, keeper wk1 identified): wk1 gets -(4 - 0.005), team_extra gets +(4 - 0.005)
  expect_equal(res$fielder1_credit_id[2], "wk1")
  expect_equal(res$fielder1_net[2], -(4 - exp_b), tolerance = 1e-12)
  expect_equal(res$team_extra_net[2], 4 - exp_b, tolerance = 1e-12)

  # Ball 3 (0 byes, keeper wk1 identified): wk1 gets +0.005
  expect_equal(res$fielder1_credit_id[3], "wk1")
  expect_equal(res$fielder1_net[3], exp_b, tolerance = 1e-12)

  # Ball 4 (innings 2, no identifiable keeper): keeper_id is NA, team fielding absorbs
  expect_true(is.na(res$keeper_id[4]))
  expect_equal(res$fielder1_net[4], 0.0, tolerance = 1e-12)
  expect_equal(res$team_extra_net[4], 0.0, tolerance = 1e-12)

  totals <- res[, batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net]
  expect_true(all(abs(totals) < 1e-12))
})

test_that("keeper inference works from 2+ catches by a non-bowler", {
  d <- data.frame(
    match_id = "m_c2",
    innings = 1L,
    batter_id = c("b1", "b2", "b3"),
    bowler_id = c("w1", "w1", "w1"),
    player_out_id = c("b1", "b2", NA),
    is_wicket = c(TRUE, TRUE, FALSE),
    wicket_kind = c("caught", "caught", NA),
    fielder1_id = c("wk_cat", "wk_cat", NA),
    fielder2_id = NA_character_,
    fielder1_is_sub = FALSE,
    byes = c(0L, 0L, 2L),
    legbyes = 0L, wides = 0L, noballs = 0L,
    raa_run = 0.0,
    raa_wicket = c(-10.0, -10.0, 0.0),
    stringsAsFactors = FALSE
  )

  res <- assign_fielding_credit(d, exp_byes_per_ball = 0.01)
  expect_true(all(res$keeper_id == "wk_cat"))
  expect_equal(res$fielder1_credit_id[3], "wk_cat")
  expect_equal(res$fielder1_net[3], -(2 - 0.01), tolerance = 1e-12)
  totals <- res[, batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net]
  expect_true(all(abs(totals) < 1e-12))
})

test_that("wides, no-balls, and leg-byes maintain exact conservation", {
  d <- data.frame(
    match_id = "m_ext",
    innings = 1L,
    batter_id = c("b1", "b2", "b3"),
    bowler_id = c("w1", "w1", "w1"),
    player_out_id = NA_character_,
    is_wicket = FALSE,
    wicket_kind = NA_character_,
    fielder1_id = NA_character_,
    fielder2_id = NA_character_,
    fielder1_is_sub = FALSE,
    byes = c(0L, 0L, 0L),
    legbyes = c(0L, 0L, 4L),
    wides = c(2L, 0L, 0L),
    noballs = c(0L, 1L, 0L),
    raa_run = c(0.0, 4.5, -1.1),
    raa_wicket = c(0.0, 0.2, 0.2),
    stringsAsFactors = FALSE
  )

  res <- assign_fielding_credit(d, exp_byes_per_ball = 0.005)

  # Wide: batter gets 0, bowler -2, team_extra +2
  expect_equal(res$batter_net[1], 0.0, tolerance = 1e-12)
  expect_equal(res$bowler_net[1], -2.0, tolerance = 1e-12)
  expect_equal(res$team_extra_net[1], 2.0, tolerance = 1e-12)

  # No-ball with boundary off bat: batter gets raa_run + raa_wicket, bowler gets -(raa_run + raa_wicket) - 1, team_extra +1
  expect_equal(res$batter_net[2], 4.7, tolerance = 1e-12)
  expect_equal(res$bowler_net[2], -5.7, tolerance = 1e-12)
  expect_equal(res$team_extra_net[2], 1.0, tolerance = 1e-12)

  # Legbye: neutral extra, batter/bowler split raa_run + raa_wicket
  expect_equal(res$batter_net[3], -0.9, tolerance = 1e-12)
  expect_equal(res$bowler_net[3], 0.9, tolerance = 1e-12)
  expect_equal(res$team_extra_net[3], 0.0, tolerance = 1e-12)

  totals <- res[, batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net]
  expect_true(all(abs(totals) < 1e-12))
})

test_that("handles empty data.frame cleanly", {
  d <- data.frame(
    match_id = character(), innings = integer(),
    batter_id = character(), bowler_id = character(),
    is_wicket = logical(), wicket_kind = character(),
    raa_run = numeric(), raa_wicket = numeric(),
    stringsAsFactors = FALSE
  )
  res <- assign_fielding_credit(d)
  expect_equal(nrow(res), 0L)
  expect_true(all(c("batter_net", "bowler_net", "fielder1_net", "fielder2_net", "team_extra_net") %in% names(res)))
})
