test_that("predict_test_win_probability supports prior_declared_inn1..3 and OOS pre-match Elo prior blend", {
  models_dir <- "C:/dev/bouncerverse/bouncerdata/models"
  skip_if_not(file.exists(file.path(models_dir, "test_winprob_v3_results.rds")))
  mods <- load_in_match_models("test", models_path = models_dir)

  st_d2 <- list(
    batting_is_team1 = FALSE,
    completed_innings = list(list(runs = 384, wickets = 10, overs = 125))
  )
  r_base <- predict_test_win_probability(
    current_score = 147, wickets = 3, overs = 50.3, innings = 2,
    match_state = st_d2, models = mods
  )
  r_even <- predict_test_win_probability(
    current_score = 147, wickets = 3, overs = 50.3, innings = 2,
    match_state = st_d2, models = mods, pre_match_p_team1 = 0.50
  )
  r_dog <- predict_test_win_probability(
    current_score = 147, wickets = 3, overs = 50.3, innings = 2,
    match_state = st_d2, models = mods, pre_match_p_team1 = 0.255
  )
  r_fav <- predict_test_win_probability(
    current_score = 147, wickets = 3, overs = 50.3, innings = 2,
    match_state = st_d2, models = mods, pre_match_p_team1 = 0.75
  )

  # Probabilities sum to 1 and neutral 0.50 prior equals baseline bit-for-bit
  expect_equal(r_base$team1_win + r_base$draw_prob + r_base$team2_win, 1.0, tolerance = 1e-6)
  expect_equal(r_even$team1_win, r_base$team1_win, tolerance = 1e-6)
  expect_equal(r_dog$draw_prob, r_base$draw_prob, tolerance = 1e-6)
  expect_lt(r_dog$team1_win, r_base$team1_win)
  expect_gt(r_dog$team2_win, r_base$team2_win)
  expect_gt(r_fav$team1_win, r_base$team1_win)

  # Decay check: Day 4 (match_progress near 0.85) shifts less than Day 2
  st_d4 <- list(
    batting_is_team1 = TRUE,
    completed_innings = list(
      list(runs = 320, wickets = 10, overs = 110),
      list(runs = 310, wickets = 10, overs = 110),
      list(runs = 240, wickets = 9, overs = 95, declared = TRUE)
    )
  )
  r4_base <- predict_test_win_probability(
    current_score = 150, wickets = 4, overs = 65, innings = 4,
    match_state = list(batting_is_team1 = FALSE, completed_innings = st_d4$completed_innings),
    models = mods
  )
  r4_fav <- predict_test_win_probability(
    current_score = 150, wickets = 4, overs = 65, innings = 4,
    match_state = list(batting_is_team1 = FALSE, completed_innings = st_d4$completed_innings),
    models = mods, pre_match_p_team1 = 0.75
  )
  d_early <- stats::qlogis(r_fav$team1_win / (1 - r_fav$draw_prob)) - stats::qlogis(r_base$team1_win / (1 - r_base$draw_prob))
  d_late  <- stats::qlogis(r4_fav$team1_win / (1 - r4_fav$draw_prob)) - stats::qlogis(r4_base$team1_win / (1 - r4_base$draw_prob))
  expect_lt(abs(d_late), abs(d_early))
})
