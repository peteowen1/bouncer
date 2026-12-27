# Tests for Score Projection Functions

test_that("calculate_projection_resource returns 1 at start of innings", {
  # T20: 10 wickets, 120 balls (note: parameter order is wickets_remaining, balls_remaining)
  resource <- calculate_projection_resource(
    wickets_remaining = 10,
    balls_remaining = 120,
    format = "t20"
  )
  expect_equal(resource, 1, tolerance = 0.001)

  # ODI: 10 wickets, 300 balls
  resource <- calculate_projection_resource(
    wickets_remaining = 10,
    balls_remaining = 300,
    format = "odi"
  )
  expect_equal(resource, 1, tolerance = 0.001)
})

test_that("calculate_projection_resource returns 0 when no balls left", {
  resource <- calculate_projection_resource(
    wickets_remaining = 10,
    balls_remaining = 0,
    format = "t20"
  )
  expect_equal(resource, 0)

  resource <- calculate_projection_resource(
    wickets_remaining = 5,
    balls_remaining = 0,
    format = "odi"
  )
  expect_equal(resource, 0)
})

test_that("calculate_projection_resource returns 0 when no wickets left", {
  resource <- calculate_projection_resource(
    wickets_remaining = 0,
    balls_remaining = 60,
    format = "t20"
  )
  expect_equal(resource, 0)

  resource <- calculate_projection_resource(
    wickets_remaining = 0,
    balls_remaining = 120,
    format = "odi"
  )
  expect_equal(resource, 0)
})

test_that("calculate_projection_resource decreases as balls decrease", {
  resources <- sapply(c(120, 90, 60, 30, 0), function(b) {
    calculate_projection_resource(
      wickets_remaining = 10,
      balls_remaining = b,
      format = "t20"
    )
  })
  expect_true(all(diff(resources) <= 0))
})

test_that("calculate_projection_resource decreases as wickets decrease", {
  resources <- sapply(10:0, function(w) {
    calculate_projection_resource(
      wickets_remaining = w,
      balls_remaining = 60,
      format = "t20"
    )
  })
  expect_true(all(diff(resources) <= 0))
})

test_that("calculate_projection_resource handles custom parameters", {
  # With z=1, y=1, should get simple linear product
  # 5 wickets remaining, 60 balls remaining
  resource <- calculate_projection_resource(
    wickets_remaining = 5,
    balls_remaining = 60,
    format = "t20",
    z = 1,
    y = 1
  )
  expected <- (60/120) * (5/10)  # balls_pct * wickets_pct
  expect_equal(resource, expected, tolerance = 0.001)
})

test_that("get_agnostic_expected_score returns correct values", {
  # T20 male international
  eis <- get_agnostic_expected_score("t20", "male", "international")
  expect_equal(eis, EIS_T20_MALE_INTL)

  # T20 female club
  eis <- get_agnostic_expected_score("t20", "female", "club")
  expect_equal(eis, EIS_T20_FEMALE_CLUB)

  # ODI male
  eis <- get_agnostic_expected_score("odi", "male", "international")
  expect_equal(eis, EIS_ODI_MALE_INTL)

  # Test female
  eis <- get_agnostic_expected_score("test", "female", "international")
  expect_equal(eis, EIS_TEST_FEMALE_INTL)
})

test_that("get_agnostic_expected_score handles format aliases", {
  expect_equal(
    get_agnostic_expected_score("IT20", "male", "international"),
    get_agnostic_expected_score("t20", "male", "international")
  )
  expect_equal(
    get_agnostic_expected_score("ODM", "male", "international"),
    get_agnostic_expected_score("odi", "male", "international")
  )
})

test_that("calculate_projected_score returns EIS at start of innings", {
  eis <- get_agnostic_expected_score("t20", "male", "international")

  # At very start: cs=0, wickets fallen=0, overs bowled=0
  # New interface: wickets = wickets fallen, overs = overs bowled
  projected <- calculate_projected_score(
    current_score = 0,
    wickets = 0,
    overs = 0,
    format = "t20"
  )

  # Should be close to EIS
  expect_equal(projected, eis, tolerance = 1)
})

test_that("calculate_projected_score returns current score at end", {
  # All wickets down (10 wickets fallen, 15 overs bowled = 90 balls, 30 remaining)
  projected <- calculate_projected_score(
    current_score = 145,
    wickets = 10,    # All out
    overs = 15,      # 90 balls bowled
    format = "t20"
  )
  expect_equal(projected, 145)

  # No balls remaining (20 overs = 120 balls = all used)
  projected <- calculate_projected_score(
    current_score = 180,
    wickets = 6,     # 6 wickets fallen
    overs = 20,      # All overs bowled
    format = "t20"
  )
  expect_equal(projected, 180)
})

test_that("calculate_projected_score increases with more runs", {
  # Same game state (2 wickets fallen, 10 overs bowled), different scores
  # Old: 60 balls remaining = 10 overs bowled; 8 wickets remaining = 2 fallen
  proj1 <- calculate_projected_score(
    current_score = 50,
    wickets = 2,
    overs = 10,
    format = "t20"
  )
  proj2 <- calculate_projected_score(
    current_score = 80,
    wickets = 2,
    overs = 10,
    format = "t20"
  )

  expect_true(proj2 > proj1)
})

test_that("calculate_projected_score decreases with more wickets fallen", {
  # Same score and overs, different wickets fallen
  # Old: 8 wickets remaining = 2 fallen; 4 wickets remaining = 6 fallen
  proj1 <- calculate_projected_score(
    current_score = 80,
    wickets = 2,     # 2 wickets fallen (8 remaining)
    overs = 10,
    format = "t20"
  )
  proj2 <- calculate_projected_score(
    current_score = 80,
    wickets = 6,     # 6 wickets fallen (4 remaining)
    overs = 10,
    format = "t20"
  )

  # More wickets fallen = lower projection
  expect_true(proj2 < proj1)
})

test_that("calculate_projected_score respects bounds", {
  # Very low projection should be bounded (all out, all overs done)
  projected <- calculate_projected_score(
    current_score = 10,
    wickets = 10,    # All out
    overs = 20,      # All overs bowled
    format = "t20"
  )
  expect_true(projected >= PROJ_MIN_SCORE_T20 || projected == 10)

  # Projected should be at least current score
  # 5 wickets fallen, 10 overs bowled (60 balls remaining)
  projected <- calculate_projected_score(
    current_score = 100,
    wickets = 5,
    overs = 10,
    format = "t20"
  )
  expect_true(projected >= 100)
})

test_that("calculate_projected_score handles all formats", {
  formats <- c("t20", "odi", "test")

  for (fmt in formats) {
    max_overs <- switch(fmt,
      "t20" = 20,
      "odi" = 50,
      "test" = 90
    )

    # Test at halfway point (half overs bowled, 3 wickets fallen)
    projected <- calculate_projected_score(
      current_score = 50,
      wickets = 3,               # 3 wickets fallen (7 remaining)
      overs = max_overs / 2,     # Half overs bowled
      format = fmt
    )

    expect_true(is.numeric(projected))
    expect_true(projected >= 50)
  }
})

test_that("load_projection_params returns defaults when no file exists", {
  params <- load_projection_params("t20", "male", "international",
                                   params_dir = tempdir())

  expect_true(is.list(params))
  expect_equal(params$a, PROJ_DEFAULT_A)
  expect_equal(params$b, PROJ_DEFAULT_B)
  expect_equal(params$z, PROJ_DEFAULT_Z)
  expect_equal(params$y, PROJ_DEFAULT_Y)
  expect_true(!is.null(params$eis_agnostic))
})

test_that("calculate_full_expected_score adjusts for team skills", {
  baseline <- get_agnostic_expected_score("t20", "male", "international")

  # Strong batting team
  eis_strong <- calculate_full_expected_score(
    batting_team_skills = list(runs_skill = 0.2),
    bowling_team_skills = list(runs_skill = 0),
    format = "t20"
  )

  # Weak batting team
  eis_weak <- calculate_full_expected_score(
    batting_team_skills = list(runs_skill = -0.2),
    bowling_team_skills = list(runs_skill = 0),
    format = "t20"
  )

  expect_true(eis_strong > baseline)
  expect_true(eis_weak < baseline)
})

test_that("calculate_projection_change computes correct change", {
  result <- calculate_projection_change(
    projected_before = 150,
    projected_after = 156,
    runs_scored = 6,
    is_wicket = FALSE
  )

  expect_equal(result$projection_change, 6)
  expect_equal(result$runs_scored, 6)
  expect_false(result$is_wicket)
})

test_that("calculate_projection_change handles wickets", {
  result <- calculate_projection_change(
    projected_before = 160,
    projected_after = 148,
    runs_scored = 0,
    is_wicket = TRUE
  )

  expect_equal(result$projection_change, -12)
  expect_true(result$is_wicket)
})

test_that("calculate_projected_scores_vectorized matches scalar version", {
  # Test multiple deliveries
  # Internal representation (used by vectorized function)
  current_scores <- c(0, 50, 100)
  balls_remaining <- c(120, 60, 30)
  wickets_remaining <- c(10, 7, 4)
  eis <- rep(160, 3)

  # Vectorized function uses internal representation
  vectorized <- calculate_projected_scores_vectorized(
    current_scores, wickets_remaining, balls_remaining, eis,
    a = PROJ_DEFAULT_A, b = PROJ_DEFAULT_B,
    z = PROJ_DEFAULT_Z, y = PROJ_DEFAULT_Y,
    max_balls = 120
  )

  # Scalar function uses public interface (wickets fallen, overs bowled)
  # Must pass same params explicitly — otherwise load_projection_params()
  # returns optimized DB values that differ from PROJ_DEFAULT_* constants
  test_params <- list(
    a = PROJ_DEFAULT_A, b = PROJ_DEFAULT_B,
    z = PROJ_DEFAULT_Z, y = PROJ_DEFAULT_Y
  )

  # Convert: wickets = 10 - wickets_remaining, overs = (120 - balls_remaining) / 6
  scalar <- sapply(1:3, function(i) {
    wickets_fallen <- 10 - wickets_remaining[i]
    overs_bowled <- (120 - balls_remaining[i]) / 6
    calculate_projected_score(
      current_score = current_scores[i],
      wickets = wickets_fallen,
      overs = overs_bowled,
      expected_initial_score = eis[i],
      format = "t20",
      params = test_params,
      apply_bounds = FALSE
    )
  })

  expect_equal(vectorized, scalar, tolerance = 0.01)
})

test_that("get_projection_segment_id constructs correct IDs", {
  expect_equal(
    get_projection_segment_id("t20", "male", "international"),
    "t20_male_international"
  )
  expect_equal(
    get_projection_segment_id("ODI", "Female", "club"),
    "odi_female_club"
  )
  expect_equal(
    get_projection_segment_id("IT20", "male", "intl"),
    "t20_male_international"
  )
})

# Test match specific tests
test_that("get_test_overs_per_day returns correct values", {
  expect_equal(get_test_overs_per_day(5), TEST_OVERS_PER_DAY_5DAY)
  expect_equal(get_test_overs_per_day(4), TEST_OVERS_PER_DAY_4DAY)
})

test_that("estimate_test_total_overs calculates correctly", {
  expect_equal(estimate_test_total_overs(5), 5 * 90)
  expect_equal(estimate_test_total_overs(4), 4 * 98)
})

test_that("calculate_test_overs_remaining works for day 1", {
  # Start of day 1
  overs_remaining <- calculate_test_overs_remaining(
    match_days = 5,
    day_number = 1,
    overs_bowled_today = 0
  )
  expect_equal(overs_remaining, 450)

  # After 45 overs on day 1
  overs_remaining <- calculate_test_overs_remaining(
    match_days = 5,
    day_number = 1,
    overs_bowled_today = 45
  )
  expect_equal(overs_remaining, 405)
})

test_that("calculate_test_overs_remaining works for later days", {
  # Day 3, 30 overs bowled
  overs_remaining <- calculate_test_overs_remaining(
    match_days = 5,
    day_number = 3,
    overs_bowled_today = 30
  )
  # Days 1 and 2 complete (180 overs) + 30 today = 210 bowled
  # 450 - 210 = 240 remaining
  expect_equal(overs_remaining, 240)
})

test_that("test_overs_to_balls converts correctly", {
  # Cricket notation
  expect_equal(test_overs_to_balls(45), 270)
  expect_equal(test_overs_to_balls(45.3), 273)

  # Edge cases
  expect_equal(test_overs_to_balls(0), 0)
})

# ============================================================================
# estimate_test_innings_overs_remaining() Tests
# ============================================================================

test_that("estimate_test_innings_overs_remaining returns 0 when all out", {
  result <- estimate_test_innings_overs_remaining(
    wickets_fallen = 10, current_score = 200, overs_bowled = 80
  )
  expect_equal(result, 0)
})

test_that("estimate_test_innings_overs_remaining respects match overs", {
  # With only 10 match overs left, can't bat more than 10
  result <- estimate_test_innings_overs_remaining(
    wickets_fallen = 0, current_score = 0, overs_bowled = 0,
    innings_number = 1, match_overs_remaining = 10
  )
  expect_lte(result, 10)
})

test_that("estimate_test_innings_overs_remaining varies by innings number", {
  # 1st innings should have more remaining than 4th
  remaining_1 <- estimate_test_innings_overs_remaining(
    wickets_fallen = 0, current_score = 0, overs_bowled = 0,
    innings_number = 1
  )
  remaining_4 <- estimate_test_innings_overs_remaining(
    wickets_fallen = 0, current_score = 0, overs_bowled = 0,
    innings_number = 4
  )
  expect_gt(remaining_1, remaining_4)
})

test_that("estimate_test_innings_overs_remaining handles 3rd innings declaration", {
  # Big lead in 3rd innings should cap remaining overs
  result_big_lead <- estimate_test_innings_overs_remaining(
    wickets_fallen = 2, current_score = 150, overs_bowled = 40,
    innings_number = 3, lead = 350
  )
  result_no_lead <- estimate_test_innings_overs_remaining(
    wickets_fallen = 2, current_score = 150, overs_bowled = 40,
    innings_number = 3, lead = 50
  )
  expect_lt(result_big_lead, result_no_lead)
})

test_that("estimate_test_innings_overs_remaining decreases with overs bowled", {
  r0 <- estimate_test_innings_overs_remaining(
    wickets_fallen = 2, current_score = 50, overs_bowled = 0, innings_number = 1
  )
  r40 <- estimate_test_innings_overs_remaining(
    wickets_fallen = 2, current_score = 120, overs_bowled = 40, innings_number = 1
  )
  r80 <- estimate_test_innings_overs_remaining(
    wickets_fallen = 2, current_score = 200, overs_bowled = 80, innings_number = 1
  )
  expect_gt(r0, r40)
  expect_gt(r40, r80)
})

# ============================================================================
# calculate_test_projected_score() Tests
# ============================================================================

test_that("calculate_test_projected_score returns at least current score", {
  projected <- calculate_test_projected_score(
    current_score = 150,
    wickets_remaining = 7,
    overs_bowled = 50,
    match_days = 5,
    day_number = 2,
    overs_bowled_today = 40
  )
  expect_gte(projected, 150)
})

test_that("calculate_test_projected_score returns current score when all out", {
  projected <- calculate_test_projected_score(
    current_score = 200,
    wickets_remaining = 0,
    overs_bowled = 80,
    match_days = 5,
    day_number = 2,
    overs_bowled_today = 80
  )
  expect_equal(projected, 200)
})

test_that("calculate_test_projected_score increases with more wickets in hand", {
  proj_few <- calculate_test_projected_score(
    current_score = 100, wickets_remaining = 3, overs_bowled = 50
  )
  proj_many <- calculate_test_projected_score(
    current_score = 100, wickets_remaining = 8, overs_bowled = 50
  )
  expect_gt(proj_many, proj_few)
})

test_that("grid_search_projection_params reaches T20 low-y basin without 1st-innings bias", {
  # Synthetic T20 1st innings generated with true T20 wicket exponent y = 0.45
  # (where old grid y >= 0.8 produced severe middle-overs under-projection bias)
  set.seed(42)
  eis <- 160
  n <- 400
  balls_rem <- sample(12:108, n, replace = TRUE)
  wkts_rem <- sample(4:9, n, replace = TRUE)
  rr_true <- (balls_rem / 120)^0.75 * (wkts_rem / 10)^0.45
  ru_true <- pmax(1 - rr_true, 0.05)
  cs <- round(eis * (1 - rr_true))
  final_tot <- cs + 0.90 * eis * rr_true + 0.12 * cs * rr_true / ru_true

  df <- data.frame(
    current_score = cs,
    balls_remaining = balls_rem,
    wickets_remaining = wkts_rem,
    final_innings_total = final_tot
  )
  gs <- grid_search_projection_params(df, eis = eis, max_balls = 120)
  expect_lt(gs$y, 0.8)
  expect_lt(gs$rmse, 3.0)
})

test_that("compute_causal_hierarchical_eis has zero future leakage and responds to venue/team", {
  # Build synthetic chronological Test innings: Flat Road venue scores ~450, Green Top scores ~210
  n_hist <- 30
  dates <- seq.Date(as.Date("2020-01-01"), by = "14 days", length.out = n_hist + 2)
  df <- data.frame(
    match_id = paste0("M", seq_len(n_hist + 2)),
    match_date = dates,
    innings = rep(1L, n_hist + 2),
    venue = c(rep(c("Flat Road", "Green Top"), length.out = n_hist), "Flat Road", "Green Top"),
    batting_team = c(rep(c("Strong Bat", "Weak Bat"), length.out = n_hist), "Strong Bat", "Weak Bat"),
    bowling_team = c(rep(c("Weak Bowl", "Strong Bowl"), length.out = n_hist), "Weak Bowl", "Strong Bowl"),
    gender = rep("male", n_hist + 2),
    team_type = rep("international", n_hist + 2),
    final_innings_total = c(rep(c(450, 210), length.out = n_hist), 440, 200),
    balls = rep(400L, n_hist + 2),
    stringsAsFactors = FALSE
  )

  res1 <- compute_causal_hierarchical_eis(df, format = "test")
  expect_equal(nrow(res1), nrow(df))
  expect_true(all(res1$eis_full >= 150 & res1$eis_full <= 550))

  # 1. Cold-start first innings equals agnostic Test EIS fallback
  expect_equal(res1$eis_full[1], get_agnostic_expected_score("test", "male", "international"), tolerance = 1e-6)

  # 2. High-scoring venue + batting team significantly exceeds low-scoring venue + bowling team
  expect_gt(res1$eis_full[n_hist + 1] - res1$eis_full[n_hist + 2], 80)

  # 3. Strict causality: mutating the last 2 matches must NOT alter ANY earlier prediction
  df_mut <- df
  df_mut$final_innings_total[(n_hist + 1):(n_hist + 2)] <- c(999, 10)
  res2 <- compute_causal_hierarchical_eis(df_mut, format = "test")
  expect_equal(res1$eis_full[seq_len(n_hist + 1)], res2$eis_full[seq_len(n_hist + 1)], tolerance = 0)

  # 4. Segment isolation: appending women's innings must not change men's predictions
  df_w <- rbind(df, data.frame(
    match_id = "W1", match_date = as.Date("2019-01-01"), innings = 1L,
    venue = "Flat Road", batting_team = "Strong Bat", bowling_team = "Weak Bowl",
    gender = "female", team_type = "international", final_innings_total = 150, balls = 400L,
    stringsAsFactors = FALSE
  ))
  res_w <- compute_causal_hierarchical_eis(df_w, format = "test")
  res_m <- res_w[res_w$match_id != "W1", ]
  expect_equal(res_m$eis_full, res1$eis_full, tolerance = 0)
})
