test_that("compute_ball_values_v3 maintains exact zero-sum conservation across all delivery types", {
  # Synthetic situational lambda grid for T20
  grid <- data.table::CJ(balls_remaining = 1L:120L, wickets_in_hand = 1L:10L)
  grid[, exp_runs := wickets_in_hand * 15 * (1 - exp(-0.02 * balls_remaining))]
  grid[, lambda := pmin(22, pmax(0.5, 14 * ((balls_remaining - 1) / 119)))]
  lam_obj <- structure(list(
    format = "t20", gender = "male", as_at = NULL,
    type = "limited_overs", max_balls = 120L,
    cap_lo = 0.5, cap_hi = 22.0, grid = grid,
    flat_lambda = 9.0
  ), class = c("bouncer_situational_lambda", "list"))

  d <- data.table::data.table(
    match_id = "m1",
    innings = 1L,
    over = c(2L, 4L, 6L, 8L, 10L, 12L, 14L, 19L, 5L),
    ball = c(1L, 2L, 3L, 4L, 5L, 6L, 2L, 6L, 1L),
    wickets_pre = c(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 1L),
    batter_id = c("b1", "b2", "b3", "b4", "b5", "b6", "b7", "b8", "b9"),
    bowler_id = rep("w1", 9L),
    player_out_id = c(NA, "b2", "b3", "b4", "ns5", NA, NA, "b8", NA),
    is_wicket = c(FALSE, TRUE, TRUE, TRUE, TRUE, FALSE, FALSE, TRUE, FALSE),
    wicket_kind = c(NA, "caught", "stumped", "run out", "run out", NA, NA, "bowled", NA),
    fielder1_id = c(NA, "f_cat", "wk1", "f_ro1", "f_ro1", NA, NA, NA, NA),
    fielder2_id = c(NA, NA, NA, NA, "f_ro2", NA, NA, NA, NA),
    fielder1_is_sub = rep(FALSE, 9L),
    fielder2_is_sub = rep(FALSE, 9L),
    byes = c(0L, 0L, 0L, 0L, 0L, 4L, 0L, 0L, 0L),
    legbyes = rep(0L, 9L),
    wides = c(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 2L),
    noballs = rep(0L, 9L),
    raa_run = c(2.4, -1.2, -1.1, -0.9, -0.7, -1.0, 0.3, -1.3, 0.0),
    waa = c(0.04, -0.95, -0.96, -0.94, -0.93, 0.05, 0.03, -0.90, 0.0)
  )

  # Test with exp_byes_per_ball = 0 on normal/dismissal rows
  res0 <- compute_ball_values_v3(d, format = "t20", lambda_obj = lam_obj,
                                 exp_byes_per_ball = 0, verify_conservation = TRUE)

  # Full conservation including team_extra_net on EVERY ball
  full_sum <- res0[, (bat_run + bat_wkt) + (bowl_econ + bowl_wkt) +
                     (field1_net + field2_net) + team_extra_net]
  expect_true(all(abs(full_sum) < 1e-12))

  # Player-only conservation on non-extra/non-bye deliveries (rows 1..5, 7..8)
  pure_idx <- c(1L, 2L, 3L, 4L, 5L, 7L, 8L)
  pure_sum <- res0[pure_idx, (bat_run + bat_wkt) + (bowl_econ + bowl_wkt) +
                     (field1_net + field2_net)]
  expect_true(all(abs(pure_sum) < 1e-12))

  # Caught (row 2): 82/18 split of situational wicket value
  w2 <- -res0$lambda_used[2] * d$waa[2]
  expect_equal(res0$bowl_wkt[2], 0.82 * w2, tolerance = 1e-12)
  expect_equal(res0$field1_net[2], 0.18 * w2, tolerance = 1e-12)
  expect_equal(res0$bat_wkt[2], -w2, tolerance = 1e-12)

  # Stumped (row 3): 70/30 split
  w3 <- -res0$lambda_used[3] * d$waa[3]
  expect_equal(res0$bowl_wkt[3], 0.70 * w3, tolerance = 1e-12)
  expect_equal(res0$field1_net[3], 0.30 * w3, tolerance = 1e-12)

  # Run-out direct (row 4): 0% bowler, 100% fielder1
  w4 <- -res0$lambda_used[4] * d$waa[4]
  expect_equal(res0$bowl_wkt[4], 0.0, tolerance = 1e-12)
  expect_equal(res0$field1_net[4], w4, tolerance = 1e-12)

  # Run-out relay (row 5): 0% bowler, 50/50 split, blame to player_out_id
  w5 <- -res0$lambda_used[5] * d$waa[5]
  expect_equal(res0$bowl_wkt[5], 0.0, tolerance = 1e-12)
  expect_equal(res0$field1_net[5], 0.5 * w5, tolerance = 1e-12)
  expect_equal(res0$field2_net[5], 0.5 * w5, tolerance = 1e-12)
  expect_equal(res0$batter_credit_id[5], "ns5")

  # Keeper byes (row 6, 4 byes): keeper wk1 blamed -4, team_extra +4
  expect_equal(res0$keeper_id[6], "wk1")
  expect_equal(res0$field1_net[6], -4.0, tolerance = 1e-12)
  expect_equal(res0$team_extra_net[6], 4.0, tolerance = 1e-12)

  # Last-ball dismissal (row 8, over 19 ball 6 -> balls_remaining = 1 -> lambda = 0.5)
  expect_equal(res0$lambda_used[8], 0.5, tolerance = 1e-12)
  expect_equal(res0$bat_wkt[8], 0.5 * d$waa[8], tolerance = 1e-12)
  expect_equal(res0$bowl_wkt[8], -0.5 * d$waa[8], tolerance = 1e-12)

  # Wide (row 9): batter NEVER penalized (bat_run = 0), bowler penalized -2
  expect_equal(res0$bat_run[9], 0.0, tolerance = 1e-12)
  expect_equal(res0$bowl_econ[9], -2.0, tolerance = 1e-12)
  expect_equal(res0$team_extra_net[9], 2.0, tolerance = 1e-12)

  # Test with default format exp_byes_per_ball (non-zero)
  res_def <- compute_ball_values_v3(d, format = "t20", lambda_obj = lam_obj,
                                    verify_conservation = TRUE)
  expect_true(all(abs(res_def[, (bat_run + bat_wkt) + (bowl_econ + bowl_wkt) +
                                (field1_net + field2_net) + team_extra_net]) < 1e-12))
})

test_that("situational lambda is monotone in T20 and Test with sane bounds and lead tapering", {
  # Build synthetic T20 DLS-like first-innings corpus (realistic men's T20 scale)
  set.seed(42)
  Z_true <- c(11, 25, 42, 65, 92, 125, 160, 195, 232, 265)
  b_true <- c(0.065, 0.048, 0.036, 0.028, 0.023, 0.019, 0.016, 0.0135, 0.012, 0.0105)

  syn_rows <- vector("list", 10L)
  mid_counter <- 0L
  for (w in 1:10) {
    # 60 synthetic matches covering balls_remaining 1..120 at wicket level w
    brs <- seq(5L, 120L, by = 5L)
    dt_w <- data.table::CJ(rep_id = 1:25, br = brs)
    dt_w[, match_id := paste0("m_", w, "_", rep_id, "_", br)]
    dt_w[, `:=`(
      innings = 1L,
      gender = "male",
      match_date = as.Date("2020-01-01"),
      over = (120L - br) %/% 6L,
      ball = (120L - br) %% 6L + 1L,
      wickets_pre = 10L - w,
      wickets_fallen = 10L - w,
      is_wicket = 0L,
      runs_total = 0,
      runs_pre = 0,
      cum_runs = pmax(0, Z_true[w] * (1 - exp(-b_true[w] * br)) + stats::rnorm(.N, 0, 1.5))
    )]
    syn_rows[[w]] <- dt_w
  }
  syn_t20 <- data.table::rbindlist(syn_rows)

  lam_t20 <- fit_situational_lambda("t20", "male", deliveries = syn_t20, min_cell = 10L)
  expect_s3_class(lam_t20, "bouncer_situational_lambda")
  expect_false(lam_t20$fallback_used)

  probe <- data.table::data.table(
    balls_remaining = c(1L, 10L, 30L, 60L, 100L, 120L),
    wickets_in_hand = rep(9L, 6L)
  )
  lams <- lookup_situational_lambda(probe, lam_t20)
  expect_lt(lams[1], 2.5)        # balls_left = 1 must be < 2.5 runs (0.5 exact)
  expect_gt(lams[5], 10.0)       # balls_left = 100, wkts = 9 must be > 10 runs
  expect_true(all(diff(lams) >= -1e-9)) # monotone increasing with balls_remaining
  expect_true(all(lams >= 0.5 & lams <= 22.0))

  # Synthetic Test corpus: R(w) = 13 * w^1.38 in Inn 1-2, lower remaining when lead > 250
  syn_test <- data.table::CJ(match_id = paste0("tm_", 1:40), innings = 1L:3L, w = 1L:10L)
  syn_test[, `:=`(
    batting_team = ifelse(innings %% 2L == 1L, "TeamA", "TeamB"),
    gender = "male",
    match_date = as.Date("2020-06-01"),
    wickets_pre = 10L - w,
    wickets_fallen = 10L,
    is_wicket = 0L,
    runs_total = 0,
    lead_pre = ifelse(innings == 3L, 320, 0)
  )]
  syn_test[, inn_tot := ifelse(innings == 3L, 0.60, 1.0) * 13.0 * (10 ^ 1.38)]
  syn_test[, rem_true := ifelse(innings == 3L, 0.60, 1.0) * 13.0 * (w ^ 1.38)]
  syn_test[, runs_pre := inn_tot - rem_true]
  syn_test[, cum_runs := inn_tot]
  lam_test <- fit_situational_lambda("test", "male", deliveries = syn_test)

  probe_test <- data.table::data.table(
    wickets_in_hand = c(1L, 2L, 8L, 10L, 8L, 8L),
    innings = c(1L, 1L, 1L, 1L, 3L, 3L),
    lead_pre = c(0, 0, 0, 0, 0, 350)
  )
  lt <- lookup_situational_lambda(probe_test, lam_test)
  expect_lt(lt[1], 20)     # tail (9 down) small
  expect_gt(lt[3], 30)     # top-order (2 down) Inn 1 large (~32-40)
  expect_gt(lt[4], lt[1])  # monotone in wickets_in_hand
  expect_lt(lt[6], lt[5])  # lead = 350 tapers strictly below close match
  expect_lt(lt[6], 25)     # 350-run lead does NOT get flat 33 runs/wkt!
})

test_that("fix_wp_batting_perspective flips Innings 2 sign so wickets are negative for batters and positive for bowlers in BOTH innings", {
  # Simulate main.bouncer_wp_from_cricsheet convention:
  # delta_wp is from Team 1's perspective in BOTH innings!
  # - Innings 1 (Team 1 batting): wicket hurts Team 1 (delta_wp = -0.05), six helps Team 1 (+0.03)
  # - Innings 2 (Team 2 batting, Team 1 bowling): wicket HELPS Team 1 (delta_wp = +0.06),
  #   six HURTS Team 1 (delta_wp = -0.04)
  wp <- data.table::data.table(
    delivery_id = c("d1", "d2", "d3", "d4", "d5", "d6"),
    match_id = "m_wp",
    innings_number = c(1L, 1L, 2L, 2L, 2L, 2L),
    batter_id = c("t1_b1", "t1_b2", "t2_b1", "t2_b2", "t2_b3", "t2_b4"),
    bowler_id = c("t2_w1", "t2_w1", "t1_w1", "t1_w1", "t1_w1", "t1_w1"),
    win_prob_before = c(0.50, 0.50, 0.50, 0.50, 0.50, 0.50),
    win_prob_after  = c(0.45, 0.53, 0.56, 0.46, 0.55, 0.54),
    delta_wp        = c(-0.05, 0.03, 0.06, -0.04, 0.05, 0.04)
  )

  del <- data.table::data.table(
    delivery_id = c("d1", "d2", "d3", "d4", "d5", "d6"),
    is_wicket = c(TRUE, FALSE, TRUE, FALSE, TRUE, TRUE),
    wicket_kind = c("bowled", NA, "caught", NA, "stumped", "run out"),
    fielder1_id = c(NA, NA, "t1_f1", NA, "t1_wk", "t1_f1"),
    fielder2_id = c(NA, NA, NA, NA, NA, "t1_f2"),
    fielder1_is_sub = FALSE,
    fielder2_is_sub = FALSE,
    player_out_id = c("t1_b1", NA, "t2_b1", NA, "t2_b3", "t2_ns4"),
    wides = 0L
  )

  fixed <- fix_wp_batting_perspective(wp)
  # Wickets negative for batting team in BOTH innings
  expect_lt(fixed$delta_wp_bat[1], 0)
  expect_lt(fixed$delta_wp_bat[3], 0)
  # Boundaries positive for batting team in BOTH innings
  expect_gt(fixed$delta_wp_bat[2], 0)
  expect_gt(fixed$delta_wp_bat[4], 0)
  # wp_bat_after - wp_bat_before == delta_wp_bat
  expect_equal(fixed$wp_bat_after - fixed$wp_bat_before, fixed$delta_wp_bat, tolerance = 1e-12)

  wpa <- compute_ball_wpa_v3(wp, deliveries = del, verify_conservation = TRUE)

  # Exact zero-sum on every ball
  expect_true(all(abs(wpa[, wpa_bat + wpa_bowl + wpa_field + wpa_team_extra]) < 1e-12))
  expect_true(all(abs(wpa[, wpa_bat + wpa_bowl + wpa_field]) < 1e-12))

  # Innings 1 bowled wicket (d1): batter -0.05, bowler +0.05
  expect_equal(wpa$wpa_bat[1], -0.05, tolerance = 1e-12)
  expect_equal(wpa$wpa_bowl[1], 0.05, tolerance = 1e-12)

  # Innings 1 boundary (d2): batter +0.03, bowler -0.03
  expect_equal(wpa$wpa_bat[2], 0.03, tolerance = 1e-12)
  expect_equal(wpa$wpa_bowl[2], -0.03, tolerance = 1e-12)

  # Innings 2 caught wicket (d3): batter -0.06, bowler +82% (+0.0492), catcher +18% (+0.0108)
  expect_equal(wpa$wpa_bat[3], -0.06, tolerance = 1e-12)
  expect_equal(wpa$wpa_bowl[3], 0.82 * 0.06, tolerance = 1e-12)
  expect_equal(wpa$wpa_field1[3], 0.18 * 0.06, tolerance = 1e-12)

  # Innings 2 boundary (d4): batter +0.04, bowler -0.04
  expect_equal(wpa$wpa_bat[4], 0.04, tolerance = 1e-12)
  expect_equal(wpa$wpa_bowl[4], -0.04, tolerance = 1e-12)

  # Innings 2 stumped (d5): batter -0.05, bowler +70%, keeper +30%
  expect_equal(wpa$wpa_bat[5], -0.05, tolerance = 1e-12)
  expect_equal(wpa$wpa_bowl[5], 0.70 * 0.05, tolerance = 1e-12)
  expect_equal(wpa$wpa_field1[5], 0.30 * 0.05, tolerance = 1e-12)

  # Innings 2 relay run-out (d6): batter_credit_id = non-striker, bowler 0, fielders 50/50
  expect_equal(wpa$batter_credit_id[6], "t2_ns4")
  expect_equal(wpa$wpa_bat[6], -0.04, tolerance = 1e-12)
  expect_equal(wpa$wpa_bowl[6], 0.0, tolerance = 1e-12)
  expect_equal(wpa$wpa_field1[6], 0.02, tolerance = 1e-12)
  expect_equal(wpa$wpa_field2[6], 0.02, tolerance = 1e-12)
})

test_that("compute_ball_values_v3 enforces limited-overs Bellman cap on collapse balls and leaves Test/legacy opt-out uncapped", {
  # Synthetic limited-overs lambda object yielding lambda_dls = 12.4 across the grid
  grid_lo <- data.table::CJ(balls_remaining = 1L:120L, wickets_in_hand = 1L:10L)
  grid_lo[, exp_runs := 100.0]
  grid_lo[, lambda := 12.4]
  lam_t20 <- structure(list(
    format = "t20", gender = "male", as_at = NULL,
    type = "limited_overs", max_balls = 120L,
    cap_lo = 0.5, cap_hi = 22.0, grid = grid_lo,
    flat_lambda = 12.4
  ), class = c("bouncer_situational_lambda", "list"))

  # Rows:
  # 1: Collapse dot ball (exp_runs = 0.24, exp_wicket = 0.37) -> cap = 0.24 / 0.37
  # 2: Collapse six (exp_runs = 0.24, exp_wicket = 0.37) -> bat_run + bat_wkt <= 6
  # 3: Extreme collapse dot (exp_runs = 0.09, exp_wicket = 0.39) -> cap = 0.09 / 0.39 < 0.5
  # 4: Collapse caught wicket (exp_runs = 0.24, exp_wicket = 0.37) -> zero-sum split preserved
  # 5: Normal ball (exp_runs = 1.40, exp_wicket = 0.04) -> cap = 35 > 12.4 (uncapped)
  d <- data.table::data.table(
    match_id = "m_bell",
    innings = 1L,
    over = c(10L, 10L, 11L, 11L, 5L),
    ball = c(1L, 2L, 1L, 2L, 3L),
    wickets_pre = c(8L, 8L, 9L, 8L, 1L),
    batter_id = c("b1", "b1", "b2", "b1", "b3"),
    bowler_id = rep("w1", 5L),
    player_out_id = c(NA, NA, NA, "b1", NA),
    is_wicket = c(FALSE, FALSE, FALSE, TRUE, FALSE),
    wicket_kind = c(NA, NA, NA, "caught", NA),
    fielder1_id = c(NA, NA, NA, "f1", NA),
    fielder2_id = rep(NA_character_, 5L),
    fielder1_is_sub = rep(FALSE, 5L),
    fielder2_is_sub = rep(FALSE, 5L),
    byes = rep(0L, 5L),
    legbyes = rep(0L, 5L),
    wides = rep(0L, 5L),
    noballs = rep(0L, 5L),
    exp_runs = c(0.24, 0.24, 0.09, 0.24, 1.40),
    exp_wicket = c(0.37, 0.37, 0.39, 0.37, 0.04),
    raa_run = c(0 - 0.24, 6 - 0.24, 0 - 0.09, 0 - 0.24, 1 - 1.40),
    waa = c(0.37, 0.37, 0.39, 0.37 - 1.0, 0.04)
  )

  res_t20 <- compute_ball_values_v3(d, format = "t20", lambda_obj = lam_t20,
                                    exp_byes_per_ball = 0, verify_conservation = TRUE)

  expect_equal(res_t20$lambda_used[1], 0.24 / 0.37, tolerance = 1e-12)
  expect_equal(res_t20$lambda_used[2], 0.24 / 0.37, tolerance = 1e-12)
  expect_equal(res_t20$lambda_used[3], 0.09 / 0.39, tolerance = 1e-12)
  expect_lt(res_t20$lambda_used[3], 0.5)
  expect_equal(res_t20$lambda_used[4], 0.24 / 0.37, tolerance = 1e-12)
  expect_equal(res_t20$lambda_used[5], 12.4, tolerance = 1e-12)

  # Bellman bounds: dots <= 0, sixes <= 6
  expect_lte(res_t20$bat_run[1] + res_t20$bat_wkt[1], 0.0)
  expect_lte(res_t20$bat_run[2] + res_t20$bat_wkt[2], 6.0)
  expect_lte(res_t20$bat_run[3] + res_t20$bat_wkt[3], 0.0)

  # Exact zero-sum conservation across all rows
  full_sum <- res_t20[, (bat_run + bat_wkt) + (bowl_econ + bowl_wkt) +
                        (field1_net + field2_net) + team_extra_net]
  expect_true(all(abs(full_sum) < 1e-12))

  # ODI default also applies the Bellman cap (including agnostic column aliases)
  d_agn <- data.table::copy(d)
  data.table::setnames(d_agn, c("exp_runs", "exp_wicket"),
                       c("exp_runs_agnostic", "exp_wkt_agnostic"))
  grid_odi <- data.table::CJ(balls_remaining = 1L:300L, wickets_in_hand = 1L:10L)
  grid_odi[, exp_runs := 200.0]
  grid_odi[, lambda := 12.4]
  lam_odi <- structure(list(
    format = "odi", gender = "male", as_at = NULL,
    type = "limited_overs", max_balls = 300L,
    cap_lo = 0.5, cap_hi = 28.0, grid = grid_odi,
    flat_lambda = 12.4
  ), class = c("bouncer_situational_lambda", "list"))
  res_odi <- compute_ball_values_v3(d_agn, format = "odi", lambda_obj = lam_odi,
                                    exp_byes_per_ball = 0, verify_conservation = TRUE)
  expect_equal(res_odi$lambda_used[1], 0.24 / 0.37, tolerance = 1e-12)
  expect_lte(res_odi$bat_run[1] + res_odi$bat_wkt[1], 0.0)
  expect_lte(res_odi$bat_run[2] + res_odi$bat_wkt[2], 6.0)

  # Explicit bellman_cap = FALSE preserves legacy uncapped behavior
  res_legacy <- compute_ball_values_v3(d, format = "t20", lambda_obj = lam_t20,
                                       exp_byes_per_ball = 0, verify_conservation = TRUE,
                                       bellman_cap = FALSE)
  expect_equal(res_legacy$lambda_used, rep(12.4, 5L), tolerance = 1e-12)
  expect_gt(res_legacy$bat_run[1] + res_legacy$bat_wkt[1], 4.0)

  # Format = "test" does NOT apply Bellman cap by default
  lam_test <- structure(list(
    format = "test", gender = "male", as_at = NULL,
    type = "test",
    base_table = data.table::data.table(wickets_in_hand = 1L:10L, lam_base = rep(25.0, 10L)),
    cell_mult = data.table::CJ(
      inn_grp = c("inn12", "inn3", "inn4"),
      lead_bucket = c("trail_big", "close", "lead_mod", "lead_big")
    )[, mult := 1.0],
    cap_lo = 5.0, cap_hi = 48.0,
    flat_lambda = 25.0
  ), class = c("bouncer_situational_lambda", "list"))
  res_test <- compute_ball_values_v3(d, format = "test", lambda_obj = lam_test,
                                     exp_byes_per_ball = 0, verify_conservation = TRUE)
  expect_equal(res_test$lambda_used, rep(25.0, 5L), tolerance = 1e-12)
})
