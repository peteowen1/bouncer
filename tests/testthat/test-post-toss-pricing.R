test_that("adjust_cricket_prob_for_toss is zero-shift on NA toss and strictly orientation-antisymmetric", {
  na_res <- adjust_cricket_prob_for_toss(0.62, toss_winner = NA, toss_decision = NA, venue_chase_rate = 0.65, venue_matches = 40, dew_index = 1.5)
  expect_equal(na_res$p_team1, 0.62, tolerance = 1e-12)
  expect_equal(na_res$toss_logit_shift, 0.0)
  expect_true(is.na(na_res$team1_bats_first))

  # Team 1 wins toss & fields (team1 chases) vs swapping team1 <-> team2 (team2 wins toss & fields)
  r_a <- adjust_cricket_prob_for_toss(0.60, toss_winner = "team1", toss_decision = "field",
                                      venue_chase_rate = 0.62, venue_matches = 50, dew_index = 1.2, swing_index = 0.5)
  r_b <- adjust_cricket_prob_for_toss(0.40, toss_winner = "team2", toss_decision = "field",
                                      venue_chase_rate = 0.62, venue_matches = 50, dew_index = 1.2, swing_index = 0.5)
  expect_gt(r_a$p_team1, 0.60)
  expect_equal(r_a$p_team1 + r_b$p_team1, 1.0, tolerance = 1e-10)
  expect_equal(r_a$toss_logit_shift, -r_b$toss_logit_shift, tolerance = 1e-10)
})

test_that("compute_confirmed_xi_delta detects star batter drop and reprice_cricket_post_toss stays symmetric", {
  ratings <- data.frame(
    player_id = paste0("p", 1:12),
    bat_raa = c(0.90, 0.40, 0.35, 0.30, 0.25, 0.20, 0.05, 0.02, 0.0, 0.0, 0.0, -0.20),
    bowl_raa = c(0.0, 0.0, 0.0, 0.0, 0.10, 0.20, 0.35, 0.40, 0.45, 0.50, 0.55, 0.0)
  )
  exp_xi <- paste0("p", 1:11)
  conf_xi <- c(paste0("p", 2:11), "p12") # star batter p1 out, tailender p12 in

  dx <- compute_confirmed_xi_delta(conf_xi, exp_xi, ratings)
  expect_equal(dx$n_changes, 1L)
  expect_equal(dx$outs, "p1")
  expect_equal(dx$ins, "p12")
  expect_lt(dx$delta_bat, -0.10)
  expect_equal(dx$delta_bowl, 0.0, tolerance = 1e-10)

  rp1 <- reprice_cricket_post_toss(0.55, toss_winner = "team1", toss_decision = "bat",
                                   venue_chase_rate = 0.58, venue_matches = 30,
                                   xi_delta_team1_bat = dx$delta_bat)
  rp2 <- reprice_cricket_post_toss(0.45, toss_winner = "team2", toss_decision = "bat",
                                   venue_chase_rate = 0.58, venue_matches = 30,
                                   xi_delta_team2_bat = dx$delta_bat)
  expect_lt(rp1$p_team1, 0.55)
  expect_equal(rp1$p_team1 + rp2$p_team1, 1.0, tolerance = 1e-10)

  # T20 XI age bias (younger XI boosted) + B2B fatigue penalty are strictly antisymmetric; ODI gates age bias off
  t20_a <- reprice_cricket_post_toss(0.50, xi_age_diff = -3.0, b2b_diff = -1.0, format = "t20")
  t20_b <- reprice_cricket_post_toss(0.50, xi_age_diff =  3.0, b2b_diff =  1.0, format = "t20")
  expect_gt(t20_a$p_team1, 0.50)
  expect_equal(t20_a$p_team1 + t20_b$p_team1, 1.0, tolerance = 1e-12)
  # Exact Tune <=2024 calibrated T20 context slopes: xi_age_beta = -0.0070, b2b_beta = -0.0275
  expect_equal(t20_a$context_logit_shift, (-0.0070) * (-3.0) + (-0.0275) * (-1.0), tolerance = 1e-12)

  odi_age <- reprice_cricket_post_toss(0.50, xi_age_diff = -3.0, b2b_diff = 0.0, format = "odi")
  expect_equal(odi_age$p_team1, 0.50, tolerance = 1e-12)

  # ODI calibrated b2b_beta = -0.0292 and ODI dew_beta = 0.0 (no uncalibrated dew over-shift)
  odi_b2b <- reprice_cricket_post_toss(0.50, toss_winner = "team1", toss_decision = "field",
                                       venue_chase_rate = 0.50, venue_matches = 40,
                                       dew_index = 2.0, swing_index = 0.0,
                                       b2b_diff = 1.0, format = "odi")
  expect_equal(odi_b2b$toss_logit_shift, 0.0, tolerance = 1e-12)
  expect_equal(odi_b2b$context_logit_shift, -0.0292, tolerance = 1e-12)

  # Calibrated venue_chase_beta = 0.107 (T20) prevents unscaled 1.0x over-shift
  t20_vc <- adjust_cricket_prob_for_toss(0.50, toss_winner = "team1", toss_decision = "field",
                                         venue_chase_rate = 0.62, venue_matches = 40,
                                         dew_index = 0.0, swing_index = 0.0, format = "t20")
  expect_equal(t20_vc$toss_logit_shift, 0.107 * stats::qlogis(0.58), tolerance = 1e-12)
  expect_lt(abs(t20_vc$p_team1 - 0.50), 0.02)
})

test_that("compute_phase_xi_raa supports ODI phase boundaries (0-9 / 10-39 / 40-49)", {
  br <- data.frame(
    match_date = as.Date("2025-01-01"),
    over_number = c(2L, 8L, 25L, 45L), # over 8 is PP in ODI, mid in T20
    batter_id = rep("b1", 4),
    bowler_id = rep("w1", 4),
    raa = c(0.40, 0.40, 0.05, 0.30)
  )
  sq <- data.frame(match_id = "m1", team = "AUS", player_id = c("b1", "w1"), match_date = as.Date("2025-02-01"))
  t20_res <- compute_phase_xi_raa(br, sq, pseudo_balls = 10, format = "t20")
  odi_res <- compute_phase_xi_raa(br, sq, pseudo_balls = 10, format = "odi")
  # In ODI, over 8 counts in PP so PP batting RAA is higher than in T20
  expect_gt(odi_res$ph_bat_pp_top5[1], t20_res$ph_bat_pp_top5[1])
})

test_that("compute_dew_night_index resolves local start hour, night flag, and dew_night_idx", {
  # Mumbai (~72.88E => +4.86h): 14:00 UTC = ~18:52 local (Night T20); 05:00 UTC = ~09:52 local (Day T20)
  res_t20 <- compute_dew_night_index(
    start_time = c("2025-04-12T14:00:00.000Z", "2025-04-12T05:00:00.000Z", NA_character_),
    longitude = c(72.88, 72.88, 72.88),
    humidity_mean = c(85.0, 85.0, 85.0),
    format = "t20",
    hum_center = 70.0,
    hum_scale = 15.0
  )
  expect_equal(res_t20$is_night, c(1, 0, NA_real_))
  expect_equal(res_t20$dew_night_idx, c(1.0, 0.0, 0.0), tolerance = 1e-12)

  # ODI Day/Night starting 08:30 UTC in Mumbai (~13:22 local) is classified as is_night = 1
  res_odi <- compute_dew_night_index(
    start_time = c("2025-10-12T08:30:00.000Z", "2025-10-12T04:00:00.000Z"),
    longitude = c(72.88, 72.88),
    humidity_mean = c(85.0, NA_real_),
    format = "odi"
  )
  expect_equal(res_odi$is_night, c(1, 0))
  expect_equal(res_odi$dew_night_idx, c(1.0, 0.0), tolerance = 1e-12)
})
