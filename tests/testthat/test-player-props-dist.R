test_that("default_cricket_props_dist_params returns valid OOS parameters for all 4 buckets", {
  for (fmt in c("t20", "odi")) {
    for (g in c("male", "female")) {
      p <- default_cricket_props_dist_params(format = fmt, gender = g)
      expect_equal(p$format, fmt)
      expect_equal(p$gender, g)
      expect_true(p$max_bowler_overs %in% c(4.0, 10.0))

      # Dispersion checks across all targets
      for (tgt in c("runs", "fours", "sixes", "boundaries")) {
        d <- p$dispersion[[tgt]]
        expect_true(d$global$nb_size > 0 && is.finite(d$global$nb_size))
        expect_true(d$global$zinb_size > 0 && is.finite(d$global$zinb_size))
        expect_true(d$global$zinb_pi0 >= 0 && d$global$zinb_pi0 < 0.5)
        expect_true(all(c("TOP3", "MID45", "LOW67", "TAIL8P") %in% names(d$by_slot)))
      }
      expect_true(p$dispersion$wickets$global$nb_size > 1.0)
    }
  }
})


test_that("predict_batter_runs_dist enforces [0,1] bounds, monotonicity, fair odds, and ZINB mean preservation", {
  mu_grid <- c(0, 0.5, 12, 24, 38, 65)
  res <- predict_batter_runs_dist(
    mu = mu_grid,
    thresholds = c(15L, 20L, 25L, 30L, 50L),
    format = "t20",
    gender = "male",
    batting_position = c(9L, 8L, 6L, 3L, 1L, 1L)
  )

  expect_s3_class(res, "data.frame")
  expect_equal(nrow(res), length(mu_grid))

  p_cols <- c("p_ge_15", "p_ge_20", "p_ge_25", "p_ge_30", "p_ge_50")
  o_cols <- c("fair_odds_ge_15", "fair_odds_ge_20", "fair_odds_ge_25", "fair_odds_ge_30", "fair_odds_ge_50")
  expect_true(all(p_cols %in% names(res)))
  expect_true(all(o_cols %in% names(res)))

  # Probability bounds [0, 1]
  for (pc in p_cols) {
    expect_true(all(is.finite(res[[pc]]) & res[[pc]] >= 0.0 & res[[pc]] <= 1.0))
  }
  expect_true(all(res$p_duck >= 0.0 & res$p_duck <= 1.0))

  # Monotonic decreasing survival P(>=15) >= P(>=20) >= P(>=25) >= P(>=30) >= P(>=50)
  expect_true(all(res$p_ge_15 >= res$p_ge_20 - 1e-12))
  expect_true(all(res$p_ge_20 >= res$p_ge_25 - 1e-12))
  expect_true(all(res$p_ge_25 >= res$p_ge_30 - 1e-12))
  expect_true(all(res$p_ge_30 >= res$p_ge_50 - 1e-12))

  # Zero mu -> exact 0 survival, p_duck = 1, NA fair odds
  expect_equal(res$p_duck[1L], 1.0)
  expect_equal(res$p_ge_15[1L], 0.0)
  expect_true(is.na(res$fair_odds_ge_15[1L]))

  # Fair odds == 1 / prob wherever prob > 0
  pos <- res$p_ge_20 > 1e-9
  expect_equal(res$fair_odds_ge_20[pos], 1.0 / res$p_ge_20[pos], tolerance = 1e-8)

  # Half-line equivalence: P(Over 14.5) == P(>= 15), P(Over 19.5) == P(>= 20)
  res_half <- predict_batter_runs_dist(mu = 25, size = 1.0, zero_prob = 0.04, thresholds = c(14.5, 19.5, 29.5))
  res_int  <- predict_batter_runs_dist(mu = 25, size = 1.0, zero_prob = 0.04, thresholds = c(15L, 20L, 30L))
  expect_equal(res_half$p_over_14.5, res_int$p_ge_15, tolerance = 1e-12)
  expect_equal(res_half$p_over_19.5, res_int$p_ge_20, tolerance = 1e-12)
  expect_equal(res_half$p_over_29.5, res_int$p_ge_30, tolerance = 1e-12)

  # Exact probability partition P(Runs == 0) + P(Runs >= 1) == 1
  r1 <- predict_batter_runs_dist(mu = 22.0, size = 1.05, zero_prob = 0.05, thresholds = 1L)
  expect_equal(r1$p_duck + r1$p_ge_1, 1.0, tolerance = 1e-12)

  # Mean-preserving ZINB identity: sum_{k=1..500} P(X >= k) == mu
  r_all <- predict_batter_runs_dist(mu = 26.0, size = 1.07, zero_prob = 0.05, thresholds = 1:500)
  tail_sum <- sum(as.numeric(r_all[1L, paste0("p_ge_", 1:500)]))
  expect_equal(tail_sum, 26.0, tolerance = 1e-3)
})


test_that("predict_batter_boundaries_dist and predict_bowler_wickets_dist enforce bounds and monotonicity", {
  bnd <- predict_batter_boundaries_dist(
    mu_4s = c(0.0, 1.2, 2.8, 4.5),
    mu_6s = c(0.0, 0.4, 1.2, 2.0),
    format = "t20",
    gender = "male",
    batting_position = c(10L, 6L, 3L, 1L)
  )
  expect_s3_class(bnd, "data.frame")
  expect_equal(bnd$mu_total, bnd$mu_4s + bnd$mu_6s)
  expect_true(all(bnd$p_fours_ge_2 >= bnd$p_fours_ge_3 - 1e-12))
  expect_true(all(bnd$p_sixes_ge_1 >= bnd$p_sixes_ge_2 - 1e-12))
  expect_true(all(bnd$p_sixes_ge_2 >= bnd$p_sixes_ge_3 - 1e-12))
  expect_true(all(bnd$p_boundaries_ge_2 >= bnd$p_boundaries_ge_3 - 1e-12))
  expect_true(all(bnd$p_boundaries_ge_3 >= bnd$p_boundaries_ge_4 - 1e-12))
  expect_equal(bnd$p_sixes_ge_1[1L], 0.0)
  expect_true(is.na(bnd$fair_odds_sixes_ge_1[1L]))

  # Bowler wickets O/U 0.5 / 1.5 / 2.5
  wkts <- predict_bowler_wickets_dist(
    mu_wkts = c(0.0, 0.5, 1.3, 2.2),
    thresholds = c(1L, 2L, 3L),
    format = "t20",
    gender = "male"
  )
  expect_s3_class(wkts, "data.frame")
  expect_true(all(wkts$p_ge_1 >= wkts$p_ge_2 - 1e-12))
  expect_true(all(wkts$p_ge_2 >= wkts$p_ge_3 - 1e-12))
  expect_true(all(wkts$p_ge_1 >= 0.0 & wkts$p_ge_1 <= 1.0))
  expect_equal(wkts$p_wicketless + wkts$p_ge_1, rep(1.0, 4L), tolerance = 1e-12)
  expect_equal(wkts$p_ge_1[1L], 0.0)
  expect_true(is.na(wkts$fair_odds_ge_1[1L]))

  # Half-line 0.5 / 1.5 / 2.5 matches integer 1 / 2 / 3 exactly
  wkts_half <- predict_bowler_wickets_dist(mu_wkts = 1.4, thresholds = c(0.5, 1.5, 2.5), format = "odi")
  wkts_int  <- predict_bowler_wickets_dist(mu_wkts = 1.4, thresholds = c(1L, 2L, 3L), format = "odi")
  expect_equal(wkts_half$p_over_0.5, wkts_int$p_ge_1, tolerance = 1e-12)
  expect_equal(wkts_half$p_over_1.5, wkts_int$p_ge_2, tolerance = 1e-12)
  expect_equal(wkts_half$p_over_2.5, wkts_int$p_ge_3, tolerance = 1e-12)
})


test_that("NegBin and ZINB exhibit strictly heavier right tails and higher zero-mass than Poisson", {
  # Batter runs (mu = 25): Poisson severely underprices 50+ and ducks while overpricing 20+
  r_pois <- predict_batter_runs_dist(mu = 25, size = Inf, zero_prob = 0.0, thresholds = c(20L, 50L))
  r_nb   <- predict_batter_runs_dist(mu = 25, size = 0.88, zero_prob = 0.0, thresholds = c(20L, 50L))
  r_zinb <- predict_batter_runs_dist(mu = 25, size = 1.07, zero_prob = 0.05, thresholds = c(20L, 50L))

  expect_gt(r_nb$p_ge_50, r_pois$p_ge_50 * 100)
  expect_gt(r_zinb$p_ge_50, r_pois$p_ge_50 * 100)
  expect_gt(r_nb$p_duck, r_pois$p_duck)
  expect_gt(r_zinb$p_duck, r_nb$p_duck)
  expect_gt(r_pois$p_ge_20, r_nb$p_ge_20)

  # Batter sixes (mu = 1.1): NegBin has heavier 3+ tail and lower 1+ than Poisson
  b_pois <- predict_batter_boundaries_dist(
    mu_4s = 2.5, mu_6s = 1.1,
    size_4s = Inf, zero_prob_4s = 0.0,
    size_6s = Inf, zero_prob_6s = 0.0,
    size_total = Inf, zero_prob_total = 0.0
  )
  b_nb <- predict_batter_boundaries_dist(mu_4s = 2.5, mu_6s = 1.1, format = "t20", gender = "male")
  expect_gt(b_nb$p_sixes_ge_3, b_pois$p_sixes_ge_3)
  expect_lt(b_nb$p_sixes_ge_1, b_pois$p_sixes_ge_1)

  # Bowler wickets (mu = 1.4, ODI): NegBin (size ~ 6.21) has heavier 3+ tail than Poisson
  w_pois <- predict_bowler_wickets_dist(mu_wkts = 1.4, size = Inf, thresholds = c(1L, 2L, 3L))
  w_nb   <- predict_bowler_wickets_dist(mu_wkts = 1.4, thresholds = c(1L, 2L, 3L), format = "odi")
  expect_gt(w_nb$p_ge_3, w_pois$p_ge_3)
  expect_gt(w_nb$p_wicketless, w_pois$p_wicketless)
})


test_that("score_cricket_player_props respects batting-slot ordering, venue/opposition context, and non-bowler zeroing", {
  # Identical average player placed in slots #1, #3, #5, #6, #9
  xi_slots <- data.frame(
    player_id = paste0("Slot_", c(1, 3, 5, 6, 9)),
    batting_position = c(1L, 3L, 5L, 6L, 9L),
    expected_overs = c(0, 0, 1, 2, 4),
    bat_run_rating = 0.0,
    bat_wkt_rating = 0.0,
    bowl_wkt_rating = 0.0,
    bowl_econ_rating = 0.0,
    stringsAsFactors = FALSE
  )

  res_t20 <- score_cricket_player_props(xi_slots, format = "t20", gender = "male")
  bat <- res_t20$batting
  bwl <- res_t20$bowling

  # Strict batting-slot ordering: #1-3 > #4-5 > #6-7 > #8+
  expect_gt(bat$mu_runs[1L], bat$mu_runs[3L])
  expect_gt(bat$mu_runs[2L], bat$mu_runs[4L])
  expect_gt(bat$mu_runs[4L], bat$mu_runs[5L])
  expect_gt(bat$p_runs_ge_20[1L], bat$p_runs_ge_20[4L])
  expect_gt(bat$p_runs_ge_30[1L], bat$p_runs_ge_30[4L])
  expect_gt(bat$p_runs_ge_50[1L], bat$p_runs_ge_50[4L])
  expect_gt(bat$mu_4s[1L], bat$mu_4s[4L])

  # Non-bowlers get exact 0 wickets & NA fair odds; 4-over bowler > 2-over > 1-over
  expect_equal(bwl$mu_wkts[1L], 0.0)
  expect_equal(bwl$p_wickets_ge_1[1L], 0.0)
  expect_true(is.na(bwl$fair_odds_wickets_ge_1[1L]))
  expect_gt(bwl$mu_wkts[5L], bwl$mu_wkts[4L])
  expect_gt(bwl$p_wickets_ge_2[5L], bwl$p_wickets_ge_2[4L])

  # Venue & opposition sensitivity
  res_flat <- score_cricket_player_props(
    xi_slots, format = "t20", gender = "male",
    venue_run_mult = 1.15, venue_boundary_mult = 1.15, venue_wicket_mult = 0.90,
    opp_bowl_strength = -1.0, opp_bat_strength = 1.0
  )
  res_green <- score_cricket_player_props(
    xi_slots, format = "t20", gender = "male",
    venue_run_mult = 0.88, venue_boundary_mult = 0.88, venue_wicket_mult = 1.20,
    opp_bowl_strength = 1.5, opp_bat_strength = -1.0
  )
  expect_gt(res_flat$batting$mu_runs[1L], res_green$batting$mu_runs[1L])
  expect_gt(res_flat$batting$p_sixes_ge_1[1L], res_green$batting$p_sixes_ge_1[1L])
  expect_gt(res_green$bowling$mu_wkts[5L], res_flat$bowling$mu_wkts[5L])
  expect_gt(res_green$bowling$p_wickets_ge_2[5L], res_flat$bowling$p_wickets_ge_2[5L])
})


test_that("Real-player sanity check on Travis Head, Suryakumar Yadav, Jasprit Bumrah, Mitchell Starc (T20 & ODI)", {
  # Exact BOUNCER v4.1 ratings from player-ratings-v3.parquet
  xi_t20 <- data.frame(
    player_id = c("12b610c2", "271f83cd", "avg_op", "avg_fin", "462411b3", "3fb19989", "avg_pacer"),
    player_name = c("Travis Head", "Suryakumar Yadav", "Avg Opener", "Avg #6", "Jasprit Bumrah", "Mitchell Starc", "Avg Pacer"),
    batting_position = c(1L, 3L, 1L, 6L, 10L, 9L, 11L),
    expected_overs = c(0.0, 0.0, 0.0, 0.0, 4.0, 4.0, 4.0),
    bat_run_rating = c(1.8077, 2.7284, 0.0, 0.0, -0.0293, -0.0724, 0.0),
    bat_wkt_rating = c(-0.4659, 0.3290, 0.0, 0.0, -0.0194, -0.0340, 0.0),
    bowl_wkt_rating = c(0.0, 0.0, 0.0, 0.0, 0.3815, 0.9713, 0.0),
    bowl_econ_rating = c(0.0, 0.0, 0.0, 0.0, 5.0402, -1.1579, 0.0),
    stringsAsFactors = FALSE
  )

  t20 <- score_cricket_player_props(xi_t20, format = "t20", gender = "male")
  bat <- t20$batting
  bwl <- t20$bowling

  # Travis Head (#1) & Suryakumar Yadav (#3): realistic T20 projections & outrank average peers
  expect_true(bat$mu_runs[1L] >= 22.0 && bat$mu_runs[1L] <= 34.0)
  expect_true(bat$mu_runs[2L] >= 24.0 && bat$mu_runs[2L] <= 36.0)
  expect_gt(bat$mu_runs[1L], bat$mu_runs[3L])
  expect_gt(bat$p_sixes_ge_1[1L], bat$p_sixes_ge_1[3L])
  expect_gt(bat$p_sixes_ge_1[2L], bat$p_sixes_ge_1[3L])
  expect_true(bat$p_runs_ge_50[1L] >= 0.10 && bat$p_runs_ge_50[1L] <= 0.25)
  expect_true(bat$p_sixes_ge_1[2L] >= 0.40 && bat$p_sixes_ge_1[2L] <= 0.65)
  # Top-order stars strongly outrank #6 finisher
  expect_gt(bat$p_runs_ge_30[1L], bat$p_runs_ge_30[4L] * 2.0)

  # Bumrah & Starc (4 overs): realistic T20 wicket props & both outrank avg 4-over pacer
  expect_true(bwl$mu_wkts[5L] >= 1.20 && bwl$mu_wkts[5L] <= 1.80)
  expect_true(bwl$mu_wkts[6L] >= 1.20 && bwl$mu_wkts[6L] <= 1.80)
  expect_gt(bwl$mu_wkts[5L], bwl$mu_wkts[7L])
  expect_gt(bwl$mu_wkts[6L], bwl$mu_wkts[7L])
  expect_true(bwl$p_wickets_ge_1[5L] >= 0.65 && bwl$p_wickets_ge_1[5L] <= 0.85)
  expect_true(bwl$p_wickets_ge_2[6L] >= 0.30 && bwl$p_wickets_ge_2[6L] <= 0.55)

  # ODI sanity check: Travis Head (#1), Jasprit Bumrah (10ov), Mitchell Starc (10ov)
  xi_odi <- data.frame(
    player_name = c("Travis Head", "Avg ODI Opener", "Jasprit Bumrah", "Mitchell Starc", "Avg ODI Pacer"),
    batting_position = c(1L, 1L, 10L, 9L, 11L),
    expected_overs = c(0.0, 0.0, 10.0, 10.0, 10.0),
    bat_run_rating = c(5.8371, 0.0, -0.3174, -0.7191, 0.0),
    bat_wkt_rating = c(-1.6865, 0.0, 0.0830, 0.5214, 0.0),
    bowl_wkt_rating = c(0.0, 0.0, 0.1942, 2.6253, 0.0),
    bowl_econ_rating = c(0.0, 0.0, 7.3754, 2.0886, 0.0),
    stringsAsFactors = FALSE
  )
  odi <- score_cricket_player_props(xi_odi, format = "odi", gender = "male")
  expect_true(odi$batting$mu_runs[1L] >= 32.0 && odi$batting$mu_runs[1L] <= 48.0)
  expect_gt(odi$batting$mu_runs[1L], odi$batting$mu_runs[2L])
  expect_true(odi$batting$p_runs_ge_50[1L] >= 0.20 && odi$batting$p_runs_ge_50[1L] <= 0.40)
  expect_gt(odi$bowling$mu_wkts[4L], odi$bowling$mu_wkts[5L])
  expect_gt(odi$bowling$p_wickets_ge_2[4L], odi$bowling$p_wickets_ge_2[5L])
  expect_true(odi$bowling$p_wickets_ge_1[4L] >= 0.72 && odi$bowling$p_wickets_ge_1[4L] <= 0.90)
})


test_that("cross-format EB batting prior improves low-sample (<20 inns) projections with exact zero effect on >=20 inns", {
  # 1. All 4 buckets carry valid non-negative OOS cross_format_eb_prior specs
  for (fmt in c("t20", "odi")) {
    for (g in c("male", "female")) {
      p <- default_cricket_props_dist_params(format = fmt, gender = g)
      xf <- p$cross_format_eb_prior
      expect_true(is.list(xf))
      expect_equal(xf$gate, "smooth20")
      expect_equal(xf$k_xfer, 20.0)
      expect_equal(xf$max_inns, 20L)
      expect_equal(xf$clamp, 0.75)
      for (tgt in c("runs", "fours", "sixes")) {
        vals <- unlist(xf$coefs[[tgt]])
        expect_true(length(vals) >= 2L)
        expect_true(all(is.finite(vals) & vals >= 0.0))
      }
    }
  }

  # 2. T20 Men: debutant (0 inns), low-sample (5, 15, 19 inns), well-observed (20, 50 inns), and omitted NA
  xi_t20 <- data.frame(
    player_id = c("elite_0", "elite_5", "elite_15", "elite_19", "elite_20", "elite_50", "elite_na", "neutral_0", "weak_0"),
    batting_position = rep(1L, 9L),
    bat_run_rating = rep(0.0, 9L),
    bat_wkt_rating = rep(0.0, 9L),
    bat_innings = c(0L, 5L, 15L, 19L, 20L, 50L, NA_integer_, 0L, 0L),
    odi_bat_run_rating = c(rep(5.8, 7L), 0.0, -4.0),
    odi_bat_wkt_rating = c(rep(2.5, 7L), 0.0, -2.5),
    test_bat_run_rating = c(rep(4.0, 7L), 0.0, -3.0),
    test_bat_wkt_rating = c(rep(5.0, 7L), 0.0, -4.0),
    stringsAsFactors = FALSE
  )

  res_on  <- score_cricket_player_props(xi_t20, format = "t20", gender = "male", use_cross_format_prior = TRUE)
  res_off <- score_cricket_player_props(xi_t20, format = "t20", gender = "male", use_cross_format_prior = FALSE)
  b_on <- res_on$batting
  b_off <- res_off$batting

  # Exact smooth20 gate values: 1.0 at debut, strictly decreasing, exact 0.0 at >= 20 and NA
  expect_equal(b_on$xfmt_prior_weight[1L], 1.0, tolerance = 1e-12)
  expect_gt(b_on$xfmt_prior_weight[1L], b_on$xfmt_prior_weight[2L])
  expect_gt(b_on$xfmt_prior_weight[2L], b_on$xfmt_prior_weight[3L])
  expect_gt(b_on$xfmt_prior_weight[3L], b_on$xfmt_prior_weight[4L])
  expect_gt(b_on$xfmt_prior_weight[4L], 0.0)
  expect_equal(b_on$xfmt_prior_weight[5L], 0.0)
  expect_equal(b_on$xfmt_prior_weight[6L], 0.0)
  expect_equal(b_on$xfmt_prior_weight[7L], 0.0)

  # Exact ZERO regression / bit-for-bit equality for >= 20 inns, NA inns, and neutral 0.0 cross-format prior
  for (idx in c(5L, 6L, 7L, 8L)) {
    expect_equal(b_on$mu_runs[idx], b_off$mu_runs[idx], tolerance = 1e-12)
    expect_equal(b_on$mu_4s[idx], b_off$mu_4s[idx], tolerance = 1e-12)
    expect_equal(b_on$mu_6s[idx], b_off$mu_6s[idx], tolerance = 1e-12)
    expect_equal(b_on$mu_boundaries[idx], b_off$mu_boundaries[idx], tolerance = 1e-12)
    expect_equal(b_on$p_runs_ge_20[idx], b_off$p_runs_ge_20[idx], tolerance = 1e-12)
    expect_equal(b_on$p_sixes_ge_1[idx], b_off$p_sixes_ge_1[idx], tolerance = 1e-12)
  }

  # Strict monotonic uplift for elite cross-format debutant > 5 inns > 15 inns > neutral debutant > weak debutant
  expect_gt(b_on$mu_runs[1L], b_on$mu_runs[2L])
  expect_gt(b_on$mu_runs[2L], b_on$mu_runs[3L])
  expect_gt(b_on$mu_runs[3L], b_on$mu_runs[8L])
  expect_gt(b_on$mu_runs[8L], b_on$mu_runs[9L])
  expect_gt(b_on$mu_6s[1L], b_on$mu_6s[8L])
  expect_gt(b_on$mu_boundaries[1L], b_on$mu_boundaries[8L])
  expect_gt(b_on$p_runs_ge_20[1L], b_on$p_runs_ge_20[8L])
  expect_gt(b_on$p_sixes_ge_1[1L], b_on$p_sixes_ge_1[8L])
  expect_gt(b_on$p_boundaries_ge_3[1L], b_on$p_boundaries_ge_3[8L])

  # 3. ODI Men & Women bidirectional transfer + extreme-value clamp safety
  xi_odi <- data.frame(
    player_id = c("t20_star_debut", "avg_debut", "extreme_pos", "extreme_neg", "vet_25"),
    batting_position = rep(3L, 5L),
    bat_innings = c(0L, 0L, 0L, 0L, 25L),
    t20_bat_run_rating = c(2.5, 0.0, 500.0, -500.0, 2.5),
    t20_bat_wkt_rating = c(1.5, 0.0, 500.0, -500.0, 1.5),
    test_bat_run_rating = c(3.0, 0.0, 500.0, -500.0, 3.0),
    test_bat_wkt_rating = c(4.0, 0.0, 500.0, -500.0, 4.0),
    stringsAsFactors = FALSE
  )
  odi_m <- score_cricket_player_props(xi_odi, format = "odi", gender = "male")$batting
  odi_m_off <- score_cricket_player_props(xi_odi, format = "odi", gender = "male", use_cross_format_prior = FALSE)$batting
  expect_gt(odi_m$mu_runs[1L], odi_m$mu_runs[2L])
  expect_gt(odi_m$mu_6s[1L], odi_m$mu_6s[2L])
  expect_equal(odi_m$mu_runs[5L], odi_m_off$mu_runs[5L], tolerance = 1e-12)
  # Clamped at exp(+0.75) / exp(-0.75) vs neutral baseline
  expect_equal(odi_m$mu_runs[3L] / odi_m$mu_runs[2L], exp(0.75), tolerance = 1e-6)
  expect_equal(odi_m$mu_runs[4L] / odi_m$mu_runs[2L], exp(-0.75), tolerance = 1e-6)

  odi_f <- score_cricket_player_props(xi_odi[1:2, ], format = "odi", gender = "female")$batting
  expect_gt(odi_f$mu_runs[1L], odi_f$mu_runs[2L])
  expect_gt(odi_f$mu_6s[1L], odi_f$mu_6s[2L])
})
