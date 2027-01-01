# Unit tests for strictly-OOS-validated Cricket Free-Hit & No-Ball bugfixes:
#   Fix #1: compute_is_free_hit() wide-carryover + white-ball & law-era (>= 2007-10-01) gate
#           + exact DuckDB SQL backfill / ingest_unified_cricinfo() parity
#   Fix #2: binary:logistic Hessian-scaled min_child_weight unlocking rare-event ODI FH wicket splits
#   Fix #3: Bowler No-Ball + Causal Free-Hit EV attribution loop in compute_ball_values_v3(),
#           assign_fielding_credit(), and build_cricket_impact_ratings() with < 1e-12 conservation.

# -----------------------------------------------------------------------------
# Fix #1: compute_is_free_hit() carryover, format/law-era gating & SQL parity
# -----------------------------------------------------------------------------

test_that("compute_is_free_hit carries across multiple wides and chained no-balls and resets at innings boundary", {
  d <- data.table::data.table(
    match_id   = "m1",
    match_type = "T20",
    match_date = as.Date("2025-05-01"),
    innings    = c(rep(1L, 11L), rep(2L, 3L)),
    over       = c(rep(0L, 9L), 1L, 19L, 0L, 0L, 0L),
    ball       = c(1L:9L, 1L, 6L, 1L, 2L, 3L),
    # Inn 1 over 0:
    #   1: legal (F)
    #   2: wide (F) -> wide alone never triggers FH
    #   3: NB (F)   -> triggers FH
    #   4: wide (T) -> still on FH
    #   5: wide (T) -> still on FH (multi-wide carryover!)
    #   6: legal (T)-> consumes FH
    #   7: legal (F)-> normal ball
    #   8: NB (F)   -> triggers FH
    #   9: NB (T)   -> on FH from ball 8, re-triggers FH for over 1 ball 1
    # Inn 1 over 1 ball 1: legal (T) -> carries across over boundary
    # Inn 1 over 19 ball 6: NB (F)   -> last ball of innings 1
    # Inn 2 over 0 ball 1: legal (F) -> MUST reset at innings boundary!
    # Inn 2 over 0 ball 2: NB (F)
    # Inn 2 over 0 ball 3: legal (T)
    wides      = c(0L, 1L, 0L, 1L, 2L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L),
    noballs    = c(0L, 0L, 1L, 0L, 0L, 0L, 0L, 1L, 1L, 0L, 1L, 0L, 1L, 0L)
  )
  orig_cols <- copy(names(d))
  res <- compute_is_free_hit(d)

  expect_equal(
    res,
    c(FALSE, FALSE, FALSE, TRUE, TRUE, TRUE, FALSE, FALSE, TRUE, TRUE, FALSE, FALSE, FALSE, TRUE)
  )
  # Caller's data.table must NEVER be mutated with temp columns
  expect_identical(names(d), orig_cols)
})

test_that("compute_is_free_hit gates strictly on white-ball formats and ICC law-era >= 2007-10-01", {
  mk_seq <- function(mid, mt, dt_str) {
    data.table::data.table(
      match_id   = mid,
      match_type = mt,
      match_date = as.Date(dt_str),
      innings    = 1L,
      over       = 0L,
      ball       = 1L:4L,
      wides      = c(0L, 0L, 1L, 0L),
      noballs    = c(0L, 1L, 0L, 0L)
    )
  }

  d <- rbind(
    mk_seq("pre_odi",   "ODI",  "2007-09-30"),  # 1 day before ICC law -> ALL FALSE
    mk_seq("law_odi",   "ODI",  "2007-10-01"),  # exact law start -> balls 3,4 TRUE
    mk_seq("post_odm",  "ODM",  "2016-06-15"),  # white-ball ODM -> balls 3,4 TRUE
    mk_seq("post_t20",  "T20",  "2024-04-01"),  # white-ball T20 -> balls 3,4 TRUE
    mk_seq("post_it20", "IT20", "2024-04-01"),  # white-ball IT20 -> balls 3,4 TRUE
    mk_seq("post_test", "Test", "2024-07-01"),  # Test -> NEVER free hit!
    mk_seq("post_mdm",  "MDM",  "2024-07-01")   # First-Class/MDM -> NEVER free hit!
  )

  fh <- compute_is_free_hit(d)
  expect_equal(fh[d$match_id == "pre_odi"],   c(FALSE, FALSE, FALSE, FALSE))
  expect_equal(fh[d$match_id == "law_odi"],   c(FALSE, FALSE, TRUE,  TRUE))
  expect_equal(fh[d$match_id == "post_odm"],  c(FALSE, FALSE, TRUE,  TRUE))
  expect_equal(fh[d$match_id == "post_t20"],  c(FALSE, FALSE, TRUE,  TRUE))
  expect_equal(fh[d$match_id == "post_it20"], c(FALSE, FALSE, TRUE,  TRUE))
  expect_equal(fh[d$match_id == "post_test"], c(FALSE, FALSE, FALSE, FALSE))
  expect_equal(fh[d$match_id == "post_mdm"],  c(FALSE, FALSE, FALSE, FALSE))

  # Empty frame returns length-0 logical
  expect_identical(compute_is_free_hit(d[0]), logical(0L))
})

test_that("DuckDB SQL free-hit backfill matches compute_is_free_hit bit-for-bit across carryover, pre-2007 ODI, and Test", {
  con <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(con, "CREATE SCHEMA cricinfo_unified")
  DBI::dbExecute(con, "CREATE SCHEMA cricsheet")

  rows <- data.table::data.table(
    delivery_id = c(
      paste0("t20_1_000_0", 1:6),
      paste0("odi_pre_1_000_0", 1:3),
      paste0("test_1_000_0", 1:3)
    ),
    match_id   = c(rep("t20", 6L), rep("odi_pre", 3L), rep("test", 3L)),
    match_type = c(rep("T20", 6L), rep("ODI", 3L), rep("Test", 3L)),
    match_date = as.Date(c(rep("2024-05-01", 6L), rep("2006-02-10", 3L), rep("2024-08-01", 3L))),
    innings    = c(1L, 1L, 1L, 1L, 1L, 2L, 1L, 1L, 1L, 1L, 1L, 1L),
    over       = c(0L, 0L, 0L, 0L, 19L, 0L, 0L, 0L, 0L, 0L, 0L, 0L),
    ball       = c(1L, 2L, 3L, 4L, 6L, 1L, 1L, 2L, 3L, 1L, 2L, 3L),
    wides      = c(0L, 1L, 1L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L),
    noballs    = c(1L, 0L, 0L, 0L, 1L, 0L, 1L, 0L, 0L, 1L, 0L, 0L),
    # Deliberately buggy initial values mimicking 1-step LAG without wide carryover or pre-2007 gate
    is_free_hit = c(FALSE, TRUE, FALSE, FALSE, FALSE, FALSE, FALSE, TRUE, FALSE, FALSE, TRUE, FALSE)
  )

  DBI::dbWriteTable(con, DBI::Id(schema = "cricinfo_unified", table = "deliveries"), rows)
  DBI::dbExecute(con, "CREATE VIEW cricsheet.deliveries AS SELECT * FROM cricinfo_unified.deliveries")

  n_upd <- bouncer:::backfill_free_hit_column(conn = con, table = "cricsheet.deliveries", verbose = FALSE)
  # Should fix 4 rows: t20 balls 3 & 4 (wide carryover -> TRUE), odi_pre ball 2 (-> FALSE), test ball 2 (-> FALSE)
  expect_equal(n_upd, 4L)

  got <- data.table::as.data.table(DBI::dbGetQuery(
    con, "SELECT delivery_id, is_free_hit FROM cricsheet.deliveries"
  ))
  got <- got[match(rows$delivery_id, delivery_id)]
  expect_equal(got$is_free_hit, compute_is_free_hit(rows))

  # Re-running is an exact no-op (0 rows updated)
  expect_equal(bouncer:::backfill_free_hit_column(conn = con, table = "cricsheet.deliveries", verbose = FALSE), 0L)
})

test_that("prepare_ball_dual_track_features enforces pre-2007 and Test gates on is_free_hit_int", {
  raw <- data.table::data.table(
    match_id    = c("m_pre", "m_post"),
    match_date  = as.Date(c("2005-03-15", "2024-03-15")),
    innings     = c(1L, 1L),
    over        = c(5L, 5L),
    ball        = c(2L, 2L),
    is_free_hit = c(TRUE, TRUE)
  )
  p_odi <- prepare_ball_dual_track_features(raw, format = "odi")
  expect_equal(p_odi$is_free_hit_int, c(0L, 1L))

  p_test <- prepare_ball_dual_track_features(raw, format = "test")
  expect_equal(p_test$is_free_hit_int, c(0L, 0L))
})

# -----------------------------------------------------------------------------
# Fix #2: binary:logistic Hessian-scaled min_child_weight in Track A wkt_a
# -----------------------------------------------------------------------------

test_that("Hessian-scaled min_child_weight matches Bernoulli variance and unlocks ODI free-hit wicket leaf splits", {
  # Physical scaling checks: ~4 ODI (p=2.8%), ~8 T20 (p=5.5%), floor at 2L
  expect_equal(bouncer:::.dt_hessian_mcw_wkt(150, c(rep(1, 28), rep(0, 972))), 4L)
  expect_equal(bouncer:::.dt_hessian_mcw_wkt(150, c(rep(1, 55), rep(0, 945))), 8L)
  expect_equal(bouncer:::.dt_hessian_mcw_wkt(10,  c(rep(1, 28), rep(0, 972))), 2L)

  # Construct an ODI-like dataset (N = 10,000 balls, p_normal = 3.2%, 400 free hits at 0.0% wkt).
  # Raw mcw_a = floor(10000 / 500) = 20 freezes the 400-row free-hit leaf because
  # sum(Hessian) = 400 * 0.032 * 0.968 = 12.4 < 20!
  # Hessian-scaled mcw_wkt_a = max(2L, round(20 * 0.031 * 0.969)) = 2L unlocks the split cleanly.
  set.seed(2026L)
  n_tot <- 10000L
  n_m   <- 20L
  m_ids <- rep(sprintf("odi_m%02d", seq_len(n_m)), each = n_tot / n_m)
  m_dts <- rep(as.Date("2022-01-01") + seq_len(n_m) * 20L, each = n_tot / n_m)
  is_fh <- rep(FALSE, n_tot)
  is_fh[sample.int(n_tot, 400L)] <- TRUE

  y_wkt <- integer(n_tot)
  y_wkt[!is_fh] <- stats::rbinom(sum(!is_fh), 1L, 0.032)
  y_wkt[is_fh]  <- 0L  # 0% wicket on ODI free hits
  y_run <- ifelse(is_fh, stats::rpois(n_tot, 1.9), stats::rpois(n_tot, 0.85))
  y_run <- pmin(6L, y_run)
  y_run[y_run == 5L] <- 4L

  dt <- data.table::data.table(
    delivery_id       = sprintf("d_%05d", seq_len(n_tot)),
    match_id          = m_ids,
    match_date        = m_dts,
    innings           = rep(c(1L, 2L), length.out = n_tot),
    over              = sample(0L:49L, n_tot, replace = TRUE),
    ball              = rep(1L:6L, length.out = n_tot),
    gender            = "male",
    team_type         = "international",
    batting_team      = "TeamA",
    bowling_team      = "TeamB",
    batter_id         = sample(paste0("b", 1:12), n_tot, replace = TRUE),
    bowler_id         = sample(paste0("w", 1:10), n_tot, replace = TRUE),
    runs_batter       = y_run,
    runs_extras       = 0L,
    is_wicket         = y_wkt,
    wides             = 0L,
    noballs           = 0L,
    batting_score_pre = 50.0,
    wickets_pre       = 2L,
    bowling_score     = 240L,
    is_knockout       = 0L,
    event_tier        = 1.0,
    is_free_hit       = is_fh,
    league_avg_runs   = 0.85,
    league_avg_wicket = 0.030
  )

  fit <- fit_ball_outcome_dual_track(
    train_dt = dt, format = "odi", oof_start_year = 2023L,
    nrounds_a = 80L, nrounds_b = 10L, nthread = 2L, seed = 42L
  )
  # Runs head keeps unscaled mcw_a = 20; Wicket head uses Hessian-scaled mcw_wkt_a = 2L
  expect_equal(fit$mcw_runs_a, 20)
  expect_equal(fit$mcw_wkt_a, 2L)

  # Probe IDENTICAL state (duplicated row 1) with is_free_hit = FALSE vs TRUE
  probe <- data.table::copy(dt[c(1L, 1L)])
  probe[, `:=`(is_free_hit = c(FALSE, TRUE), noballs = c(1L, 0L))]
  pred <- predict_ball_outcome_dual_track(fit, probe)

  # Hessian-scaled wkt_a MUST push ODI free-hit wicket prob sharply below normal ball!
  expect_lt(pred$xwkt_geo[2], pred$xwkt_geo[1] * 0.5)
  # Contrast against raw unscaled mcw = mcw_runs_a (20): frozen leaf cannot split on is_free_hit_int
  prep_dt <- prepare_ball_dual_track_features(dt, format = "odi")
  xa_m <- as.matrix(prep_dt[, fit$track_a_cols, with = FALSE])
  storage.mode(xa_m) <- "double"
  mw_frozen <- xgboost::xgb.train(
    list(objective = "binary:logistic", tree_method = "hist", max_depth = 6L,
         eta = 0.05, subsample = 0.8, colsample_bytree = 0.85,
         min_child_weight = fit$mcw_runs_a, lambda = 10.0, nthread = 2L, seed = 42L),
    xgboost::xgb.DMatrix(xa_m, label = as.numeric(prep_dt$is_wicket)),
    nrounds = 80L, verbose = 0L
  )
  prep_probe <- prepare_ball_dual_track_features(probe, format = "odi")
  xp_m <- as.matrix(prep_probe[, fit$track_a_cols, with = FALSE])
  storage.mode(xp_m) <- "double"
  p_frozen <- as.numeric(stats::predict(mw_frozen, xgboost::xgb.DMatrix(xp_m)))
  expect_equal(p_frozen[2], p_frozen[1], tolerance = 1e-6)
  expect_lt(pred$xwkt_geo[2], p_frozen[2] * 0.6)
  # And runs_a learns higher expected runs on free hit
  expect_gt(pred$xruns_geo[2], pred$xruns_geo[1] + 0.4)
  # Exact counterfactuals emitted on the no-ball row (row 1) and NA on non-no-ball (row 2)
  expect_true(is.finite(pred$xruns_fh[1]) && is.finite(pred$xruns_normal[1]))
  expect_true(is.finite(pred$xwkt_fh[1]) && is.finite(pred$xwkt_normal[1]))
  expect_true(is.na(pred$xruns_fh[2]))
  expect_equal(pred$xruns_fh[1], pred$xruns_geo[2], tolerance = 1e-12)
  expect_equal(pred$xwkt_fh[1],  pred$xwkt_geo[2],  tolerance = 1e-12)
})

# -----------------------------------------------------------------------------
# Fix #3: Bowler No-Ball + Free-Hit EV attribution & < 1e-12 conservation
# -----------------------------------------------------------------------------

test_that("compute_ball_values_v3 charges bowler -(noballs + FH_EV) with < 1e-12 conservation and zero unearned batter FH RAA", {
  # Sequence in a 2025 T20 innings:
  #   1: Normal ball (noballs=0, is_free_hit=FALSE)
  #   2: No-ball with exact counterfactuals (xruns_fh=1.75, xruns_normal=1.20, xwkt_fh=0.01, xwkt_normal=0.06)
  #      At lambda = 10.0: exact FH_EV = (1.75 - 1.20) + 10.0 * (0.06 - 0.01) = 0.55 + 0.50 = 1.05
  #      Bowler charged -(1 + 1.05) = -2.05 on top of -raa_run; team_extra_net gets +2.05
  #   3: Intervening wide on free hit (wides=1, is_free_hit=TRUE)
  #   4: Free-hit legal ball scored against FH expectation (exp_runs=1.75, exp_wicket=0.01, actual=1.75, wkt=0)
  #      Batter RAA = (1.75 - 1.75) + 10*(0.01 - 0) = +0.10 (zero unearned FH jump!)
  #   5: No-ball WITHOUT counterfactual cols -> resolved via causal next-ball pairing across wide (row 6 wide -> row 7 FH)!
  grid <- data.table::CJ(balls_remaining = 1L:120L, wickets_in_hand = 1L:10L)
  grid[, `:=`(exp_runs = 120.0, lambda = 10.0)]
  lam_obj <- structure(list(
    format = "t20", gender = "male", as_at = NULL,
    type = "limited_overs", max_balls = 120L,
    cap_lo = 0.5, cap_hi = 22.0, grid = grid, flat_lambda = 10.0
  ), class = c("bouncer_situational_lambda", "list"))

  d <- data.table::data.table(
    match_id        = "m_fh",
    match_date      = as.Date("2025-04-15"),
    innings         = 1L,
    over            = c(2L, 2L, 2L, 2L, 5L, 5L, 5L),
    ball            = c(1L, 2L, 3L, 4L, 1L, 2L, 3L),
    wickets_pre     = rep(1L, 7L),
    batter_id       = rep("bat1", 7L),
    bowler_id       = c("w1", "w1", "w1", "w1", "w2", "w2", "w2"),
    is_wicket       = rep(FALSE, 7L),
    wicket_kind     = rep(NA_character_, 7L),
    fielder1_id     = rep(NA_character_, 7L),
    fielder2_id     = rep(NA_character_, 7L),
    fielder1_is_sub = rep(FALSE, 7L),
    fielder2_is_sub = rep(FALSE, 7L),
    byes            = rep(0L, 7L),
    legbyes         = rep(0L, 7L),
    wides           = c(0L, 0L, 1L, 0L, 0L, 1L, 0L),
    noballs         = c(0L, 1L, 0L, 0L, 1L, 0L, 0L),
    is_free_hit     = c(FALSE, FALSE, TRUE, TRUE, FALSE, TRUE, TRUE),
    exp_runs        = c(1.20, 1.20, 0.00, 1.75, 1.10, 0.00, 1.80),
    exp_wicket      = c(0.06, 0.06, 0.00, 0.01, 0.05, 0.00, 0.01),
    xruns_fh        = c(NA,   1.75, NA,   NA,   NA,   NA,   NA),
    xruns_normal    = c(NA,   1.20, NA,   NA,   NA,   NA,   NA),
    xwkt_fh         = c(NA,   0.01, NA,   NA,   NA,   NA,   NA),
    xwkt_normal     = c(NA,   0.06, NA,   NA,   NA,   NA,   NA),
    raa_run         = c(0.80, 2.80, 0.00, 0.00, 0.90, 0.00, 0.20),
    waa             = c(0.06, 0.06, 0.00, 0.01, 0.05, 0.00, 0.01)
  )

  res <- compute_ball_values_v3(
    d, format = "t20", lambda_obj = lam_obj,
    exp_byes_per_ball = 0, verify_conservation = TRUE, bellman_cap = FALSE
  )

  # Exact zero-sum conservation < 1e-12 on EVERY row
  cons <- res[, (bat_run + bat_wkt) + (bowl_econ + bowl_wkt) +
                (field1_net + field2_net) + team_extra_net]
  expect_true(all(abs(cons) < 1e-12))

  # Row 2 (explicit counterfactual NB): fh_ev = 0.55 + 10 * 0.05 = 1.05
  expect_equal(res$free_hit_ev[2], 1.05, tolerance = 1e-12)
  expect_equal(res$bat_run[2], 2.80, tolerance = 1e-12)
  expect_equal(res$bowl_econ[2], -2.80 - 1.0 - 1.05, tolerance = 1e-12)
  expect_equal(res$team_extra_net[2], 1.0 + 1.05, tolerance = 1e-12)

  # Row 4 (the free hit itself): scored against FH expectation, zero extra team debit
  expect_equal(res$free_hit_ev[4], 0.0, tolerance = 1e-12)
  expect_equal(res$bat_run[4], 0.0, tolerance = 1e-12)
  expect_equal(res$bat_wkt[4], 10.0 * 0.01, tolerance = 1e-12)
  expect_equal(res$team_extra_net[4], 0.0, tolerance = 1e-12)

  # Row 5 (paired causally across wide row 6 to legal FH row 7):
  # fh_ev = (1.80 - 1.10) + 10.0 * (0.05 - 0.01) = 0.70 + 0.40 = 1.10
  expect_equal(res$free_hit_ev[5], 1.10, tolerance = 1e-12)
  expect_equal(res$bowl_econ[5], -0.90 - 1.0 - 1.10, tolerance = 1e-12)
  expect_equal(res$team_extra_net[5], 1.0 + 1.10, tolerance = 1e-12)

  # Pre-2007-10-01 ODI and Test MUST charge -noballs ONLY (free_hit_ev == 0)!
  d_pre <- data.table::copy(d)[, match_date := as.Date("2006-05-01")]
  res_pre <- compute_ball_values_v3(d_pre, format = "odi", lambda_obj = NULL,
                                    exp_byes_per_ball = 0, verify_conservation = TRUE)
  expect_equal(res_pre$free_hit_ev, rep(0.0, nrow(d_pre)), tolerance = 1e-12)
  expect_equal(res_pre$team_extra_net[2], 1.0, tolerance = 1e-12)
  expect_equal(res_pre$bowl_econ[2], -2.80 - 1.0, tolerance = 1e-12)

  res_test <- compute_ball_values_v3(d, format = "test", lambda_obj = NULL,
                                     exp_byes_per_ball = 0, verify_conservation = TRUE)
  expect_equal(res_test$free_hit_ev, rep(0.0, nrow(d)), tolerance = 1e-12)
  expect_equal(res_test$team_extra_net[2], 1.0, tolerance = 1e-12)
})

test_that("assign_fielding_credit supports explicit free_hit_ev with < 1e-12 conservation while preserving legacy behavior", {
  d <- data.frame(
    match_id = "m_nb", match_date = as.Date("2025-01-10"), innings = 1L,
    batter_id = "b1", bowler_id = "w1",
    is_wicket = FALSE, wicket_kind = NA_character_,
    noballs = 1L, wides = 0L, byes = 0L, legbyes = 0L,
    xruns_fh = 1.70, xruns_normal = 1.20, xwkt_fh = 0.01, xwkt_normal = 0.06,
    raa_run = 2.0, raa_wicket = 0.5,
    stringsAsFactors = FALSE
  )
  # Format = "t20" -> lambda = 10.5 -> fh_ev = 0.50 + 10.5 * 0.05 = 1.025
  res <- assign_fielding_credit(d, format = "t20", exp_byes_per_ball = 0)
  expect_equal(res$batter_net, 2.5, tolerance = 1e-12)
  expect_equal(res$bowler_net, -2.5 - 1.0 - 1.025, tolerance = 1e-12)
  expect_equal(res$team_extra_net, 1.0 + 1.025, tolerance = 1e-12)
  expect_lt(abs(res$batter_net + res$bowler_net + res$fielder1_net + res$fielder2_net + res$team_extra_net), 1e-12)
})

test_that("build_cricket_impact_ratings closes the bowler no-ball + Free-Hit EV attribution loop without distorting batter RAA", {
  # Two white-ball bowlers with identical runs-off-bat residuals (0.0 on every ball),
  # except bwl_nb bowls 20 no-balls (noballs = 1) with exact counterfactual FH EV = 1.05 each.
  # Under T20 lambda = 10.5: xruns_fh=1.70, xruns_normal=1.15 (+0.55) + 10.5*(0.06-0.01) (+0.525) = 1.075.
  # Each no-ball must cost bwl_nb exactly -(1.0 + 1.075) = -2.075 runs -> 20 * -2.075 = -41.50 total RAA!
  n_b <- 100L
  mk_bwl <- function(bid, n_nb, dt_str) {
    nb_v <- c(rep(1L, n_nb), rep(0L, n_b - n_nb))
    fh_v <- c(FALSE, rep(TRUE, n_nb), rep(FALSE, n_b - n_nb - 1L))
    xr   <- ifelse(fh_v, 1.70, 1.15)
    xw   <- ifelse(fh_v, 0.01, 0.06)
    data.table::data.table(
      match_id     = paste0("m_", bid),
      match_date   = as.Date(dt_str),
      gender       = "male",
      innings      = 1L,
      over         = rep(0L:16L, length.out = n_b),
      ball         = rep(1L:6L, length.out = n_b),
      phase        = "middle",
      batting_team = "BatTeam",
      bowling_team = "BowlTeam",
      batter_id    = paste0("bat_", bid),
      bowler_id    = bid,
      actual_runs  = xr,   # exact expectation -> 0 bat-on-ball runs residual
      runs_batter  = xr,
      is_wicket    = 0L,
      noballs      = nb_v,
      wides        = 0L,
      is_free_hit  = fh_v,
      xruns_geo    = xr,
      xwkt_geo     = xw,
      xruns_fh     = ifelse(nb_v > 0L, 1.70, NA_real_),
      xruns_normal = ifelse(nb_v > 0L, 1.15, NA_real_),
      xwkt_fh      = ifelse(nb_v > 0L, 0.01, NA_real_),
      xwkt_normal  = ifelse(nb_v > 0L, 0.06, NA_real_),
      bowler_kind  = "pace",
      event_tier   = 1.0
    )
  }

  dt <- rbind(
    mk_bwl("bwl_clean", 0L,  "2025-05-01"),
    mk_bwl("bwl_nb",    20L, "2025-05-01")
  )
  # Adjust is_wicket expectation so bat_waa = 0 on average? No, keep xw = 0.06 / 0.01 and compare diff directly:
  # On bwl_nb: 20 FH balls have xwkt_geo = 0.01 (0.05 lower than normal), so batter facing bwl_nb gets
  # 20 * 10.5 * (-0.05) = -10.50 LESS wicket-preservation credit than facing normal balls (since FH wasn't risky),
  # which cancels out the unearned FH RAA! Meanwhile bowler's runs channel MUST drop by exact 20 * (1 + 1.075) = 41.50!
  r_on <- build_cricket_impact_ratings(
    dt, format = "t20", min_balls_rank = 10L,
    opponent_adjust = FALSE, use_situational_lambda = FALSE,
    charge_noball_penalty = TRUE
  )
  r_off <- build_cricket_impact_ratings(
    dt, format = "t20", min_balls_rank = 10L,
    opponent_adjust = FALSE, use_situational_lambda = FALSE,
    charge_noball_penalty = FALSE
  )

  # Turning on NB+FH penalty reduces bwl_nb's total RAA by EXACTLY 20 * (1 + 1.075) = 41.50
  diff_nb <- r_on$current[player_id == "bwl_nb", bowl_raa_total] -
             r_off$current[player_id == "bwl_nb", bowl_raa_total]
  expect_equal(diff_nb, -20.0 * (1.0 + 0.55 + 10.5 * 0.05), tolerance = 1e-4)

  # Clean bowler is 100% unaffected
  expect_equal(
    r_on$current[player_id == "bwl_clean", bowl_raa_total],
    r_off$current[player_id == "bwl_clean", bowl_raa_total],
    tolerance = 1e-12
  )

  # Batters are 100% unaffected (no unearned free-hit RAA added!)
  expect_equal(
    r_on$current[player_id == "bat_bwl_nb", bat_raa_total],
    r_off$current[player_id == "bat_bwl_nb", bat_raa_total],
    tolerance = 1e-12
  )

  # Pre-Oct 2007 ODI: charges -noballs ONLY (-20.0), zero Free-Hit EV penalty!
  dt_pre <- rbind(
    mk_bwl("bwl_clean", 0L,  "2005-05-01"),
    mk_bwl("bwl_nb",    20L, "2005-05-01")
  )
  r_pre_on <- build_cricket_impact_ratings(
    dt_pre, format = "odi", min_balls_rank = 10L,
    opponent_adjust = FALSE, charge_noball_penalty = TRUE
  )
  r_pre_off <- build_cricket_impact_ratings(
    dt_pre, format = "odi", min_balls_rank = 10L,
    opponent_adjust = FALSE, charge_noball_penalty = FALSE
  )
  expect_equal(
    r_pre_on$current[player_id == "bwl_nb", bowl_raa_total] -
      r_pre_off$current[player_id == "bwl_nb", bowl_raa_total],
    -20.0,
    tolerance = 1e-4
  )

  # Test format: charges -noballs ONLY (-20.0), zero Free-Hit EV penalty!
  r_test_on <- build_cricket_impact_ratings(
    dt, format = "test", min_balls_rank = 10L,
    opponent_adjust = FALSE, charge_noball_penalty = TRUE
  )
  r_test_off <- build_cricket_impact_ratings(
    dt, format = "test", min_balls_rank = 10L,
    opponent_adjust = FALSE, charge_noball_penalty = FALSE
  )
  expect_equal(
    r_test_on$current[player_id == "bwl_nb", bowl_raa_total] -
      r_test_off$current[player_id == "bwl_nb", bowl_raa_total],
    -20.0,
    tolerance = 1e-4
  )
})
