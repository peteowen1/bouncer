# Build an in-memory DuckDB fixture for calculate_bouncer_v3_ratings() tests
build_v3_test_db <- function(n_matches = 24L, format = "t20", extra_future_matches = 0L) {
  conn <- DBI::dbConnect(duckdb::duckdb(), dbdir = ":memory:")
  DBI::dbExecute(conn, "CREATE SCHEMA cricsheet")

  fmt_up <- toupper(format)
  mt <- switch(format, t20 = "T20", odi = "ODI", test = "Test")
  ev <- switch(format, t20 = "Indian Premier League", odi = "ICC Cricket World Cup", test = "Test")

  batters <- paste0("bat_", sprintf("%02d", 1:6))
  bowlers <- paste0("bwl_", sprintf("%02d", 1:4))
  keepers <- c("wk_01", "wk_02")
  all_players <- c(batters, bowlers, keepers)

  players_df <- data.frame(
    player_id = all_players,
    player_name = c(
      paste("Batter", 1:6),
      paste("Bowler", 1:4),
      "Keeper One", "Keeper Two"
    ),
    stringsAsFactors = FALSE
  )
  DBI::dbWriteTable(conn, DBI::Id(schema = "cricsheet", table = "players"), players_df)

  total_m <- n_matches + extra_future_matches
  base_date <- as.Date("2024-01-01")

  match_rows <- vector("list", total_m)
  del_rows <- vector("list", total_m)
  raa_rows <- vector("list", total_m)

  set.seed(12345)
  for (m in seq_len(total_m)) {
    mid <- sprintf("m_%03d", m)
    # Regular matches in 2024; future matches in 2026
    mdate <- if (m <= n_matches) base_date + (m - 1L) * 7L else as.Date("2026-06-01") + (m - n_matches) * 5L
    match_rows[[m]] <- data.frame(
      match_id = mid,
      match_type = mt,
      match_date = mdate,
      gender = "male",
      team_type = if (format == "test") "international" else "club",
      team1 = "TeamA",
      team2 = "TeamB",
      balls_per_over = 6L,
      event_name = ev,
      stringsAsFactors = FALSE
    )

    # 30 balls per match (15 per innings)
    # Player bat_06 only plays in first 4 matches (tests provisional = TRUE)
    # Keeper wk_01 gets a stumping in matches 1..6 (tests is_wk = TRUE)
    n_b <- 30L
    inns <- rep(c(1L, 2L), each = 15L)
    overs <- rep(0L:4L, each = 3L, times = 2L)
    balls <- rep(1L:3L, times = 10L)

    b_pool_1 <- if (m <= 4L) c("bat_01", "bat_02", "bat_06") else c("bat_01", "bat_02", "bat_03")
    b_pool_2 <- c("bat_04", "bat_05", "wk_01")
    bat_ids <- c(rep(b_pool_1, length.out = 15L), rep(b_pool_2, length.out = 15L))
    bwl_ids <- c(rep(c("bwl_01", "bwl_02"), length.out = 15L),
                 rep(c("bwl_03", "bwl_04"), length.out = 15L))

    # Give bat_01 positive skill, bwl_01 strong bowling skill
    bat_skill <- ifelse(bat_ids == "bat_01", 0.6, ifelse(bat_ids == "bat_02", -0.3, 0.0))
    bwl_skill <- ifelse(bwl_ids == "bwl_01", -0.5, ifelse(bwl_ids == "bwl_02", 0.3, 0.0))

    # Future matches have extreme outlier scores to verify zero leakage when as_at < 2026
    future_bump <- if (m > n_matches) 50.0 else 0.0

    is_wkt <- rep(FALSE, n_b)
    wk_kind <- rep(NA_character_, n_b)
    f1 <- rep(NA_character_, n_b)
    f2 <- rep(NA_character_, n_b)
    p_out <- rep(NA_character_, n_b)

    # Ball 5: stumped by wk_01 (inns 1)
    is_wkt[5] <- TRUE; wk_kind[5] <- "stumped"; f1[5] <- "wk_01"; p_out[5] <- bat_ids[5]
    # Ball 10: caught by bat_04
    is_wkt[10] <- TRUE; wk_kind[10] <- "caught"; f1[10] <- "bat_04"; p_out[10] <- bat_ids[10]
    # Ball 22: bowled
    is_wkt[22] <- TRUE; wk_kind[22] <- "bowled"; p_out[22] <- bat_ids[22]

    actual_runs <- pmax(0L, as.integer(round(1.2 + bat_skill + bwl_skill + stats::rnorm(n_b, 0, 1.0))))
    actual_runs[is_wkt] <- 0L
    exp_runs <- rep(1.2, n_b)
    exp_wkt <- rep(0.05, n_b)
    raa_run <- (actual_runs - exp_runs) + future_bump
    waa <- exp_wkt - as.integer(is_wkt)

    tot_runs <- ave(actual_runs, inns, FUN = cumsum)
    wkts_fal <- ave(as.integer(is_wkt), inns, FUN = cumsum)
    dids <- sprintf("%s_%02d", mid, seq_len(n_b))

    del_rows[[m]] <- data.frame(
      delivery_id = dids,
      match_id = mid,
      match_type = mt,
      match_date = mdate,
      gender = "male",
      batting_team = ifelse(inns == 1L, "TeamA", "TeamB"),
      bowling_team = ifelse(inns == 1L, "TeamB", "TeamA"),
      innings = inns,
      over = overs,
      ball = balls,
      batter_id = bat_ids,
      bowler_id = bwl_ids,
      runs_batter = actual_runs,
      runs_total = actual_runs,
      total_runs = tot_runs,
      wickets_fallen = wkts_fal,
      is_wicket = is_wkt,
      wicket_kind = wk_kind,
      player_out_id = p_out,
      fielder1_id = f1,
      fielder2_id = f2,
      fielder1_is_sub = FALSE,
      fielder2_is_sub = FALSE,
      byes = ifelse(seq_len(n_b) == 12L, 2L, 0L),
      legbyes = 0L,
      wides = 0L,
      noballs = 0L,
      stringsAsFactors = FALSE
    )

    lam_flat <- get_raa_lambda(format)
    raa_rows[[m]] <- data.frame(
      delivery_id = dids,
      match_id = mid,
      match_date = mdate,
      innings_number = inns,
      over_number = overs,
      ball_number = balls,
      format = fmt_up,
      gender = "male",
      batter_id = bat_ids,
      bowler_id = bwl_ids,
      exp_runs = exp_runs,
      exp_wicket = exp_wkt,
      actual_runs = actual_runs,
      is_wicket = as.integer(is_wkt),
      raa_run = raa_run,
      waa = waa,
      raa_wicket = lam_flat * waa,
      raa = raa_run + lam_flat * waa,
      stringsAsFactors = FALSE
    )
  }

  DBI::dbWriteTable(conn, DBI::Id(schema = "cricsheet", table = "matches"),
                    do.call(rbind, match_rows))
  DBI::dbWriteTable(conn, DBI::Id(schema = "cricsheet", table = "deliveries"),
                    do.call(rbind, del_rows))
  DBI::dbWriteTable(conn, DBI::Id(schema = "main", table = "cricsheet_ball_raa"),
                    do.call(rbind, raa_rows))
  conn
}

test_that("calculate_bouncer_v3_ratings satisfies exact additive identities, provisional, and is_wk flags", {
  conn <- build_v3_test_db(n_matches = 24L, format = "t20")
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  res <- suppressMessages(calculate_bouncer_v3_ratings(
    format = "t20", gender = "male", conn = conn,
    ageing = "none", use_situational_lambda = TRUE, min_balls = 1L
  ))

  expect_s3_class(res, "data.table")
  expect_gt(nrow(res), 0L)

  # Exact additive identities to < 1e-10
  expect_lt(max(abs(res$bat_rating - (res$bat_run_rating + res$bat_wkt_rating))), 1e-10)
  expect_lt(max(abs(res$bowl_rating - (res$bowl_econ_rating + res$bowl_wkt_rating))), 1e-10)
  expect_lt(max(abs(res$bouncer_rating - (res$bat_rating + res$bowl_rating + res$field_rating))), 1e-10)

  # Form delta identities
  expect_lt(max(abs(res$form_delta - (res$form_last10 - res$bouncer_rating))), 1e-10)
  expect_lt(max(abs(res$bat_form_delta - (res$bat_form_last10 - res$bat_rating))), 1e-10)
  expect_lt(max(abs(res$bowl_form_delta - (res$bowl_form_last10 - res$bowl_rating))), 1e-10)

  # Posterior SE positive and finite
  expect_true(all(is.finite(res$rating_se) & res$rating_se > 0))

  # Provisional flag: bat_06 played only 4 matches (< 15 effective matches)
  expect_true(res[player_id == "bat_06", provisional])
  # bat_01 played all 24 recent matches (effective_matches >= 15)
  expect_false(res[player_id == "bat_01", provisional])

  # Wicketkeeper flag: wk_01 had stumpings every match -> is_wk == TRUE
  expect_true(res[player_id == "wk_01", is_wk])
  expect_false(res[player_id == "bat_01", is_wk])
  expect_false(res[player_id == "bwl_01", is_wk])

  # Component priors attribute present and within [10, 120]
  cp <- attr(res, "component_priors")
  expect_true(is.list(cp))
  expect_true(all(c("bat_run", "bat_wkt", "bowl_econ", "bowl_wkt", "field") %in% names(cp)))
  for (nm in c("bat_run", "bat_wkt", "bowl_econ", "bowl_wkt", "field")) {
    expect_true(cp[[nm]]$k >= 10 && cp[[nm]]$k <= 120)
  }
})

test_that("calculate_bouncer_v3_ratings has zero future leakage when as_at is set", {
  conn_base <- build_v3_test_db(n_matches = 20L, format = "t20", extra_future_matches = 0L)
  conn_fut  <- build_v3_test_db(n_matches = 20L, format = "t20", extra_future_matches = 6L)
  on.exit({
    DBI::dbDisconnect(conn_base, shutdown = TRUE)
    DBI::dbDisconnect(conn_fut, shutdown = TRUE)
  }, add = TRUE)

  cutoff <- as.Date("2025-01-01")
  r1 <- suppressMessages(calculate_bouncer_v3_ratings(
    format = "t20", gender = "male", conn = conn_base,
    as_at = cutoff, ageing = "none", use_situational_lambda = TRUE
  ))
  r2 <- suppressMessages(calculate_bouncer_v3_ratings(
    format = "t20", gender = "male", conn = conn_fut,
    as_at = cutoff, ageing = "none", use_situational_lambda = TRUE
  ))

  data.table::setorder(r1, player_id)
  data.table::setorder(r2, player_id)
  expect_equal(r1$player_id, r2$player_id)
  expect_equal(r1$bouncer_rating, r2$bouncer_rating, tolerance = 1e-12)
  expect_equal(r1$bat_rating, r2$bat_rating, tolerance = 1e-12)
  expect_equal(r1$bowl_rating, r2$bowl_rating, tolerance = 1e-12)
  expect_equal(r1$field_rating, r2$field_rating, tolerance = 1e-12)
  expect_equal(r1$form_last10, r2$form_last10, tolerance = 1e-12)
})

test_that("Test format uses provisional threshold 10 and fast two-way matrix matches fit_two_way_effects", {
  conn <- build_v3_test_db(n_matches = 14L, format = "test")
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  res <- suppressMessages(calculate_bouncer_v3_ratings(
    format = "test", gender = "male", conn = conn,
    ageing = "none", use_situational_lambda = TRUE
  ))
  expect_true(res[player_id == "bat_06", provisional])
  expect_false(res[player_id == "bat_01", provisional])
  expect_lt(max(abs(res$bouncer_rating - (res$bat_rating + res$bowl_rating + res$field_rating))), 1e-10)

  # Exact equivalence of fast matrix two-way solver vs fit_two_way_effects()
  set.seed(99)
  dt_tw <- data.table::data.table(
    batter_id = sample(paste0("b", 1:8), 400, replace = TRUE),
    bowler_id = sample(paste0("w", 1:6), 400, replace = TRUE),
    raa = stats::rnorm(400)
  )
  e_ref <- fit_two_way_effects(dt_tw, prior_balls = 60, iterations = 20L)
  e_mat <- .fit_two_way_matrix_v3(dt_tw$batter_id, dt_tw$bowler_id,
                                  matrix(dt_tw$raa, ncol = 1L, dimnames = list(NULL, "raa")),
                                  prior_balls = 60, iterations = 20L)
  expect_equal(
    unname(e_mat$batter[e_ref$batter$batter_id, "raa"]),
    e_ref$batter$eff,
    tolerance = 1e-12
  )
  expect_equal(
    unname(e_mat$bowler[e_ref$bowler$bowler_id, "raa"]),
    e_ref$bowler$eff,
    tolerance = 1e-12
  )
})

test_that("calculate_bouncer_v3_ratings wires xCatch per-match fielding RAA with exact additivity and causality", {
  skip_if_not_installed("arrow")
  conn <- build_v3_test_db(n_matches = 20L, format = "t20")
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  mids <- DBI::dbGetQuery(conn, "SELECT match_id FROM cricsheet.matches ORDER BY match_date")$match_id
  xc_path <- tempfile(fileext = ".parquet")
  on.exit(unlink(xc_path), add = TRUE)

  # Give bat_01 strong positive xCatch RAA and bat_02 negative xCatch RAA across rich matches
  xc_dt <- data.table::rbindlist(lapply(mids, function(m) {
    data.table::data.table(
      match_id = m,
      player_id = c("bat_01", "bat_02"),
      format = "T20",
      gender = "male",
      is_wk = c(FALSE, FALSE),
      field_raa_xcatch = c(2.5, -2.5)
    )
  }))
  arrow::write_parquet(xc_dt, xc_path)

  r_leg <- suppressMessages(calculate_bouncer_v3_ratings(
    format = "t20", gender = "male", conn = conn,
    ageing = "none", use_xcatch_fielding = FALSE
  ))
  r_xc <- suppressMessages(calculate_bouncer_v3_ratings(
    format = "t20", gender = "male", conn = conn,
    ageing = "none", use_xcatch_fielding = TRUE, xcatch_fielding_path = xc_path
  ))

  expect_lt(max(abs(r_xc$bouncer_rating - (r_xc$bat_rating + r_xc$bowl_rating + r_xc$field_rating))), 1e-10)
  expect_gt(r_xc[player_id == "bat_01", field_rating], r_xc[player_id == "bat_02", field_rating])
  expect_gt(r_xc[player_id == "bat_01", field_rating], r_leg[player_id == "bat_01", field_rating])
})
