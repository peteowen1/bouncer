# Tests for promoted v14 white-ball live scoring (R/v14_live_scoring.R)

make_v14_fixture_bundle <- function(fmt = "t20", n_hist = 180L, include_club = TRUE) {
  set.seed(20261211L)
  intl_teams <- c("India", "Australia", "England", "New Zealand", "South Africa", "Pakistan")
  club_teams <- c("Mumbai Indians", "Chennai Super Kings", "Perth Scorchers", "Sydney Sixers")

  if (include_club) {
    n_i <- n_hist %/% 2L
    n_c <- n_hist - n_i
    t_type <- c(rep("international", n_i), rep("club", n_c))
    t1 <- c(sample(intl_teams, n_i, TRUE), sample(club_teams, n_c, TRUE))
    t2 <- vapply(seq_len(n_hist), function(i) {
      pool <- if (t_type[i] == "international") setdiff(intl_teams, t1[i]) else setdiff(club_teams, t1[i])
      sample(pool, 1L)
    }, character(1L))
  } else {
    t_type <- rep("international", n_hist)
    t1 <- sample(intl_teams, n_hist, TRUE)
    t2 <- vapply(seq_len(n_hist), function(i) sample(setdiff(intl_teams, t1[i]), 1L), character(1L))
  }

  strength <- c(
    India = 1.1, Australia = 0.9, England = 0.5, `New Zealand` = 0.2,
    `South Africa` = -0.3, Pakistan = -0.7,
    `Mumbai Indians` = 0.8, `Chennai Super Kings` = 0.4,
    `Perth Scorchers` = -0.2, `Sydney Sixers` = -0.6
  )
  elo1 <- 1500 + 140 * unname(strength[t1]) + rnorm(n_hist, 0, 20)
  elo2 <- 1500 + 140 * unname(strength[t2]) + rnorm(n_hist, 0, 20)
  home_s <- sample(c(-1L, 0L, 1L), n_hist, TRUE)
  p_true <- stats::plogis((elo1 - elo2) / 140 + 0.15 * home_s)
  y <- as.integer(runif(n_hist) < p_true)
  winner <- ifelse(y == 1L, t1, t2)
  dates <- as.Date("2022-01-01") + seq_len(n_hist) * 7L
  gnd <- rep(c("male", "female"), length.out = n_hist)
  mt <- if (fmt == "t20") ifelse(t_type == "international", "IT20", "T20") else ifelse(t_type == "international", "ODI", "ODM")
  tw <- ifelse(runif(n_hist) < 0.5, t1, t2)
  td <- sample(c("bat", "field"), n_hist, TRUE)

  matches_dt <- data.table::data.table(
    match_id = sprintf("h_%04d", seq_len(n_hist)),
    match_date = dates,
    match_type = mt,
    gender = gnd,
    team_type = t_type,
    event_name = "Test Series",
    venue = rep(c("Wankhede Stadium, Mumbai", "Melbourne Cricket Ground"), length.out = n_hist),
    team1 = t1,
    team2 = t2,
    outcome_winner = winner,
    toss_winner = tw,
    toss_decision = td,
    event_match_number = NA_integer_,
    event_group = NA_character_,
    season = format(dates, "%Y"),
    format = fmt,
    team1_id = make_team_id_vec(t1, gnd, fmt, t_type),
    team2_id = make_team_id_vec(t2, gnd, fmt, t_type),
    outcome_winner_id = make_team_id_vec(winner, gnd, fmt, t_type)
  )

  elo_dt <- data.table::rbindlist(list(
    data.table::data.table(team_id = matches_dt$team1_id, match_id = matches_dt$match_id,
                           match_date = dates, elo_result = elo1, elo_roster_combined = elo1),
    data.table::data.table(team_id = matches_dt$team2_id, match_id = matches_dt$match_id,
                           match_date = dates, elo_result = elo2, elo_roster_combined = elo2)
  ))
  data.table::setkeyv(elo_dt, c("team_id", "match_date"))

  hist_features_df <- data.frame(
    match_id = matches_dt$match_id,
    match_date = dates,
    match_type = mt,
    team1 = t1,
    team2 = t2,
    team1_elo_result = elo1,
    team2_elo_result = elo2,
    team1_elo_roster = elo1,
    team2_elo_roster = elo2,
    team1_form_last5 = 0.5,
    team2_form_last5 = 0.5,
    team1_h2h_wins = 1,
    team1_h2h_total = 2,
    team1_bat_scoring_avg = 0.05 * unname(strength[t1]),
    team2_bat_scoring_avg = 0.05 * unname(strength[t2]),
    team1_bat_scoring_top5 = 0.05 * unname(strength[t1]),
    team2_bat_scoring_top5 = 0.05 * unname(strength[t2]),
    team1_bat_survival_avg = 0,
    team2_bat_survival_avg = 0,
    team1_bowl_economy_avg = -0.04 * unname(strength[t1]),
    team2_bowl_economy_avg = -0.04 * unname(strength[t2]),
    team1_bowl_economy_top5 = -0.04 * unname(strength[t1]),
    team2_bowl_economy_top5 = -0.04 * unname(strength[t2]),
    team1_bowl_strike_avg = 0,
    team2_bowl_strike_avg = 0,
    venue = matches_dt$venue,
    venue_avg_score = if (fmt == "t20") 165 else 270,
    venue_chase_success_rate = 0.52,
    venue_matches = 20L,
    is_knockout = FALSE,
    is_neutral_venue = (home_s == 0L),
    home_side = home_s,
    team1_won_toss = as.integer(tw == t1),
    toss_elect_bat = as.integer(td == "bat"),
    team1_wins = y,
    stringsAsFactors = FALSE
  )

  inputs <- list(
    matches_dt = matches_dt,
    team_elo_dt = elo_dt,
    participation_dt = data.table::data.table(
      match_id = character(), match_date = as.Date(character()),
      batting_team = character(), bowling_team = character(),
      batter_id = character(), bowler_id = character(), gender = character()
    ),
    venue_stats_dt = data.table::data.table(
      venue = character(), match_date = as.Date(character()),
      outcome_winner = character(), innings = integer(),
      total_runs = numeric(), batting_team = character()
    )
  )

  up_date <- max(dates) + 14L
  fixtures <- data.frame(
    match_id = c("u_1", "u_2"),
    match_date = c(up_date, up_date + 1L),
    match_type = fmt,
    team1 = c("India", "Mumbai Indians"),
    team2 = c("Pakistan", "Sydney Sixers"),
    gender = c("male", "male"),
    venue = c("Wankhede Stadium, Mumbai", "Melbourne Cricket Ground"),
    start_time = c(paste0(up_date, "T14:00:00.000Z"), paste0(up_date + 1L, "T08:30:00.000Z")),
    country = c("India", "Australia"),
    toss_winner = c(NA_character_, NA_character_),
    toss_decision = c(NA_character_, NA_character_),
    stringsAsFactors = FALSE
  )

  feats <- data.frame(
    match_id = fixtures$match_id,
    match_date = fixtures$match_date,
    match_type = fmt,
    team1 = fixtures$team1,
    team2 = fixtures$team2,
    team1_elo_result = c(1654, 1612),
    team2_elo_result = c(1402, 1416),
    team1_elo_roster = c(1654, 1612),
    team2_elo_roster = c(1402, 1416),
    team1_form_last5 = c(0.6, 0.6),
    team2_form_last5 = c(0.4, 0.4),
    team1_h2h_wins = c(2, 2),
    team1_h2h_total = c(4, 4),
    team1_bat_scoring_avg = c(0.055, 0.040),
    team2_bat_scoring_avg = c(-0.035, -0.030),
    team1_bat_scoring_top5 = c(0.055, 0.040),
    team2_bat_scoring_top5 = c(-0.035, -0.030),
    team1_bat_survival_avg = c(0, 0),
    team2_bat_survival_avg = c(0, 0),
    team1_bowl_economy_avg = c(-0.044, -0.032),
    team2_bowl_economy_avg = c(0.028, 0.024),
    team1_bowl_economy_top5 = c(-0.044, -0.032),
    team2_bowl_economy_top5 = c(0.028, 0.024),
    team1_bowl_strike_avg = c(0, 0),
    team2_bowl_strike_avg = c(0, 0),
    venue = fixtures$venue,
    venue_avg_score = c(165, 160),
    venue_chase_success_rate = c(0.55, 0.50),
    venue_matches = c(30L, 30L),
    is_knockout = c(FALSE, FALSE),
    is_neutral_venue = c(FALSE, TRUE),
    home_side = c(1L, 0L),
    team1_won_toss = c(0L, 0L),
    toss_elect_bat = c(0L, 0L),
    team_type_resolved = c("international", "club"),
    stringsAsFactors = FALSE
  )

  base_probs <- data.frame(
    match_id = fixtures$match_id,
    team1_win_prob = c(0.72, 0.61),
    draw_prob = c(0.0, 0.0),
    team2_win_prob = c(0.28, 0.39),
    stringsAsFactors = FALSE
  )

  list(inputs = inputs, hist_features_df = hist_features_df,
       fixtures = fixtures, feats = feats, base_probs = base_probs)
}


test_that("format_model_version stamps exact promoted versions per format", {
  expect_equal(format_model_version("test"), "v15_hier_lp")
  expect_equal(format_model_version("test", v14_applied = FALSE), "v13_test5d")
  expect_equal(format_model_version("t20", v14_applied = TRUE), "v15_split_xgb")
  expect_equal(format_model_version("odi", v14_applied = TRUE), "v14_pr2_dew")
  expect_equal(format_model_version("t20", v14_applied = FALSE), "v1.0")
  expect_equal(format_model_version("odi", v14_applied = FALSE), "v1.0")
})


test_that("score_v14_whiteball_fixtures produces valid, orientation-symmetric T20 and ODI predictions", {
  b_t20 <- make_v14_fixture_bundle("t20")
  res <- score_v14_whiteball_fixtures(
    fmt = "t20",
    fixtures = b_t20$fixtures,
    feats = b_t20$feats,
    base_probs = b_t20$base_probs,
    inputs = b_t20$inputs,
    conn = NULL,
    hist_features_df = b_t20$hist_features_df
  )

  expect_equal(res$model_version, "v15_split_xgb")
  expect_equal(res$model_type, "v15_split_xgb")
  expect_equal(nrow(res$probs), 2L)
  expect_equal(res$probs$team1_win_prob + res$probs$team2_win_prob, c(1.0, 1.0), tolerance = 1e-12)
  expect_equal(res$probs$draw_prob, c(0.0, 0.0))
  # Strong favorites (India > Pakistan, MI > Sixers) remain > 0.5 and shifted from legacy XGB
  expect_gt(res$probs$team1_win_prob[1], 0.65)
  expect_gt(res$probs$team1_win_prob[2], 0.55)
  expect_false(isTRUE(all.equal(res$probs$team1_win_prob, b_t20$base_probs$team1_win_prob)))
  expect_equal(res$diagnostics$n_toss_applied, 0L)
  expect_equal(res$diagnostics$n_dew_belt_upcoming, 2L)

  # Exact orientation antisymmetry when swapping team1 <-> team2 on upcoming fixtures
  fx_sw <- b_t20$fixtures
  fx_sw$team1 <- b_t20$fixtures$team2
  fx_sw$team2 <- b_t20$fixtures$team1

  ft_sw <- b_t20$feats
  ft_sw$team1 <- b_t20$feats$team2; ft_sw$team2 <- b_t20$feats$team1
  for (pair in list(
    c("team1_elo_result", "team2_elo_result"),
    c("team1_elo_roster", "team2_elo_roster"),
    c("team1_form_last5", "team2_form_last5"),
    c("team1_bat_scoring_avg", "team2_bat_scoring_avg"),
    c("team1_bat_scoring_top5", "team2_bat_scoring_top5"),
    c("team1_bowl_economy_avg", "team2_bowl_economy_avg"),
    c("team1_bowl_economy_top5", "team2_bowl_economy_top5")
  )) {
    ft_sw[[pair[1]]] <- b_t20$feats[[pair[2]]]
    ft_sw[[pair[2]]] <- b_t20$feats[[pair[1]]]
  }
  ft_sw$home_side <- -b_t20$feats$home_side

  bp_sw <- b_t20$base_probs
  bp_sw$team1_win_prob <- 1.0 - b_t20$base_probs$team1_win_prob
  bp_sw$team2_win_prob <- 1.0 - bp_sw$team1_win_prob

  res_sw <- score_v14_whiteball_fixtures(
    fmt = "t20",
    fixtures = fx_sw,
    feats = ft_sw,
    base_probs = bp_sw,
    inputs = b_t20$inputs,
    conn = NULL,
    hist_features_df = b_t20$hist_features_df
  )
  expect_equal(res$probs$team1_win_prob + res_sw$probs$team1_win_prob, c(1.0, 1.0), tolerance = 1e-10)
})


test_that("score_v14_whiteball_fixtures integrates load_odi_pr2_snapshots and degrades gracefully without caches", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("arrow")

  b_odi <- make_v14_fixture_bundle("odi", n_hist = 160L, include_club = FALSE)

  # Build in-memory DuckDB with player_rating_v2_snapshots and synthetic rolling participation
  con <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  teams <- unique(c(b_odi$inputs$matches_dt$team1, b_odi$inputs$matches_dt$team2))
  # 6 batters + 5 bowlers per team with distinct ratings aligned with team strength
  part_list <- list()
  snaps_list <- list()
  t_base <- stats::setNames(seq(6.0, 1.0, length.out = length(teams)), teams)
  for (tm in teams) {
    pids <- paste0(gsub(" ", "_", tolower(tm)), "_p", seq_len(11L))
    for (g in c("male", "female")) {
      snaps_list[[length(snaps_list) + 1L]] <- data.frame(
        format = "odi",
        player_id = rep(pids, 2L),
        gender = g,
        role = rep(c("batter", "bowler"), each = 11L),
        as_at = as.Date("2021-01-01"),
        rating = rep(t_base[[tm]], 22L),
        stringsAsFactors = FALSE
      )
    }
  }
  DBI::dbWriteTable(con, "player_rating_v2_snapshots", do.call(rbind, snaps_list))

  md <- b_odi$inputs$matches_dt
  for (i in seq_len(nrow(md))) {
    p1 <- paste0(gsub(" ", "_", tolower(md$team1[i])), "_p", seq_len(11L))
    p2 <- paste0(gsub(" ", "_", tolower(md$team2[i])), "_p", seq_len(11L))
    part_list[[i]] <- data.table::data.table(
      match_id = md$match_id[i],
      match_date = md$match_date[i],
      batting_team = c(rep(md$team1[i], 11L), rep(md$team2[i], 11L)),
      bowling_team = c(rep(md$team1[i], 11L), rep(md$team2[i], 11L)),
      batter_id = c(p1, p2),
      bowler_id = c(p1, p2),
      gender = md$gender[i]
    )
  }
  b_odi$inputs$participation_dt <- data.table::rbindlist(part_list)

  # Use international fixture only for clean check + club fixture to test single-segment fallback
  res_odi <- score_v14_whiteball_fixtures(
    fmt = "odi",
    fixtures = b_odi$fixtures,
    feats = b_odi$feats,
    base_probs = b_odi$base_probs,
    inputs = b_odi$inputs,
    conn = con,
    hist_features_df = NULL # Also verifies graceful scoring without RDS cache
  )

  expect_equal(res_odi$model_version, "v14_pr2_dew")
  expect_equal(res_odi$model_type, "v14_hybrid")
  expect_true(res_odi$diagnostics$pr2_active)
  expect_gte(res_odi$diagnostics$n_pr2_train, 100L)
  expect_equal(res_odi$diagnostics$n_pr2_upcoming, 1L) # Intl match has rolling XI; unknown club does not
  # Club fixture (row 2) had no club segment in history -> must NOT collapse to flat 0.5, keeps p_xgb
  expect_equal(res_odi$probs$team1_win_prob[2], b_odi$base_probs$team1_win_prob[2], tolerance = 1e-12)
  # Intl fixture (row 1) uses v14 hybrid
  expect_gt(res_odi$probs$team1_win_prob[1], 0.65)
})


test_that("score_v14_whiteball_fixtures applies antisymmetric post-toss dew offset only when toss is known", {
  b <- make_v14_fixture_bundle("t20", n_hist = 200L)

  # Pre-toss baseline
  res_pre <- score_v14_whiteball_fixtures(
    fmt = "t20",
    fixtures = b$fixtures,
    feats = b$feats,
    base_probs = b$base_probs,
    inputs = b$inputs,
    hist_features_df = b$hist_features_df
  )
  expect_equal(res_pre$diagnostics$n_toss_applied, 0L)

  # Post-toss on fixture 1 only (India wins toss and fields); fixture 2 stays NA
  fx_toss <- b$fixtures
  fx_toss$toss_winner[1] <- "India"
  fx_toss$toss_decision[1] <- "field"

  res_post <- score_v14_whiteball_fixtures(
    fmt = "t20",
    fixtures = fx_toss,
    feats = b$feats,
    base_probs = b$base_probs,
    inputs = b$inputs,
    hist_features_df = b$hist_features_df
  )
  expect_equal(res_post$diagnostics$n_toss_applied, 1L)
  # Fixture 2 (NA toss) is bit-for-bit identical to pre-toss
  expect_equal(res_post$probs$team1_win_prob[2], res_pre$probs$team1_win_prob[2], tolerance = 1e-12)
  # Probabilities remain valid and bounded
  expect_true(all(res_post$probs$team1_win_prob > 0 & res_post$probs$team1_win_prob < 1))
  expect_equal(res_post$probs$team1_win_prob + res_post$probs$team2_win_prob, c(1.0, 1.0), tolerance = 1e-12)
})


test_that("load_format_v4_ratings and compute_v4_xi_ratings use bat6 + bwl5 ONLY (ignoring ovr11/fld11)", {
  skip_if_not_installed("arrow")

  # Construct synthetic player-ratings-v3.parquet with extreme decoy bouncer_rating & field_rating
  v4_df <- data.frame(
    bucket = c(rep("t20-male", 12L), rep("odi-male", 12L)),
    player_id = c(paste0("p", 1:12), paste0("p", 1:12)),
    player = c(paste0("Player ", 1:12), paste0("Player ", 1:12)),
    bat_rating = c(
      c(4.0, 3.2, 2.5, 2.0, 1.5, 1.0, 0.2, -0.5, -1.0, -1.5, -2.0, 0.0),
      c(8.3, 6.5, 5.2, 4.0, 3.0, 2.0, 0.5, -0.5, -1.0, -2.0, -3.0, 0.0)
    ),
    bowl_rating = c(
      c(0.0, 0.0, 0.0, 0.0, 0.0, 0.2, 5.4, 3.4, 2.6, 1.8, 1.2, 0.0),
      c(0.0, 0.0, 0.0, 0.0, 0.0, 0.5, 7.6, 5.9, 4.5, 3.2, 2.0, 0.0)
    ),
    bouncer_rating = rep(999.0, 24L),
    field_rating = rep(-999.0, 24L),
    as_at = rep(as.Date("2026-12-12"), 24L),
    stringsAsFactors = FALSE
  )
  tmp_v4 <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_v4), add = TRUE)
  arrow::write_parquet(v4_df, tmp_v4)

  t20_dt <- load_format_v4_ratings("t20", v4_path = tmp_v4, allow_remote = FALSE)
  expect_false(is.null(t20_dt))
  expect_equal(nrow(t20_dt), 12L)
  expect_false("bouncer_rating" %in% names(t20_dt))
  expect_false("field_rating" %in% names(t20_dt))

  xi_prof <- compute_v4_xi_ratings(paste0("p", 1:11), "male", t20_dt)
  expect_equal(xi_prof$v4_bat6, mean(c(4.0, 3.2, 2.5, 2.0, 1.5, 1.0)), tolerance = 1e-12)
  expect_equal(xi_prof$v4_bwl5, mean(c(5.4, 3.4, 2.6, 1.8, 1.2)), tolerance = 1e-12)
  expect_equal(xi_prof$v4_comp, 0.55 * xi_prof$v4_bat6 + 0.45 * xi_prof$v4_bwl5, tolerance = 1e-12)
  expect_equal(xi_prof$n_matched, 11L)

  # Missing explicit path returns NULL cleanly (no remote fallback)
  expect_null(load_format_v4_ratings("t20", v4_path = file.path(tempdir(), "does_not_exist_v4.parquet"), allow_remote = FALSE))
})


test_that("score_v14_whiteball_fixtures wires clean v4_comp with exact antisymmetry and graceful v2 fallback", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("arrow")

  b_odi <- make_v14_fixture_bundle("odi", n_hist = 160L, include_club = FALSE)

  con <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  teams <- unique(c(b_odi$inputs$matches_dt$team1, b_odi$inputs$matches_dt$team2))
  t_base_v2 <- stats::setNames(seq(6.0, 1.0, length.out = length(teams)), teams)
  t_base_v4 <- stats::setNames(seq(4.5, -1.5, length.out = length(teams)), teams)

  snaps_v2 <- list()
  live_v4_rows <- list()
  hist_v4_rows <- list()
  for (tm in teams) {
    pids <- paste0(gsub(" ", "_", tolower(tm)), "_p", seq_len(11L))
    for (g in c("male", "female")) {
      snaps_v2[[length(snaps_v2) + 1L]] <- data.frame(
        format = "odi",
        player_id = rep(pids, 2L),
        gender = g,
        role = rep(c("batter", "bowler"), each = 11L),
        as_at = as.Date("2021-01-01"),
        rating = rep(t_base_v2[[tm]], 22L),
        stringsAsFactors = FALSE
      )
      live_v4_rows[[length(live_v4_rows) + 1L]] <- data.frame(
        bucket = paste0("odi-", g),
        player_id = pids,
        bat_rating = rep(t_base_v4[[tm]], 11L),
        bowl_rating = rep(0.6 * t_base_v4[[tm]], 11L),
        bouncer_rating = rep(500.0, 11L),
        field_rating = rep(-500.0, 11L),
        as_at = max(b_odi$inputs$matches_dt$match_date),
        stringsAsFactors = FALSE
      )
      hist_v4_rows[[length(hist_v4_rows) + 1L]] <- data.frame(
        format = "odi",
        gender = g,
        player_id = pids,
        bat_rating = rep(t_base_v4[[tm]], 11L),
        bowl_rating = rep(0.6 * t_base_v4[[tm]], 11L),
        snap_date = as.Date("2021-01-01"),
        stringsAsFactors = FALSE
      )
    }
  }
  DBI::dbWriteTable(con, "player_rating_v2_snapshots", do.call(rbind, snaps_v2))

  md <- b_odi$inputs$matches_dt
  part_list <- lapply(seq_len(nrow(md)), function(i) {
    p1 <- paste0(gsub(" ", "_", tolower(md$team1[i])), "_p", seq_len(11L))
    p2 <- paste0(gsub(" ", "_", tolower(md$team2[i])), "_p", seq_len(11L))
    data.table::data.table(
      match_id = md$match_id[i],
      match_date = md$match_date[i],
      batting_team = c(rep(md$team1[i], 11L), rep(md$team2[i], 11L)),
      bowling_team = c(rep(md$team1[i], 11L), rep(md$team2[i], 11L)),
      batter_id = c(p1, p2),
      bowler_id = c(p1, p2),
      gender = md$gender[i]
    )
  })
  b_odi$inputs$participation_dt <- data.table::rbindlist(part_list)

  tmp_v4_live <- tempfile(fileext = ".parquet")
  tmp_v4_hist <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(tmp_v4_live, tmp_v4_hist)), add = TRUE)
  arrow::write_parquet(do.call(rbind, live_v4_rows), tmp_v4_live)
  arrow::write_parquet(do.call(rbind, hist_v4_rows), tmp_v4_hist)

  # Helper to mirror fixtures/feats/base_probs
  swap_bundle <- function(b) {
    fx_sw <- b$fixtures
    fx_sw$team1 <- b$fixtures$team2; fx_sw$team2 <- b$fixtures$team1
    ft_sw <- b$feats
    ft_sw$team1 <- b$feats$team2; ft_sw$team2 <- b$feats$team1
    for (pair in list(
      c("team1_elo_result", "team2_elo_result"),
      c("team1_elo_roster", "team2_elo_roster"),
      c("team1_bat_scoring_avg", "team2_bat_scoring_avg"),
      c("team1_bat_scoring_top5", "team2_bat_scoring_top5"),
      c("team1_bowl_economy_avg", "team2_bowl_economy_avg"),
      c("team1_bowl_economy_top5", "team2_bowl_economy_top5")
    )) {
      ft_sw[[pair[1]]] <- b$feats[[pair[2]]]
      ft_sw[[pair[2]]] <- b$feats[[pair[1]]]
    }
    ft_sw$home_side <- -b$feats$home_side
    bp_sw <- b$base_probs
    bp_sw$team1_win_prob <- 1.0 - b$base_probs$team1_win_prob
    bp_sw$team2_win_prob <- 1.0 - bp_sw$team1_win_prob
    list(fixtures = fx_sw, feats = ft_sw, base_probs = bp_sw)
  }
  sw <- swap_bundle(b_odi)

  # 1. Calibrated live single-snapshot v4_comp over pr2 history
  res_cal <- score_v14_whiteball_fixtures(
    fmt = "odi", fixtures = b_odi$fixtures, feats = b_odi$feats, base_probs = b_odi$base_probs,
    inputs = b_odi$inputs, conn = con, hist_features_df = b_odi$hist_features_df,
    xi_rating_source = "v4_comp", v4_ratings_path = tmp_v4_live, allow_remote_v4 = FALSE
  )
  res_cal_sw <- score_v14_whiteball_fixtures(
    fmt = "odi", fixtures = sw$fixtures, feats = sw$feats, base_probs = sw$base_probs,
    inputs = b_odi$inputs, conn = con, hist_features_df = b_odi$hist_features_df,
    xi_rating_source = "v4_comp", v4_ratings_path = tmp_v4_live, allow_remote_v4 = FALSE
  )
  expect_equal(res_cal$diagnostics$xi_rating_source_used, "v4_comp")
  expect_equal(res_cal$diagnostics$v4_mode, "calibrated_live_v4")
  expect_true(res_cal$diagnostics$v4_active)
  expect_equal(res_cal$probs$team1_win_prob + res_cal_sw$probs$team1_win_prob, c(1.0, 1.0), tolerance = 1e-10)

  # 2. Native multi-date v4_comp (historical + live)
  res_nat <- score_v14_whiteball_fixtures(
    fmt = "odi", fixtures = b_odi$fixtures, feats = b_odi$feats, base_probs = b_odi$base_probs,
    inputs = b_odi$inputs, conn = con, hist_features_df = b_odi$hist_features_df,
    xi_rating_source = "v4_comp", v4_ratings_path = tmp_v4_live, v4_snapshots_path = tmp_v4_hist,
    allow_remote_v4 = FALSE
  )
  res_nat_sw <- score_v14_whiteball_fixtures(
    fmt = "odi", fixtures = sw$fixtures, feats = sw$feats, base_probs = sw$base_probs,
    inputs = b_odi$inputs, conn = con, hist_features_df = b_odi$hist_features_df,
    xi_rating_source = "v4_comp", v4_ratings_path = tmp_v4_live, v4_snapshots_path = tmp_v4_hist,
    allow_remote_v4 = FALSE
  )
  expect_equal(res_nat$diagnostics$xi_rating_source_used, "v4_comp")
  expect_equal(res_nat$diagnostics$v4_mode, "native_v4")
  expect_gte(res_nat$diagnostics$n_v4_train, 100L)
  expect_equal(res_nat$probs$team1_win_prob + res_nat_sw$probs$team1_win_prob, c(1.0, 1.0), tolerance = 1e-10)

  # 3. Graceful fallback to v2 when v4 parquet is missing
  res_miss <- score_v14_whiteball_fixtures(
    fmt = "odi", fixtures = b_odi$fixtures, feats = b_odi$feats, base_probs = b_odi$base_probs,
    inputs = b_odi$inputs, conn = con, hist_features_df = b_odi$hist_features_df,
    xi_rating_source = "v4_comp",
    v4_ratings_path = file.path(tempdir(), "missing_v4_ratings.parquet"),
    allow_remote_v4 = FALSE
  )
  res_v2 <- score_v14_whiteball_fixtures(
    fmt = "odi", fixtures = b_odi$fixtures, feats = b_odi$feats, base_probs = b_odi$base_probs,
    inputs = b_odi$inputs, conn = con, hist_features_df = b_odi$hist_features_df,
    xi_rating_source = "v2", allow_remote_v4 = FALSE
  )
  expect_equal(res_miss$diagnostics$xi_rating_source_used, "v2")
  expect_equal(res_miss$diagnostics$v4_mode, "v2_fallback")
  expect_false(res_miss$diagnostics$v4_active)
  expect_equal(res_miss$probs$team1_win_prob, res_v2$probs$team1_win_prob, tolerance = 1e-12)
})


test_that("T-15m clean v4_comp head is strictly antisymmetric and shifts sensibly on superstar swaps", {
  # Scale factors are strictly positive & calibrated to <2025 unit-variance parity
  sc_t20 <- get_v4_to_v2_scale_factors("t20")
  sc_odi <- get_v4_to_v2_scale_factors("odi")
  expect_gt(sc_t20$bat, 1.0); expect_gt(sc_t20$bwl, 1.5)
  expect_gt(sc_odi$bat, 1.0); expect_gt(sc_odi$bwl, 1.5)

  for (fmt in c("t20", "odi")) {
    hd <- get_t15m_calibrated_head(fmt, xi_rating_source = "v4_comp")
    expect_equal(hd$xi_rating_source, "v4_comp")
    expect_true(all(c("d_v4_bat6", "d_v4_bwl5") %in% hd$xi_cols))
    expect_false(any(grepl("ovr11|fld11|star1", names(hd$beta_raw))))
    # Both bat6 and bwl5 slopes are strictly positive in both T20 and ODI
    expect_gt(hd$beta_raw[["d_v4_bat6"]], 0.0)
    expect_gt(hd$beta_raw[["d_v4_bwl5"]], 0.0)

    # Exact antisymmetry under team1 <-> team2 swap
    a <- score_cricket_t15m_reprice(
      p_team1_pre = 0.58, format = fmt,
      toss_winner = "team1", toss_decision = "field",
      v_cr_lgt = 0.20, v_dn_cr_lgt = 0.25, is_night = 1, is_dew_belt = 1, z_v_par = -0.4,
      d_v4_bat6 = 0.90, d_v4_bwl5 = 1.10, xi_rating_source = "v4_comp",
      d_ph_bat = 0.03, d_ph_bwl = 0.02, d_spin_x_venue = 0.015,
      xi_age_diff = -1.5, b2b_diff = -1.0
    )
    b <- score_cricket_t15m_reprice(
      p_team1_pre = 0.42, format = fmt,
      toss_winner = "team2", toss_decision = "field",
      v_cr_lgt = 0.20, v_dn_cr_lgt = 0.25, is_night = 1, is_dew_belt = 1, z_v_par = -0.4,
      d_v4_bat6 = -0.90, d_v4_bwl5 = -1.10, xi_rating_source = "v4_comp",
      d_ph_bat = -0.03, d_ph_bwl = -0.02, d_spin_x_venue = -0.015,
      xi_age_diff = 1.5, b2b_diff = 1.0
    )
    expect_equal(a$xi_rating_source, "v4_comp")
    expect_equal(a$p_team1 + b$p_team1, 1.0, tolerance = 1e-12)
    expect_equal(a$xi_logit_shift, -b$xi_logit_shift, tolerance = 1e-12)
    expect_equal(a$total_logit_shift, -b$total_logit_shift, tolerance = 1e-12)
  }

  # Superstar swap sanity: Jasprit Bumrah (bowl +5.42 T20 / +7.57 ODI) or
  # Virat Kohli (+8.30 ODI) / Harry Brook (+3.20 T20) vs replacement player (0.0)
  t20_v4_tbl <- data.table::data.table(
    player_id = c(paste0("bat", 1:6), paste0("bwl", 1:5), "bumrah", "brook", "repl"),
    gender = "male",
    snap_date = as.Date("2026-12-12"),
    bat_rating = c(2.0, 1.6, 1.2, 0.9, 0.6, 0.3, rep(-1.0, 5L), -0.05, 3.20, 0.0),
    bowl_rating = c(rep(0.0, 6L), 1.4, 1.1, 0.8, 0.5, 0.2, 5.42, 0.0, 0.0)
  )
  exp_xi <- c(paste0("bat", 1:5), "repl", paste0("bwl", 1:4), "repl")
  # Swap IN Bumrah for replacement bowler
  xi_bumrah <- c(paste0("bat", 1:5), "repl", paste0("bwl", 1:4), "bumrah")
  ep <- compute_v4_xi_ratings(exp_xi, "male", t20_v4_tbl)
  cp_b <- compute_v4_xi_ratings(xi_bumrah, "male", t20_v4_tbl)
  d_bwl_bumrah <- cp_b$v4_bwl5 - ep$v4_bwl5
  rp_bumrah_in <- score_cricket_t15m_reprice(
    0.50, format = "t20", d_v4_bwl5 = d_bwl_bumrah, xi_rating_source = "v4_comp"
  )
  rp_bumrah_out <- score_cricket_t15m_reprice(
    0.50, format = "t20", d_v4_bwl5 = -d_bwl_bumrah, xi_rating_source = "v4_comp"
  )
  expect_gt(rp_bumrah_in$delta_pp, 4.0)
  expect_lt(rp_bumrah_in$delta_pp, 14.0)
  expect_equal(rp_bumrah_in$p_team1 + rp_bumrah_out$p_team1, 1.0, tolerance = 1e-12)

  # Swap IN Harry Brook for replacement batter (T20) -> positive shift
  xi_brook <- c(paste0("bat", 1:5), "brook", paste0("bwl", 1:4), "repl")
  cp_k <- compute_v4_xi_ratings(xi_brook, "male", t20_v4_tbl)
  rp_brook_in <- score_cricket_t15m_reprice(
    0.50, format = "t20", d_v4_bat6 = cp_k$v4_bat6 - ep$v4_bat6, xi_rating_source = "v4_comp"
  )
  expect_gt(rp_brook_in$delta_pp, 0.5)
  expect_lt(rp_brook_in$delta_pp, 6.0)

  # Swap IN Virat Kohli (+8.30 ODI) for replacement batter (ODI) -> positive shift
  odi_v4_tbl <- data.table::data.table(
    player_id = c(paste0("bat", 1:5), "repl_b", paste0("bwl", 1:5), "kohli"),
    gender = "male",
    snap_date = as.Date("2026-12-12"),
    bat_rating = c(4.5, 3.8, 3.0, 2.2, 1.5, 0.0, rep(-1.2, 5L), 8.30),
    bowl_rating = c(rep(0.0, 6L), 3.0, 2.5, 2.0, 1.5, 1.0, 0.0)
  )
  ep_odi <- compute_v4_xi_ratings(c(paste0("bat", 1:5), "repl_b", paste0("bwl", 1:5)), "male", odi_v4_tbl)
  cp_odi <- compute_v4_xi_ratings(c(paste0("bat", 1:5), "kohli", paste0("bwl", 1:5)), "male", odi_v4_tbl)
  rp_kohli_in <- score_cricket_t15m_reprice(
    0.50, format = "odi", d_v4_bat6 = cp_odi$v4_bat6 - ep_odi$v4_bat6, xi_rating_source = "v4_comp"
  )
  expect_gt(rp_kohli_in$delta_pp, 0.8)
  expect_lt(rp_kohli_in$delta_pp, 6.0)
})


test_that("attach_joint_bat_bowl_features and score_v14_whiteball_fixtures wire dr_t/dw_t safely", {
  make_synth_innings <- function(matches_dt, fmt = "t20") {
    base_ov <- if (fmt == "t20") 20.0 else 50.0
    base_r  <- if (fmt == "t20") 160.0 else 260.0
    strength <- c(
      India = 1.1, Australia = 0.9, England = 0.5, `New Zealand` = 0.2,
      `South Africa` = -0.3, Pakistan = -0.7,
      `Mumbai Indians` = 0.8, `Chennai Super Kings` = 0.4,
      `Perth Scorchers` = -0.2, `Sydney Sixers` = -0.6
    )
    s1 <- unname(strength[matches_dt$team1])
    s2 <- unname(strength[matches_dt$team2])
    s1[is.na(s1)] <- 0
    s2[is.na(s2)] <- 0
    inn1 <- data.table::data.table(
      match_id = matches_dt$match_id,
      match_date = matches_dt$match_date,
      innings = 1L,
      batting_team = matches_dt$team1,
      bowling_team = matches_dt$team2,
      runs_total = round(pmax(60, base_r + 18 * (s1 - s2))),
      wickets = pmin(10L, pmax(1L, round(6 - 1.2 * (s1 - s2)))),
      total_overs = base_ov,
      gender = matches_dt$gender,
      team_type = matches_dt$team_type,
      venue = matches_dt$venue,
      event_name = matches_dt$event_name,
      team1 = matches_dt$team1,
      team2 = matches_dt$team2
    )
    inn2 <- data.table::data.table(
      match_id = matches_dt$match_id,
      match_date = matches_dt$match_date,
      innings = 2L,
      batting_team = matches_dt$team2,
      bowling_team = matches_dt$team1,
      runs_total = round(pmax(60, base_r + 18 * (s2 - s1))),
      wickets = pmin(10L, pmax(1L, round(6 - 1.2 * (s2 - s1)))),
      total_overs = base_ov - 0.3,
      gender = matches_dt$gender,
      team_type = matches_dt$team_type,
      venue = matches_dt$venue,
      event_name = matches_dt$event_name,
      team1 = matches_dt$team1,
      team2 = matches_dt$team2
    )
    data.table::rbindlist(list(inn1, inn2))
  }

  for (fmt in c("t20", "odi")) {
    b <- make_v14_fixture_bundle(fmt = fmt, n_hist = 120L, include_club = TRUE)
    inn <- make_synth_innings(b$inputs$matches_dt, fmt = fmt)

    # 1. Without innings -> graceful no-op (jbb_active = FALSE)
    res_no <- score_v14_whiteball_fixtures(
      fmt = fmt, fixtures = b$fixtures, feats = b$feats,
      base_probs = b$base_probs, inputs = b$inputs,
      hist_features_df = b$hist_features_df, innings_dt = NULL
    )
    expect_false(res_no$diagnostics$jbb_active)
    expect_true(all(is.na(res_no$diagnostics$jbb_dr_t)))

    # 2. With innings -> active dr_t / dw_t on history and upcoming, exact orientation swap
    res_on <- score_v14_whiteball_fixtures(
      fmt = fmt, fixtures = b$fixtures, feats = b$feats,
      base_probs = b$base_probs, inputs = b$inputs,
      hist_features_df = b$hist_features_df, innings_dt = inn
    )
    expect_true(res_on$diagnostics$jbb_active)
    expect_gt(res_on$diagnostics$n_jbb_train, 40L)
    expect_equal(res_on$diagnostics$n_jbb_upcoming, nrow(b$fixtures))
    expect_true(all(is.finite(res_on$diagnostics$jbb_dr_t)))
    expect_true(all(is.finite(res_on$diagnostics$jbb_dw_t)))
    # India (+1.1) vs Pakistan (-0.7) should yield positive dr_t and dw_t
    idx_ip <- which(b$fixtures$team1 == "India" & b$fixtures$team2 == "Pakistan")
    if (length(idx_ip) == 1L) {
      expect_gt(res_on$diagnostics$jbb_dr_t[idx_ip], 0.0)
      expect_gt(res_on$diagnostics$jbb_dw_t[idx_ip], 0.0)
    }
    expect_true(all(res_on$probs$team1_win_prob > 0 & res_on$probs$team1_win_prob < 1))
  }

  # 3. DuckDB schema guard: legacy 4-col match_innings degrades cleanly; full schema activates
  skip_if_not_installed("duckdb")
  b_t20 <- make_v14_fixture_bundle(fmt = "t20", n_hist = 120L, include_club = FALSE)
  inn_t20 <- make_synth_innings(b_t20$inputs$matches_dt, fmt = "t20")

  con_old <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con_old, shutdown = TRUE), add = TRUE)
  DBI::dbExecute(con_old, "CREATE SCHEMA cricsheet")
  DBI::dbWriteTable(con_old, DBI::Id(schema = "cricsheet", table = "matches"),
                    as.data.frame(b_t20$inputs$matches_dt))
  DBI::dbWriteTable(con_old, DBI::Id(schema = "cricsheet", table = "match_innings"),
                    data.frame(match_id = inn_t20$match_id, innings = inn_t20$innings,
                               total_runs = inn_t20$runs_total, batting_team = inn_t20$batting_team))
  comb_stub <- data.table::rbindlist(list(
    data.table::data.table(
      match_id = b_t20$inputs$matches_dt$match_id, match_date = b_t20$inputs$matches_dt$match_date,
      is_upcoming = FALSE, team1 = b_t20$inputs$matches_dt$team1, team2 = b_t20$inputs$matches_dt$team2,
      venue = b_t20$inputs$matches_dt$venue, gender = b_t20$inputs$matches_dt$gender,
      team_type = b_t20$inputs$matches_dt$team_type, team1_is_home = 0.0
    ),
    data.table::data.table(
      match_id = b_t20$fixtures$match_id, match_date = as.Date(b_t20$fixtures$match_date),
      is_upcoming = TRUE, team1 = b_t20$fixtures$team1, team2 = b_t20$fixtures$team2,
      venue = b_t20$fixtures$venue, gender = b_t20$fixtures$gender,
      team_type = "international", team1_is_home = 0.0
    )
  ))
  res_old <- attach_joint_bat_bowl_features(comb_stub, fmt = "t20", conn = con_old)
  expect_false(res_old$jbb_active)

  con_new <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con_new, shutdown = TRUE), add = TRUE)
  DBI::dbExecute(con_new, "CREATE SCHEMA cricsheet")
  DBI::dbWriteTable(con_new, DBI::Id(schema = "cricsheet", table = "matches"),
                    as.data.frame(b_t20$inputs$matches_dt))
  DBI::dbWriteTable(con_new, DBI::Id(schema = "cricsheet", table = "match_innings"),
                    data.frame(match_id = inn_t20$match_id, innings = inn_t20$innings,
                               batting_team = inn_t20$batting_team, bowling_team = inn_t20$bowling_team,
                               total_runs = inn_t20$runs_total, total_wickets = inn_t20$wickets,
                               total_overs = ifelse(inn_t20$innings == 2L, 19.4, 20.0),
                               target_overs = NA_real_, is_super_over = FALSE))
  res_new <- attach_joint_bat_bowl_features(comb_stub, fmt = "t20", conn = con_new)
  expect_true(res_new$jbb_active)
  expect_equal(res_new$n_jbb_upcoming, nrow(b_t20$fixtures))
})
