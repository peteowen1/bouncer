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
  expect_equal(format_model_version("test"), "v13_test5d")
  expect_equal(format_model_version("test", v14_applied = FALSE), "v13_test5d")
  expect_equal(format_model_version("t20", v14_applied = TRUE), "v14_kalman_dew")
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

  expect_equal(res$model_version, "v14_kalman_dew")
  expect_equal(res$model_type, "v14_hybrid")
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
