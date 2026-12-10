test_that("parse_cricinfo_live_toss extracts toss, decision, XIs and DOBs from __NEXT_DATA__", {
  mk_players <- function(prefix, year_base) {
    lapply(seq_len(11L), function(i) {
      list(
        playerRoleType = "P",
        player = list(
          objectId = paste0(prefix, i),
          longName = paste("Player", prefix, i),
          dateOfBirth = list(year = year_base, month = 6L, date = 15L)
        )
      )
    })
  }
  nd <- list(
    props = list(
      appPageProps = list(
        data = list(
          match = list(
            objectId = "1499001",
            ground = list(longName = "Melbourne Cricket Ground"),
            tossWinnerTeamId = "2",
            tossWinnerChoice = 2L,
            teams = list(
              list(team = list(objectId = "2", longName = "Australia")),
              list(team = list(objectId = "6", longName = "India"))
            )
          ),
          content = list(
            matchPlayers = list(
              teamPlayers = list(
                list(team = list(objectId = "2", longName = "Australia"), players = mk_players("a", 1998L)),
                list(team = list(objectId = "6", longName = "India"), players = mk_players("b", 1994L))
              )
            )
          )
        )
      )
    )
  )

  # Test both parsed list and HTML <script id="__NEXT_DATA__"> string path
  html <- paste0('<html><script id="__NEXT_DATA__" type="application/json">',
                 jsonlite::toJSON(nd, auto_unbox = TRUE), '</script></html>')
  parsed <- parse_cricinfo_live_toss(html)
  expect_equal(parsed$match_id, "1499001")
  expect_equal(parsed$toss_winner, "team1")
  expect_equal(parsed$toss_decision, "field")
  expect_true(parsed$xi_confirmed)
  expect_equal(length(parsed$xi_team1), 11L)
  expect_equal(parsed$xi_team1_dob[1], "1998-06-15")
})

test_that("parse_fox_live_toss extracts toss and starting XI excluding interchange", {
  det_df <- data.frame(
    match_id = "T20I20260101",
    team_a_id = "10", team_a_name = "Sydney Sixers",
    team_b_id = "20", team_b_name = "Perth Scorchers",
    venue_name = "SCG",
    toss_winner_id = "20",
    toss_elected_bat = TRUE,
    stringsAsFactors = FALSE
  )
  pl_df <- data.frame(
    team_id = c(rep("10", 12L), rep("20", 11L)),
    player_id = c(paste0("s", 1:12), paste0("p", 1:11)),
    full_name = c(paste("Sixer", 1:12), paste("Scorcher", 1:11)),
    is_interchange = c(rep(FALSE, 11L), TRUE, rep(FALSE, 11L)),
    stringsAsFactors = FALSE
  )

  fx <- parse_fox_live_toss(det_df, pl_df, match_id = "T20I20260101")
  expect_equal(fx$toss_winner, "team2")
  expect_equal(fx$toss_decision, "bat")
  expect_true(fx$xi_confirmed)
  expect_equal(length(fx$xi_team1), 11L)
  expect_equal(length(fx$xi_team2), 11L)
})

test_that("update_predictions_post_toss aligns reversed team order, applies toss + XI + age + B2B, and is zero-shift when absent", {
  # Live feed lists India as team1 and Australia as team2; pre_preds has Australia as team1!
  live_rec <- list(
    source = "cricinfo",
    match_id = "m1",
    team1_name = "India",
    team2_name = "Australia",
    venue_name = "MCG",
    toss_winner = "team2",   # Australia won toss & elected to field (Australia chases!)
    toss_decision = "field",
    xi_team1 = paste0("ind", 1:11),
    xi_team2 = c(paste0("aus", 1:10), "aus12"),  # aus11 replaced by stronger aus12
    xi_team1_dob = rep("1992-01-01", 11L),       # older XI
    xi_team2_dob = rep("1999-01-01", 11L),       # younger XI (boosts Australia in T20!)
    xi_confirmed = TRUE
  )

  pre_preds <- data.frame(
    match_id = c("m1", "m2"),
    team1 = c("Australia", "England"),
    team2 = c("India", "New Zealand"),
    prob_team1 = c(0.50, 0.55),
    format = c("t20", "t20"),
    venue = c("MCG", "Lord's"),
    match_date = as.Date(c("2026-12-10", "2026-12-10")),
    team1_rest_days = c(5, 4),
    team2_rest_days = c(1, 4),  # India on B2B turnaround!
    stringsAsFactors = FALSE
  )

  ratings <- data.frame(
    player_id = c(paste0("ind", 1:11), paste0("aus", 1:12)),
    bat_raa = c(rep(0.1, 11L), rep(0.1, 10L), -0.3, 0.8),
    bowl_raa = rep(0.0, 23L)
  )
  expected_xis <- list(
    Australia = paste0("aus", 1:11),
    India = paste0("ind", 1:11)
  )
  venue_stats <- data.frame(venue = "MCG", venue_chase_rate = 0.62, venue_matches = 40L)
  weather_df <- data.frame(match_id = "m1", dew_index = 1.2, swing_index = 0.4)

  res <- update_predictions_post_toss(
    pre_preds = pre_preds,
    live_info = list(live_rec),
    player_ratings = ratings,
    expected_xis = expected_xis,
    venue_stats = venue_stats,
    weather_df = weather_df
  )

  # Match 1: Australia chases at chasing venue with dew, upgraded XI, younger XI, and India on B2B -> calibrated positive shift (no over-shift)
  expect_true(res$toss_applied[1])
  expect_true(res$xi_confirmed[1])
  expect_false(res$team1_bats_first[1])
  expect_gt(res$toss_logit_shift[1], 0.0)
  expect_gt(res$xi_logit_shift[1], 0.0)
  expect_gt(res$context_logit_shift[1], 0.0)
  expect_gt(res$prob_team1_post_toss[1], 0.53)
  expect_lt(res$prob_team1_post_toss[1], 0.58)
  expect_equal(res$prob_team1_post_toss[1] + res$prob_team2_post_toss[1], 1.0, tolerance = 1e-12)

  # Match 2: No live toss/XI -> exact zero shift
  expect_false(res$toss_applied[2])
  expect_false(res$xi_confirmed[2])
  expect_equal(res$prob_team1_post_toss[2], 0.55, tolerance = 1e-12)
  expect_equal(res$post_toss_shift_pp[2], 0.0, tolerance = 1e-12)
  expect_equal(res$b2b_diff, c(-1, 0))
})

test_that("live_post_toss warns loudly and avoids silent fabrication on missing date, missing rest days, and fetch error", {
  # 1. Fetch error emits a real R warning condition rather than silently returning NULL
  expect_warning(
    res_fetch <- fetch_cricinfo_live_toss("http://127.0.0.1:1/nonexistent_cricinfo_page", match_id = "m_err", timeout_sec = 1),
    "Live Cricinfo fetch failed"
  )
  expect_null(res_fetch)

  # 2. Missing match_date and missing rest days warn loudly and preserve NA (never fabricate Sys.Date() or b2b_diff = 0)
  pre_missing <- data.frame(
    match_id = "m_na",
    team1 = "Australia",
    team2 = "India",
    prob_team1 = 0.50,
    format = "t20",
    match_date = as.Date(NA),
    team1_rest_days = NA_real_,
    team2_rest_days = 3,
    stringsAsFactors = FALSE
  )
  live_rec <- list(
    source = "cricinfo",
    match_id = "m_na",
    team1_name = "Australia",
    team2_name = "India",
    venue_name = "MCG",
    toss_winner = NA_character_,
    toss_decision = NA_character_,
    xi_team1 = paste0("aus", 1:11),
    xi_team2 = paste0("ind", 1:11),
    xi_team1_dob = rep("1999-01-01", 11L),
    xi_team2_dob = rep("1992-01-01", 11L),
    xi_confirmed = TRUE
  )

  warns <- character()
  res_na <- withCallingHandlers(
    update_predictions_post_toss(pre_preds = pre_missing, live_info = list(live_rec)),
    warning = function(w) {
      warns <<- c(warns, conditionMessage(w))
      invokeRestart("muffleWarning")
    }
  )

  expect_true(any(grepl("match_date", warns, fixed = TRUE)))
  expect_true(any(grepl("rest days", warns, fixed = TRUE)))
  expect_true(is.na(res_na$b2b_diff[1]))
  # Because match_date is NA (not fabricated Sys.Date()) and rest days are NA, context shift must be 0
  expect_equal(res_na$context_logit_shift[1], 0.0, tolerance = 1e-12)
})
