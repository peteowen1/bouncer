test_that("normalize_cricket_team_alias resolves Cricinfo abbreviations cleanly", {
  inp <- c(
    "SA Women", "South Africa Women", "ENG Women", "NL Women", "NED Women",
    "WI Women", "AUS Women", "NZ Women", "PAK Women", "SL Women",
    "IRE Women", "BAN Women", "ZIM Women", "THA Women", "UAE Women",
    "U.A.E.", "U.S.A.", "P.N.G.", "Czech Rep.", "  SA   Women  ",
    "Mumbai Indians", NA_character_
  )
  got <- normalize_cricket_team_alias(inp)
  exp_out <- c(
    "South Africa Women", "South Africa Women", "England Women",
    "Netherlands Women", "Netherlands Women", "West Indies Women",
    "Australia Women", "New Zealand Women", "Pakistan Women",
    "Sri Lanka Women", "Ireland Women", "Bangladesh Women",
    "Zimbabwe Women", "Thailand Women", "United Arab Emirates Women",
    "United Arab Emirates", "United States of America", "Papua New Guinea",
    "Czech Republic", "South Africa Women",
    "Mumbai Indians", NA_character_
  )
  expect_identical(got, exp_out)
  expect_identical(normalize_cricket_team_alias(got), got)
  expect_identical(normalize_cricket_team_alias(character(0L)), character(0L))
})

test_that("cricket_dls_resource_used is smooth, strictly monotonic, and boundary-exact", {
  for (fmt in c("t20", "odi")) {
    b_max <- if (fmt == "t20") 120 else 300

    # Exact boundaries: 0 -> 0, all-out -> 1.0, full overs -> 1.0
    expect_equal(cricket_dls_resource_used(0, 0, format = fmt), 0.0, tolerance = 1e-12)
    expect_equal(
      cricket_dls_resource_used(c(1, 30, b_max / 2, b_max), 10, format = fmt),
      rep(1.0, 4L),
      tolerance = 1e-12
    )
    expect_equal(
      cricket_dls_resource_used(b_max, c(0, 2, 5, 9, 10), format = fmt),
      rep(1.0, 5L),
      tolerance = 1e-12
    )

    # Monotonicity in balls faced at fixed wickets (< 10)
    b_grid <- seq(0, b_max, by = 1)
    for (w in c(0, 3, 6)) {
      r_b <- cricket_dls_resource_used(b_grid, w, format = fmt)
      expect_true(all(diff(r_b) > 0))
      # Smoothness: zero hard cliffs (max single-ball increment bounded)
      expect_lt(max(diff(r_b)), if (fmt == "t20") 0.03 else 0.015)
    }
    # At 9 wickets down, non-decreasing everywhere and strictly increasing near the end
    r_b9 <- cricket_dls_resource_used(b_grid, 9, format = fmt)
    expect_true(all(diff(r_b9) >= 0))
    expect_true(all(diff(tail(r_b9, 25L)) > 0))

    # Strict monotonicity in wickets lost at fixed mid-innings balls
    w_grid <- 0:10
    r_w <- cricket_dls_resource_used(b_max / 2, w_grid, format = fmt)
    expect_true(all(diff(r_w) > 0))
    expect_equal(tail(r_w, 1L), 1.0, tolerance = 1e-12)
  }

  # Rain-reduced scheduled overs: all-out in 10-over T20 uses < 1.0 resource
  r_rain <- cricket_dls_resource_used(60, 10, format = "t20", scheduled_overs = 10)
  expect_gt(r_rain, 0.50)
  expect_lt(r_rain, 0.75)

  # NA propagation & empty input
  expect_true(is.na(cricket_dls_resource_used(NA_real_, 3, format = "t20")))
  expect_identical(cricket_dls_resource_used(numeric(0L), numeric(0L), "t20"), numeric(0L))
})

test_that("fit_cricket_joint_bat_bowl converges with strict positive=good on all 4 axes", {
  set.seed(42)
  teams <- c("EliteBat", "EliteBowl", "WeakBat", "WeakBowl", "AvgA", "AvgB")
  true_bat_r <- c(EliteBat = 0.25, EliteBowl = 0.00, WeakBat = -0.25, WeakBowl = 0.00, AvgA = 0.00, AvgB = 0.00)
  true_bwl_r <- c(EliteBat = 0.00, EliteBowl = 0.25, WeakBat = 0.00, WeakBowl = -0.25, AvgA = 0.00, AvgB = 0.00)
  true_bat_w <- c(EliteBat = 0.35, EliteBowl = 0.00, WeakBat = -0.35, WeakBowl = 0.00, AvgA = 0.00, AvgB = 0.00)
  true_bwl_w <- c(EliteBat = 0.00, EliteBowl = 0.35, WeakBat = 0.00, WeakBowl = -0.35, AvgA = 0.00, AvgB = 0.00)

  rows <- list()
  k <- 0L
  base_date <- as.Date("2025-01-01")
  for (rep_i in seq_len(6L)) {
    for (a in teams) {
      for (b in teams) {
        if (a == b) next
        k <- k + 1L
        d <- base_date + (k %% 180L)
        mu_r <- 160 * exp(true_bat_r[[a]] - true_bwl_r[[b]])
        mu_w <- 6.0 * exp(-true_bat_w[[a]] + true_bwl_w[[b]])
        rows[[k]] <- data.frame(
          match_id = paste0("m", k),
          match_date = d,
          innings = 1L,
          batting_team = a,
          bowling_team = b,
          runs_total = round(mu_r),
          legal_balls = 120L,
          wickets = min(10L, max(0L, round(mu_w))),
          gender = "male",
          team_type = "international",
          venue = "Neutral Ground",
          event_name = "Bilateral Series",
          stringsAsFactors = FALSE
        )
      }
    }
  }
  inn_df <- do.call(rbind, rows)

  fit <- fit_cricket_joint_bat_bowl(
    inn_df,
    format = "t20",
    use_tier_prior = FALSE,
    lam_intl_runs = 15,
    lam_intl_wkts = 5
  )

  expect_s3_class(fit, "cricket_joint_bat_bowl")
  expect_identical(fit$sign_convention, "positive_is_good")
  expect_true(fit$converged_runs)
  expect_true(fit$converged_wkts)

  tm <- fit$teams
  rownames(tm) <- tm$team

  # All 4 axes strictly obey positive = good
  expect_gt(tm["EliteBat", "bat_runs"], 0.10)
  expect_lt(tm["WeakBat", "bat_runs"], -0.10)
  expect_gt(tm["EliteBat", "bat_runs"], tm["AvgA", "bat_runs"])
  expect_gt(tm["AvgA", "bat_runs"], tm["WeakBat", "bat_runs"])

  expect_gt(tm["EliteBowl", "bowl_runs"], 0.10)
  expect_lt(tm["WeakBowl", "bowl_runs"], -0.10)
  expect_gt(tm["EliteBowl", "bowl_runs"], tm["AvgA", "bowl_runs"])
  expect_gt(tm["AvgA", "bowl_runs"], tm["WeakBowl", "bowl_runs"])

  expect_gt(tm["EliteBat", "bat_wkts"], 0.10)
  expect_lt(tm["WeakBat", "bat_wkts"], -0.10)
  expect_gt(tm["EliteBat", "bat_wkts"], tm["AvgA", "bat_wkts"])
  expect_gt(tm["AvgA", "bat_wkts"], tm["WeakBat", "bat_wkts"])

  expect_gt(tm["EliteBowl", "bowl_wkts"], 0.10)
  expect_lt(tm["WeakBowl", "bowl_wkts"], -0.10)
  expect_gt(tm["EliteBowl", "bowl_wkts"], tm["AvgA", "bowl_wkts"])
  expect_gt(tm["AvgA", "bowl_wkts"], tm["WeakBowl", "bowl_wkts"])

  # Net identities
  expect_equal(tm$net_runs, tm$bat_runs + tm$bowl_runs, tolerance = 1e-12)
  expect_equal(tm$net_wkts, tm$bat_wkts + tm$bowl_wkts, tolerance = 1e-12)

  # Exact antisymmetry under team swap
  p_ab <- predict_cricket_joint_match(fit, "EliteBat", "WeakBowl", venue = "Neutral Ground")
  p_ba <- predict_cricket_joint_match(fit, "WeakBowl", "EliteBat", venue = "Neutral Ground")
  expect_equal(p_ab$dr_t, -p_ba$dr_t, tolerance = 1e-12)
  expect_equal(p_ab$dw_t, -p_ba$dw_t, tolerance = 1e-12)
  expect_equal(p_ab$delta_runs, -p_ba$delta_runs, tolerance = 1e-12)
  expect_equal(p_ab$delta_wkts, -p_ba$delta_wkts, tolerance = 1e-12)
  expect_equal(p_ab$var_r, p_ba$var_r, tolerance = 1e-12)
  expect_equal(p_ab$var_w, p_ba$var_w, tolerance = 1e-12)
  expect_equal(p_ab$pred_runs_t1_inn1, p_ba$pred_runs_t2_inn1, tolerance = 1e-12)
  expect_equal(p_ab$pred_runs_t2_inn1, p_ba$pred_runs_t1_inn1, tolerance = 1e-12)
  expect_gt(p_ab$pred_runs_t1_inn1, p_ab$pred_runs_t2_inn1)
  expect_gt(p_ab$dr_t, 0.0)
  expect_gt(p_ab$dw_t, 0.0)

  # Alias deduplication inside fit_cricket_joint_bat_bowl (strips " Women" in gender-keyed team_key)
  inn_alias <- inn_df[1:20, ]
  inn_alias$batting_team <- ifelse(seq_len(20L) %% 3L == 0L, "SA Women",
                                   ifelse(seq_len(20L) %% 3L == 1L, "South Africa Women", "South Africa"))
  inn_alias$bowling_team <- ifelse(seq_len(20L) %% 3L == 0L, "ENG Women",
                                   ifelse(seq_len(20L) %% 3L == 1L, "England Women", "England"))
  inn_alias$gender <- "female"
  fit_al <- fit_cricket_joint_bat_bowl(inn_alias, format = "t20")
  expect_setequal(fit_al$teams$team, c("South Africa", "England"))
  expect_setequal(fit_al$teams$team_key, c("South Africa|female|international", "England|female|international"))
  p_al1 <- predict_cricket_joint_match(fit_al, "SA Women", "ENG Women")
  p_al2 <- predict_cricket_joint_match(fit_al, "South Africa Women", "England Women")
  p_al3 <- predict_cricket_joint_match(fit_al, "South Africa", "England", gender = "female")
  expect_equal(p_al1$dr_t, p_al2$dr_t, tolerance = 1e-12)
  expect_equal(p_al1$dr_t, p_al3$dr_t, tolerance = 1e-12)
})

test_that("epistemic variance tempering shrinks thin-sample teams more than well-observed teams", {
  base_date <- as.Date("2025-06-01")
  # DeepTeam plays 40 innings vs Avg; ThinTeam plays 2 innings vs Avg with identical raw rate
  mk_block <- function(team, n_games, offset_d = 0L) {
    data.frame(
      match_id = paste0(team, "_", seq_len(n_games)),
      match_date = base_date - offset_d - seq_len(n_games),
      innings = 1L,
      batting_team = c(rep(team, n_games), rep("AvgTeam", n_games)),
      bowling_team = c(rep("AvgTeam", n_games), rep(team, n_games)),
      runs_total = c(rep(190, n_games), rep(135, n_games)),
      legal_balls = 120L,
      wickets = c(rep(4L, n_games), rep(8L, n_games)),
      gender = "male",
      team_type = "international",
      venue = "Ground A",
      event_name = "Intl Series",
      stringsAsFactors = FALSE
    )
  }
  inn <- rbind(
    mk_block("DeepTeam", 30L, 0L),
    mk_block("ThinTeam", 2L, 0L),
    # Anchor AvgTeam vs AvgTeam2 so baseline is well-pinned
    data.frame(
      match_id = paste0("anc_", seq_len(40L)),
      match_date = base_date - seq_len(40L),
      innings = 1L,
      batting_team = rep(c("AvgTeam", "AvgTeam2"), each = 20L),
      bowling_team = rep(c("AvgTeam2", "AvgTeam"), each = 20L),
      runs_total = 160,
      legal_balls = 120L,
      wickets = 6L,
      gender = "male",
      team_type = "international",
      venue = "Ground A",
      event_name = "Intl Series",
      stringsAsFactors = FALSE
    )
  )

  fit <- fit_cricket_joint_bat_bowl(inn, format = "t20", use_tier_prior = FALSE)
  tm <- fit$teams
  rownames(tm) <- tm$team

  # Posterior variances strictly larger for thin-sample team across all 4 axes
  expect_gt(tm["ThinTeam", "var_bat_r"], tm["DeepTeam", "var_bat_r"])
  expect_gt(tm["ThinTeam", "var_bowl_r"], tm["DeepTeam", "var_bowl_r"])
  expect_gt(tm["ThinTeam", "var_bat_w"], tm["DeepTeam", "var_bat_w"])
  expect_gt(tm["ThinTeam", "var_bowl_w"], tm["DeepTeam", "var_bowl_w"])

  # Tempering ratio |dr_t / delta_runs| is strictly smaller (stronger shrinkage) for ThinTeam
  p_deep <- predict_cricket_joint_match(fit, "DeepTeam", "AvgTeam2")
  p_thin <- predict_cricket_joint_match(fit, "ThinTeam", "AvgTeam2")
  p_unseen <- predict_cricket_joint_match(fit, "BrandNewTeam", "AvgTeam2")

  expect_gt(p_thin$var_r, p_deep$var_r)
  expect_gt(p_unseen$var_r, p_thin$var_r)
  expect_lt(abs(p_thin$dr_t / p_thin$delta_runs), abs(p_deep$dr_t / p_deep$delta_runs))
  expect_lt(abs(p_thin$dw_t / p_thin$delta_wkts), abs(p_deep$dw_t / p_deep$delta_wkts))
})

test_that("compute_cricket_joint_walkforward has zero future leakage (bit-for-bit mutation check)", {
  set.seed(101)
  n_days <- 90L
  teams <- c("India", "Australia", "England", "South Africa")
  rows <- vector("list", n_days * 2L)
  idx <- 0L
  for (d_i in seq_len(n_days)) {
    dt <- as.Date("2025-01-01") + d_i
    pair <- sample(teams, 2L)
    mid <- sprintf("m%03d", d_i)
    for (inn_n in 1:2) {
      idx <- idx + 1L
      bt <- if (inn_n == 1L) pair[1L] else pair[2L]
      bw <- if (inn_n == 1L) pair[2L] else pair[1L]
      rows[[idx]] <- data.frame(
        match_id = mid,
        match_date = dt,
        innings = inn_n,
        team1 = pair[1L],
        team2 = pair[2L],
        batting_team = bt,
        bowling_team = bw,
        runs_total = round(runif(1L, 130, 195)),
        legal_balls = 120L,
        wickets = sample(3:9, 1L),
        gender = "male",
        team_type = "international",
        venue = "MCG",
        event_name = "Bilateral",
        stringsAsFactors = FALSE
      )
    }
  }
  inn1 <- do.call(rbind, rows)
  t_split <- as.Date("2025-03-01")

  wf1 <- compute_cricket_joint_walkforward(
    inn1,
    format = "t20",
    step_days = 14L,
    eval_start = as.Date("2025-02-01"),
    min_train_innings = 20L
  )

  # Strict causality invariant: every scored row uses as_of_date < match_date
  scored <- !is.na(wf1$as_of_date)
  expect_true(any(scored))
  expect_true(all(wf1$as_of_date[scored] < wf1$match_date[scored]))

  # Mutate future innings (>= t_split) dramatically + append extra future matches
  inn2 <- inn1
  fut <- inn2$match_date >= t_split
  inn2$runs_total[fut] <- ifelse(inn2$batting_team[fut] == "India", 320, 45)
  inn2$wickets[fut] <- ifelse(inn2$batting_team[fut] == "India", 0L, 10L)
  extra <- inn2[tail(seq_len(nrow(inn2)), 4L), ]
  extra$match_id <- paste0("extra_", seq_len(4L))
  extra$match_date <- max(inn2$match_date) + 5L
  inn2 <- rbind(inn2, extra)

  wf2 <- compute_cricket_joint_walkforward(
    inn2,
    format = "t20",
    step_days = 14L,
    eval_start = as.Date("2025-02-01"),
    min_train_innings = 20L
  )

  early1 <- wf1[wf1$match_date < t_split, , drop = FALSE]
  early2 <- wf2[wf2$match_date < t_split, , drop = FALSE]
  rownames(early1) <- NULL
  rownames(early2) <- NULL
  expect_identical(early1, early2)

  # Also check upcoming-schedule mode
  up <- data.frame(
    match_id = c("u1", "u2"),
    match_date = as.Date(c("2025-03-05", "2025-03-20")),
    team1 = c("India", "England"),
    team2 = c("Australia", "South Africa"),
    venue = c("MCG", "MCG"),
    stringsAsFactors = FALSE
  )
  wf_up <- compute_cricket_joint_walkforward(inn1, upcoming = up, step_days = 14L, format = "t20")
  expect_equal(nrow(wf_up), 2L)
  expect_true(all(is.finite(wf_up$dr_t)))
  expect_true(all(wf_up$as_of_date < wf_up$match_date))
})

test_that("match_linear_physics supports optional dr_t/dw_t cleanly and mirrors them", {
  set.seed(77)
  n <- 200L
  df <- data.frame(
    match_date = as.Date("2022-01-01") + seq_len(n) * 3L,
    is_club = rep(c(0, 1), each = n / 2L),
    elo_diff_result = rnorm(n, 0, 100),
    dr_t = rnorm(n, 0, 0.15),
    dw_t = rnorm(n, 0, 0.20)
  )
  df$team1_wins <- as.integer(runif(n) < stats::plogis(0.008 * df$elo_diff_result + 4.0 * df$dr_t + 1.5 * df$dw_t))

  expect_true(all(c("dr_t", "dw_t") %in% default_cricket_linear_physics_cols()))

  # When present, dr_t and dw_t are included automatically
  fit_with <- fit_cricket_linear_physics(df)
  expect_true(all(c("dr_t", "dw_t") %in% fit_with$feature_cols))

  # When absent, exact backwards-compatible no-op
  df_no <- df[, setdiff(names(df), c("dr_t", "dw_t"))]
  fit_without <- fit_cricket_linear_physics(df_no)
  expect_false(any(c("dr_t", "dw_t") %in% fit_without$feature_cols))

  # mirror_cricket_match_features negates dr_t and dw_t and preserves antisymmetry
  mir <- mirror_cricket_match_features(df, flip_target = TRUE)
  expect_equal(mir$dr_t, -df$dr_t, tolerance = 1e-12)
  expect_equal(mir$dw_t, -df$dw_t, tolerance = 1e-12)
  p1 <- predict_cricket_linear_physics(fit_with, df[1:10, ])
  p2 <- predict_cricket_linear_physics(fit_with, mir[1:10, ])
  expect_equal(p1 + p2, rep(1.0, 10L), tolerance = 1e-12)
})

test_that("real-data bouncer.duckdb smoke test (<2027) runs fast with sensible 2026 rankings", {
  skip_on_cran()
  db_path <- tryCatch(get_db_path(), error = function(e) NULL)
  skip_if(is.null(db_path) || !file.exists(db_path), "Local bouncer.duckdb not available")

  conn <- get_db_connection(read_only = TRUE)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  inn_t20 <- DBI::dbGetQuery(conn, "
    SELECT
      d.match_id,
      CAST(m.match_date AS DATE) AS match_date,
      d.innings,
      FIRST(d.batting_team) AS batting_team,
      FIRST(d.bowling_team) AS bowling_team,
      SUM(COALESCE(d.runs_total, 0)) AS runs_total,
      SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END) AS legal_balls,
      LEAST(10, SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END)) AS wickets,
      m.gender,
      m.team_type,
      COALESCE(m.venue, '') AS venue,
      COALESCE(m.event_name, '') AS event_name
    FROM cricsheet.deliveries d
    JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE m.match_date >= '2022-01-01'
      AND m.match_date < '2027-01-01'
      AND m.match_type IN ('T20', 'IT20')
      AND COALESCE(m.balls_per_over, 6) = 6
      AND d.innings IN (1, 2)
    GROUP BY d.match_id, m.match_date, d.innings, m.gender, m.team_type, m.venue, m.event_name
  ")
  skip_if(nrow(inn_t20) < 100L, "Insufficient T20 innings in local DB")
  expect_true(max(as.Date(inn_t20$match_date)) < as.Date("2027-01-01"))

  t0 <- proc.time()[["elapsed"]]
  fit_t20 <- fit_cricket_joint_bat_bowl(inn_t20, as_of_date = as.Date("2026-12-31"), format = "t20")
  elapsed <- proc.time()[["elapsed"]] - t0

  expect_true(fit_t20$converged_runs)
  expect_true(fit_t20$converged_wkts)
  expect_lt(elapsed, 2.0)

  # Top active Men's T20I teams should be led by major Full Members (positive net_runs)
  mi <- fit_t20$teams[
    fit_t20$teams$gender == "male" &
      fit_t20$teams$team_type == "international" &
      fit_t20$teams$eff_inn >= 8.0,
    , drop = FALSE
  ]
  mi <- mi[order(-mi$net_runs), ]
  expect_true(nrow(mi) >= 10L)
  expect_true("India" %in% head(mi$team, 5L))
  expect_gt(mi$net_runs[1L], 0.0)
})


test_that("Wave 4: all 54+ Women ICC aliases canonicalize and gender-split JBB eliminates -0.28 pull", {
  codes <- c(
    "SA", "NZ", "ENG", "WI", "SL", "IRE", "ZIM", "AUS", "IND", "PAK", "BAN",
    "NL", "NED", "THA", "NAM", "MAS", "BHR", "HKG", "HK", "IDN", "NGA", "TAN",
    "SLE", "MOZ", "MYA", "SGP", "SK", "SUI", "DNK", "GUE", "IOM", "COK", "CMR",
    "CAM", "KSA", "AFG", "ARG", "AUT", "BEL", "BOT", "BUL", "CAN", "CRO", "CZE",
    "EST", "FIN", "GER", "GIB", "ITA", "JPN", "KEN", "KUW", "LES", "LUX", "MNG",
    "NEP", "OMA", "PHI", "PNG", "POR", "QAT", "ROU", "RWA", "SCO", "UAE", "UGA",
    "USA", "VAN"
  )
  w_in <- paste0(codes, " Women")
  w_out <- normalize_cricket_team_alias(w_in)
  # Every code expands to a full country name + " Women" (none stays a short 2-3 letter abbreviation)
  expect_true(all(grepl(" Women$", w_out)))
  base_out <- sub(" Women$", "", w_out)
  expect_false(any(tolower(base_out) %in% tolower(codes)))
  expect_identical(normalize_cricket_team_alias("Hong Kong China Women"), "Hong Kong Women")
  expect_identical(normalize_cricket_team_alias("SA"), "South Africa")
  expect_identical(normalize_cricket_team_alias("NZ"), "New Zealand")

  # Gender-split JBB: adding high-scoring male matches must NOT pull female team ratings down!
  base_d <- as.Date("2025-01-01")
  mk_g <- function(gn, par_runs) {
    data.frame(
      match_id = paste0(gn, "_", seq_len(40L)),
      match_date = base_d + seq_len(40L),
      innings = 1L,
      batting_team = rep(c("Australia", "England"), each = 20L),
      bowling_team = rep(c("England", "Australia"), each = 20L),
      runs_total = par_runs,
      legal_balls = 120L,
      wickets = 6L,
      gender = gn,
      team_type = "international",
      venue = "MCG",
      event_name = "Bilateral",
      stringsAsFactors = FALSE
    )
  }
  f_only <- mk_g("female", 120)
  both_g <- rbind(mk_g("male", 170), f_only)

  fit_f_only <- fit_cricket_joint_bat_bowl(f_only, format = "t20", use_tier_prior = FALSE)
  fit_both   <- fit_cricket_joint_bat_bowl(both_g, format = "t20", use_tier_prior = FALSE, split_by_gender = TRUE)

  expect_true(isTRUE(fit_both$split_by_gender))
  expect_gt(fit_both$intercept_runs_by_gender[["male"]], fit_both$intercept_runs_by_gender[["female"]] + 0.25)
  # Female team ratings in gender-split fit match female-only fit to machine precision!
  tm_fo <- fit_f_only$teams
  tm_bf <- fit_both$teams[fit_both$teams$gender == "female", ]
  expect_equal(tm_bf$bat_runs[match(tm_fo$team_key, tm_bf$team_key)], tm_fo$bat_runs, tolerance = 1e-10)
  expect_equal(tm_bf$bowl_runs[match(tm_fo$team_key, tm_bf$team_key)], tm_fo$bowl_runs, tolerance = 1e-10)
  p_fo <- predict_cricket_joint_match(fit_f_only, "Australia Women", "England Women")
  p_bf <- predict_cricket_joint_match(fit_both, "AUS Women", "ENG Women")
  expect_equal(p_bf$pred_runs_t1_inn1, p_fo$pred_runs_t1_inn1, tolerance = 1e-6)
})


test_that("Wave 4: fit_cricket_pp1_joint_walkforward is gender-split, symmetric, and strictly causal", {
  set.seed(20270101L)
  n_days <- 60L
  teams <- c("Australia", "India", "England", "South Africa")
  rows <- vector("list", n_days * 2L)
  idx <- 0L
  for (di in seq_len(n_days)) {
    dt <- as.Date("2025-01-01") + di
    for (gn in c("male", "female")) {
      idx <- idx + 1L
      pair <- sample(teams, 2L)
      par_pp <- if (gn == "male") 48 else 36
      t1_nm <- if (gn == "female" && di %% 2L == 0L) paste0(pair[1L], " Women") else pair[1L]
      rows[[idx]] <- data.frame(
        match_id = sprintf("pp_%s_%03d", gn, di),
        match_date = dt,
        innings = 1L,
        batting_team = t1_nm,
        bowling_team = pair[2L],
        pp_runs = round(par_pp + ifelse(pair[1L] == "Australia", 6, 0) + rnorm(1L, 0, 4)),
        pp_balls = 36L,
        gender = gn,
        team_type = "international",
        venue = "MCG",
        event_name = "Bilateral 2025",
        stringsAsFactors = FALSE
      )
    }
  }
  pp_df <- do.call(rbind, rows)
  up1 <- data.frame(
    match_id = c("u1", "u2"),
    match_date = as.Date(c("2025-02-25", "2025-02-25")),
    team1 = c("Australia", "AUS Women"),
    team2 = c("India", "IND Women"),
    gender = c("male", "female"),
    team_type = c("international", "international"),
    venue = c("MCG", "MCG"),
    event_name = c("Bilateral 2025", "Bilateral 2025"),
    stringsAsFactors = FALSE
  )
  up2 <- up1; up2$team1 <- up1$team2; up2$team2 <- up1$team1

  r1 <- fit_cricket_pp1_joint_walkforward(pp_df, upcoming = up1, step_days = 14L, min_train_innings = 20L)
  r2 <- fit_cricket_pp1_joint_walkforward(pp_df, upcoming = up2, step_days = 14L, min_train_innings = 20L)
  expect_true(all(is.finite(r1$pp_jbb_mu_t1)))
  expect_gt(r1$pp_jbb_mu_t1[1], r1$pp_jbb_mu_t1[2]) # Male PP > Female PP
  expect_equal(r1$pp_dr_t, -r2$pp_dr_t, tolerance = 1e-12)
  expect_equal(r1$pp_jbb_mu_t1, r2$pp_jbb_mu_t2, tolerance = 1e-12)
  expect_true(all(r1$as_of_date < r1$match_date))
})
