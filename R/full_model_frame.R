# Building the full model's training frame.
#
# EXTRACTED 2026-08-20 from data-raw/models/ball-outcome/02_train_full_model.R,
# where it was 218 lines inline inside the per-format loop (bouncerverse#65).
#
# It had to come out because nothing else could reproduce it. The trainer
# compared its fresh logloss against a number read out of a STORED
# agnostic_model_results.rds -- a different run, a different split, an older
# corpus, differing by 186,074 rows in T20 -- and reported a 2.7% gain against
# an established ceiling of ~0.4%. An honest comparison needs both models
# scored on ONE common held-out set, and that needs this frame available to
# something other than the trainer.
#
# Copying the query into a checking script instead would have been the same
# two-declarations-of-one-truth defect that produced #63, where a table name
# was rebuilt at each call site and drifted.


#' Abort When a Skill Join Covered Almost Nothing
#'
#' The full model's skill joins all fill misses with a neutral value, so a join
#' that matches ZERO rows trains the model on a constant and prints a green
#' success line containing "0/N". That is exactly how the 3-way ELO features
#' were inert in every model ever built (bouncerverse#63), and the gate added
#' there was never extended to the player, team and venue joins twenty lines
#' above it. Three of four independent reviewers flagged the asymmetry.
#'
#' @param n Integer. Rows that matched.
#' @param total Integer. Rows in the frame.
#' @param what Character. Which join, for the message.
#' @param min_cov Numeric. Floor below which this aborts.
#' @keywords internal
.assert_skill_coverage <- function(n, total, what, min_cov = 0.5) {
  if (total == 0) cli::cli_abort("{what}: frame is empty, nothing to join against.")
  cov <- n / total
  if (cov < min_cov) {
    cli::cli_abort(c(
      "Only {n}/{total} rows ({round(100*cov, 1)}%) matched a {what}.",
      "x" = "Below {round(100*min_cov)}% these features are mostly the neutral fill and the model is not using them.",
      "i" = "A wrong table name, schema drift or a gender mismatch all look exactly like this."))
  }
  cli::cli_alert_success("{n}/{total} ({round(100*cov, 1)}%) have {what}")
}

#' Abort When a Skill Table Stops Short of the Data
#'
#' `.assert_skill_coverage()` measures coverage over ALL history, so a table
#' that stopped updating months ago still passes: on 2026-10-29 the ODI
#' player, venue and ELO tables ended 2026-08-05, the all-history check read
#' ~96%, and 100% of September-October deliveries trained on the neutral
#' fill. The retrained model lost 5.7% log-loss to the agnostic one on the 48
#' matches neither had seen. This checks the most recent `window_days` of
#' deliveries on their own.
#'
#' @param has_value Logical, one per row: the join found a real value
#'   (measured BEFORE any fill).
#' @param match_date Date (or ISO character), one per row.
#' @param what Character. Which join, for the message.
#' @param window_days Integer. Days back from the newest match.
#' @param min_cov Numeric. Floor for the recent window.
#' @param allow_stale Logical. TRUE warns instead of aborting.
#' @keywords internal
.assert_recent_skill_coverage <- function(has_value, match_date, what,
                                          window_days = 90L, min_cov = 0.5,
                                          allow_stale = FALSE) {
  d <- .as_match_date(match_date)
  if (all(is.na(d))) {
    # Cannot check, so say so loudly rather than pass.
    cli::cli_warn("{what}: no match dates in the frame, so the recent-coverage check could not run.")
    return(invisible(NA_real_))
  }
  if (anyNA(d)) {
    cli::cli_alert_warning("{what}: {sum(is.na(d))} row(s) have no match date and are left out of the recent-coverage check.")
  }
  newest <- max(d, na.rm = TRUE)
  recent <- !is.na(d) & d > newest - window_days
  n_recent <- sum(recent)
  cov <- sum(has_value[recent]) / n_recent
  if (cov < min_cov) {
    # Monthly coverage for the last six months, so the message shows where
    # the table stops rather than one number.
    keep <- !is.na(d) & d > newest - 183L
    month <- format(d[keep], "%Y-%m")
    by_month <- tapply(has_value[keep], month, mean)
    detail <- paste0(names(by_month), " ", round(100 * by_month, 1), "%", collapse = ", ")
    msg <- c(
      "{what}: only {round(100*cov, 1)}% of the {n_recent} deliveries in the last {window_days} days (to {newest}) have a real value.",
      "x" = "The table stops short of the data, so recent deliveries train on the neutral fill.",
      "i" = "By month: {detail}.",
      "i" = "Rebuild the skill tables (pipeline steps 3 and 5b) before training.")
    if (allow_stale) {
      cli::cli_warn(msg)
    } else {
      cli::cli_abort(c(msg, "i" = "Pass {.code allow_stale_skills = TRUE} to build the frame anyway."))
    }
  } else {
    cli::cli_alert_success("{what}: {round(100*cov, 1)}% of the last {window_days} days' {n_recent} deliveries have a real value")
  }
  invisible(cov)
}

#' Build the Full Outcome Model's Training Frame
#'
#' Context features from cricsheet, then player/team/venue skills, then the
#' 3-way ELO features. This is the frame the full model trains on and the
#' frame any comparison against it must use.
#'
#' @param conn A DBI connection.
#' @param format Character. `"t20"`, `"odi"` or `"test"`.
#' @param match_limit Integer or NULL. Cap the number of matches, for testing.
#' @param include_elo Logical. Join the 3-way ELO features. When FALSE the
#'   three ELO columns are present and zeroed, matching the trainer's
#'   INCLUDE_ELO_FEATURES = FALSE path.
#' @param allow_stale_skills Logical. When FALSE (the default) the build
#'   aborts if a skill table covers under half of the most recent 90 days of
#'   deliveries. TRUE downgrades that to a warning, for diagnostic scripts
#'   that need to look at a stale frame.
#'
#' @return A data frame of one row per delivery.
#
# NOTE ON dplyr:: QUALIFICATION. This block ran inside a script that had done
# library(dplyr). Inside the package namespace it has not, so bare left_join()
# and coalesce() are not found -- and the tryCatch around the ELO join turned
# that into "ELO features unavailable" and ZEROED the three ELO columns. That
# is the identical silent zero-fill this whole ticket exists to remove, so the
# extraction reintroduced it for exactly one test run. Every dplyr verb here is
# qualified.
#' @keywords internal
build_full_model_frame <- function(conn, format, match_limit = NULL,
                                   include_elo = TRUE,
                                   allow_stale_skills = FALSE) {

  format <- match.arg(tolower(format), c("t20", "odi", "test"))
  MATCH_LIMIT <- match_limit
  INCLUDE_ELO_FEATURES <- include_elo

  # Format filter and over cap, previously set by the trainer's loop.
  if (format == "t20") {
    format_filter <- "LOWER(match_type) IN ('t20', 'it20')"
    max_overs <- 20
  } else if (format == "odi") {
    format_filter <- "LOWER(match_type) IN ('odi', 'odm')"
    max_overs <- 50
  } else {
    format_filter <- "LOWER(match_type) IN ('test', 'mdm')"
    max_overs <- NULL
  }

  ko_src <- .knockout_title_source_sql(conn, alias = "m")

  # Build SQL query with context features
  query <- sprintf("
    WITH %s,
    match_context AS (
      SELECT DISTINCT
        m.match_id,
        m.match_date,
        %s
      FROM cricsheet.matches m
      %s
    )
    SELECT
      cs.delivery_id,
      cs.match_id,
      cs.match_type,
      cs.innings,
      cs.over,
      cs.ball,
      cs.over_ball,
      cs.venue,
      cs.gender,
      cs.batter_id,
      cs.bowler_id,
      cs.batting_team,
      cs.bowling_team,
      cs.runs_batter,
      cs.is_wicket,
      -- FIX: wickets_fallen in Cricsheet is AFTER the delivery, so subtract is_wicket
      -- to get the count BEFORE this delivery (prevents data leakage)
      (cs.wickets_fallen - CAST(cs.is_wicket AS INT)) AS wickets_fallen,
      (cs.batting_score - cs.bowling_score) AS runs_difference,
      COALESCE(mc.is_knockout, 0) AS is_knockout,
      COALESCE(mc.event_tier, 3) AS event_tier,
      -- Not a model feature (the trainer selects features by name). Carried
      -- for the date-ordered split and the stale-tail coverage check.
      mc.match_date,
      cs.wides,
      cs.is_free_hit
    FROM cumulative_scores cs
    LEFT JOIN match_context mc ON cs.match_id = mc.match_id
    WHERE cs.runs_batter NOT IN (5)
      AND cs.runs_batter <= 6
    %s
  ", .innings_score_ctes_sql(format_filter, format_filter),
     .match_context_cases_sql(alias = "m", title_expr = ko_src$title_expr, include_event_group = TRUE),
     ko_src$joins,
     if (!is.null(MATCH_LIMIT)) sprintf("LIMIT %d", MATCH_LIMIT * 1000) else "")

  # Execute query
  cli::cli_h3("Loading data")
  cli::cli_alert_info("Executing query...")
  model_data <- DBI::dbGetQuery(conn, query)

  if (nrow(model_data) == 0) {
    # This was `next` when the block lived inside the trainer's per-format
    # loop. next() does not cross a function boundary in R, so calling this on
    # an empty format threw "no loop for break/next" -- a crash unrelated to
    # the actual problem, in the one place the code claims to handle it
    # gracefully. An empty frame is what the caller can act on.
    cli::cli_alert_warning("No data found for {format} format")
    return(model_data)
  }

  cli::cli_alert_success("Loaded {.val {nrow(model_data)}} deliveries")

  # Join Skill Indices ----
  cli::cli_h3("Joining skill indices")

  # Player skills
  cli::cli_alert_info("Adding player skills...")
  # Measure coverage BEFORE the fill, then fill -- in ONE pass.
  #
  # This ran as add_skill_features(fill_missing = TRUE) followed by
  # sum(!is.na(batter_scoring_index)), but the fill had already coalesced every
  # NA to a start value, so the count was structurally 100% and the gate below
  # COULD NEVER FIRE. The team and venue checks happen to work only because
  # they additionally test `!= 0`.
  #
  # That is the vacuous-guard defect this file's header describes, sitting
  # inside the guard written against it. Found by an agent writing tests for
  # this function, not by anything failing.
  #
  # add_skill_features() cannot be called twice -- the second call coalesces
  # columns the first already created -- so the join runs unfilled, coverage is
  # measured, and the fill is applied by the same function afterwards.
  model_data <- add_skill_features(model_data, format = format, conn = conn,
                                   fill_missing = FALSE)
  n_player <- sum(!is.na(model_data$batter_scoring_index))
  .assert_skill_coverage(n_player, nrow(model_data), "player skills")
  .assert_recent_skill_coverage(!is.na(model_data$batter_scoring_index) &
                                  !is.na(model_data$bowler_economy_index),
                                model_data$match_date, "player skills",
                                allow_stale = allow_stale_skills)
  # Fill now, using the same start values add_skill_features() would apply.
  .sv <- get_skill_start_values(format)
  model_data <- model_data %>%
    dplyr::mutate(
      batter_scoring_index = dplyr::coalesce(batter_scoring_index, .sv$scoring_index),
      batter_survival_rate = dplyr::coalesce(batter_survival_rate, .sv$survival_rate),
      bowler_economy_index = dplyr::coalesce(bowler_economy_index, .sv$economy_index),
      bowler_strike_rate   = dplyr::coalesce(bowler_strike_rate, .sv$strike_rate),
      batter_balls_faced   = dplyr::coalesce(batter_balls_faced, 0L),
      bowler_balls_bowled  = dplyr::coalesce(bowler_balls_bowled, 0L)
    )

  # Team skills
  #
  # The coverage abort below used to sit INSIDE this tryCatch, so it caught its
  # own abort and downgraded a zero-coverage join to a warning-and-neutral-fill
  # -- reintroducing #63's failure shape in the code written to guard against
  # it. The tryCatch now wraps only the join call itself (a genuine query/table
  # error), and coverage is asserted unconditionally afterwards so it cannot be
  # caught by the fallback it is meant to prevent.
  cli::cli_alert_info("Adding team skills...")
  model_data <- tryCatch({
    join_team_skill_indices(model_data, format = format, conn = conn)
  }, error = function(e) {
    cli::cli_alert_warning("Team skills join failed: {e$message}")
    model_data %>%
      dplyr::mutate(
        batting_team_runs_skill = NA_real_,
        batting_team_wicket_skill = NA_real_,
        bowling_team_runs_skill = NA_real_,
        bowling_team_wicket_skill = NA_real_
      )
  })
  n_team <- sum(!is.na(model_data$batting_team_runs_skill))
  .assert_skill_coverage(n_team, nrow(model_data), "team skills")
  .assert_recent_skill_coverage(!is.na(model_data$batting_team_runs_skill),
                                model_data$match_date, "team skills",
                                allow_stale = allow_stale_skills)
  # Fill missing with 0 (neutral for residual-based)
  model_data <- model_data %>%
    dplyr::mutate(
      batting_team_runs_skill = dplyr::coalesce(batting_team_runs_skill, 0),
      batting_team_wicket_skill = dplyr::coalesce(batting_team_wicket_skill, 0),
      bowling_team_runs_skill = dplyr::coalesce(bowling_team_runs_skill, 0),
      bowling_team_wicket_skill = dplyr::coalesce(bowling_team_wicket_skill, 0)
    )

  # Venue skills
  cli::cli_alert_info("Adding venue skills...")
  model_data <- tryCatch({
    join_venue_skill_indices(model_data, format = format, conn = conn)
  }, error = function(e) {
    cli::cli_alert_warning("Venue skills join failed: {e$message}")
    model_data %>%
      dplyr::mutate(
        venue_run_rate = NA_real_,
        venue_wicket_rate = NA_real_,
        venue_boundary_rate = NA_real_,
        venue_dot_rate = NA_real_
      )
  })
  n_venue <- sum(!is.na(model_data$venue_run_rate))
  .assert_skill_coverage(n_venue, nrow(model_data), "venue skills")
  .assert_recent_skill_coverage(!is.na(model_data$venue_run_rate),
                                model_data$match_date, "venue skills",
                                allow_stale = allow_stale_skills)
  # Fill missing with neutral values
  # For residual-based (run_rate, wicket_rate): 0
  # For raw EMA (boundary_rate, dot_rate): use format defaults
  start_vals <- get_venue_start_values(format)
  model_data <- model_data %>%
    dplyr::mutate(
      venue_run_rate = dplyr::coalesce(venue_run_rate, 0),
      venue_wicket_rate = dplyr::coalesce(venue_wicket_rate, 0),
      venue_boundary_rate = dplyr::coalesce(venue_boundary_rate, start_vals$boundary_rate),
      venue_dot_rate = dplyr::coalesce(venue_dot_rate, start_vals$dot_rate)
    )

  # 3-Way ELO features (optional, default to neutral if unavailable)
  has_elo_features <- FALSE
  if (!INCLUDE_ELO_FEATURES) {
    model_data <- model_data %>%
      dplyr::mutate(elo_run_diff = 0, elo_wicket_diff = 0, elo_venue_run = 0)
  } else if (INCLUDE_ELO_FEATURES) {
    cli::cli_alert_info("Adding 3-way ELO features...")
    # The frame is mixed-gender (gender_male is itself a feature), and the ELO
    # tables are per gender AND format. Building the name as
    # paste0(format, "_3way_elo") hit an empty legacy table in T20 and a stale
    # women's-only one in ODI/Test, so every ELO feature coalesced to neutral
    # for every row while the step reported success (bouncerverse#63).
    elo_query <- three_way_elo_query(format, c(
      "delivery_id",
      "batter_run_elo_before AS batter_run_elo",
      "bowler_run_elo_before AS bowler_run_elo",
      "batter_wicket_elo_before AS batter_wicket_elo",
      "bowler_wicket_elo_before AS bowler_wicket_elo",
      "venue_session_run_elo_before AS venue_session_run_elo",
      "venue_perm_run_elo_before AS venue_perm_run_elo"), conn)
    if (is.null(elo_query)) {
      # No table for this format -- a deliberate, known skip, not a coverage
      # failure, so this branch alone still neutral-fills without aborting.
      cli::cli_alert_warning(
        "No 3-way ELO table for {.val {format}}, skipping ELO features")
      model_data <- model_data %>%
        dplyr::mutate(elo_run_diff = 0, elo_wicket_diff = 0, elo_venue_run = 0)
    } else {
      # The coverage abort below used to sit INSIDE this tryCatch, so it caught
      # its own abort and downgraded a zero-coverage join to a warning -- the
      # exact #63 failure shape ("0/N have ELO features" logged as success)
      # this guard exists to catch. tryCatch now wraps only the query/join
      # itself; coverage is asserted unconditionally afterwards.
      elo_data <- tryCatch({
        DBI::dbGetQuery(conn, elo_query)
      }, error = function(e) {
        cli::cli_alert_warning("ELO query failed: {e$message}")
        empty_elo <- model_data["delivery_id"]
        empty_elo[c("batter_run_elo", "bowler_run_elo", "batter_wicket_elo",
                    "bowler_wicket_elo", "venue_session_run_elo", "venue_perm_run_elo")] <- NA_real_
        empty_elo
      })

      # Fast chmatch lookup avoids multi-million-row dplyr::left_join full-frame copy
      elo_idx <- data.table::chmatch(
        as.character(model_data$delivery_id),
        as.character(elo_data$delivery_id)
      )
      elo_cols <- c("batter_run_elo", "bowler_run_elo",
                    "batter_wicket_elo", "bowler_wicket_elo",
                    "venue_session_run_elo", "venue_perm_run_elo")
      for (ec in elo_cols) {
        model_data[[ec]] <- elo_data[[ec]][elo_idx]
      }
      model_data$elo_run_diff <- dplyr::coalesce(model_data$batter_run_elo, 1400) -
        dplyr::coalesce(model_data$bowler_run_elo, 1400)
      model_data$elo_wicket_diff <- dplyr::coalesce(model_data$batter_wicket_elo, 1400) -
        dplyr::coalesce(model_data$bowler_wicket_elo, 1400)
      model_data$elo_venue_run <- dplyr::coalesce(model_data$venue_session_run_elo, 1400) +
        dplyr::coalesce(model_data$venue_perm_run_elo, 1400) - 2800

      n_elo <- sum(!is.na(model_data$batter_run_elo))
      cov <- n_elo / nrow(model_data)
      # A zero-coverage join used to print as a success line with "0/N" in it.
      # Neutral features for every row is a missing join, not a trained model.
      if (cov < 0.5) {
        cli::cli_abort(c(
          "Only {n_elo}/{nrow(model_data)} rows ({round(100*cov, 1)}%) matched a 3-way ELO.",
          "x" = "Below 50% the ELO features are mostly neutral and the model is not using them.",
          "i" = "Read from: {.val {three_way_elo_tables(format, conn)}}.",
          "i" = "Set INCLUDE_ELO_FEATURES <- FALSE to train without them deliberately."))
      }
      cli::cli_alert_success("{n_elo}/{nrow(model_data)} ({round(100*cov, 1)}%) have ELO features")
      .assert_recent_skill_coverage(!is.na(model_data$batter_run_elo),
                                    model_data$match_date, "3-way ELO",
                                    allow_stale = allow_stale_skills)
      has_elo_features <- TRUE
    }
  }

  model_data
}


#' The Ball Outcome Class Used by the Outcome Models
#'
#' Wicket, dot, 1, 2, 3, 4, 6, wide as classes 0-7 (`OUTCOME_CATEGORIES`
#' order, `R/constants.R`). Anything else (5s, 7s, and any row missing its
#' inputs) is `NA` and is dropped by the trainer.
#'
#' Declared once because it was inline in `02_train_full_model.R`'s mutate,
#' and any comparison against those models has to reproduce the label exactly.
#' A checker that rebuilds the mapping by hand is one edit away from scoring
#' against a different target and reporting the difference as a model result
#' (bouncerverse#65).
#'
#' Wicket is checked first (a wicket on a wide -- stumped/run-out/hit-wicket
#' only -- still categorizes as wicket, not wide), then wide, then run count
#' -- matching `01_train_agnostic_model.R`'s `case_when()` priority exactly
#' (#81/D-P50 stage 5). Before this, `wides` was not passed in at all: a wide
#' delivery (`runs_batter` always 0, since a batter cannot play a genuine
#' shot at a ball called wide) fell through to the `runs_batter == 0` branch
#' and was silently trained as a dot ball -- the population mismatch
#' documented in the plan's §(d).
#'
#' @param runs_batter Integer vector. Runs off the bat.
#' @param is_wicket Logical or integer vector.
#' @param wides Integer vector, or `NULL`/`0` (recycled) if unavailable.
#'   Positive/non-missing means the delivery was called wide.
#' @return Integer vector of class labels, `NA` where undefined.
#' @keywords internal
ball_outcome_class <- function(runs_batter, is_wicket, wides = 0L) {
  # Same type-guard shape as compute_is_free_hit()'s wides/noballs check
  # (R/cricsheet_parser.R) -- as.integer() on a non-numeric/non-logical
  # value (e.g. a character or factor column) can silently return NA or,
  # for a factor, silently wrong level codes, with no warning either way.
  if (!is.numeric(wides) && !is.logical(wides)) {
    cli::cli_abort("{.arg wides} must be numeric or logical, got {.cls {class(wides)[1]}}.")
  }
  if (!length(wides) %in% c(1L, length(runs_batter))) {
    cli::cli_abort(
      "{.arg wides} has length {length(wides)}, but must be length 1 or match {.arg runs_batter}'s length {length(runs_batter)}.")
  }
  is_wide <- data.table::fcoalesce(as.integer(wides), 0L) > 0L
  is_wide <- rep_len(is_wide, length(runs_batter))
  data.table::fcase(
    as.logical(is_wicket), 0L,
    is_wide, 7L,
    runs_batter == 0, 1L,
    runs_batter == 1, 2L,
    runs_batter == 2, 3L,
    runs_batter == 3, 4L,
    runs_batter == 4, 5L,
    runs_batter == 6, 6L,
    default = NA_integer_
  )
}
