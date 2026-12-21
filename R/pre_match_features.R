# Pre-Match Feature Engineering
#
# This module provides functions to calculate features for pre-game match prediction.
# All features use only data available BEFORE the match starts.


#' Calculate Pre-Match Features
#'
#' Calculates all pre-match features for a given match. Uses only data
#' available before the match date.
#'
#' @param match_id Character. Match identifier
#' @param conn DBI connection. Database connection
#' @param home_lookups List. Pre-built home lookups from build_home_lookups().
#'   If NULL, builds fresh (expensive for one-off calls).
#'
#' @return Data frame with one row containing all features for the match
#' @keywords internal
calculate_pre_match_features <- function(match_id, conn, home_lookups = NULL) {

  # Get match info (with optional cricinfo title metadata for knockout detection)
  ko_src <- .knockout_title_source_sql(conn, alias = "m")
  title_select <- if (!is.null(ko_src$title_expr)) {
    paste0(", ", ko_src$title_expr, " AS title")
  } else {
    ""
  }
  match_info <- DBI::dbGetQuery(conn, sprintf("
    SELECT m.match_id, m.match_date, m.match_type, m.event_name, m.venue,
           m.team1, m.team2, m.toss_winner, m.toss_decision,
           m.event_match_number, m.event_group, m.team_type, m.gender%s
    FROM cricsheet.matches m
    %s
    WHERE m.match_id = ?
  ", title_select, ko_src$joins), params = list(match_id))

  if (nrow(match_info) == 0) {
    cli::cli_alert_warning("Match {match_id} not found")
    return(NULL)
  }

  match_date <- match_info$match_date
  match_type <- match_info$match_type
  event_name <- match_info$event_name
  venue <- match_info$venue
  team1 <- match_info$team1
  team2 <- match_info$team2
  team_type <- match_info$team_type
  gender <- match_info$gender

  # Detect neutral venue
  format <- normalize_format(match_type)
  team1_id <- make_team_id(team1, gender, format, team_type)
  team2_id <- make_team_id(team2, gender, format, team_type)

  if (is.null(home_lookups)) {
    all_matches <- DBI::dbGetQuery(conn,
      "SELECT team1, team2, venue, team_type, gender, match_type FROM cricsheet.matches")
    home_lookups <- build_home_lookups(all_matches)
  }
  home_result <- detect_home_team(team1, team2, team1_id, team2_id, venue,
                                   team_type, home_lookups$club_home,
                                   home_lookups$venue_country)
  is_neutral_venue <- (home_result == 0L)
  home_side <- as.integer(home_result)

  # Get Team 1 ELOs. team_elo is keyed by the composite id, not the name:
  # passing the name matched nothing and gave every team the default.
  team1_elo_result <- get_team_elo(team1_id, match_date, "result", conn)
  team1_roster <- calculate_team_roster_elo(team1, match_date, conn,
                                             match_type = match_type,
                                             event_name = event_name)

  # Get Team 2 ELOs
  team2_elo_result <- get_team_elo(team2_id, match_date, "result", conn)
  team2_roster <- calculate_team_roster_elo(team2, match_date, conn,
                                             match_type = match_type,
                                             event_name = event_name)

  # Get Team 1 Skill Indices (from format-specific skill table)
  team1_skills <- calculate_team_roster_skill(team1, match_date, conn,
                                               match_type = match_type,
                                               event_name = event_name)

  # Get Team 2 Skill Indices
  team2_skills <- calculate_team_roster_skill(team2, match_date, conn,
                                               match_type = match_type,
                                               event_name = event_name)

  # Get form (last 5 matches)
  team1_form <- calculate_team_form(team1, match_date, n_matches = 5, conn,
                                     match_type = match_type,
                                     event_name = event_name)
  team2_form <- calculate_team_form(team2, match_date, n_matches = 5, conn,
                                     match_type = match_type,
                                     event_name = event_name)

  # Get head-to-head record
  h2h <- calculate_h2h_record(team1, team2, match_date, conn,
                               match_type = match_type,
                               event_name = event_name)

  # Get venue features
  venue_features <- calculate_venue_features(venue, match_type, conn, as_of_date = match_date)

  # Determine if knockout match
  match_title <- if ("title" %in% names(match_info)) match_info$title else NULL
  is_knockout <- detect_knockout_match(match_info$event_match_number,
                                        match_info$event_group,
                                        title = match_title)


  # Toss features
  toss_winner <- match_info$toss_winner
  toss_decision <- match_info$toss_decision
  team1_won_toss <- as.integer(!is.na(toss_winner) && toss_winner == team1)
  toss_elect_bat <- as.integer(!is.na(toss_decision) && tolower(toss_decision) == "bat")

  # Build feature row
  features <- data.frame(
    match_id = match_id,
    match_date = match_date,
    match_type = match_type,
    event_name = event_name %||% NA_character_,
    team1 = team1,
    team2 = team2,

    # Team 1 ELO features
    team1_elo_result = team1_elo_result,
    team1_elo_roster = team1_roster$elo_combined,
    team1_form_last5 = team1_form %||% NA_real_,
    team1_h2h_wins = h2h$team1_wins,
    team1_h2h_total = h2h$total_matches,

    # Team 1 Skill Index features
    team1_bat_scoring_avg = team1_skills$batter_scoring_avg,
    team1_bat_scoring_top5 = team1_skills$batter_scoring_top5,
    team1_bat_survival_avg = team1_skills$batter_survival_avg,
    team1_bowl_economy_avg = team1_skills$bowler_economy_avg,
    team1_bowl_economy_top5 = team1_skills$bowler_economy_top5,
    team1_bowl_strike_avg = team1_skills$bowler_strike_avg,

    # Team 2 ELO features
    team2_elo_result = team2_elo_result,
    team2_elo_roster = team2_roster$elo_combined,
    team2_form_last5 = team2_form %||% NA_real_,
    team2_h2h_wins = h2h$team2_wins,
    team2_h2h_total = h2h$total_matches,

    # Team 2 Skill Index features
    team2_bat_scoring_avg = team2_skills$batter_scoring_avg,
    team2_bat_scoring_top5 = team2_skills$batter_scoring_top5,
    team2_bat_survival_avg = team2_skills$batter_survival_avg,
    team2_bowl_economy_avg = team2_skills$bowler_economy_avg,
    team2_bowl_economy_top5 = team2_skills$bowler_economy_top5,
    team2_bowl_strike_avg = team2_skills$bowler_strike_avg,

    # Venue features
    venue = venue,
    venue_avg_score = venue_features$avg_score,
    venue_chase_success_rate = venue_features$chase_success_rate,
    venue_matches = venue_features$n_matches,

    # Match context
    is_knockout = is_knockout,
    is_neutral_venue = is_neutral_venue,
    home_side = home_side,

    # Toss features
    team1_won_toss = team1_won_toss,
    toss_elect_bat = toss_elect_bat,

    created_at = Sys.time(),

    stringsAsFactors = FALSE
  )

  return(features)
}


#' Calculate Venue Features
#'
#' Calculates venue-specific features for prediction.
#'
#' @param venue Character. Venue name
#' @param match_type Character. Match type for filtering
#' @param conn DBI connection. Database connection
#' @param as_of_date Date. Only consider matches before this date (optional)
#' @param min_matches Integer. Minimum matches required (default 5)
#'
#' @return List with avg_score, chase_success_rate, n_matches
#' @keywords internal
calculate_venue_features <- function(venue, match_type, conn,
                                      as_of_date = NULL,
                                      min_matches = 5) {

  # Default return for venues with insufficient data
  default_result <- list(
    avg_score = NA_real_,
    chase_success_rate = NA_real_,
    n_matches = 0L
  )

  if (is.null(venue) || is.na(venue) || venue == "") {
    return(default_result)
  }

  # Build query
  query <- "
    SELECT
      m.match_id,
      m.outcome_winner,
      m.team1,
      m.team2,
      mi.innings,
      mi.total_runs,
      mi.batting_team
    FROM cricsheet.matches m
    JOIN cricsheet.match_innings mi ON m.match_id = mi.match_id
    WHERE m.venue = ?
      AND LOWER(m.match_type) = LOWER(?)
      AND m.outcome_winner IS NOT NULL
      AND m.outcome_winner != ''
  "
  params <- list(venue, match_type)

  if (!is.null(as_of_date)) {
    # Ensure as_of_date is properly formatted as a date string
    as_of_date <- as.character(as.Date(as_of_date))
    query <- paste0(query, " AND m.match_date < CAST(? AS DATE)")
    params <- c(params, as_of_date)
  }

  result <- DBI::dbGetQuery(conn, query, params = params)

  if (nrow(result) == 0) {
    return(default_result)
  }

  # Get unique matches
  matches <- unique(result[, c("match_id", "outcome_winner", "team1", "team2")])
  n_matches <- nrow(matches)

  if (n_matches < min_matches) {
    return(default_result)
  }

  # Calculate average first innings score
  first_innings <- result[result$innings == 1, ]
  avg_score <- if (nrow(first_innings) > 0) {
    mean(first_innings$total_runs, na.rm = TRUE)
  } else {
    NA_real_
  }

  # Calculate chase success rate
  # For each match, determine who batted second and if they won
  second_innings <- result[result$innings == 2, ]

  if (nrow(second_innings) > 0) {
    second_innings$chaser_won <- second_innings$batting_team == second_innings$outcome_winner
    chase_success_rate <- mean(second_innings$chaser_won, na.rm = TRUE)
  } else {
    chase_success_rate <- NA_real_
  }

  return(list(
    avg_score = avg_score,
    chase_success_rate = chase_success_rate,
    n_matches = as.integer(n_matches)
  ))
}


#' Detect Knockout Match
#'
#' Determines if a match is a knockout/playoff match based on event info and
#' optional pre-match title/stage metadata.
#'
#' @param event_match_number Character or Integer. Match number in event
#' @param event_group Character. Group/stage information
#' @param title Optional Character. Pre-match title (e.g. `cricinfo.matches.title`)
#' @param event_stage Optional Character. Event stage label if available
#'
#' @return Logical. TRUE if knockout match
#' @keywords internal
detect_knockout_match <- function(event_match_number, event_group,
                                  title = NULL, event_stage = NULL) {
  fields <- c(
    as.character(title %||% ""),
    as.character(event_stage %||% ""),
    as.character(event_match_number %||% ""),
    as.character(event_group %||% "")
  )
  any(is_knockout_text(fields))
}


#' Batch Calculate Pre-Match Features
#'
#' Calculates pre-match features for multiple matches efficiently.
#'
#' @param match_ids Character vector. Match identifiers
#' @param conn DBI connection. Database connection
#' @param progress Logical. Show progress bar (default TRUE)
#'
#' @return Data frame with features for all matches
#' @keywords internal
batch_calculate_features <- function(match_ids, conn, progress = TRUE) {

  n_matches <- length(match_ids)

  if (n_matches == 0) {
    return(data.frame())
  }

  # Build home lookups once (avoids rebuilding per match)
  all_matches <- DBI::dbGetQuery(conn, "SELECT team1, team2, venue, team_type, gender, match_type FROM cricsheet.matches")
  home_lookups <- build_home_lookups(all_matches)

  if (progress) {
    cli::cli_progress_bar("Calculating features", total = n_matches)
  }

  results <- vector("list", n_matches)

  for (i in seq_along(match_ids)) {
    results[[i]] <- tryCatch({
      calculate_pre_match_features(match_ids[i], conn, home_lookups = home_lookups)
    }, error = function(e) {
      cli::cli_alert_warning("Error for match {match_ids[i]}: {e$message}")
      NULL
    })

    if (progress) {
      cli::cli_progress_update()
    }
  }

  if (progress) {
    cli::cli_progress_done()
  }

  # Combine results
  results <- results[!sapply(results, is.null)]

  if (length(results) == 0) {
    return(data.frame())
  }

  features_df <- fast_rbind(results)

  return(features_df)
}


#' Store Pre-Match Features
#'
#' Stores calculated features in the database.
#'
#' @param features Data frame. Features to store (from calculate_pre_match_features)
#' @param conn DBI connection. Database connection
#'
#' @return Invisibly returns number of rows inserted
#' @keywords internal
store_pre_match_features <- function(features, conn) {

  if (nrow(features) == 0) {
    return(invisible(0L))
  }

  # Use INSERT OR REPLACE to handle updates
  DBI::dbWriteTable(conn, "pre_match_features", features,
                    append = TRUE, overwrite = FALSE)

  invisible(nrow(features))
}


#' Get Pre-Match Features
#'
#' Retrieves pre-match features from the database.
#'
#' @param match_id Character. Match identifier (optional - if NULL, returns all)
#' @param event_name Character. Filter by event name (optional)
#' @param match_type Character. Filter by match type (optional)
#' @param conn DBI connection. Database connection
#'
#' @return Data frame with features
#' @keywords internal
get_pre_match_features <- function(match_id = NULL, event_name = NULL,
                                    match_type = NULL, conn) {

  # Return empty if table doesn't exist (e.g., temp DuckDB from GHA predictions)
  if (!table_exists(conn, "pre_match_features")) {
    return(data.frame())
  }

  query <- "SELECT * FROM pre_match_features WHERE 1=1"
  params <- list()

  if (!is.null(match_id)) {
    query <- paste0(query, " AND match_id = ?")
    params <- c(params, match_id)
  }

  if (!is.null(event_name)) {
    query <- paste0(query, " AND event_name LIKE ?")
    params <- c(params, paste0("%", event_name, "%"))
  }

  if (!is.null(match_type)) {
    query <- paste0(query, " AND LOWER(match_type) = LOWER(?)")
    params <- c(params, match_type)
  }

  query <- paste0(query, " ORDER BY match_date")

  if (length(params) > 0) {
    DBI::dbGetQuery(conn, query, params = params)
  } else {
    DBI::dbGetQuery(conn, query)
  }
}


#' Prepare Prediction Features
#'
#' Creates derived features from raw pre-match features for model training
#' and prediction. This includes ELO differences, skill index differences,
#' form features, and interaction terms.
#'
#' @param df Data frame with raw pre-match features (from calculate_pre_match_features
#'   or the format-specific prediction_features.rds file)
#'
#' @return Data frame with additional derived feature columns
#' @keywords internal
prepare_prediction_features <- function(df) {
  # calculate_pre_match_features() (the single-match/slow path, used for
  # fixtures not yet in the pre_match_features table) doesn't compute the
  # team/venue per-delivery skill columns that calc_match_features() (the
  # bulk/fast path used to build training data) does. Default them to NA so
  # the mutate() below - and its existing coalesce() calls - can handle
  # either path instead of erroring on a missing column.
  skill_cols <- c("team1_team_runs_skill", "team2_team_runs_skill",
                  "team1_team_wicket_skill", "team2_team_wicket_skill",
                  "venue_run_rate_skill", "venue_wicket_rate_skill",
                  "venue_boundary_rate", "venue_dot_rate")
  # Feature rows built before 2026-10-13 have no home_side (column absent, or
  # NA in rows stored before the migration added it); reproduce the old
  # (either-side-at-home) value for them so they score as before.
  legacy_home <- as.integer(!dplyr::coalesce(as.logical(df$is_neutral_venue), TRUE))
  df$home_side <- if ("home_side" %in% names(df)) {
    dplyr::coalesce(as.integer(df$home_side), legacy_home)
  } else {
    legacy_home
  }
  for (col in setdiff(skill_cols, names(df))) {
    df[[col]] <- NA_real_
  }

  # Format-aware neutral venue defaults (avoid applying T20 defaults to ODI/Test)
  fmt_col <- if ("match_type" %in% names(df)) tolower(as.character(df$match_type)) else
             if ("format" %in% names(df)) tolower(as.character(df$format)) else rep("t20", nrow(df))
  is_odi_row  <- fmt_col %in% c("odi", "odm")
  is_test_row <- fmt_col %in% c("test", "mdm")
  def_avg_score <- ifelse(is_test_row, 340, ifelse(is_odi_row, 265, 160))
  def_hi_thresh <- ifelse(is_test_row, 380, ifelse(is_odi_row, 285, 170))
  def_boundary  <- ifelse(is_test_row, 0.08, ifelse(is_odi_row, 0.10, 0.15))
  def_dot       <- ifelse(is_test_row, 0.65, ifelse(is_odi_row, 0.45, 0.35))

  df %>%
    dplyr::mutate(
      # ELO differences (most important features)
      elo_diff_result = team1_elo_result - team2_elo_result,
      elo_diff_roster = team1_elo_roster - team2_elo_roster,

      # Raw ELO values (scaled to be centered around 0)
      team1_elo_scaled = (team1_elo_result - ELO_START_RATING) / 100,
      team2_elo_scaled = (team2_elo_result - ELO_START_RATING) / 100,
      team1_roster_scaled = (team1_elo_roster - ELO_START_RATING) / 100,
      team2_roster_scaled = (team2_elo_roster - ELO_START_RATING) / 100,

      # Average match quality (higher = stronger teams)
      match_quality = (team1_elo_result + team2_elo_result) / 2 - ELO_START_RATING,

      # Form features
      form_diff = dplyr::coalesce(team1_form_last5, 0.5) - dplyr::coalesce(team2_form_last5, 0.5),
      team1_form = dplyr::coalesce(team1_form_last5, 0.5),
      team2_form = dplyr::coalesce(team2_form_last5, 0.5),

      # H2H advantage (centered at 0)
      h2h_advantage = ifelse(
        team1_h2h_total > 0,
        team1_h2h_wins / team1_h2h_total - 0.5,
        0
      ),
      h2h_matches = pmin(team1_h2h_total, 20) / 20,  # Normalized, capped at 20

      # Skill index differences (team1 - team2)
      # Batting: higher is better for team1
      bat_scoring_diff = team1_bat_scoring_avg - team2_bat_scoring_avg,
      bat_scoring_top5_diff = team1_bat_scoring_top5 - team2_bat_scoring_top5,
      bat_survival_diff = team1_bat_survival_avg - team2_bat_survival_avg,

      # Bowling: lower economy is better, so team2 - team1 (positive = team1 better)
      bowl_economy_diff = team2_bowl_economy_avg - team1_bowl_economy_avg,
      bowl_economy_top5_diff = team2_bowl_economy_top5 - team1_bowl_economy_top5,
      # Strike rate: higher is better for bowler
      bowl_strike_diff = team1_bowl_strike_avg - team2_bowl_strike_avg,

      # Combined skill advantage
      overall_bat_advantage = (bat_scoring_diff + bat_scoring_top5_diff) / 2,
      overall_bowl_advantage = (bowl_economy_diff + bowl_economy_top5_diff) / 2,

      # Team per-delivery skill differences (residual-based: higher = better for team1)
      team_runs_skill_diff = dplyr::coalesce(team1_team_runs_skill, 0) -
                             dplyr::coalesce(team2_team_runs_skill, 0),
      team_wicket_skill_diff = dplyr::coalesce(team1_team_wicket_skill, 0) -
                               dplyr::coalesce(team2_team_wicket_skill, 0),

      # Venue skill features (format-aware defaults)
      venue_run_skill = dplyr::coalesce(venue_run_rate_skill, 0),
      venue_wicket_skill = dplyr::coalesce(venue_wicket_rate_skill, 0),
      venue_boundary = dplyr::coalesce(venue_boundary_rate, def_boundary),
      venue_dot = dplyr::coalesce(venue_dot_rate, def_dot),

      # Toss features
      team1_won_toss = dplyr::coalesce(as.integer(team1_won_toss), 0L),
      toss_elect_bat = dplyr::coalesce(as.integer(toss_elect_bat), 0L),
      # Toss interaction: did toss winner choose to bat?
      toss_chose_bat_first = team1_won_toss * toss_elect_bat,

      # Venue features (format-aware neutral defaults)
      venue_avg_score = dplyr::coalesce(venue_avg_score, def_avg_score),
      venue_chase_success_rate = dplyr::coalesce(venue_chase_success_rate, 0.5),
      venue_high_scoring = as.integer(dplyr::coalesce(venue_avg_score, def_avg_score) > def_hi_thresh),

      # Match context
      is_knockout = as.integer(dplyr::coalesce(is_knockout, FALSE)),
      # Home side: +1 team1 at home, -1 team2 at home, 0 neutral/unknown.
      # Until 2026-10-13 this was !is_neutral_venue, i.e. 1 when EITHER side
      # was at home, so the model could not learn home advantage (team1 won
      # 49.8% of "home" training matches). Kept under the old column name so
      # models trained before and after accept the same inputs.
      team1_is_home = as.integer(dplyr::coalesce(home_side, 0L)),

      # Interaction features
      # Strong team with good form = momentum
      elo_form_interaction = elo_diff_result * form_diff / 100,
      # Toss advantage varies by venue chase rate
      toss_venue_interaction = team1_won_toss * (venue_chase_success_rate - 0.5),
      # Skill advantage in high-scoring venues (centered on format baseline)
      bat_advantage_high_scoring = bat_scoring_diff * (venue_avg_score - def_avg_score) / 20,
      # Combined strength indicator
      total_advantage = (elo_diff_result / 100 + bat_scoring_diff + bowl_economy_diff) / 3
    )
}


#' Get Prediction Feature Columns
#'
#' Returns the list of feature column names used for XGBoost prediction models.
#'
#' @return Character vector of feature column names
#' @keywords internal
get_prediction_feature_cols <- function() {
  c(
    # ELO differences (1 — roster ELO not available, was duplicate of result)
    "elo_diff_result",

    # Raw ELO values (3)
    "team1_elo_scaled", "team2_elo_scaled",
    "match_quality",

    # Form & H2H (5)
    "form_diff", "team1_form", "team2_form",
    "h2h_advantage", "h2h_matches",

    # Player skill index differences (8)
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "overall_bat_advantage", "overall_bowl_advantage",

    # Team per-delivery skill differences (2)
    "team_runs_skill_diff", "team_wicket_skill_diff",

    # Toss (3)
    "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first",

    # Venue historical (3)
    "venue_avg_score", "venue_chase_success_rate", "venue_high_scoring",

    # Venue skill indices (4)
    "venue_run_skill", "venue_wicket_skill",
    "venue_boundary", "venue_dot",

    # Interactions (4)
    "elo_form_interaction", "toss_venue_interaction",
    "bat_advantage_high_scoring", "total_advantage",

    # Match context (2)
    "is_knockout",
    "team1_is_home"
  )
}


# =============================================================================
# Margin Model Helpers (Two-Stage Prediction)
# =============================================================================

#' Get Default Models Path
#'
#' Returns the default path for model files.
#'
#' @return Character string with models directory path
#' @keywords internal
get_default_models_path <- function() {
  data_dir <- find_bouncerdata_dir(create = FALSE)
  file.path(data_dir, "models")
}


#' Load Margin Model
#'
#' Loads a trained XGBoost margin regression model for a given format.
#'
#' @param format Character. Format to load ("t20", "odi", "test")
#' @param model_dir Character. Directory containing models. Default: "../bouncerdata/models"
#'
#' @return XGBoost model object or NULL if not found
#' @keywords internal
load_margin_model <- function(format, model_dir = NULL) {
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    cli::cli_abort("xgboost package required. Install with: install.packages('xgboost')")
  }

  model_name <- paste0(format, "_margin_model")

  # bouncermodels release first (bouncerverse#81 / D-P54) -- this is a bare
  # .ubj model with no companion feature list to keep in sync, unlike the
  # in-match stageN bundles, so it can reuse load_agnostic_model()'s exact
  # release-then-local pattern with no data-shape complication.
  if (is.null(model_dir) && !.prefer_local_models() &&
      requireNamespace("bouncermodels", quietly = TRUE)) {
    model <- tryCatch(
      bouncermodels::load_bouncer_model(model_name, verbose = FALSE),
      error = function(e) NULL
    )
    if (!is.null(model)) {
      cli::cli_alert_success("Loaded margin model for {toupper(format)} from bouncermodels")
      return(model)
    }
  }

  # Default model directory
  if (is.null(model_dir)) {
    model_dir <- get_default_models_path()
  }

  model_path <- file.path(model_dir, get_model_filename("margin", format))

  if (!file.exists(model_path)) {
    cli::cli_alert_warning("Margin model not found at {model_path}")
    return(NULL)
  }

  model <- xgboost::xgb.load(model_path)
  cli::cli_alert_success("Loaded margin model for {toupper(format)} from {.file {model_path}}")
  model
}


#' Get Margin Prediction
#'
#' Generates margin predictions for prepared feature data using the margin model.
#'
#' @param features Data frame with prepared features (from prepare_prediction_features)
#' @param margin_model XGBoost margin model (from load_margin_model)
#'
#' @return Numeric vector of predicted margins (positive = team1 favored)
#' @keywords internal
get_margin_prediction <- function(features, margin_model) {
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    cli::cli_abort("xgboost package required. Install with: install.packages('xgboost')")
  }

  # Get base feature columns (without predicted_margin)
  feature_cols <- get_prediction_feature_cols()

  # Check all required features exist
  missing_cols <- setdiff(feature_cols, names(features))
  if (length(missing_cols) > 0) {
    cli::cli_abort("Missing features: {paste(missing_cols, collapse = ', ')}")
  }

  # Create feature matrix
  X <- as.matrix(features[, feature_cols, drop = FALSE])
  X[is.na(X)] <- 0

  # Generate predictions
  dmat <- xgboost::xgb.DMatrix(data = X)
  predicted_margin <- predict(margin_model, dmat)

  predicted_margin
}


#' Get Prediction Feature Columns (with Margin)
#'
#' Returns feature columns for the two-stage model, including predicted_margin.
#'
#' @param include_margin Logical. Include predicted_margin feature? Default: TRUE
#'
#' @return Character vector of feature column names
#' @keywords internal
get_prediction_feature_cols_full <- function(include_margin = TRUE) {
  base_cols <- get_prediction_feature_cols()


  if (include_margin) {
    c(base_cols, "predicted_margin")
  } else {
    base_cols
  }
}


# =============================================================================
# Fast Feature Calculation Helpers (for bulk processing)
# =============================================================================

#' Get Team ELO (Fast Version)
#'
#' Fast lookup of team ELO from pre-loaded data.table.
#'
#' @param team Character. Team ID (composite format: team_gender_format)
#' @param as_of_date Date. Get ELO as of this date
#' @param team_elo_dt data.table. Pre-loaded team ELO data
#'
#' @return List with elo_result and elo_roster
#' @keywords internal
get_team_elo_fast <- function(team, as_of_date, team_elo_dt) {
  idx <- .rows_with_key(team_elo_dt, "team_id", team)
  idx <- idx[team_elo_dt$match_date[idx] < as_of_date]
  if (length(idx) == 0) {
    return(list(elo_result = ELO_START_RATING, elo_roster = ELO_START_RATING))
  }
  subset_dt <- team_elo_dt[idx, , drop = FALSE]
  best_idx <- which.max(subset_dt$match_date)
  list(
    elo_result = subset_dt$elo_result[best_idx],
    elo_roster = subset_dt$elo_roster_combined[best_idx] %||% ELO_START_RATING
  )
}


#' Get Team Form (Fast Version)
#'
#' Fast calculation of team form from pre-loaded data.table.
#' Uses composite team_id for proper gender/format separation.
#'
#' @param team_id Character. Composite team ID (team_gender_format)
#' @param as_of_date Date. Calculate form as of this date
#' @param matches_dt data.table. Pre-loaded matches data with team1_id, team2_id columns
#' @param n Integer. Number of recent matches to consider (default 5)
#'
#' @return Numeric. Win rate in last n matches (0-1), or NA if no matches
#' @keywords internal
get_team_form_fast <- function(team_id, as_of_date, matches_dt, n = 5) {
  idx <- which(
    (matches_dt$team1_id == team_id | matches_dt$team2_id == team_id) &
      matches_dt$match_date < as_of_date &
      matches_dt$outcome_winner != "" &
      !is.na(matches_dt$outcome_winner)
  )

  if (length(idx) == 0) return(NA_real_)

  subset_dt <- matches_dt[idx, , drop = FALSE]
  ord <- order(subset_dt$match_date, decreasing = TRUE)
  top_n <- ord[1:min(n, length(ord))]

  wins <- sum(subset_dt$outcome_winner_id[top_n] == team_id, na.rm = TRUE)
  wins / length(top_n)
}


#' Get Head-to-Head Record (Fast Version)
#'
#' Fast calculation of H2H record from pre-loaded data.table.
#' Uses composite team_ids for proper gender/format separation.
#'
#' @param team1_id Character. Composite team ID for team 1
#' @param team2_id Character. Composite team ID for team 2
#' @param as_of_date Date. Calculate H2H as of this date
#' @param matches_dt data.table. Pre-loaded matches data
#'
#' @return List with team1_wins and total
#' @keywords internal
get_h2h_fast <- function(team1_id, team2_id, as_of_date, matches_dt) {
  idx <- which(
    ((matches_dt$team1_id == team1_id & matches_dt$team2_id == team2_id) |
       (matches_dt$team1_id == team2_id & matches_dt$team2_id == team1_id)) &
      matches_dt$match_date < as_of_date &
      matches_dt$outcome_winner != "" &
      !is.na(matches_dt$outcome_winner)
  )

  if (length(idx) == 0) {
    return(list(team1_wins = 0L, total = 0L))
  }
  list(
    team1_wins = sum(matches_dt$outcome_winner_id[idx] == team1_id),
    total = length(idx)
  )
}


#' Get Venue Features (Fast Version)
#'
#' Fast calculation of venue features from pre-loaded data.table.
#'
#' @param venue_name Character. Venue name
#' @param as_of_date Date. Calculate features as of this date
#' @param venue_stats_dt data.table. Pre-loaded venue statistics
#' @param min_matches Integer. Minimum matches required (default 5)
#'
#' @return List with avg_score, chase_rate, n_matches
#' @keywords internal
get_venue_features_fast <- function(venue_name, as_of_date, venue_stats_dt, min_matches = 5) {

  idx <- which(venue_stats_dt$venue == venue_name & venue_stats_dt$match_date < as_of_date)

  if (length(idx) == 0) {
    return(list(avg_score = NA_real_, chase_rate = NA_real_, n_matches = 0L))
  }

  n_matches <- length(unique(venue_stats_dt$match_date[idx]))

  if (n_matches < min_matches) {
    return(list(avg_score = NA_real_, chase_rate = NA_real_, n_matches = as.integer(n_matches)))
  }

  # First innings average
  first_idx <- idx[venue_stats_dt$innings[idx] == 1]
  avg_score <- if (length(first_idx) > 0) mean(venue_stats_dt$total_runs[first_idx], na.rm = TRUE) else NA_real_

  # Chase success rate
  second_idx <- idx[venue_stats_dt$innings[idx] == 2]
  if (length(second_idx) > 0) {
    chaser_won <- venue_stats_dt$batting_team[second_idx] == venue_stats_dt$outcome_winner[second_idx]
    chase_rate <- mean(chaser_won, na.rm = TRUE)
  } else {
    chase_rate <- NA_real_
  }

  list(avg_score = avg_score, chase_rate = chase_rate, n_matches = as.integer(n_matches))
}


#' Get Team Skills (Fast Version)
#'
#' Fast calculation of team skill aggregates from pre-loaded data.
#'
#' @param team Character. Team name (not composite ID)
#' @param as_of_date Date. Calculate skills as of this date
#' @param player_participation_dt data.table. Pre-loaded player participation data
#' @param batter_skills data.table. Pre-loaded batter skill indices
#' @param bowler_skills data.table. Pre-loaded bowler skill indices
#' @param n_recent Integer. Number of recent matches to infer roster (default 3)
#' @param gender Character or NULL. Men's and women's sides share names
#'   ("Australia"), so the roster is taken from this gender's matches when
#'   `player_participation_dt` has a `gender` column.
#'
#' @details Skills are taken AS OF `as_of_date`: each player's latest skill row
#'   dated before it, when the skill tables carry a `skill_date` history. Before
#'   2026-10-13 each player's latest skill in the whole database was used, which
#'   leaked results after the match into training features.
#'
#' @return List with batting and bowling skill aggregates
#' @keywords internal
get_team_skills_fast <- function(team, as_of_date, player_participation_dt,
                                  batter_skills, bowler_skills, n_recent = 3,
                                  gender = NULL) {
  # Rows where this team batted or bowled: from the per-team index
  # load_pre_match_inputs() attaches, else a full scan
  team_rows <- attr(player_participation_dt, "team_rows")[[team]]
  if (is.null(attr(player_participation_dt, "team_rows"))) {
    team_rows <- which(player_participation_dt$batting_team == team |
                         player_participation_dt$bowling_team == team)
  }
  team_rows <- as.integer(team_rows)
  keep <- player_participation_dt$match_date[team_rows] < as_of_date
  if (!is.null(gender) && "gender" %in% names(player_participation_dt)) {
    keep <- keep & player_participation_dt$gender[team_rows] %in% gender
  }
  idx <- team_rows[keep]

  if (length(idx) == 0) {
    return(list(
      bat_scoring_avg = 1.25, bat_scoring_top5 = 1.25, bat_survival_avg = 0.975,
      bowl_economy_avg = 1.25, bowl_economy_top5 = 1.25, bowl_strike_avg = 0.025
    ))
  }

  # Get recent matches
  match_ids_subset <- player_participation_dt$match_id[idx]
  match_dates_subset <- player_participation_dt$match_date[idx]
  match_dates <- tapply(match_dates_subset, match_ids_subset, function(x) x[1])
  ord <- order(match_dates, decreasing = TRUE)
  recent_match_ids <- names(match_dates)[ord][1:min(n_recent, length(ord))]

  # Get players from recent matches (all within this team's rows)
  recent_rows <- team_rows[player_participation_dt$match_id[team_rows] %in% recent_match_ids]
  batter_idx <- recent_rows[player_participation_dt$batting_team[recent_rows] == team]
  team_batters <- unique(player_participation_dt$batter_id[batter_idx])

  bowler_idx <- recent_rows[player_participation_dt$bowling_team[recent_rows] == team]
  team_bowlers <- unique(player_participation_dt$bowler_id[bowler_idx])

  # Look up each player's skill as of the match date (latest row before it),
  # then apply the 30-ball experience floor to that row
  asof_rows <- function(sk, players) {
    rows <- .rows_with_key(sk, "player_id", players)
    if (length(rows) == 0 || !"skill_date" %in% names(sk)) return(rows)
    rows <- rows[!is.na(sk$skill_date[rows]) & sk$skill_date[rows] < as_of_date]
    rows <- rows[order(sk$skill_date[rows], decreasing = TRUE)]
    rows[!duplicated(sk$player_id[rows])]
  }
  bat_idx <- asof_rows(batter_skills, team_batters)
  bat_idx <- bat_idx[batter_skills$balls_faced[bat_idx] >= 30]
  bowl_idx <- asof_rows(bowler_skills, team_bowlers)
  bowl_idx <- bowl_idx[bowler_skills$balls_bowled[bowl_idx] >= 30]

  # Aggregate batting
  if (length(bat_idx) > 0) {
    bat_scoring_avg <- mean(batter_skills$scoring_index[bat_idx], na.rm = TRUE)
    bat_survival_avg <- mean(batter_skills$survival_rate[bat_idx], na.rm = TRUE)
    top5_ord <- order(batter_skills$scoring_index[bat_idx], decreasing = TRUE)[1:min(5, length(bat_idx))]
    bat_scoring_top5 <- mean(batter_skills$scoring_index[bat_idx][top5_ord], na.rm = TRUE)
  } else {
    bat_scoring_avg <- 1.25
    bat_scoring_top5 <- 1.25
    bat_survival_avg <- 0.975
  }

  # Aggregate bowling
  if (length(bowl_idx) > 0) {
    bowl_economy_avg <- mean(bowler_skills$economy_index[bowl_idx], na.rm = TRUE)
    bowl_strike_avg <- mean(bowler_skills$strike_rate[bowl_idx], na.rm = TRUE)
    top5_ord <- order(bowler_skills$economy_index[bowl_idx])[1:min(5, length(bowl_idx))]
    bowl_economy_top5 <- mean(bowler_skills$economy_index[bowl_idx][top5_ord], na.rm = TRUE)
  } else {
    bowl_economy_avg <- 1.25
    bowl_economy_top5 <- 1.25
    bowl_strike_avg <- 0.025
  }

  list(
    bat_scoring_avg = bat_scoring_avg,
    bat_scoring_top5 = bat_scoring_top5,
    bat_survival_avg = bat_survival_avg,
    bowl_economy_avg = bowl_economy_avg,
    bowl_economy_top5 = bowl_economy_top5,
    bowl_strike_avg = bowl_strike_avg
  )
}


#' Get Team Per-Delivery Skill (Fast Version)
#'
#' Fast lookup of team per-delivery skill indices from pre-loaded data.
#' These are the residual-based team skills calculated from the agnostic model.
#'
#' @param team Character. Composite team id ([make_team_id()]), the key of
#'   `batting_team_id` since 2026-10-13
#' @param as_of_date Date. Get skills as of this date
#' @param team_skill_dt data.table. Pre-loaded team skill data (e.g., t20_team_skill table)
#'
#' @return List with runs_skill and wicket_skill
#' @keywords internal
get_team_delivery_skill_fast <- function(team, as_of_date, team_skill_dt) {
  # Look for both batting team AND bowling team skills (strictly causal < as_of_date)
  idx_batting <- .rows_with_key(team_skill_dt, "batting_team_id", team)
  idx_batting <- idx_batting[team_skill_dt$match_date[idx_batting] < as_of_date]

  runs_skill <- 0
  wicket_skill <- 0
  if (length(idx_batting) > 0) {
    subset_dt <- team_skill_dt[idx_batting, , drop = FALSE]
    best_idx <- which.max(subset_dt$match_date)
    runs_skill <- subset_dt$batting_team_runs_skill[best_idx] %||% 0
    wicket_skill <- subset_dt$batting_team_wicket_skill[best_idx] %||% 0
  }

  bowl_runs_skill <- 0
  bowl_wicket_skill <- 0
  if ("bowling_team_id" %in% names(team_skill_dt)) {
    idx_bowling <- .rows_with_key(team_skill_dt, "bowling_team_id", team)
    idx_bowling <- idx_bowling[team_skill_dt$match_date[idx_bowling] < as_of_date]
    if (length(idx_bowling) > 0) {
      subset_b <- team_skill_dt[idx_bowling, , drop = FALSE]
      best_b <- which.max(subset_b$match_date)
      bowl_runs_skill <- subset_b$bowling_team_runs_skill[best_b] %||% 0
      bowl_wicket_skill <- subset_b$bowling_team_wicket_skill[best_b] %||% 0
    }
  }

  list(
    runs_skill = runs_skill,
    wicket_skill = wicket_skill,
    bowl_runs_skill = bowl_runs_skill,
    bowl_wicket_skill = bowl_wicket_skill
  )
}


#' Get Venue Skill (Fast Version)
#'
#' Fast lookup of venue skill indices from pre-loaded data.
#' These are the residual-based venue skills calculated from the agnostic model.
#'
#' @param venue_name Character. Venue name (normalized)
#' @param as_of_date Date. Get skills as of this date
#' @param venue_skill_dt data.table. Pre-loaded venue skill data (e.g., t20_venue_skill table)
#'
#' @return List with run_rate_skill, wicket_rate_skill, boundary_rate, dot_rate
#' @keywords internal
get_venue_skill_fast <- function(venue_name, as_of_date, venue_skill_dt) {
  idx <- .rows_with_key(venue_skill_dt, "venue", venue_name)
  idx <- idx[venue_skill_dt$match_date[idx] < as_of_date]

  # Default values: leave boundary_rate/dot_rate as NA so prepare_prediction_features()
  # fills format-aware defaults (Test 0.08/0.65, ODI 0.10/0.45, T20 0.15/0.35)
  if (length(idx) == 0) {
    return(list(
      run_rate_skill = 0,
      wicket_rate_skill = 0,
      boundary_rate = NA_real_,
      dot_rate = NA_real_
    ))
  }

  subset_dt <- venue_skill_dt[idx, , drop = FALSE]
  best_idx <- which.max(subset_dt$match_date)

  list(
    run_rate_skill = subset_dt$venue_run_rate[best_idx] %||% 0,
    wicket_rate_skill = subset_dt$venue_wicket_rate[best_idx] %||% 0,
    boundary_rate = subset_dt$venue_boundary_rate[best_idx] %||% NA_real_,
    dot_rate = subset_dt$venue_dot_rate[best_idx] %||% NA_real_
  )
}


#' Calculate Match Features (Fast Version)
#'
#' Calculates all pre-match features for a single match from pre-loaded data.
#' Used for bulk feature calculation in the prediction pipeline.
#'
#' @param i Integer. Row index in matches_with_outcome
#' @param matches_with_outcome data.table/data.frame. Matches to process
#' @param team_elo_dt data.table. Pre-loaded team ELO data
#' @param batter_skills data.table. Pre-loaded batter skill indices
#' @param bowler_skills data.table. Pre-loaded bowler skill indices
#' @param player_participation_dt data.table. Pre-loaded player participation data
#' @param venue_stats_dt data.table. Pre-loaded venue statistics
#' @param team_skill_dt data.table. Pre-loaded team per-delivery skills (optional)
#' @param venue_skill_dt data.table. Pre-loaded venue skills (optional)
#'
#' @return data.frame with one row of features
#' @keywords internal
calc_match_features <- function(i, matches_with_outcome, team_elo_dt, batter_skills,
                                 bowler_skills, player_participation_dt, venue_stats_dt,
                                 team_skill_dt = NULL, venue_skill_dt = NULL,
                                 home_lookups = NULL) {
  # Extract match data

  match_id <- matches_with_outcome$match_id[i]
  team1 <- matches_with_outcome$team1[i]
  team2 <- matches_with_outcome$team2[i]
  team1_id <- matches_with_outcome$team1_id[i]
  team2_id <- matches_with_outcome$team2_id[i]
  match_date <- matches_with_outcome$match_date[i]
  match_type <- matches_with_outcome$match_type[i]
  event_name <- matches_with_outcome$event_name[i]
  venue <- matches_with_outcome$venue[i]
  toss_winner <- matches_with_outcome$toss_winner[i]
  toss_decision <- matches_with_outcome$toss_decision[i]
  event_match_number <- matches_with_outcome$event_match_number[i]
  event_group <- matches_with_outcome$event_group[i]

  # Team ELOs
  t1_elo <- get_team_elo_fast(team1_id, match_date, team_elo_dt)
  t2_elo <- get_team_elo_fast(team2_id, match_date, team_elo_dt)

  # Form
  t1_form <- get_team_form_fast(team1_id, match_date, matches_with_outcome)
  t2_form <- get_team_form_fast(team2_id, match_date, matches_with_outcome)

  # H2H
  h2h <- get_h2h_fast(team1_id, team2_id, match_date, matches_with_outcome)

  # Skills
  gender <- if ("gender" %in% names(matches_with_outcome)) matches_with_outcome$gender[i] else NULL
  t1_skills <- get_team_skills_fast(team1, match_date, player_participation_dt, batter_skills, bowler_skills, gender = gender)
  t2_skills <- get_team_skills_fast(team2, match_date, player_participation_dt, batter_skills, bowler_skills, gender = gender)

  # Venue
  venue_feat <- get_venue_features_fast(venue, match_date, venue_stats_dt)

  # Team per-delivery skills (if available). Keyed by composite id since
  # 2026-10-13, so a women's side no longer reads the men's side's skill.
  if (!is.null(team_skill_dt) && nrow(team_skill_dt) > 0) {
    t1_team_skill <- get_team_delivery_skill_fast(team1_id, match_date, team_skill_dt)
    t2_team_skill <- get_team_delivery_skill_fast(team2_id, match_date, team_skill_dt)
  } else {
    t1_team_skill <- list(runs_skill = 0, wicket_skill = 0)
    t2_team_skill <- list(runs_skill = 0, wicket_skill = 0)
  }

  # Venue skills (if available); NA boundary/dot lets prepare_prediction_features() apply format-aware defaults
  if (!is.null(venue_skill_dt) && nrow(venue_skill_dt) > 0) {
    venue_skill <- get_venue_skill_fast(venue, match_date, venue_skill_dt)
  } else {
    venue_skill <- list(run_rate_skill = 0, wicket_rate_skill = 0,
                        boundary_rate = NA_real_, dot_rate = NA_real_)
  }

  # Toss
  team1_won_toss <- as.integer(!is.na(toss_winner) && toss_winner == team1)
  toss_elect_bat <- as.integer(!is.na(toss_decision) && tolower(toss_decision) == "bat")

  # Knockout
  match_title <- if ("title" %in% names(matches_with_outcome)) matches_with_outcome$title[i] else NULL
  is_knockout <- detect_knockout_match(event_match_number, event_group, title = match_title)

  # Neutral venue detection
  if (!is.null(home_lookups)) {
    team_type <- matches_with_outcome$team_type[i]
    home_result <- detect_home_team(team1, team2, team1_id, team2_id, venue,
                                     team_type, home_lookups$club_home,
                                     home_lookups$venue_country)
    is_neutral <- (home_result == 0L)
  } else {
    home_result <- 0L
    is_neutral <- FALSE
  }

  data.frame(
    match_id = match_id,
    match_date = match_date,
    match_type = match_type,
    event_name = event_name,
    team1 = team1,
    team2 = team2,
    team1_elo_result = t1_elo$elo_result,
    team1_elo_roster = t1_elo$elo_roster,
    team1_form_last5 = t1_form,
    team1_h2h_wins = h2h$team1_wins,
    team1_h2h_total = h2h$total,
    team1_bat_scoring_avg = t1_skills$bat_scoring_avg,
    team1_bat_scoring_top5 = t1_skills$bat_scoring_top5,
    team1_bat_survival_avg = t1_skills$bat_survival_avg,
    team1_bowl_economy_avg = t1_skills$bowl_economy_avg,
    team1_bowl_economy_top5 = t1_skills$bowl_economy_top5,
    team1_bowl_strike_avg = t1_skills$bowl_strike_avg,
    team2_elo_result = t2_elo$elo_result,
    team2_elo_roster = t2_elo$elo_roster,
    team2_form_last5 = t2_form,
    team2_h2h_wins = h2h$total - h2h$team1_wins,
    team2_h2h_total = h2h$total,
    team2_bat_scoring_avg = t2_skills$bat_scoring_avg,
    team2_bat_scoring_top5 = t2_skills$bat_scoring_top5,
    team2_bat_survival_avg = t2_skills$bat_survival_avg,
    team2_bowl_economy_avg = t2_skills$bowl_economy_avg,
    team2_bowl_economy_top5 = t2_skills$bowl_economy_top5,
    team2_bowl_strike_avg = t2_skills$bowl_strike_avg,
    venue = venue,
    venue_avg_score = venue_feat$avg_score,
    venue_chase_success_rate = venue_feat$chase_rate,
    venue_matches = venue_feat$n_matches,

    # Team per-delivery skills (residual-based)
    team1_team_runs_skill = t1_team_skill$runs_skill,
    team1_team_wicket_skill = t1_team_skill$wicket_skill,
    team2_team_runs_skill = t2_team_skill$runs_skill,
    team2_team_wicket_skill = t2_team_skill$wicket_skill,

    # Venue skills (residual-based + raw EMA)
    venue_run_rate_skill = venue_skill$run_rate_skill,
    venue_wicket_rate_skill = venue_skill$wicket_rate_skill,
    venue_boundary_rate = venue_skill$boundary_rate,
    venue_dot_rate = venue_skill$dot_rate,

    is_knockout = is_knockout,
    is_neutral_venue = is_neutral,
    home_side = as.integer(home_result),
    team1_won_toss = team1_won_toss,
    toss_elect_bat = toss_elect_bat,
    created_at = Sys.time(),
    stringsAsFactors = FALSE
  )
}


#' Row Numbers Matching a Key Value
#'
#' Uses a binary search when `dt` is a data.table keyed on `col` first, else
#' a full scan. Same rows either way, in increasing order.
#'
#' @param dt data.frame or data.table.
#' @param col Character. Column name.
#' @param values Values to match.
#' @return Integer vector of row numbers.
#' @keywords internal
.rows_with_key <- function(dt, col, values) {
  if (data.table::is.data.table(dt) && identical(data.table::key(dt)[1], col)) {
    rows <- dt[list(unique(values)), which = TRUE, nomatch = 0L, on = col]
    return(sort(as.integer(rows)))
  }
  which(dt[[col]] %in% values)
}
