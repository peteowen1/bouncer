# Score Projection Parameter Optimization and Batch Calculation
#
# Functions for optimizing projection parameters and calculating projections
# for all deliveries in the database. These are separate from core projection
# functions because they:
# 1. Require database connections (not pure functions)
# 2. Are run infrequently (initial calibration or periodic updates)
# 3. Have different dependencies (training vs. prediction)
#
# Core projection functions are in score_projection.R.

# ============================================================================
# PARAMETER OPTIMIZATION FUNCTIONS
# ============================================================================

#' Load Training Data for Projection Optimization
#'
#' Loads deliveries with final innings totals for a specific segment.
#'
#' @param conn DBI connection to database.
#' @param format Character. Format: "t20", "odi", "test".
#' @param gender Character. "male" or "female".
#' @param team_type Character. "international" or "club".
#' @param sample_frac Numeric. Fraction of data to sample (for speed).
#' @param seed Integer. Random seed for deterministic subsampling.
#' @param innings_filter Integer vector or NULL. Innings to include. Defaults to
#'   \code{1L} for limited-overs formats (\code{"t20"}, \code{"odi"}) because
#'   2nd-innings chases terminate early once the target is reached, which
#'   systematically biases 1st-innings projections downward (~21 runs in T20)
#'   if pooled during parameter fitting. Defaults to \code{NULL} (all innings)
#'   for Test matches.
#'
#' @return Data frame with columns: current_score, balls_remaining, wickets_remaining,
#'   final_innings_total, match_id, innings.
#' @keywords internal
load_projection_training_data <- function(conn, format, gender, team_type,
                                          sample_frac = 1.0, seed = 42L,
                                          innings_filter = NULL) {

  format_lower <- normalize_format(format)
  gender_lower <- escape_sql_quotes(tolower(gender))

  if (is.null(innings_filter) && format_lower %in% c("t20", "odi")) {
    innings_filter <- 1L
  }
  innings_sql <- if (!is.null(innings_filter)) {
    sprintf("AND d.innings IN (%s)", paste(as.integer(innings_filter), collapse = ", "))
  } else {
    ""
  }

  # Match types lowercase for LOWER() comparison
  match_types <- tolower(get_match_types_for_format(format_lower))

  # Team type filter (handle NULL for club matches)
  if (team_type == "international") {
    team_type_filter <- "m.team_type = 'international'"
  } else {
    team_type_filter <- "(m.team_type IS NULL OR m.team_type != 'international')"
  }

  match_types_sql <- paste0("'", escape_sql_quotes(match_types), "'", collapse = ", ")

  # Get max balls for format using central helper
  max_balls <- get_max_balls(format)

  # Query to get deliveries with final innings totals
  query <- sprintf("
    WITH innings_totals AS (
      SELECT
        match_id,
        innings,
        MAX(total_runs) as final_innings_total
      FROM cricsheet.deliveries
      WHERE LOWER(match_type) IN (%s)
        AND LOWER(gender) = '%s'
      GROUP BY match_id, innings
    )
    SELECT
      d.match_id,
      d.innings,
      d.total_runs as current_score,
      ((d.over * 6) + d.ball) as balls_bowled,
      %d - ((d.over * 6) + d.ball) as balls_remaining,
      (10 - d.wickets_fallen) as wickets_remaining,
      it.final_innings_total
    FROM cricsheet.deliveries d
    JOIN innings_totals it ON d.match_id = it.match_id AND d.innings = it.innings
    JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(d.match_type) IN (%s)
      AND LOWER(d.gender) = '%s'
      AND %s
      %s
      AND it.final_innings_total IS NOT NULL
    ORDER BY d.delivery_id
  ", match_types_sql, gender_lower, max_balls, match_types_sql, gender_lower, team_type_filter, innings_sql)

  data <- DBI::dbGetQuery(conn, query)

  # Deterministic subsample. This was `ORDER BY RANDOM()` in SQL followed by an
  # UNSEEDED sample(), so every run trained on different rows and no two runs
  # of the optimiser were comparable -- a "better" parameter set could be a
  # different sample. Stable order first, then sample under a fixed seed.
  #
  # The order comes from `ORDER BY d.delivery_id` in the query above, because
  # delivery_id is the only UNIQUE key here. An earlier form sorted in R by
  # (match_id, innings, balls_remaining), which does not work: balls_remaining
  # derives from `over * 6 + ball`, and `ball` is the position within the over
  # counting extras (cricsheet_parser.R:370 numbers deliveries with
  # seq_along() inside the per-over loop), so it runs past 6 -- over 0 ball 7
  # and over 1 ball 1 both give balls_bowled 7. Ties left row order to DuckDB,
  # which does not guarantee one, so the seed still reproduced nothing.
  if (sample_frac < 1.0 && nrow(data) > 1000) {
    n_sample <- ceiling(nrow(data) * sample_frac)
    set.seed(seed)
    data <- data[sample(nrow(data), n_sample), ]
  }

  # Ensure valid values
  data$balls_remaining <- pmax(0, data$balls_remaining)
  data$wickets_remaining <- pmax(0, pmin(10, data$wickets_remaining))

  return(data)
}


#' Calculate RMSE for Projection Parameters
#'
#' Objective function for parameter optimization.
#'
#' @param params Numeric vector c(a, b, z, y).
#' @param data Data frame with columns: current_score, balls_remaining,
#'   wickets_remaining, final_innings_total.
#' @param eis Numeric. Expected initial score.
#' @param max_balls Integer. Maximum balls in format.
#'
#' @return Numeric. RMSE.
#' @keywords internal
calculate_projection_rmse <- function(params, data, eis, max_balls) {
  a <- params[1]
  b <- params[2]
  z <- params[3]
  y <- params[4]

  # Calculate projections
  projected <- calculate_projected_scores_vectorized(
    current_score = data$current_score,
    wickets_remaining = data$wickets_remaining,
    balls_remaining = data$balls_remaining,
    expected_initial_score = rep(eis, nrow(data)),
    a = a, b = b, z = z, y = y,
    max_balls = max_balls
  )

  # Calculate RMSE
  errors <- projected - data$final_innings_total
  rmse <- sqrt(mean(errors^2, na.rm = TRUE))

  return(rmse)
}


#' Grid Search for Projection Parameters
#'
#' Searches parameter space for good starting values.
#'
#' @param data Data frame with training data.
#' @param eis Numeric. Expected initial score.
#' @param max_balls Integer. Maximum balls in format.
#' @param grid Named list with parameter ranges (a, b, z, y).
#'
#' @return Named list with best parameters and RMSE.
#' @keywords internal
grid_search_projection_params <- function(data, eis, max_balls, grid = NULL) {

  # Default grid (covers T20 optimal y ~ 0.35-0.55 where wickets carry smaller
  # power than ODI/Test; previous y >= 0.8 floor caused -21 run middle-overs bias)
  if (is.null(grid)) {
    grid <- list(
      a = seq(0.6, 1.1, by = 0.1),
      b = seq(0.05, 0.45, by = 0.1),
      z = seq(0.6, 1.0, by = 0.1),
      y = seq(0.3, 1.1, by = 0.2)
    )
  }

  # Generate all combinations
  combinations <- expand.grid(grid)

  best_rmse <- Inf
  best_params <- NULL

  cli::cli_progress_bar("Grid search", total = nrow(combinations))

  for (i in seq_len(nrow(combinations))) {
    params <- as.numeric(combinations[i, ])

    rmse <- calculate_projection_rmse(params, data, eis, max_balls)

    if (rmse < best_rmse) {
      best_rmse <- rmse
      best_params <- params
    }

    cli::cli_progress_update()
  }

  cli::cli_progress_done()

  list(
    a = best_params[1],
    b = best_params[2],
    z = best_params[3],
    y = best_params[4],
    rmse = best_rmse
  )
}


#' Refine Projection Parameters with Nelder-Mead
#'
#' Fine-tunes parameters using optimization.
#'
#' @param data Data frame with training data.
#' @param eis Numeric. Expected initial score.
#' @param max_balls Integer. Maximum balls in format.
#' @param initial Named list with starting parameters.
#'
#' @return Named list with optimized parameters and RMSE.
#' @keywords internal
refine_projection_params <- function(data, eis, max_balls, initial) {

  # Objective function for optim
  objective <- function(params) {
    # Enforce constraints
    if (any(params <= 0)) return(1e10)
    if (params[1] + params[2] > 2) return(1e10)

    calculate_projection_rmse(params, data, eis, max_balls)
  }

  # Initial values
  start <- c(initial$a, initial$b, initial$z, initial$y)

  # Optimize
  result <- stats::optim(
    par = start,
    fn = objective,
    method = "Nelder-Mead",
    control = list(maxit = 500, trace = 0)
  )

  list(
    a = result$par[1],
    b = result$par[2],
    z = result$par[3],
    y = result$par[4],
    rmse = result$value,
    convergence = result$convergence
  )
}


#' Calculate Actual EIS from Database
#'
#' Computes the actual average first innings score for a segment.
#'
#' @param conn DBI connection.
#' @param format Character. Format: "t20", "odi", "test".
#' @param gender Character. "male" or "female".
#' @param team_type Character. "international" or "club".
#'
#' @return Numeric. Average first innings total.
#' @keywords internal
calculate_actual_eis <- function(conn, format, gender, team_type) {

  gender_lower <- tolower(gender)

  # Match types lowercase for LOWER() comparison
  match_types <- tolower(get_match_types_for_format(format))

  # Team type filter (handle NULL for club matches)
  if (team_type == "international") {
    team_type_filter <- "m.team_type = 'international'"
  } else {
    team_type_filter <- "(m.team_type IS NULL OR m.team_type != 'international')"
  }

  match_types_sql <- paste0("'", escape_sql_quotes(match_types), "'", collapse = ", ")

  query <- sprintf("
    SELECT AVG(mi.total_runs) as avg_score
    FROM cricsheet.match_innings mi
    JOIN cricsheet.matches m ON mi.match_id = m.match_id
    WHERE mi.innings = 1
      AND LOWER(m.match_type) IN (%s)
      AND LOWER(m.gender) = '%s'
      AND %s
      AND mi.total_runs IS NOT NULL
  ", match_types_sql, gender_lower, team_type_filter)

  result <- DBI::dbGetQuery(conn, query)

  if (nrow(result) == 0 || is.na(result$avg_score[1])) {
    # Fall back to default
    return(get_agnostic_expected_score(format, gender, team_type))
  }

  return(result$avg_score[1])
}


#' Optimize Projection Parameters for One Segment
#'
#' Runs full optimization (grid search + refinement) for a single segment.
#'
#' @param conn DBI connection.
#' @param format Character. Format: "t20", "odi", "test".
#' @param gender Character. "male" or "female".
#' @param team_type Character. "international" or "club".
#' @param sample_frac Numeric. Fraction of data to sample.
#' @param validation_split Numeric. Fraction for validation.
#' @param output_dir Character. Directory to save parameters.
#'
#' @return Named list with optimized parameters and metrics, or NULL if insufficient data.
#' @keywords internal
optimize_projection_segment <- function(conn, format, gender, team_type,
                                        sample_frac = 0.5,
                                        validation_split = 0.2,
                                        output_dir = NULL,
                                        seed = 42L) {

  if (is.null(output_dir)) {
    output_dir <- file.path(find_bouncerdata_dir(), "models")
  }

  segment_id <- get_projection_segment_id(format, gender, team_type)

  cli::cli_h2("Optimizing: {segment_id}")

  # Load data
  cli::cli_alert_info("Loading data...")
  data <- tryCatch(
    load_projection_training_data(conn, format, gender, team_type,
                                  sample_frac = sample_frac, seed = seed),
    error = function(e) {
      cli::cli_alert_warning("Error loading data: {e$message}")
      NULL
    }
  )

  if (is.null(data) || nrow(data) < 100) {
    cli::cli_alert_warning("Insufficient data for {segment_id}, skipping...")
    return(NULL)
  }

  cli::cli_alert_success("Loaded {nrow(data)} deliveries")

  # Split train/validation by match, reproducibly. This had NO seed at all and
  # sampled from an unordered vector, so the validation set changed on every
  # run -- meaning a parameter comparison across runs was measuring the split
  # as much as the parameters.
  unique_matches <- sort(unique(data$match_id))
  n_val <- ceiling(length(unique_matches) * validation_split)
  set.seed(seed)
  val_matches <- sample(unique_matches, n_val)

  train_data <- data[!data$match_id %in% val_matches, ]
  val_data <- data[data$match_id %in% val_matches, ]

  cli::cli_alert_info("Train: {nrow(train_data)} rows, Validation: {nrow(val_data)} rows")

  # Calculate actual EIS from data
  eis <- calculate_actual_eis(conn, format, gender, team_type)
  cli::cli_alert_info("Calculated EIS: {round(eis, 1)}")

  # Get max balls using central helper
  max_balls <- get_max_balls(format)

  # Grid search
  cli::cli_alert_info("Running grid search...")
  grid_result <- grid_search_projection_params(train_data, eis, max_balls)
  cli::cli_alert_success("Grid search RMSE: {round(grid_result$rmse, 2)}")

  # Refine with Nelder-Mead
  cli::cli_alert_info("Refining with Nelder-Mead...")
  refined <- refine_projection_params(train_data, eis, max_balls, grid_result)
  cli::cli_alert_success("Refined RMSE: {round(refined$rmse, 2)}")

  # Validate
  val_rmse <- calculate_projection_rmse(
    c(refined$a, refined$b, refined$z, refined$y),
    val_data, eis, max_balls
  )
  cli::cli_alert_info("Validation RMSE: {round(val_rmse, 2)}")

  # Build result
  params <- list(
    a = refined$a,
    b = refined$b,
    z = refined$z,
    y = refined$y,
    eis_agnostic = eis
  )

  # Save parameters
  save_projection_params(
    params,
    format, gender, team_type,
    params_dir = output_dir,
    metrics = list(
      train_rmse = refined$rmse,
      validation_rmse = val_rmse,
      n_innings = length(unique_matches)
    )
  )

  # Return full result
  params$segment_id <- segment_id
  params$format <- format
  params$gender <- gender
  params$team_type <- team_type
  params$train_rmse <- refined$rmse
  params$validation_rmse <- val_rmse
  params$n_innings <- length(unique_matches)

  cli::cli_alert_info("  a={round(refined$a, 3)}, b={round(refined$b, 3)}, z={round(refined$z, 3)}, y={round(refined$y, 3)}")

  return(params)
}


#' Optimize All Projection Segments
#'
#' Runs optimization for all format x gender x team_type combinations.
#'
#' @param db_path Character. Path to database.
#' @param output_dir Character. Directory to save parameters.
#' @param sample_frac Numeric. Fraction of data to sample.
#' @param formats Character vector. Formats to optimize (default: all).
#' @param genders Character vector. Genders to optimize (default: all).
#' @param team_types Character vector. Team types to optimize (default: all).
#'
#' @return Named list of results for each segment.
#' @keywords internal
optimize_all_projection_segments <- function(db_path = NULL,
                                             output_dir = NULL,
                                             sample_frac = 0.5,
                                             formats = c("t20", "odi", "test"),
                                             genders = c("male", "female"),
                                             team_types = c("international", "club")) {

  if (is.null(db_path)) {
    db_path <- get_db_path()
  }
  if (is.null(output_dir)) {
    output_dir <- file.path(find_bouncerdata_dir(), "models")
  }

  # Generate segments
  segments <- expand.grid(
    format = formats,
    gender = genders,
    team_type = team_types,
    stringsAsFactors = FALSE
  )

  # Connect to database
  cli::cli_h1("Score Projection Parameter Optimization")
  cli::cli_alert_info("Connecting to database: {.file {db_path}}")

  check_duckdb_available()
  conn <- DBI::dbConnect(duckdb::duckdb(), dbdir = db_path, read_only = TRUE)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  # Ensure output directory exists
  if (!dir.exists(output_dir)) {
    dir.create(output_dir, recursive = TRUE)
  }

  results <- list()

  for (i in seq_len(nrow(segments))) {
    segment <- segments[i, ]
    segment_id <- get_projection_segment_id(segment$format, segment$gender, segment$team_type)

    result <- optimize_projection_segment(
      conn = conn,
      format = segment$format,
      gender = segment$gender,
      team_type = segment$team_type,
      sample_frac = sample_frac,
      output_dir = output_dir
    )

    if (!is.null(result)) {
      results[[segment_id]] <- result
    }
  }

  # Summary
  cli::cli_h1("Optimization Complete")

  if (length(results) > 0) {
    summary_df <- fast_rbind(lapply(results, function(r) {
      data.frame(
        segment = r$segment_id,
        a = round(r$a, 3),
        b = round(r$b, 3),
        z = round(r$z, 3),
        y = round(r$y, 3),
        eis = round(r$eis_agnostic, 1),
        train_rmse = round(r$train_rmse, 2),
        val_rmse = round(r$validation_rmse, 2)
      )
    }))

    print(summary_df)
  }

  invisible(results)
}


# ============================================================================
# PER-DELIVERY PROJECTION CALCULATION
# ============================================================================

#' Compute Strictly Causal Hierarchical Expected Initial Score (EIS)
#'
#' Estimates match- and innings-specific expected initial score (\code{eis_full})
#' in strict chronological order using expanding exponentially-weighted Empirical
#' Bayes (EB) shrinkage for innings number, venue, batting team, and bowling team,
#' isolated per \code{(gender, team_type)} segment. Zero future data is ever used:
#' each innings prediction uses only completed innings strictly before it.
#'
#' Verified strictly out-of-sample on locked 2025-2026 Men's Test Innings 1-2
#' (n = 142): cuts MAE 126.28 -> 120.25 (-6.03), RMSE 148.44 -> 144.08 (-4.36),
#' r = +0.2194 (paired cluster bootstrap p = 0.0338 vs innings-only baseline);
#' across all 2025-2026 Test + First-Class innings (n = 1,115): MAE 115.38 ->
#' 106.22 (-9.16), RMSE 137.26 -> 130.66 (-6.60), p < 0.0001 vs flat EIS.
#'
#' @param innings_df Data frame with columns \code{match_id}, \code{match_date},
#'   \code{innings}, \code{venue}, \code{batting_team}, \code{bowling_team},
#'   \code{gender}, \code{team_type}, and \code{final_innings_total}.
#' @param format Character. Format: \code{"t20"}, \code{"odi"}, or \code{"test"}.
#' @param default_eis_map Optional named numeric vector keyed by
#'   \code{paste(gender, team_type, sep = "_")} providing cold-start fallback EIS.
#' @param k_ven,k_bat,k_bwl Numeric EB prior strengths for venue, batting team,
#'   and bowling team.
#' @param w_ven,w_bat,w_bwl Numeric shrinkage weights applied to venue, batting,
#'   and bowling EB deviations.
#' @param decay Numeric per-innings global/innings EWMA decay (default 0.99).
#' @param entity_decay Numeric per-appearance entity EWMA decay (default 0.96).
#'
#' @return Data frame with columns \code{match_id}, \code{innings}, and
#'   \code{eis_full}.
#' @keywords internal
compute_causal_hierarchical_eis <- function(innings_df,
                                            format = "test",
                                            default_eis_map = NULL,
                                            k_ven = 12.0,
                                            k_bat = 15.0,
                                            k_bwl = 15.0,
                                            w_ven = 0.65,
                                            w_bat = 0.75,
                                            w_bwl = 0.75,
                                            decay = 0.99,
                                            entity_decay = 0.96) {
  if (is.null(innings_df) || nrow(innings_df) == 0L) {
    return(data.frame(
      match_id = character(0),
      innings = integer(0),
      eis_full = numeric(0),
      stringsAsFactors = FALSE
    ))
  }

  fmt <- normalize_format(format)
  bounds <- switch(
    fmt,
    test = c(150.0, 550.0),
    odi  = c(120.0, 420.0),
    t20  = c(80.0,  260.0),
    c(80.0, 550.0)
  )

  # Enforce strict chronological ordering (date, match_id, innings)
  ord <- order(innings_df$match_date, innings_df$match_id, innings_df$innings)
  df <- innings_df[ord, , drop = FALSE]
  n <- nrow(df)

  eis_out <- numeric(n)
  seg_states <- new.env(hash = TRUE, parent = emptyenv())

  get_seg_state <- function(seg_key) {
    if (!exists(seg_key, envir = seg_states, inherits = FALSE)) {
      st <- new.env(hash = TRUE, parent = emptyenv())
      st$g_s <- 0.0
      st$g_n <- 0.0
      st$i_s <- new.env(hash = TRUE, parent = emptyenv())
      st$i_n <- new.env(hash = TRUE, parent = emptyenv())
      st$v_s <- new.env(hash = TRUE, parent = emptyenv())
      st$v_n <- new.env(hash = TRUE, parent = emptyenv())
      st$b_s <- new.env(hash = TRUE, parent = emptyenv())
      st$b_n <- new.env(hash = TRUE, parent = emptyenv())
      st$w_s <- new.env(hash = TRUE, parent = emptyenv())
      st$w_n <- new.env(hash = TRUE, parent = emptyenv())
      assign(seg_key, st, envir = seg_states)
    }
    get(seg_key, envir = seg_states, inherits = FALSE)
  }

  get_val <- function(env, key) {
    if (nzchar(key) && exists(key, envir = env, inherits = FALSE)) {
      get(key, envir = env, inherits = FALSE)
    } else {
      0.0
    }
  }

  has_balls <- "balls" %in% names(df)
  min_balls_update <- switch(fmt, test = 120L, odi = 60L, t20 = 30L, 30L)

  for (idx in seq_len(n)) {
    g_i <- tolower(as.character(df$gender[idx]))
    tt_i <- tolower(as.character(df$team_type[idx]))
    seg_key <- paste(g_i, tt_i, sep = "_")
    st <- get_seg_state(seg_key)

    fallback <- if (!is.null(default_eis_map) && seg_key %in% names(default_eis_map)) {
      as.numeric(default_eis_map[[seg_key]])
    } else {
      get_agnostic_expected_score(fmt, g_i, tt_i)
    }

    inn_key <- as.character(df$innings[idx])
    ven_key <- as.character(df$venue[idx])
    if (is.na(ven_key)) ven_key <- ""
    bat_key <- as.character(df$batting_team[idx])
    if (is.na(bat_key)) bat_key <- ""
    bwl_key <- as.character(df$bowling_team[idx])
    if (is.na(bwl_key)) bwl_key <- ""

    mu_g <- if (st$g_n >= 10.0) st$g_s / st$g_n else fallback
    in_n <- get_val(st$i_n, inn_key)
    in_s <- get_val(st$i_s, inn_key)
    mu_i <- (in_s + 20.0 * mu_g) / (in_n + 20.0)

    vn <- get_val(st$v_n, ven_key)
    v_eff <- if (vn > 0.0) (get_val(st$v_s, ven_key) - vn * mu_g) / (vn + k_ven) else 0.0
    bn <- get_val(st$b_n, bat_key)
    b_eff <- if (bn > 0.0) (get_val(st$b_s, bat_key) - bn * mu_g) / (bn + k_bat) else 0.0
    wn <- get_val(st$w_n, bwl_key)
    w_eff <- if (wn > 0.0) (get_val(st$w_s, bwl_key) - wn * mu_g) / (wn + k_bwl) else 0.0

    pred <- mu_i + w_ven * v_eff + w_bat * b_eff + w_bwl * w_eff
    eis_out[idx] <- max(bounds[1], min(bounds[2], pred))

    # Post-innings strictly causal update (skip truncated/rain-abandoned innings & chases in LOI)
    tot <- as.numeric(df$final_innings_total[idx])
    ok_balls <- !has_balls || (!is.na(df$balls[idx]) && as.integer(df$balls[idx]) >= min_balls_update)
    ok_inn <- if (fmt %in% c("t20", "odi")) as.integer(df$innings[idx]) == 1L else as.integer(df$innings[idx]) %in% c(1L, 2L)

    if (!is.na(tot) && is.finite(tot) && ok_balls && ok_inn) {
      st$g_s <- decay * st$g_s + tot
      st$g_n <- decay * st$g_n + 1.0
      assign(inn_key, decay * in_s + tot, envir = st$i_s)
      assign(inn_key, decay * in_n + 1.0, envir = st$i_n)
      if (nzchar(ven_key)) {
        assign(ven_key, entity_decay * get_val(st$v_s, ven_key) + tot, envir = st$v_s)
        assign(ven_key, entity_decay * vn + 1.0, envir = st$v_n)
      }
      if (nzchar(bat_key)) {
        assign(bat_key, entity_decay * get_val(st$b_s, bat_key) + tot, envir = st$b_s)
        assign(bat_key, entity_decay * bn + 1.0, envir = st$b_n)
      }
      if (nzchar(bwl_key)) {
        assign(bwl_key, entity_decay * get_val(st$w_s, bwl_key) + tot, envir = st$w_s)
        assign(bwl_key, entity_decay * wn + 1.0, envir = st$w_n)
      }
    }
  }

  data.frame(
    match_id = as.character(df$match_id),
    innings = as.integer(df$innings),
    eis_full = eis_out,
    stringsAsFactors = FALSE
  )
}


#' Calculate Projections for All Deliveries
#'
#' Calculates and stores per-delivery score projections for a format.
#' Both agnostic (format average EIS) and full (team/venue adjusted) projections.
#'
#' @param conn DBI connection to database (write access required).
#' @param format Character. Format: "t20", "odi", or "test".
#' @param batch_size Integer. Number of deliveries to process per batch.
#' @param params_dir Character. Directory with parameter files.
#'
#' @return Invisible NULL.
#' @keywords internal
calculate_all_delivery_projections <- function(conn, format,
                                               batch_size = 50000,
                                               params_dir = NULL) {

  if (is.null(params_dir)) {
    params_dir <- file.path(find_bouncerdata_dir(), "models")
  }

  format_lower <- normalize_format(format)

  # Match types for this format (lowercase for SQL LOWER() comparison)
  match_types <- tolower(get_match_types_for_format(format_lower))
  match_types_sql <- paste0("'", escape_sql_quotes(match_types), "'", collapse = ", ")

  # Get max balls using central helper
  max_balls <- get_max_balls(format)

  # Table name
  table_name <- paste0(format_lower, "_score_projection")

  cli::cli_h2("Calculating {format_lower} projections")

 # Create table if it doesn't exist
  create_table_sql <- sprintf("
    CREATE TABLE IF NOT EXISTS %s (
      delivery_id VARCHAR PRIMARY KEY,
      match_id VARCHAR,
      match_date DATE,
      innings INTEGER,
      batting_team_id VARCHAR,
      current_score INTEGER,
      balls_remaining INTEGER,
      wickets_remaining INTEGER,
      resource_remaining DOUBLE,
      resource_used DOUBLE,
      eis_agnostic DOUBLE,
      eis_full DOUBLE,
      projected_agnostic DOUBLE,
      projected_full DOUBLE,
      final_innings_total INTEGER,
      projection_change_agnostic DOUBLE,
      projection_change_full DOUBLE
    )
  ", table_name)

  DBI::dbExecute(conn, create_table_sql)

  # Count deliveries
  count_query <- sprintf("
    SELECT COUNT(*) as n
    FROM cricsheet.deliveries d
    JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(d.match_type) IN (%s)
  ", match_types_sql)

  total_count <- DBI::dbGetQuery(conn, count_query)$n

  cli::cli_alert_info("Total deliveries to process: {total_count}")

  if (total_count == 0) {
    cli::cli_alert_warning("No deliveries found for {format_lower}")
    return(invisible(NULL))
  }

  # Clear existing projections
  cli::cli_alert_info("Clearing existing projections...")
  DBI::dbExecute(conn, sprintf("DELETE FROM %s", table_name))

  # Pre-load parameters for all segments
  cli::cli_alert_info("Loading optimized parameters...")
  params_cache <- list()
  for (gender in c("male", "female")) {
    for (team_type in c("international", "club")) {
      key <- paste(gender, team_type, sep = "_")
      params_cache[[key]] <- load_projection_params(
        format, gender, team_type, params_dir = params_dir
      )
      cli::cli_alert_success("  {key}: a={round(params_cache[[key]]$a, 3)}, b={round(params_cache[[key]]$b, 3)}, EIS={round(params_cache[[key]]$eis_agnostic, 1)}")
    }
  }

  # Pre-compute strictly causal match-innings hierarchical EIS (venue + batting + bowling + innings EB)
  cli::cli_alert_info("Computing strictly causal hierarchical EIS (venue + team + innings EB)...")
  inn_query <- sprintf("
    SELECT
      d.match_id,
      m.match_date,
      d.innings,
      m.venue,
      MIN(d.batting_team) AS batting_team,
      MIN(d.bowling_team) AS bowling_team,
      LOWER(m.gender) AS gender,
      CASE WHEN m.team_type = 'international' THEN 'international' ELSE 'club' END AS team_type,
      MAX(d.total_runs) AS final_innings_total,
      COUNT(*) AS balls
    FROM cricsheet.deliveries d
    JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(d.match_type) IN (%s)
    GROUP BY d.match_id, m.match_date, d.innings, m.venue, LOWER(m.gender),
             CASE WHEN m.team_type = 'international' THEN 'international' ELSE 'club' END
    ORDER BY m.match_date, d.match_id, d.innings
  ", match_types_sql)
  inn_summary <- DBI::dbGetQuery(conn, inn_query)
  default_eis_map <- vapply(params_cache, function(p) {
    as.numeric(p$eis_agnostic %||% NA_real_)
  }, numeric(1))
  default_eis_map <- default_eis_map[!is.na(default_eis_map)]
  eis_hier_df <- compute_causal_hierarchical_eis(
    innings_df = inn_summary,
    format = format_lower,
    default_eis_map = default_eis_map
  )
  eis_hier_lookup <- stats::setNames(
    eis_hier_df$eis_full,
    paste(eis_hier_df$match_id, eis_hier_df$innings, sep = "_")
  )

  # Process in batches
  n_batches <- ceiling(total_count / batch_size)
  rows_inserted <- 0
  start_time <- Sys.time()

  cli::cli_alert_info("Processing {n_batches} batches of {batch_size} deliveries each")

  for (batch_idx in seq_len(n_batches)) {
    offset <- (batch_idx - 1) * batch_size

    if (batch_idx <= 3 || batch_idx %% 10 == 0) {
      cli::cli_alert("Batch {batch_idx}/{n_batches}: querying rows {offset + 1} to {min(offset + batch_size, total_count)}...")
    }

    # Query batch of deliveries
    query <- sprintf("
      WITH innings_totals AS (
        SELECT
          match_id,
          innings,
          MAX(total_runs) as final_innings_total
        FROM cricsheet.deliveries
        WHERE LOWER(match_type) IN (%s)
        GROUP BY match_id, innings
      )
      SELECT
        d.delivery_id,
        d.match_id,
        m.match_date,
        d.innings,
        d.batting_team as batting_team_id,
        d.total_runs as current_score,
        %d - ((d.over * 6) + d.ball) as balls_remaining,
        (10 - d.wickets_fallen) as wickets_remaining,
        LOWER(m.gender) as gender,
        CASE WHEN m.team_type = 'international' THEN 'international' ELSE 'club' END as team_type,
        it.final_innings_total
      FROM cricsheet.deliveries d
      JOIN cricsheet.matches m ON d.match_id = m.match_id
      JOIN innings_totals it ON d.match_id = it.match_id AND d.innings = it.innings
      WHERE LOWER(d.match_type) IN (%s)
      ORDER BY m.match_date, d.match_id, d.delivery_id
      LIMIT %d OFFSET %d
    ", match_types_sql, max_balls, match_types_sql, batch_size, offset)

    batch_data <- DBI::dbGetQuery(conn, query)

    if (nrow(batch_data) == 0) {
      cli::cli_alert_warning("Batch {batch_idx} returned 0 rows, stopping")
      break
    }

    if (batch_idx <= 3) {
      cli::cli_alert_info("  Got {nrow(batch_data)} rows, calculating projections...")
    }

    # Calculate projections for each segment
    batch_data$projected_agnostic <- NA_real_
    batch_data$projected_full <- NA_real_
    batch_data$eis_agnostic <- NA_real_
    batch_data$eis_full <- NA_real_
    batch_data$resource_remaining <- NA_real_
    batch_data$resource_used <- NA_real_
    batch_inn_keys <- paste(batch_data$match_id, batch_data$innings, sep = "_")
    batch_eis_hier <- unname(eis_hier_lookup[batch_inn_keys])

    for (gender in c("male", "female")) {
      for (team_type in c("international", "club")) {
        key <- paste(gender, team_type, sep = "_")
        params <- params_cache[[key]]

        mask <- batch_data$gender == gender & batch_data$team_type == team_type

        if (sum(mask) > 0) {
          # Get EIS
          eis <- params$eis_agnostic %||%
            get_agnostic_expected_score(format, gender, team_type)

          # Calculate resource remaining
          rr <- calculate_projection_resource(
            wickets_remaining = batch_data$wickets_remaining[mask],
            balls_remaining = batch_data$balls_remaining[mask],
            format = format,
            z = params$z,
            y = params$y
          )

          ru <- pmax(1 - rr, PROJ_MIN_RESOURCE_USED)

          # Calculate agnostic projection
          proj_agnostic <- calculate_projected_scores_vectorized(
            current_score = batch_data$current_score[mask],
            wickets_remaining = batch_data$wickets_remaining[mask],
            balls_remaining = batch_data$balls_remaining[mask],
            expected_initial_score = rep(eis, sum(mask)),
            a = params$a, b = params$b, z = params$z, y = params$y,
            max_balls = max_balls
          )

          batch_data$projected_agnostic[mask] <- proj_agnostic
          batch_data$eis_agnostic[mask] <- eis
          batch_data$resource_remaining[mask] <- rr
          batch_data$resource_used[mask] <- ru

          # Full projection using strictly causal hierarchical EIS (venue + batting + bowling + innings EB)
          eis_full_vec <- batch_eis_hier[mask]
          missing_full <- is.na(eis_full_vec) | !is.finite(eis_full_vec)
          if (any(missing_full)) {
            eis_full_vec[missing_full] <- eis
          }
          proj_full <- calculate_projected_scores_vectorized(
            current_score = batch_data$current_score[mask],
            wickets_remaining = batch_data$wickets_remaining[mask],
            balls_remaining = batch_data$balls_remaining[mask],
            expected_initial_score = eis_full_vec,
            a = params$a, b = params$b, z = params$z, y = params$y,
            max_balls = max_balls
          )
          batch_data$projected_full[mask] <- proj_full
          batch_data$eis_full[mask] <- eis_full_vec
        }
      }
    }

    # Calculate projection changes (requires ordering within innings)
    # Use vectorized dplyr operations instead of nested loops (O(n) vs O(n²))
    batch_data <- batch_data %>%
      dplyr::arrange(match_id, innings, delivery_id) %>%
      dplyr::group_by(match_id, innings) %>%
      dplyr::mutate(
        projection_change_agnostic = c(NA_real_, diff(projected_agnostic)),
        projection_change_full = c(NA_real_, diff(projected_full))
      ) %>%
      dplyr::ungroup()

    # Prepare for insertion
    insert_data <- data.frame(
      delivery_id = batch_data$delivery_id,
      match_id = batch_data$match_id,
      match_date = batch_data$match_date,
      innings = batch_data$innings,
      batting_team_id = batch_data$batting_team_id,
      current_score = batch_data$current_score,
      balls_remaining = batch_data$balls_remaining,
      wickets_remaining = batch_data$wickets_remaining,
      resource_remaining = round(batch_data$resource_remaining, 4),
      resource_used = round(batch_data$resource_used, 4),
      eis_agnostic = round(batch_data$eis_agnostic, 2),
      eis_full = round(batch_data$eis_full, 2),
      projected_agnostic = round(batch_data$projected_agnostic, 2),
      projected_full = round(batch_data$projected_full, 2),
      final_innings_total = batch_data$final_innings_total,
      projection_change_agnostic = round(batch_data$projection_change_agnostic, 3),
      projection_change_full = round(batch_data$projection_change_full, 3)
    )

    # Write to database
    DBI::dbWriteTable(conn, table_name, insert_data, append = TRUE, row.names = FALSE)
    rows_inserted <- rows_inserted + nrow(insert_data)

    if (batch_idx <= 3) {
      cli::cli_alert_success("  Batch {batch_idx} complete: inserted {nrow(insert_data)} rows")
    }

    # Show progress every 10 batches or on last batch
    if (batch_idx %% 10 == 0 || batch_idx == n_batches) {
      elapsed <- as.numeric(difftime(Sys.time(), start_time, units = "mins"))
      rate <- rows_inserted / elapsed
      remaining <- (total_count - rows_inserted) / rate
      cli::cli_alert_info("Progress: {rows_inserted}/{total_count} rows ({round(100 * rows_inserted/total_count, 1)}%) - {round(elapsed, 1)} min elapsed, ~{round(remaining, 1)} min remaining")
    }
  }

  # Get final count
  final_count <- DBI::dbGetQuery(
    conn,
    sprintf("SELECT COUNT(*) as n FROM %s", table_name)
  )$n

  elapsed_total <- as.numeric(difftime(Sys.time(), start_time, units = "mins"))
  cli::cli_alert_success("Stored {final_count} projections in {table_name} ({round(elapsed_total, 1)} minutes)")

  invisible(NULL)
}


#' Calculate Projections for All Formats
#'
#' Convenience function to calculate projections for T20, ODI, and Test formats.
#'
#' @param db_path Character. Path to database.
#' @param formats Character vector. Formats to process.
#' @param batch_size Integer. Deliveries per batch.
#' @param params_dir Character. Directory with parameter files.
#'
#' @return Invisible NULL.
#' @keywords internal
calculate_all_format_projections <- function(db_path = NULL,
                                             formats = c("t20", "odi", "test"),
                                             batch_size = 50000,
                                             params_dir = NULL) {

  if (is.null(db_path)) {
    db_path <- get_db_path()
  }
  if (is.null(params_dir)) {
    params_dir <- file.path(find_bouncerdata_dir(), "models")
  }

  cli::cli_h1("Score Projection Calculation")
  cli::cli_alert_info("Connecting to database: {.file {db_path}}")

  check_duckdb_available()
  conn <- DBI::dbConnect(duckdb::duckdb(), dbdir = db_path, read_only = FALSE)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  for (format in formats) {
    calculate_all_delivery_projections(
      conn = conn,
      format = format,
      batch_size = batch_size,
      params_dir = params_dir
    )
  }

  cli::cli_h1("Projection Calculation Complete")

  invisible(NULL)
}
