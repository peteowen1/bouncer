# Team Correlation Functions for ELO Propagation
#
# Calculates correlations between teams based on:
# - Shared opponents (who they play against)
# - Same events (tournaments they participate in)
# - Direct matches (head-to-head encounters)
#
# Used to propagate ELO adjustments to correlated teams when
# cross-league matches reveal information about team strength.

# ============================================================================
# CORRELATION CONSTANTS
# ============================================================================

#' @keywords internal
CORRELATION_W_OPPONENTS <- 0.5  # Weight for shared opponents
CORRELATION_W_EVENTS <- 0.3     # Weight for same events
CORRELATION_W_DIRECT <- 0.2     # Weight for direct matches
CORRELATION_THRESHOLD <- 0.1    # Min correlation to propagate
PROPAGATION_FACTOR <- 0.2       # How much ELO change propagates

# ============================================================================
# VECTORIZED CORRELATION MATRIX (for post-processing)
# ============================================================================

#' Build Full Correlation Matrix
#'
#' Efficiently builds a sparse correlation matrix for all teams at once.
#' Uses vectorized operations where possible.
#'
#' @param all_team_ids Vector of all team IDs
#' @param team_opponents List of opponent history
#' @param team_events List of event history
#' @param team_matchups List of matchup counts
#' @param threshold Minimum correlation to include (default 0.1)
#' @param w_opponents Weight for shared opponents
#' @param w_events Weight for same events
#' @param w_direct Weight for direct matches
#' @return Sparse matrix (list of lists) with correlations > threshold
#' @keywords internal
build_correlation_matrix <- function(all_team_ids,
                                      team_opponents,
                                      team_events,
                                      team_matchups,
                                      threshold = CORRELATION_THRESHOLD,
                                      w_opponents = CORRELATION_W_OPPONENTS,
                                      w_events = CORRELATION_W_EVENTS,
                                      w_direct = CORRELATION_W_DIRECT) {

  n_teams <- length(all_team_ids)
  cli::cli_alert_info("Building correlation matrix for {n_teams} teams...")

  # Pre-compute unique sets for each team (once)
  team_opp_sets <- lapply(all_team_ids, function(t) {
    unique(team_opponents[[t]] %||% character(0))
  })
  names(team_opp_sets) <- all_team_ids

  team_evt_sets <- lapply(all_team_ids, function(t) {
    unique(team_events[[t]] %||% character(0))
  })
  names(team_evt_sets) <- all_team_ids

  # Pre-compute total matches per team
  team_total_matches <- vapply(all_team_ids, function(t) {
    sum(unlist(team_matchups[[t]] %||% list()), na.rm = TRUE)
  }, numeric(1))
  names(team_total_matches) <- all_team_ids

  # Build sparse correlation matrix (only store > threshold)
  correlation_matrix <- list()

  cli::cli_progress_bar("Calculating correlations", total = n_teams)

  for (i in seq_len(n_teams)) {
    team_a <- all_team_ids[i]
    opp_a <- team_opp_sets[[team_a]]
    evt_a <- team_evt_sets[[team_a]]
    matchups_a <- team_matchups[[team_a]] %||% list()
    total_a <- team_total_matches[team_a]

    correlations <- list()

    for (j in seq_len(n_teams)) {
      if (i == j) next

      team_b <- all_team_ids[j]
      opp_b <- team_opp_sets[[team_b]]
      evt_b <- team_evt_sets[[team_b]]

      # Shared opponents (Jaccard)
      opp_intersect <- length(intersect(opp_a, opp_b))
      opp_union <- length(union(opp_a, opp_b))
      jaccard_opp <- if (opp_union > 0) opp_intersect / opp_union else 0

      # Same events (Jaccard)
      evt_intersect <- length(intersect(evt_a, evt_b))
      evt_union <- length(union(evt_a, evt_b))
      jaccard_evt <- if (evt_union > 0) evt_intersect / evt_union else 0

      # Direct matches
      matchups_b <- team_matchups[[team_b]] %||% list()
      direct_ab <- matchups_a[[team_b]] %||% 0
      direct_ba <- matchups_b[[team_a]] %||% 0
      total_b <- team_total_matches[team_b]
      max_matches <- max(total_a, total_b, 1)
      direct_prop <- (direct_ab + direct_ba) / max_matches

      # Weighted sum
      corr <- w_opponents * jaccard_opp +
              w_events * jaccard_evt +
              w_direct * direct_prop

      if (corr > threshold) {
        correlations[[team_b]] <- corr
      }
    }

    if (length(correlations) > 0) {
      correlation_matrix[[team_a]] <- correlations
    }

    cli::cli_progress_update(id = NULL)
  }

  cli::cli_progress_done()
  cli::cli_alert_success("Built correlation matrix with {sum(sapply(correlation_matrix, length))} non-zero entries")

  correlation_matrix
}

#' Apply Post-Processing Propagation
#'
#' Applies ELO propagation as a post-processing step using pre-computed
#' correlation matrix. This is much faster than per-match propagation.
#'
#' @param team_elos Named vector of current team ELOs
#' @param match_results Data frame with winner_id, loser_id, delta columns
#' @param correlation_matrix Pre-computed sparse correlation matrix
#' @param propagation_factor How much of delta to propagate (default 0.15)
#' @return Updated team_elos named vector
#' @keywords internal
apply_propagation_post <- function(team_elos,
                                    match_results,
                                    correlation_matrix,
                                    propagation_factor = PROPAGATION_FACTOR) {

  if (nrow(match_results) == 0 || propagation_factor == 0) {
    return(team_elos)
  }

  cli::cli_alert_info("Applying propagation to {nrow(match_results)} match results...")

  # Aggregate deltas per loser and winner
  loser_deltas <- list()
  winner_deltas <- list()

  for (i in seq_len(nrow(match_results))) {
    winner <- match_results$winner_id[i]
    loser <- match_results$loser_id[i]
    delta <- match_results$delta[i]

    loser_deltas[[loser]] <- (loser_deltas[[loser]] %||% 0) + delta
    winner_deltas[[winner]] <- (winner_deltas[[winner]] %||% 0) + delta
  }

  # Apply propagation from correlation matrix
  adjustment_count <- 0

  for (team in names(team_elos)) {
    if (team %in% names(correlation_matrix)) {
      correlates <- correlation_matrix[[team]]

      for (corr_team in names(correlates)) {
        corr <- correlates[[corr_team]]

        # If team lost, correlated teams go down
        if (team %in% names(loser_deltas)) {
          adj <- loser_deltas[[team]] * corr * propagation_factor
          if (corr_team %in% names(team_elos)) {
            team_elos[corr_team] <- team_elos[corr_team] - adj
            adjustment_count <- adjustment_count + 1
          }
        }

        # If team won, correlated teams go up
        if (team %in% names(winner_deltas)) {
          adj <- winner_deltas[[team]] * corr * propagation_factor
          if (corr_team %in% names(team_elos)) {
            team_elos[corr_team] <- team_elos[corr_team] + adj
            adjustment_count <- adjustment_count + 1
          }
        }
      }
    }
  }

  cli::cli_alert_success("Applied {adjustment_count} ELO adjustments via propagation")
  team_elos
}

NULL
