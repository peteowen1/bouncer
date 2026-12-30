# Core Global Variable Declarations
#
# This file contains:
# - Package imports
# - Pipe operator export
# - Null-coalescing operator
# - All global variable declarations for R CMD check compliance
#
# All globalVariables() moved here from constants.R for centralized management.

#' @importFrom stats predict setNames runif
#' @importFrom utils head tail
#' @importFrom methods as
#' @importFrom dplyr %>%
#' @importFrom rlang .data %||%
#' @importFrom slider slide_dbl
#' @importFrom Matrix sparseMatrix rowSums colSums crossprod
NULL


# ============================================================================
# Core Data Variables
# ============================================================================
# Variables used throughout the package for deliveries, matches, and players

utils::globalVariables(c(
  # Tables
  "deliveries",
  "matches",
  # Match identifiers
  "match_id",
  "match_type",
  "match_date",
  "season",
  # Player identifiers
  "player_id",
  "batter_id",
  "bowler_id",
  # Teams
  "team1",
  "team2",
  "batting_team",
  "bowling_team",
  # Venue and context
  "venue",
  "innings",
  "over",
  "ball",
  "delivery_id",
  # Runs and wickets
  "runs_batter",
  "runs_total",
  "total_runs",
  "is_wicket",
  "wicket_kind",
  "wickets_fallen",
  # Match outcome
  "outcome_winner",
  "outcome_method",
  "outcome_type",
  # Extras
  "is_extra",
  "is_wide",
  "is_noball",
  # Count helper
  "n",
  # data.table symbols
  ".",
  ":=",
  ".N",
  ".SD",
  "is.data.table",
  "setDT"
))


# ============================================================================
# ELO System Variables
# ============================================================================

utils::globalVariables(c(
  # Hawkeye features
  "shot_diversity",
  "distinct_shot_types",
  # Basic ELO ratings by format
  "elo_batting",
  "elo_bowling",
  "elo_batting_test",
  "elo_batting_odi",
  "elo_batting_t20",
  "elo_bowling_test",
  "elo_bowling_odi",
  "elo_bowling_t20",
  # Team ELO
  "elo_result"
))


# ============================================================================
# Event Tier Variables
# ============================================================================

utils::globalVariables(c(
  "TIER_1_STARTING_ELO",
  "TIER_2_STARTING_ELO",
  "TIER_3_STARTING_ELO",
  "TIER_4_STARTING_ELO",
  "CROSS_TIER_K_BOOST",
  "CROSS_TIER_K_MAX_MULTIPLIER",
  "TEAM_TIER_EMA_ALPHA",
  "TIER_1_EVENTS",
  "TIER_2_EVENTS",
  "TIER_3_PATTERNS",
  "TIER_4_EVENTS",
  "event_tier",
  "team_tier"
))


# ============================================================================
# Team Correlation Variables
# ============================================================================

utils::globalVariables(c(
  "CORRELATION_W_OPPONENTS",
  "CORRELATION_W_EVENTS",
  "CORRELATION_W_DIRECT",
  "CORRELATION_THRESHOLD",
  "PROPAGATION_FACTOR",
  "team_opponents",
  "team_events",
  "team_matchups"
))


# ============================================================================
# Player Skill Index Variables
# ============================================================================

utils::globalVariables(c(
  # Batter skills
  "batter_scoring_index",
  "batter_survival_rate",
  "batter_balls_faced",
  "batter_experience",
  # Bowler skills
  "bowler_economy_index",
  "bowler_strike_rate",
  "bowler_balls_bowled",
  "bowler_experience"
))


# ============================================================================
# Team Skill Index Variables
# ============================================================================

utils::globalVariables(c(
  "batting_team_runs_skill",
  "batting_team_wicket_skill",
  "bowling_team_runs_skill",
  "bowling_team_wicket_skill",
  "batting_team_balls",
  "bowling_team_balls",
  "team1_team_runs_skill",
  "team2_team_runs_skill",
  "team1_team_wicket_skill",
  "team2_team_wicket_skill"
))


# ============================================================================
# Venue Skill Index Variables
# ============================================================================

utils::globalVariables(c(
  "venue_run_rate",
  "venue_wicket_rate",
  "venue_boundary_rate",
  "venue_dot_rate",
  "venue_balls",
  "venue_canonical",
  "venue_reliable",
  "canonical_venue",
  "is_boundary",
  "is_dot",
  "is_wicket_int",  # Helper for rolling feature calculations
  "alias",
  "venue_run_rate_skill",
  "venue_wicket_rate_skill"
))


# ============================================================================
# Player Metrics Variables
# ============================================================================

utils::globalVariables(c(
  "player_out_id",
  "balls_faced",
  "runs_scored",
  "wickets",
  "balls_bowled"
))


# ============================================================================
# 3-Way ELO Variables
# ============================================================================

utils::globalVariables(c(
  # 3-Way ELO Constants
  "THREE_WAY_ELO_START",
  "THREE_WAY_ELO_TARGET_MEAN",
  "THREE_WAY_ELO_DIVISOR",
  "THREE_WAY_REPLACEMENT_LEVEL",
  "THREE_WAY_UPDATE_RULE",
  # Sample-size blending
  "THREE_WAY_RELIABILITY_HALFLIFE",
  # Anchor calibration
  "THREE_WAY_CALIBRATION_K_BOOST",
  "THREE_WAY_ANCHOR_THRESHOLD",
  "THREE_WAY_ANCHOR_EVENTS",
  "THREE_WAY_PLAYER_TIER_K_MULT_1",
  "THREE_WAY_PLAYER_TIER_K_MULT_2",
  "THREE_WAY_PLAYER_TIER_K_MULT_3",
  "THREE_WAY_PLAYER_TIER_K_MULT_4",
  # Player Run ELOs
  "batter_run_elo_before",
  "batter_run_elo_after",
  "bowler_run_elo_before",
  "bowler_run_elo_after",
  # Player Wicket ELOs
  "batter_wicket_elo_before",
  "batter_wicket_elo_after",
  "bowler_wicket_elo_before",
  "bowler_wicket_elo_after",
  # Venue Permanent ELOs
  "venue_perm_run_elo_before",
  "venue_perm_run_elo_after",
  "venue_perm_wicket_elo_before",
  "venue_perm_wicket_elo_after",
  # Venue Session ELOs
  "venue_session_run_elo_before",
  "venue_session_run_elo_after",
  "venue_session_wicket_elo_before",
  "venue_session_wicket_elo_after",
  # Venue Decay Halflives
  "THREE_WAY_VENUE_SESSION_DECAY_HALFLIFE",
  "THREE_WAY_VENUE_PERM_DECAY_HALFLIFE",
  # K-Factors
  "k_batter_run",
  "k_bowler_run",
  "k_venue_perm_run",
  "k_venue_session_run",
  "k_batter_wicket",
  "k_bowler_wicket",
  "k_venue_perm_wicket",
  "k_venue_session_wicket",
  # Context variables
  "batter_balls",
  "bowler_balls",
  "venue_balls",
  "balls_in_match",
  "days_inactive_batter",
  "days_inactive_bowler",
  "is_knockout",
  "phase",
  # Expected values
  "exp_runs",
  "exp_wicket",
  "actual_runs",
  "agnostic_runs",
  "agnostic_wicket"
))


# ============================================================================
# WPA/ERA Attribution Variables
# ============================================================================

utils::globalVariables(c(
  "predicted_before",
  "predicted_after",
  "wpa",
  "batter_wpa",
  "bowler_wpa",
  "expected_runs",
  "era",
  "batter_era",
  "bowler_era",
  "total_wpa",
  "total_era",
  "wpa_per_delivery",
  "era_per_delivery",
  "key_moment_wpa",
  "clutch_moments",
  "positive_wpa_pct",
  "role"
))


# ============================================================================
# Feature Engineering Variables
# ============================================================================

utils::globalVariables(c(
  # Phase of play
  "phase_powerplay",
  "phase_middle",
  "phase_death",
  "phase_new_ball",
  "phase_old_ball",
  # Match context
  "gender",
  "gender_male",
  "format_t20",
  "format_odi",
  "match_type_t20",
  "match_type_odi",
  "innings_num",
  # Game state
  "runs_difference",
  "overs_left",
  # Ball outcomes
  "is_four",
  "is_six",
  "over_runs",
  "over_wickets"
))


# ============================================================================
# Outcome Classification Variables
# ============================================================================

utils::globalVariables(c(
  "event_match_number",
  "event_group",
  "outcome_method_lower",
  "outcome_type_lower",
  "is_super_over",
  "event_match_number_lower",
  "event_group_lower",
  "is_pure_tie",
  "is_no_result",
  "is_dls_match",
  "normal_results",
  "dls_matches",
  "super_over_matches",
  "pure_ties",
  "no_results"
))


# ============================================================================
# Chase Calibration Variables
# ============================================================================

utils::globalVariables(c(
  "chase_completed",
  "chase_impossible",
  "runs_per_ball_needed",
  "balls_per_run_available",
  "resources_per_run",
  "chase_buffer",
  "chase_buffer_ratio",
  "is_easy_chase",
  "is_difficult_chase",
  "theoretical_min_balls",
  "balls_surplus"
))


# ============================================================================
# Pre-Match Prediction Variables
# ============================================================================

utils::globalVariables(c(
  # Team 1 features
  "team1_elo_result",
  "team1_elo_roster",
  "team1_form_last5",
  "team1_h2h_total",
  "team1_h2h_wins",
  "team1_bat_scoring_avg",
  "team1_bat_scoring_top5",
  "team1_bat_survival_avg",
  "team1_bowl_economy_avg",
  "team1_bowl_economy_top5",
  "team1_bowl_strike_avg",
  "team1_won_toss",
  # Team 2 features
  "team2_elo_result",
  "team2_elo_roster",
  "team2_form_last5",
  "team2_bat_scoring_avg",
  "team2_bat_scoring_top5",
  "team2_bat_survival_avg",
  "team2_bowl_economy_avg",
  "team2_bowl_economy_top5",
  "team2_bowl_strike_avg",
  # Derived features (differences)
  "elo_diff_result",
  "form_diff",
  "bat_scoring_diff",
  "bat_scoring_top5_diff",
  "bowl_economy_diff",
  "bowl_economy_top5_diff",
  # Match context
  "toss_elect_bat",
  "venue_avg_score",
  "venue_chase_success_rate"
))


# ============================================================================
# JSON Parser Enhanced Variables
# ============================================================================

utils::globalVariables(c(
  # Match-level
  "reserve_umpire",
  "missing_data",
  # Innings-level
  "target_runs",
  "target_overs",
  "absent_hurt",
  # Delivery-level: DRS review
  "has_review",
  "review_by",
  "review_umpire",
  "review_batter",
  "review_decision",
  # Delivery-level: substitute fielder flags
  "fielder1_is_sub",
  "fielder2_is_sub",
  # Delivery-level: player replacement
  "has_replacement",
  "replacement_in",
  "replacement_out",
  "replacement_reason",
  "replacement_role",
  # Powerplays table
  "powerplay_id",
  "from_over",
  "to_over",
  "powerplay_type"
))


# ============================================================================
# Pipeline State Variables
# ============================================================================

utils::globalVariables(c(
  "step_name",
  "last_run_at",
  "last_match_count",
  "last_delivery_count"
))


# ============================================================================
# Fox Sports Scraper Variables
# ============================================================================

utils::globalVariables(c(
  "running_over"
))


# ============================================================================
# Score Projection Variables
# ============================================================================

utils::globalVariables(c(
  # EIS Constants
  "EIS_T20_MALE_INTL",
  "EIS_T20_MALE_CLUB",
  "EIS_T20_FEMALE_INTL",
  "EIS_T20_FEMALE_CLUB",
  "EIS_ODI_MALE_INTL",
  "EIS_ODI_MALE_CLUB",
  "EIS_ODI_FEMALE_INTL",
  "EIS_ODI_FEMALE_CLUB",
  "EIS_TEST_MALE_INTL",
  "EIS_TEST_MALE_CLUB",
  "EIS_TEST_FEMALE_INTL",
  "EIS_TEST_FEMALE_CLUB",
  # Projection parameters
  "PROJ_DEFAULT_A",
  "PROJ_DEFAULT_B",
  "PROJ_DEFAULT_Z",
  "PROJ_DEFAULT_Y",
  "PROJ_MIN_RESOURCE_USED",
  "PROJ_EARLY_INNINGS_BALLS",
  # Projection bounds
  "PROJ_MIN_SCORE_T20",
  "PROJ_MAX_SCORE_T20",
  "PROJ_MIN_SCORE_ODI",
  "PROJ_MAX_SCORE_ODI",
  "PROJ_MIN_SCORE_TEST",
  "PROJ_MAX_SCORE_TEST",
  # Format-specific constants
  "MAX_BALLS_T20",
  "MAX_BALLS_ODI",
  "MAX_BALLS_TEST",
  "TEST_OVERS_PER_DAY_5DAY",
  "TEST_OVERS_PER_DAY_4DAY",
  # Projection table columns
  "current_score",
  "balls_remaining",
  "balls_bowled",
  "wickets_remaining",
  "resource_remaining",
  "resource_used",
  "eis_agnostic",
  "eis_full",
  "projected_agnostic",
  "projected_full",
  "final_innings_total",
  "projection_change_agnostic",
  "projection_change_full",
  "avg_score"
))


# ============================================================================
# Visualization Variables
# ============================================================================

utils::globalVariables(c(
  # plot_player_comparison
  "Metric",
  "Value",
  "NormValue",
  "Player",
  # plot_score_progression
  "ball_number",
  "cumulative_runs",
  # plot_skill_progression
  "value",
  "match_num",
  "skill_type",
  # plot_team_strength
  "Skill",
  "Category",
  # plot_win_probability
  "match_ball",
  "win_prob_after"
))


# ============================================================================
# Network Centrality Player Quality Variables
# ============================================================================

utils::globalVariables(c(
  # Network centrality constants
  "CENTRALITY_ALPHA",
  "CENTRALITY_MEAN_TYPE",
  "CENTRALITY_MIN_DELIVERIES",
  # Quality tier thresholds
  "QUALITY_TIER_ELITE",
  "QUALITY_TIER_VERY_GOOD",
  "QUALITY_TIER_ABOVE_AVERAGE",
  "QUALITY_TIER_AVERAGE",
  "QUALITY_TIER_BELOW_AVERAGE",
  # Centrality outputs
  "batter_centrality",
  "bowler_centrality",
  "centrality_quality_tier",
  "centrality_percentile",
  "unique_opponents",
  "avg_opponent_degree",
  # Matchup matrix building
  "is_wicket_val",
  "is_wicket_delivery",
  "count",
  "total"
))


# ============================================================================
# Centrality Integration Variables
# ============================================================================

utils::globalVariables(c(
  # Snapshot generation
  "CENTRALITY_SNAPSHOT_INTERVAL_GAMES",
  "CENTRALITY_SNAPSHOT_KEEP_MONTHS",
  # K-factor modulation (Option A)
  "CENTRALITY_K_FLOOR",
  "CENTRALITY_K_CEILING",
  "CENTRALITY_K_MIDPOINT",
  "CENTRALITY_K_STEEPNESS",
  # Periodic correction (Option D)
  "CENTRALITY_CORRECTION_RATE",
  "CENTRALITY_ELO_PER_PERCENTILE",
  # Continuous regression (Stronger Bayesian prior)
  "CENTRALITY_REGRESSION_STRENGTH",
  # League-adjusted baseline
  "LEAGUE_BASELINE_BLEND_HALFLIFE",
  # Cold start defaults
  "CENTRALITY_COLD_START_TIER_1",
  "CENTRALITY_COLD_START_TIER_2",
  "CENTRALITY_COLD_START_TIER_3",
  "CENTRALITY_COLD_START_TIER_4",
  # Snapshot lookup results
  "opponent_centrality_percentile",
  "centrality_snapshot_date"
))


# ============================================================================
# Cricinfo Data Variables
# ============================================================================

utils::globalVariables(c(
  "has_ball_by_ball"
))


# ============================================================================
# Test Win Probability Variables (08_test_win_probability_v3.R)
# ============================================================================

utils::globalVariables(c(
  "is_result", "total_wickets_match", "total_runs_match",
  "runs_per_over_match", "overs_per_wicket_current",
  "current_innings_projected_overs", "completed_innings_overs",
  "avg_overs_per_innings", "remaining_innings_count",
  "projected_total_overs", "time_pressure",
  "abs_lead", "lead_per_over_remaining", "follow_on_possible",
  "overs_per_day", "overs_deficit", "rain_days_so_far"
))


# ============================================================================
# Weather Variables (weather.R)
# ============================================================================

utils::globalVariables(c(
  "latitude", "longitude", "match_days",
  "precipitation_total", "rain_total", "is_rain",
  "log_precip", "log_wind", "rain_days",
  "temp_avg", "temp_max", "temp_min", "wind_avg", "wind_max",
  "geocode_source", "match_days_weather"
))

# ============================================================================
# Pre-match Features (pre_match_features.R)
# ============================================================================

utils::globalVariables(c(
  "is_neutral_venue"
))


# ============================================================================
# Player Game Data Variables (player_game_data.R)
# ============================================================================

utils::globalVariables(c(
  # Batting game data
  "batting_balls_faced",
  "batting_runs",
  "batting_fours",
  "batting_sixes",
  "batting_boundaries",
  "batting_dot_balls",
  "batting_dismissed",
  "batting_strike_rate",
  "batting_wpa",
  "batting_max_wpa",
  "batting_positive_wpa_pct",
  "batting_era",
  "batting_pct_controlled",
  "batting_pct_attacking",
  "batting_pct_leg_side",
  "batting_hawkeye_balls",
  # Bowling game data
  "bowling_balls_bowled",
  "bowling_total_deliveries",
  "bowling_runs_conceded",
  "bowling_wickets",
  "bowling_fours_conceded",
  "bowling_sixes_conceded",
  "bowling_boundaries_conceded",
  "bowling_dot_balls",
  "bowling_wides",
  "bowling_noballs",
  "bowling_economy",
  "bowling_wpa",
  "bowling_max_wpa",
  "bowling_era",
  "bowling_pct_good_length",
  "bowling_pct_on_stump",
  "bowling_pct_beat_bat",
  "bowling_hawkeye_balls",
  # Player info
  "player_name",
  "team",
  # Merge helpers
  "match_date_bat",
  "match_date_bowl",
  # Join prefixes (data.table i. notation)
  "i.player_name",
  "i.team",
  "i.role_group",
  "i.n_matches",
  "i.wt_matches",
  "i.psv",
  "i.batv",
  "i.bowlv",
  # Stat rating data prep
  "batting_balls_survived",
  "batting_controlled_balls",
  "batting_attacking_balls",
  "bowling_good_length_balls",
  "bowling_on_stump_balls",
  "bowling_beat_bat_balls",
  "matches_bowled",
  "matches_batted",
  "total_matches",
  "mu",
  # Stat rating estimation
  "match_date_rating",
  "days_since",
  ".wnum",
  ".wden",
  "alpha0",
  "w_num",
  "w_den",
  "mu0",
  # EPR
  "days_diff",
  "wt_bat",
  "wt_bowl",
  "bat_value",
  "bowl_value",
  "bat_exposure",
  "bowl_exposure",
  # BOUNCER
  "epr_z",
  "psr_z",
  "bouncer_z",
  # Team aggregation
  "team_rank",
  # Remaining data.table / check compliance
  ".I",
  "elo_rating"
))


# ============================================================================
# Stat Rating Variables (stat_rating_config.R, stat_ratings.R)
# ============================================================================

utils::globalVariables(c(
  "stat_name",
  "type",
  "source_col",
  "category",
  "higher_is_better",
  "role_group",
  "lambda",
  "prior_strength",
  "n_games",
  "wt_games",
  "n_matches",
  "wt_matches",
  "ref_date",
  "days_since_ref",
  "decay_weight",
  "cum_weighted_stat",
  "cum_weighted_exposure",
  "alpha_post",
  "beta_post",
  "mu_role",
  # PSV/BatV/BowlV
  "psv_raw",
  "psv",
  "batv",
  "bowlv",
  "psr_raw",
  "psr",
  # EPR
  "batting_epr",
  "batting_impact",
  "bowling_epr",
  "bowling_impact",
  "total_epr",
  "total_impact",
  "imp_scaled",
  "psr_scaled",
  # BOUNCER
  "bouncer_rating"
))


# ============================================================================
# Utility Functions
# ============================================================================

# ============================================================================
# Player register, dates of birth and ageing (player_register.R, D-P69)
# ============================================================================
utils::globalVariables(c(
  "dob", "dob_source", "player_dob", "n_dates", "key", "ci",
  "age", "ab", "f", "a", "n", "f_s", "thin", "players", "i.f", "shift",
  "age_last", "age_at_last_match", "post_career_adjustment", "i.dob", "f_rise",
  "i.dob_source", "i.first", "first", "i.last", "last", "b_fallback",
  # key_team_skill_deliveries()
  "team_type", "i.team_type", "team_id", "i.team_id",
  # player_id_crosswalk.R & crosswalk join helpers
  "cricsheet_id", "espn_id", ".prio", ".sr", ".qid", ".mid", ".rt1", ".rt2"
))

#' Check for Parallel Support
#'
#' Checks if the required packages for parallel file parsing are available.
#'
#' @return Logical. TRUE if future and furrr are available.
#' @keywords internal
has_parallel_support <- function() {
  requireNamespace("future", quietly = TRUE) &&
    requireNamespace("furrr", quietly = TRUE)
}
