# ==============================================================================
# eval_test_wp_dual_track_oos.R
# Strictly Time-Forward OOS Validation (2024-2026; <=2023 calibration;
# 2027 FROZEN UNTOUCHED) of Dual-Track Test Match Live Win Probability:
#   - Track A (wp_neutral): 100% team-blind decomposed v3 models (Model A/B)
#   - Track B (wp_full):    resource-damped strictly pre-match Elo offset
# Reports 3-way multi-logloss, 3-way Brier, WP Brier, ECE, and Day 1-5 /
# Innings 1-4 breakdowns with match-clustered paired bootstrap 95% CIs.
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
t0 <- proc.time()[[3]]

bdata_dir <- "C:/dev/bouncerverse/bouncerdata"
models_dir <- file.path(bdata_dir, "models")
con <- get_db_connection(path = file.path(bdata_dir, "bouncer.duckdb"), read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

models <- load_in_match_models("test", models_path = models_dir)
stopifnot(!is.null(models$result_model), !is.null(models$conditional_model))

cat("Loading 2024-2026 Test/MDM deliveries (strictly <= 2026-12-31, 2027 untouched)...\n")
deliveries <- as.data.table(DBI::dbGetQuery(con, "
  SELECT
    d.delivery_id, d.match_id, d.season, CAST(d.match_date AS DATE) AS match_date,
    d.venue, LOWER(d.gender) AS gender, d.batting_team, d.bowling_team,
    LOWER(d.match_type) AS match_type, LOWER(m.team_type) AS team_type,
    d.innings, d.over, d.ball, d.total_runs, d.wickets_fallen,
    m.outcome_type, m.outcome_winner, m.team1, m.team2
  FROM cricsheet.deliveries d
  JOIN cricsheet.matches m ON d.match_id = m.match_id
  WHERE LOWER(d.match_type) IN ('test', 'mdm')
    AND m.outcome_type IS NOT NULL
    AND LOWER(m.outcome_type) NOT IN ('tie', 'no result')
    AND CAST(d.match_date AS DATE) >= DATE '2024-01-01'
    AND CAST(d.match_date AS DATE) <= DATE '2026-12-31'
    AND d.innings BETWEEN 1 AND 4
  ORDER BY d.match_date, d.match_id, d.innings, d.over, d.ball
"))
stopifnot(max(deliveries$match_date) <= as.Date("2026-12-31"))
stopifnot(min(deliveries$match_date) >= as.Date("2024-01-01"))
# Strictly confirm every row is in the OOS test split of 08_test_win_probability_v3.R
deliveries <- deliveries[is_test_season(season, match_date, cutoff_year = 2024L)]

innings_totals <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, innings, batting_team AS innings_batting_team,
         total_runs AS innings_total, total_wickets AS innings_wickets,
         total_overs AS innings_overs, declared
  FROM cricsheet.match_innings
  WHERE match_id IN (
    SELECT match_id FROM cricsheet.matches
    WHERE LOWER(match_type) IN ('test', 'mdm')
      AND CAST(match_date AS DATE) >= DATE '2024-01-01'
      AND CAST(match_date AS DATE) <= DATE '2026-12-31'
  )
"))

# Strictly causal venue stats using ALL history <= 2026-12-31 (each match sees strictly < match_date)
venue_alias_map <- if (table_exists(con, "venue_aliases")) {
  DBI::dbGetQuery(con, "SELECT alias, canonical_venue FROM venue_aliases")
} else data.frame(alias = character(), canonical_venue = character())
canon_v <- function(v) {
  if (nrow(venue_alias_map) == 0) return(v)
  al <- setNames(venue_alias_map$canonical_venue, venue_alias_map$alias)
  h <- match(v, names(al))
  v[!is.na(h)] <- al[h[!is.na(h)]]
  v
}

venue_avg_raw <- as.data.table(DBI::dbGetQuery(con, "
  SELECT m.match_id, m.venue, CAST(m.match_date AS DATE) AS match_date,
         MAX(CASE WHEN mi.innings = 1 THEN mi.total_runs END) AS inn1_total
  FROM cricsheet.matches m
  LEFT JOIN cricsheet.match_innings mi ON mi.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('test', 'mdm')
    AND CAST(m.match_date AS DATE) <= DATE '2026-12-31'
  GROUP BY 1, 2, 3
"))
venue_avg_raw[, venue := canon_v(venue)]
venue_avgs <- time_causal_venue_mean(venue_avg_raw, "inn1_total", prior_weight = 5)[, .(match_id, venue_avg = venue_mean)]

venue_res_raw <- as.data.table(DBI::dbGetQuery(con, "
  SELECT m.match_id, m.venue, CAST(m.match_date AS DATE) AS match_date, m.outcome_type
  FROM cricsheet.matches m
  WHERE LOWER(m.match_type) IN ('test', 'mdm')
    AND m.outcome_type IS NOT NULL
    AND CAST(m.match_date AS DATE) <= DATE '2026-12-31'
"))
venue_res_raw[, `:=`(venue = canon_v(venue), decided = 1L, is_result = as.integer(tolower(outcome_type) != "draw"))]
venue_results <- time_causal_venue_result_rate(venue_res_raw, prior_weight = 10)
prior_rate <- attr(venue_results, "prior_rate")
venue_results <- venue_results[, .(match_id, venue_result_rate)]

# Strictly causal pre-match Elo from main.team_elo (<= 2026-12-31)
elo_raw <- as.data.table(DBI::dbGetQuery(con, "
  SELECT team_id, CAST(match_date AS DATE) AS match_date, match_id, elo_before, elo_after, played_in_match
  FROM main.team_elo
  WHERE LOWER(format) = 'test'
    AND CAST(match_date AS DATE) <= DATE '2026-12-31'
"))
setorderv(elo_raw, c("team_id", "match_date", "match_id"))
elo_day <- elo_raw[, .(elo_after = elo_after[.N]), by = .(team_id, match_date)]
setkeyv(elo_day, c("team_id", "match_date"))
elo_direct <- elo_raw[played_in_match == TRUE, .(elo_before = elo_before[1L]), by = .(team_id, match_id)]

# Assemble features matching 08_test_win_probability_v3.R exactly
inn1_bat <- deliveries[innings == 1L, .(inn1_batting = batting_team[1L]), by = match_id]
deliveries <- merge(deliveries, inn1_bat, by = "match_id", all.x = FALSE)

deliveries[, `:=`(
  match_outcome    = fcase(tolower(outcome_type) == "draw", 1L, outcome_winner == inn1_batting, 0L, default = 2L),
  is_result        = as.integer(tolower(outcome_type) != "draw"),
  wickets_in_hand  = 10L - wickets_fallen,
  current_run_rate = fifelse(over > 0, total_runs / (over + ball / 6), 0),
  batting_is_team1 = as.integer(batting_team == inn1_batting)
)]

inn_wide <- dcast(innings_totals, match_id ~ paste0("inn", innings),
                  value.var = c("innings_total", "innings_wickets", "innings_overs", "declared", "innings_batting_team"),
                  fill = NA)
deliveries <- merge(deliveries, inn_wide, by = "match_id", all.x = TRUE)
deliveries <- merge(deliveries, venue_avgs, by = "match_id", all.x = TRUE)
deliveries[is.na(venue_avg), venue_avg := 340]
deliveries <- merge(deliveries, venue_results, by = "match_id", all.x = TRUE)
deliveries[is.na(venue_result_rate), venue_result_rate := prior_rate]

z <- function(x) fifelse(is.na(x), 0, as.numeric(x))
deliveries[, `:=`(
  is_t1_inn2 = !is.na(innings_batting_team_inn2) & innings_batting_team_inn2 == inn1_batting,
  is_t1_inn3 = fifelse(!is.na(innings_batting_team_inn3), innings_batting_team_inn3 == inn1_batting, TRUE)
)]
deliveries[, `:=`(
  team1_completed = fcase(
    innings == 1, 0,
    innings == 2, z(innings_total_inn1),
    innings == 3, z(innings_total_inn1) + fifelse(is_t1_inn2, z(innings_total_inn2), 0),
    innings == 4, z(innings_total_inn1) + fifelse(is_t1_inn2, z(innings_total_inn2), 0) + fifelse(is_t1_inn3, z(innings_total_inn3), 0),
    default = 0
  ),
  team2_completed = fcase(
    innings <= 2, 0,
    innings == 3, fifelse(is_t1_inn2, 0, z(innings_total_inn2)),
    innings == 4, fifelse(is_t1_inn2, 0, z(innings_total_inn2)) + fifelse(is_t1_inn3, 0, z(innings_total_inn3)),
    default = 0
  )
)]
deliveries[, team1_lead := fifelse(batting_is_team1 == 1L, team1_completed + total_runs - team2_completed, team1_completed - (team2_completed + total_runs))]
deliveries[, cum_overs := as.double(over) + fcase(
  innings == 1, 0,
  innings == 2, fifelse(!is.na(innings_overs_inn1), as.double(innings_overs_inn1), 90),
  innings == 3, fifelse(!is.na(innings_overs_inn1), as.double(innings_overs_inn1), 90) + fifelse(!is.na(innings_overs_inn2), as.double(innings_overs_inn2), 90),
  innings == 4, fifelse(!is.na(innings_overs_inn1), as.double(innings_overs_inn1), 90) + fifelse(!is.na(innings_overs_inn2), as.double(innings_overs_inn2), 90) + fifelse(!is.na(innings_overs_inn3), as.double(innings_overs_inn3), 90),
  default = 0
)]
MAX_OVERS <- 450
deliveries[, `:=`(
  overs_remaining = pmax(0, MAX_OVERS - cum_overs),
  match_progress  = pmin(1, cum_overs / MAX_OVERS),
  approx_day      = pmin(5L, as.integer(floor(cum_overs / 90) + 1)),
  innings_num     = as.double(innings)
)]
deliveries[, `:=`(
  overs_per_day = fifelse(approx_day > 0, cum_overs / approx_day, 90),
  overs_deficit = pmax(0, approx_day * 90 - cum_overs),
  rain_days_so_far = 0,
  total_wickets_match = fcase(
    innings == 1, wickets_fallen,
    innings == 2, as.integer(z(innings_wickets_inn1)) + wickets_fallen,
    innings == 3, as.integer(z(innings_wickets_inn1) + z(innings_wickets_inn2)) + wickets_fallen,
    innings == 4, as.integer(z(innings_wickets_inn1) + z(innings_wickets_inn2) + z(innings_wickets_inn3)) + wickets_fallen,
    default = as.integer(wickets_fallen)
  ),
  total_runs_match = fcase(
    innings == 1, as.double(total_runs),
    innings == 2, z(innings_total_inn1) + as.double(total_runs),
    innings == 3, z(innings_total_inn1) + z(innings_total_inn2) + as.double(total_runs),
    innings == 4, z(innings_total_inn1) + z(innings_total_inn2) + z(innings_total_inn3) + as.double(total_runs),
    default = as.double(total_runs)
  )
)]
deliveries[, `:=`(
  runs_per_over_match = fifelse(cum_overs > 0, total_runs_match / cum_overs, 3.0),
  overs_per_wicket_current = fifelse(wickets_fallen > 0, (over + ball / 6) / wickets_fallen, 30)
)]
deliveries[, current_innings_projected_overs := pmin(150, fifelse(wickets_fallen > 0, (over + ball / 6) + wickets_in_hand * overs_per_wicket_current, 90))]
deliveries[, completed_innings_overs := fcase(
  innings == 1, 0,
  innings == 2, z(innings_overs_inn1),
  innings == 3, z(innings_overs_inn1) + z(innings_overs_inn2),
  innings == 4, z(innings_overs_inn1) + z(innings_overs_inn2) + z(innings_overs_inn3),
  default = 0
)]
o80 <- function(x) fifelse(is.na(x), 80, as.double(x))
deliveries[, avg_overs_per_innings := fcase(
  innings == 1, 80,
  innings == 2, o80(innings_overs_inn1),
  innings == 3, (o80(innings_overs_inn1) + o80(innings_overs_inn2)) / 2,
  innings == 4, (o80(innings_overs_inn1) + o80(innings_overs_inn2) + o80(innings_overs_inn3)) / 3,
  default = 80
)]
deliveries[, projected_total_overs := pmin(600, pmax(50, completed_innings_overs + current_innings_projected_overs + (4L - innings) * avg_overs_per_innings))]
deliveries[, `:=`(
  time_pressure = projected_total_overs / MAX_OVERS,
  abs_lead = abs(team1_lead),
  lead_per_over_remaining = fifelse(overs_remaining > 0, abs(team1_lead) / overs_remaining, as.double(abs(team1_lead))),
  follow_on_possible = as.integer(innings >= 3 & !is.na(innings_total_inn1) & !is.na(innings_total_inn2) & (innings_total_inn1 - innings_total_inn2) >= 200),
  prior_declared_inn1 = as.integer(innings > 1L & !is.na(declared_inn1) & declared_inn1),
  prior_declared_inn2 = as.integer(innings > 2L & !is.na(declared_inn2) & declared_inn2),
  prior_declared_inn3 = as.integer(innings > 3L & !is.na(declared_inn3) & declared_inn3)
)]
deliveries[, target := fifelse(innings == 4, fifelse(batting_is_team1 == 1L, pmax(1, team2_completed - team1_completed + 1), pmax(1, team1_completed - team2_completed + 1)), 0)]
deliveries[, runs_needed := fifelse(innings == 4, pmax(0, target - total_runs), 0)]
deliveries[, `:=`(
  req_rate = fifelse(innings == 4, fifelse(overs_remaining > 0, runs_needed / overs_remaining, 99), 0),
  overs_per_wicket = fifelse(innings == 4, fifelse(wickets_in_hand > 0, overs_remaining / wickets_in_hand, 0), 0)
)]
deliveries[, projected_innings_total := .test_projected_innings_total(total_runs, wickets_fallen, venue_avg, innings)]
deliveries[, projected_lead := .test_projected_lead(innings, batting_is_team1, team1_completed, team2_completed, projected_innings_total, venue_avg)]

# Fill NAs in model features
for (cc in unique(c(models$result_features, models$conditional_features))) {
  na_i <- which(is.na(deliveries[[cc]]))
  if (length(na_i)) set(deliveries, na_i, cc, 0)
}

# Attach strictly causal pre-match Elo per match
m_u <- unique(deliveries[, .(match_id, match_date, match_type, gender, team_type, inn1_batting, team1, team2)])
m_u[, `:=`(
  bat_second = fifelse(team1 == inn1_batting, team2, team1),
  bf_id = make_team_id_vec(inn1_batting, gender, "test", team_type),
  bs_id = make_team_id_vec(fifelse(team1 == inn1_batting, team2, team1), gender, "test", team_type)
)]
j_bf <- elo_day[m_u[, .(team_id = bf_id, join_date = match_date - 1L)], roll = TRUE, on = .(team_id, match_date = join_date)]
j_bs <- elo_day[m_u[, .(team_id = bs_id, join_date = match_date - 1L)], roll = TRUE, on = .(team_id, match_date = join_date)]
m_u[, `:=`(elo_bf_roll = j_bf$elo_after, elo_bs_roll = j_bs$elo_after)]
m_u <- merge(m_u, elo_direct[, .(bf_id = team_id, match_id, elo_bf_dir = elo_before)], by = c("bf_id", "match_id"), all.x = TRUE, sort = FALSE)
m_u <- merge(m_u, elo_direct[, .(bs_id = team_id, match_id, elo_bs_dir = elo_before)], by = c("bs_id", "match_id"), all.x = TRUE, sort = FALSE)
m_u[, `:=`(
  elo_bf = fifelse(is.finite(elo_bf_dir), elo_bf_dir, elo_bf_roll),
  elo_bs = fifelse(is.finite(elo_bs_dir), elo_bs_dir, elo_bs_roll)
)]
m_u[, elo_diff := elo_bf - elo_bs]
deliveries <- merge(deliveries, m_u[, .(match_id, elo_diff)], by = "match_id", all.x = TRUE, sort = FALSE)

# Score Track A (wp_neutral) with pre-2024 trained decomposed models
p_res_n <- predict_with_features(models$result_model, as.data.frame(deliveries[, models$result_features, with = FALSE]), models$result_features)
p_t1_n  <- predict_with_features(models$conditional_model, as.data.frame(deliveries[, models$conditional_features, with = FALSE]), models$conditional_features)
deliveries[, `:=`(
  p_team1_win = p_res_n * p_t1_n,
  p_draw      = 1 - p_res_n,
  p_team2_win = p_res_n * (1 - p_t1_n)
)]

# Score Track B (wp_full) via package function compute_test_wp_full()
dt_dual <- compute_test_wp_full(
  p_team1_win_neutral = deliveries$p_team1_win,
  p_draw_neutral      = deliveries$p_draw,
  p_team2_win_neutral = deliveries$p_team2_win,
  innings             = deliveries$innings,
  overs_remaining     = deliveries$overs_remaining,
  wickets_in_hand     = deliveries$wickets_in_hand,
  elo_diff            = deliveries$elo_diff,
  team_type           = deliveries$team_type,
  prior_scale         = 1.0,
  decay_exponent      = 0.5,
  runs_needed         = deliveries$runs_needed,
  team1_lead          = deliveries$team1_lead,
  batting_is_team1    = deliveries$batting_is_team1
)

# Verify exact 3-way simplex invariant across ALL deliveries
max_simp_n <- max(abs(dt_dual$p_team1_win_neutral + dt_dual$p_draw_neutral + dt_dual$p_team2_win_neutral - 1.0))
max_simp_f <- max(abs(dt_dual$p_team1_win_full    + dt_dual$p_draw_full    + dt_dual$p_team2_win_full    - 1.0))
stopifnot(max_simp_n < 1e-12, max_simp_f < 1e-12)

sc <- data.table(
  match_id    = deliveries$match_id,
  match_date  = deliveries$match_date,
  match_year  = as.integer(format(deliveries$match_date, "%Y")),
  match_type  = deliveries$match_type,
  innings     = deliveries$innings,
  approx_day  = deliveries$approx_day,
  overs_rem   = deliveries$overs_remaining,
  y_cls       = deliveries$match_outcome,
  y_wp        = fcase(deliveries$match_outcome == 0L, 1.0, deliveries$match_outcome == 1L, 0.5, default = 0.0),
  p1_n = dt_dual$p_team1_win_neutral, pd_n = dt_dual$p_draw_neutral, p2_n = dt_dual$p_team2_win_neutral, wp_n = dt_dual$wp_neutral,
  p1_f = dt_dual$p_team1_win_full,    pd_f = dt_dual$p_draw_full,    p2_f = dt_dual$p_team2_win_full,    wp_f = dt_dual$wp_full,
  w_pr = dt_dual$prior_weight
)

calc_ece <- function(p, y, n_bins = 10L) {
  b <- pmin(n_bins, pmax(1L, as.integer(floor(p * n_bins)) + 1L))
  dt_b <- data.table(b = b, p = p, y = y)[, .(n = .N, mp = mean(p), my = mean(y)), by = b]
  sum((dt_b$n / length(p)) * abs(dt_b$mp - dt_b$my))
}

eval_subset <- function(sub_dt, label, n_boot = 500L, seed = 42L) {
  eps <- 1e-7
  y <- sub_dt$y_cls
  Pn <- cbind(sub_dt$p1_n, sub_dt$pd_n, sub_dt$p2_n)
  Pf <- cbind(sub_dt$p1_f, sub_dt$pd_f, sub_dt$p2_f)
  ll_n <- -log(pmax(Pn[cbind(seq_along(y), y + 1L)], eps))
  ll_f <- -log(pmax(Pf[cbind(seq_along(y), y + 1L)], eps))

  Y0 <- as.numeric(y == 0L); Y1 <- as.numeric(y == 1L); Y2 <- as.numeric(y == 2L)
  br3_n <- (sub_dt$p1_n - Y0)^2 + (sub_dt$pd_n - Y1)^2 + (sub_dt$p2_n - Y2)^2
  br3_f <- (sub_dt$p1_f - Y0)^2 + (sub_dt$pd_f - Y1)^2 + (sub_dt$p2_f - Y2)^2

  brw_n <- (sub_dt$wp_n - sub_dt$y_wp)^2
  brw_f <- (sub_dt$wp_f - sub_dt$y_wp)^2

  ece_n <- calc_ece(sub_dt$wp_n, sub_dt$y_wp)
  ece_f <- calc_ece(sub_dt$wp_f, sub_dt$y_wp)

  # Match-clustered paired bootstrap 95% CIs
  m_agg <- data.table(
    match_id = sub_dt$match_id,
    dll = ll_f - ll_n, dbr3 = br3_f - br3_n, dbrw = brw_f - brw_n
  )[, .(n = .N, s_dll = sum(dll), s_dbr3 = sum(dbr3), s_dbrw = sum(dbrw)), by = match_id]
  nm <- nrow(m_agg)
  set.seed(seed)
  b_ll <- b_b3 <- b_bw <- numeric(n_boot)
  for (b in seq_len(n_boot)) {
    ii <- sample.int(nm, nm, replace = TRUE)
    tn <- sum(m_agg$n[ii])
    b_ll[b] <- sum(m_agg$s_dll[ii]) / tn
    b_b3[b] <- sum(m_agg$s_dbr3[ii]) / tn
    b_bw[b] <- sum(m_agg$s_dbrw[ii]) / tn
  }

  data.table(
    slice = label, n_balls = nrow(sub_dt), n_matches = nm,
    mll_n = mean(ll_n), mll_f = mean(ll_f), d_mll = mean(ll_f) - mean(ll_n),
    d_mll_lo = quantile(b_ll, 0.025), d_mll_hi = quantile(b_ll, 0.975),
    br3_n = mean(br3_n), br3_f = mean(br3_f), d_br3 = mean(br3_f) - mean(br3_n),
    d_br3_lo = quantile(b_b3, 0.025), d_br3_hi = quantile(b_b3, 0.975),
    brw_n = mean(brw_n), brw_f = mean(brw_f), d_brw = mean(brw_f) - mean(brw_n),
    d_brw_lo = quantile(b_bw, 0.025), d_brw_hi = quantile(b_bw, 0.975),
    ece_n = ece_n, ece_f = ece_f,
    mean_shift = mean(abs(sub_dt$wp_f - sub_dt$wp_n))
  )
}

cat(sprintf("\n================================================================================\n"))
cat(sprintf("  TEST DUAL-TRACK WP STRICT OOS (2024-2026 | <=2023 cal | 2027 UNTOUCHED)\n"))
cat(sprintf("  Max 3-way simplex error: neutral=%.2e | full=%.2e\n", max_simp_n, max_simp_f))
cat(sprintf("================================================================================\n"))

print_row <- function(r) {
  cat(sprintf("  %-16s n=%9s (%3dm) | 3wLL %.5f->%.5f (%+.5f [%+.5f,%+.5f]) | 3wBr %.5f->%.5f (%+.5f) | WPBr %.5f->%.5f (%+.5f) | ECE %.4f->%.4f | |dWP|=%.4f\n",
              r$slice, format(r$n_balls, big.mark = ","), r$n_matches,
              r$mll_n, r$mll_f, r$d_mll, r$d_mll_lo, r$d_mll_hi,
              r$br3_n, r$br3_f, r$d_br3,
              r$brw_n, r$brw_f, r$d_brw,
              r$ece_n, r$ece_f, r$mean_shift))
}

cat("\n--- POOLED & BY MATCH TYPE ---\n")
print_row(eval_subset(sc, "ALL (Test+MDM)", 500L, 42L))
print_row(eval_subset(sc[match_type == "test"], "TEST (Intl)", 500L, 43L))
print_row(eval_subset(sc[match_type == "mdm"],  "MDM (FC)",    500L, 44L))

cat("\n--- BY YEAR (ALL Test+MDM) ---\n")
for (yr in 2024:2026) print_row(eval_subset(sc[match_year == yr], paste0("Year ", yr), 500L, 100L + yr))

cat("\n--- BY INNINGS (1-4, ALL Test+MDM) ---\n")
for (inn in 1:4) print_row(eval_subset(sc[innings == inn], paste0("Innings ", inn), 500L, 200L + inn))

cat("\n--- BY INNINGS (1-4, INTERNATIONAL TEST ONLY) ---\n")
for (inn in 1:4) print_row(eval_subset(sc[match_type == "test" & innings == inn], paste0("Test Inn ", inn), 500L, 250L + inn))

cat("\n--- BY APPROX DAY (Day 1-5, ALL Test+MDM) ---\n")
for (dy in 1:5) {
  sub <- sc[approx_day == dy]
  if (nrow(sub) >= 100 && uniqueN(sub$match_id) >= 5) {
    print_row(eval_subset(sub, paste0("Day ", dy), 500L, 300L + dy))
  }
}

cat("\n--- BY APPROX DAY (Day 1-5, INTERNATIONAL TEST ONLY) ---\n")
for (dy in 1:5) {
  sub <- sc[match_type == "test" & approx_day == dy]
  if (nrow(sub) >= 100 && uniqueN(sub$match_id) >= 5) {
    print_row(eval_subset(sub, paste0("Test Day ", dy), 500L, 350L + dy))
  }
}

cat("\n--- ENDGAME COLLAPSE CHECK (Day 5 final 30 overs & 4th-innings <= 15 overs left) ---\n")
d5_end <- sc[overs_rem <= 30]
if (nrow(d5_end) > 0) {
  cat(sprintf("  overs_rem <= 30 (n=%d balls, %d matches): mean |wp_full - wp_neutral| = %.5f | mean prior_weight = %.4f\n",
              nrow(d5_end), uniqueN(d5_end$match_id), mean(abs(d5_end$wp_f - d5_end$wp_n)), mean(d5_end$w_pr)))
}
i4_end <- sc[innings == 4 & overs_rem <= 15]
if (nrow(i4_end) > 0) {
  cat(sprintf("  Inn 4 & overs_rem <= 15 (n=%d balls, %d matches): mean |wp_full - wp_neutral| = %.5f | mean prior_weight = %.4f\n",
              nrow(i4_end), uniqueN(i4_end$match_id), mean(abs(i4_end$wp_f - i4_end$wp_n)), mean(i4_end$w_pr)))
}

cat(sprintf("\nElapsed: %.1fs\n", proc.time()[[3]] - t0))
