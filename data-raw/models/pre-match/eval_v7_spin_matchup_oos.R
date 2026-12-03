# eval_v7_spin_matchup_oos.R
# Tests strictly-causal Venue Spin-Friendliness x Named-XI Spin Bowling Share
# on T20 Cricket OOS (2022-2026, n = 7,684) using infer_bowler_spin_prob()!
# Zero leakage: for each test year Y, bowler spin_prob AND venue spin-vs-pace
# wicket/run advantage are computed strictly from deliveries < Y-01-01!

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

t0 <- proc.time()[[3]]
message("=== Testing Strictly-Causal Venue Spin-Friendliness x Named-XI Spin Share (T20 OOS) ===")

# 1. Load bowler delivery stats by year (all formats) for strictly-causal < yr spin classification ----
b_yr <- as.data.table(DBI::dbGetQuery(con, "
  SELECT
    d.bowler_id,
    EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr,
    COUNT(*) AS balls,
    SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets,
    SUM(CASE WHEN LOWER(d.wicket_kind) = 'stumped' THEN 1 ELSE 0 END) AS stumpings,
    SUM(CASE
      WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over <= 1)
        OR (LOWER(m.match_type) IN ('odi','odm') AND d.over <= 5)
        OR (LOWER(m.match_type) IN ('test','mdm') AND d.over <= 15)
      THEN 1 ELSE 0 END) AS open_over_balls,
    SUM(CASE
      WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over BETWEEN 6 AND 14)
        OR (LOWER(m.match_type) IN ('odi','odm') AND d.over BETWEEN 11 AND 39)
        OR (LOWER(m.match_type) IN ('test','mdm') AND d.over > 20)
      THEN 1 ELSE 0 END) AS mid_over_balls,
    SUM(CASE WHEN d.noballs > 0 THEN 1 ELSE 0 END) AS noballs,
    SUM(CASE WHEN d.wides > 0 THEN 1 ELSE 0 END) AS wides
  FROM cricsheet.deliveries d
  INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
  WHERE d.bowler_id IS NOT NULL AND m.match_date IS NOT NULL
  GROUP BY 1, 2
"))

# Also T20 delivery-level stats per (venue, bowler_id, yr) for venue spin-vs-pace advantage!
v_bwl <- as.data.table(DBI::dbGetQuery(con, "
  SELECT
    m.venue,
    d.bowler_id,
    EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr,
    COUNT(*) AS balls,
    SUM(d.runs_total) AS runs,
    SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets
  FROM cricsheet.deliveries d
  INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('t20','it20') AND d.bowler_id IS NOT NULL AND m.venue IS NOT NULL
  GROUP BY 1, 2, 3
"))

sq_t20 <- as.data.table(DBI::dbGetQuery(con, "
  SELECT s.match_id, s.team, s.player_id,
         EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr
  FROM main.match_squads s
  INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('t20', 'it20') AND m.match_date >= '2016-01-01'
"))

# Strictly causal per-year spin probabilities (< yr) -> Named-XI spin share + venue spin friendliness!
xi_spin_parts <- list()
v_spin_parts <- list()
for (yr_k in 2016:2026) {
  b_pre <- b_yr[yr < yr_k, .(
    balls = sum(balls), wickets = sum(wickets), stumpings = sum(stumpings),
    open_over_balls = sum(open_over_balls), mid_over_balls = sum(mid_over_balls),
    noballs = sum(noballs), wides = sum(wides)
  ), by = bowler_id]
  if (nrow(b_pre) == 0L) next
  sp <- infer_bowler_spin_prob(b_pre)

  # Named-XI spin share for matches in year yr_k (weighting by prior balls bowled so specialist bowlers dominate!)
  sq_y <- merge(sq_t20[yr == yr_k], sp[, .(player_id = bowler_id, spin_prob, b_balls = balls)],
                by = "player_id", all.x = TRUE)
  sq_y[is.na(b_balls), b_balls := 0]
  sq_y[is.na(spin_prob), spin_prob := 0.38]
  # Bowler weight = sqrt(prior_balls) (specialist bowlers get high weight, pure batters ~0)
  sq_y[, bw := sqrt(pmax(0, b_balls))]
  xi_y <- sq_y[, .(
    xi_spin_share = if (sum(bw) > 0) sum(bw * spin_prob) / sum(bw) else 0.38,
    xi_n_spinners = sum(spin_prob >= 0.60 & b_balls >= 60),
    xi_n_pacers   = sum(spin_prob <= 0.40 & b_balls >= 60)
  ), by = .(match_id, team)]
  xi_spin_parts[[as.character(yr_k)]] <- xi_y

  # Venue spin friendliness strictly < yr_k (pace econ minus spin econ + spin wkt rate minus pace wkt rate)
  vb_pre <- merge(v_bwl[yr < yr_k], sp[, .(bowler_id, spin_prob)], by = "bowler_id", all.x = TRUE)
  vb_pre[is.na(spin_prob), spin_prob := 0.38]
  v_agg <- vb_pre[, .(
    sp_balls = sum(balls * spin_prob),
    sp_runs  = sum(runs * spin_prob),
    sp_wkts  = sum(wickets * spin_prob),
    pc_balls = sum(balls * (1 - spin_prob)),
    pc_runs  = sum(runs * (1 - spin_prob)),
    pc_wkts  = sum(wickets * (1 - spin_prob))
  ), by = venue]
  # Bayesian shrink toward 0 (pseudo = 300 balls per style)
  v_agg[, `:=`(
    sp_rpb = (sp_runs + 300 * 1.25) / (sp_balls + 300),
    pc_rpb = (pc_runs + 300 * 1.32) / (pc_balls + 300),
    sp_wpb = (sp_wkts + 300 * 0.045) / (sp_balls + 300),
    pc_wpb = (pc_wkts + 300 * 0.050) / (pc_balls + 300)
  )]
  # Higher = venue favours spin (spin concedes fewer runs & takes more wickets relative to pace)
  v_agg[, venue_spin_adv := ((pc_rpb - sp_rpb) - 0.07) + 12.0 * ((sp_wpb - pc_wpb) + 0.005)]
  v_agg[, yr := yr_k]
  v_spin_parts[[as.character(yr_k)]] <- v_agg[, .(venue, yr, venue_spin_adv)]
}
xi_spin <- rbindlist(xi_spin_parts)
v_spin  <- rbindlist(v_spin_parts)
message(sprintf("Computed causal Spin-vs-Pace features for %d match-teams & %d venue-years in %.1fs!",
                nrow(xi_spin), nrow(v_spin), proc.time()[[3]] - t0))

# Show most spin-friendly vs pace-friendly venues in 2026!
v26 <- v_spin[yr == 2026][order(-venue_spin_adv)]
cat("\nTop 5 Spin-Friendly T20 Venues (causal as-of 2026):\n")
print(head(v26, 5))
cat("Top 5 Pace-Friendly T20 Venues (causal as-of 2026):\n")
print(tail(v26, 5))

# 2. Strict OOS T20 Ablation (2022-2026, n=7,684) ----
obj <- readRDS("C:/dev/bouncerverse/bouncerdata/models/t20_prediction_features.rds")
d <- rbindlist(list(as.data.table(obj$train), as.data.table(obj$test)), use.names = TRUE, fill = TRUE)
d <- unique(d, by = "match_id")
d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]
meta <- as.data.table(DBI::dbGetQuery(con, "SELECT match_id, gender, team_type, venue AS v_m, team1 AS t1_m, team2 AS t2_m FROM cricsheet.matches"))
d <- merge(d, meta, by = "match_id", all.x = TRUE)
d[, `:=`(is_female = as.numeric(tolower(gender) == "female"), is_club = as.numeric(tolower(team_type) == "club"))]
d <- as.data.table(prepare_prediction_features(as.data.frame(d)))
d <- d[!is.na(team1_wins)]

d <- merge(d, xi_spin, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("xi_spin_share", "xi_n_spinners", "xi_n_pacers"), c("t1_spin_sh", "t1_n_spin", "t1_n_pace"))
d <- merge(d, xi_spin, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("xi_spin_share", "xi_n_spinners", "xi_n_pacers"), c("t2_spin_sh", "t2_n_spin", "t2_n_pace"))
d <- merge(d, v_spin, by.x = c("v_m", "match_year"), by.y = c("venue", "yr"), all.x = TRUE)
d[is.na(venue_spin_adv), venue_spin_adv := 0.0]

d[, `:=`(
  spin_sh_diff      = t1_spin_sh - t2_spin_sh,
  n_spin_diff       = t1_n_spin - t2_n_spin,
  spin_x_venue_diff = (t1_spin_sh - t2_spin_sh) * venue_spin_adv
)]

excl <- c("match_id", "match_date", "match_year", "season", "created_at",
          "team1_wins", "actual_margin", "expected_margin", "outcome_winner",
          "team1_won_toss", "toss_elect_bat", "team1", "team2", "t1_m", "t2_m",
          "event_name", "match_type", "gender", "team_type", "venue", "v_m", "home_side")
spin_cols <- c("t1_spin_sh", "t2_spin_sh", "spin_sh_diff", "n_spin_diff", "venue_spin_adv", "spin_x_venue_diff")
all_num <- names(d)[vapply(d, is.numeric, logical(1L))]
base_cols <- setdiff(all_num, c(excl, spin_cols, "t1_n_spin", "t2_n_spin", "t1_n_pace", "t2_n_pace"))

mirror_d <- function(df) {
  out <- copy(df); nm <- names(out)
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) { tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp }
  }
  for (dc in grep("_diff$", nm, value = TRUE)) if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_wins" %in% nm) out[["team1_wins"]] <- 1.0 - out[["team1_wins"]]
  out
}

run_oos <- function(fcols) {
  out <- list()
  for (yr in 2022:2026) {
    tr <- d[match_year < yr]; te <- d[match_year == yr]
    tr_m <- rbind(tr, mirror_d(tr))
    w <- 0.5^(pmax(0, as.numeric(as.Date(paste0(yr, "-01-01")) - tr_m$match_date) / 365.25) / 4.5)
    m <- xgboost::xgb.train(
      list(objective = "binary:logistic", eval_metric = "logloss", tree_method = "hist",
           max_depth = 4L, eta = 0.03, subsample = 0.8, colsample_bytree = 0.7,
           min_child_weight = 20, lambda = 3.0, alpha = 0.5, nthread = 8L),
      xgboost::xgb.DMatrix(as.matrix(tr_m[, ..fcols]), label = tr_m$team1_wins, weight = w),
      nrounds = 260L, verbose = 0L
    )
    p1 <- stats::predict(m, xgboost::xgb.DMatrix(as.matrix(te[, ..fcols])))
    p2 <- stats::predict(m, xgboost::xgb.DMatrix(as.matrix(mirror_d(te)[, ..fcols])))
    p <- plogis(0.5 * (qlogis(pmin(1 - 1e-6, pmax(1e-6, p1))) - qlogis(pmin(1 - 1e-6, pmax(1e-6, p2)))))
    out[[as.character(yr)]] <- data.table(match_id = te$match_id, y = te$team1_wins, p = p)
  }
  rbindlist(out)
}

p0 <- run_oos(base_cols)
p1 <- run_oos(c(base_cols, spin_cols))
llv <- function(y, p) -(y * log(pmin(1 - 1e-6, pmax(1e-6, p))) + (1 - y) * log(pmin(1 - 1e-6, pmax(1e-6, 1 - p))))
l0 <- llv(p0$y, p0$p); l1 <- llv(p1$y, p1$p)
tt <- stats::t.test(l1 - l0)
cat(sprintf("\n================ T20 SPIN-VS-PACE VENUE MATCHUP OOS (2022-2026, n=%d) ================\n", nrow(p0)))
cat(sprintf("  Base Leak-Free Mirrored : LL=%.5f | Acc=%.2f%%\n", mean(l0), 100 * mean((p0$p >= 0.5) == p0$y)))
cat(sprintf("  +SpinVsPace VenueMatchup: LL=%.5f (dLL=%+.5f, p=%.4f) | Acc=%.2f%%\n",
            mean(l1), mean(l1 - l0), tt$p.value, 100 * mean((p1$p >= 0.5) == p1$y)))
