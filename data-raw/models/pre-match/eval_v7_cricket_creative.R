# eval_v7_cricket_creative.R
# Round 2 Bouncerverse Cricket v7:
#   1. T20 Phase-Specific Named-XI RAA (Powerplay overs 0-5, Middle 6-14, Death 15-19)
#      computed strictly causally (< match_date) from 3.14M main.cricsheet_ball_raa rows.
#   2. Bowling-Team Delivery Skill (fixing the missing bowling half of main.t20_team_skill)
#      via vectorized data.table rolling join (~50x faster than per-match R loops).
#   3. Tier-Informed Warm-Started Ridge BT (Full Member vs Associate vs Franchise Club priors).
#   4. Test Cricket 3-Class (Team1 / Draw / Team2) using strictly-causal Venue Historical
#      Draw Rate + main.venue_weather_daily 5-day rain/precipitation!

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(Matrix)
  library(xgboost)
})

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)
db_path <- "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
models_dir <- "C:/dev/bouncerverse/bouncerdata/models"

t_all <- proc.time()[[3]]
con <- DBI::dbConnect(duckdb::duckdb(), dbdir = db_path, read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

ll_bin <- function(y, p) {
  p <- pmin(1 - 1e-6, pmax(1e-6, p))
  -mean(y * log(p) + (1 - y) * log(1 - p))
}
ll_multi <- function(y_idx, P) {
  p <- pmin(1 - 1e-6, pmax(1e-6, P[cbind(seq_along(y_idx), y_idx)]))
  -mean(log(p))
}

message("=== Round 2 Bouncerverse Cricket v7 Evaluation ===")

# 1. Load metadata, named-XI player_rating_v2, and pre-match features ----
meta <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, match_date, match_type, gender, team_type, venue, team1, team2, outcome_winner, outcome_type
  FROM cricsheet.matches
  WHERE match_date IS NOT NULL AND team1 IS NOT NULL AND team2 IS NOT NULL
"))
meta[, match_date := as.Date(match_date)]
meta[, match_year := as.integer(format(match_date, "%Y"))]

# Full Member ICC countries (for tier-informed Ridge priors!)
FULL_MEMBERS <- tolower(c(
  "Australia", "England", "India", "New Zealand", "Pakistan", "South Africa",
  "Sri Lanka", "West Indies", "Bangladesh", "Zimbabwe", "Ireland", "Afghanistan"
))

# 2. T20 Phase-Specific Named-XI RAA (strictly causal < match_date!) ----
message("1. Computing strictly-causal T20 Phase-Specific Named-XI RAA (PP/Mid/Death) from 3.14M balls...")
t0 <- proc.time()[[3]]

# Aggregate per (player, match_date, phase) in DuckDB SQL -> tiny summary table in ~1-2s!
bat_phase <- as.data.table(DBI::dbGetQuery(con, "
  SELECT
    batter_id AS player_id,
    CAST(match_date AS DATE) AS match_date,
    CASE
      WHEN over_number <= 5 THEN 'pp'
      WHEN over_number <= 14 THEN 'mid'
      ELSE 'dth'
    END AS phase,
    COUNT(*) AS balls,
    SUM(raa) AS sum_raa
  FROM main.cricsheet_ball_raa
  WHERE LOWER(format) = 't20' AND batter_id IS NOT NULL AND raa IS NOT NULL
  GROUP BY 1, 2, 3
  ORDER BY 1, 3, 2
"))
bwl_phase <- as.data.table(DBI::dbGetQuery(con, "
  SELECT
    bowler_id AS player_id,
    CAST(match_date AS DATE) AS match_date,
    CASE
      WHEN over_number <= 5 THEN 'pp'
      WHEN over_number <= 14 THEN 'mid'
      ELSE 'dth'
    END AS phase,
    COUNT(*) AS balls,
    SUM(-raa) AS sum_raa
  FROM main.cricsheet_ball_raa
  WHERE LOWER(format) = 't20' AND bowler_id IS NOT NULL AND raa IS NOT NULL
  GROUP BY 1, 2, 3
  ORDER BY 1, 3, 2
"))

# Strictly causal cumulative Bayesian-shrunk RAA/ball BEFORE each date (pseudo-balls = 80)
shrink_cum <- function(dt, pseudo = 80.0) {
  setorder(dt, player_id, phase, match_date)
  dt[, `:=`(
    cum_balls = cumsum(as.numeric(balls)),
    cum_raa   = cumsum(as.numeric(sum_raa))
  ), by = .(player_id, phase)]
  dt[, rate := cum_raa / (cum_balls + pseudo)]
  dt[, .(player_id, phase, match_date, rate)]
}
bat_cum <- shrink_cum(bat_phase, pseudo = 80.0)
bwl_cum <- shrink_cum(bwl_phase, pseudo = 80.0)

# Load T20 named squads (2015+) and strictly rolling-join on snap_date <= match_date - 1!
sq_t20 <- as.data.table(DBI::dbGetQuery(con, "
  SELECT s.match_id, s.team, s.player_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
  FROM main.match_squads s
  INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('t20', 'it20') AND m.match_date >= '2015-01-01'
"))
sq_t20[, match_date := as.Date(match_date)]
sq_t20[, join_date := match_date - 1L]

agg_phase_xi <- function(cum_dt, sq_dt, prefix) {
  out_list <- list()
  for (ph in c("pp", "mid", "dth")) {
    c_sub <- cum_dt[phase == ph, .(player_id, match_date, rate)]
    setkey(c_sub, player_id, match_date)
    j <- c_sub[sq_dt, roll = TRUE, on = .(player_id, match_date = join_date)]
    j[is.na(rate), rate := 0.0]
    agg <- j[, .(
      top5 = mean(head(sort(rate, decreasing = TRUE), 5L)),
      xi   = mean(rate)
    ), by = .(match_id, team)]
    setnames(agg, c("top5", "xi"), c(paste0(prefix, "_", ph, "_top5"), paste0(prefix, "_", ph, "_xi")))
    out_list[[ph]] <- agg
  }
  Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE), out_list)
}

xi_bat_ph <- agg_phase_xi(bat_cum, sq_t20, "ph_bat")
xi_bwl_ph <- agg_phase_xi(bwl_cum, sq_t20, "ph_bwl")
xi_phase <- merge(xi_bat_ph, xi_bwl_ph, by = c("match_id", "team"), all = TRUE)
message(sprintf("   Phase-Specific Named-XI RAA computed for %d match-team rows in %.1fs!",
                nrow(xi_phase), proc.time()[[3]] - t0))

# Also load causal named-XI player_rating_v2 (same as Round 1 v6 baseline)
snaps <- as.data.table(DBI::dbGetQuery(con, "
  SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
         CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
  FROM main.player_rating_v2_snapshots
  WHERE LOWER(format) = 't20' AND as_at >= '2015-01-01'
"))
snaps[, snap_date := as.Date(snap_date)]
snaps_w <- dcast(snaps, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
bat_c <- intersect(c("batting", "batter", "bat"), names(snaps_w))[1]
bwl_c <- intersect(c("bowling", "bowler", "bowl"), names(snaps_w))[1]
setnames(snaps_w, c(bat_c, bwl_c), c("bat_r", "bwl_r"))
setkey(snaps_w, player_id, gender, snap_date)
j_pr2 <- snaps_w[sq_t20, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
pr2_team <- j_pr2[, .(
  pr2_bat_mean = mean(bat_r, na.rm = TRUE),
  pr2_bwl_mean = mean(bwl_r, na.rm = TRUE),
  pr2_bat_top6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
  pr2_bwl_top5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_
), by = .(match_id, team)]

# 3. Bowling-Team Delivery Skill via vectorized data.table rolling join ----
message("2. Loading causal Bowling-Team Delivery Skill from main.t20_team_skill (fast rolling join)...")
t_ts <- proc.time()[[3]]
bwl_sk <- as.data.table(DBI::dbGetQuery(con, "
  SELECT bowling_team_id AS team_id, CAST(match_date AS DATE) AS skill_date,
         AVG(bowling_team_runs_skill) AS bwl_runs_sk,
         AVG(bowling_team_wicket_skill) AS bwl_wkt_sk
  FROM main.t20_team_skill
  WHERE bowling_team_id IS NOT NULL
  GROUP BY 1, 2
"))
bwl_sk[, skill_date := as.Date(skill_date)]
setkey(bwl_sk, team_id, skill_date)
message(sprintf("   Loaded %d bowling team-date rows in %.1fs!", nrow(bwl_sk), proc.time()[[3]] - t_ts))

# 4. Load T20 pre-match features & join everything strictly causally ----
fp_t20 <- file.path(models_dir, "t20_prediction_features.rds")
obj_t20 <- readRDS(fp_t20)
d <- rbindlist(list(
  if (!is.null(obj_t20$train)) as.data.table(obj_t20$train) else NULL,
  if (!is.null(obj_t20$test))  as.data.table(obj_t20$test)  else NULL
), use.names = TRUE, fill = TRUE)
d <- unique(d, by = "match_id")
d[, match_date := as.Date(match_date)]
d[, match_year := as.integer(format(match_date, "%Y"))]
d <- merge(d, meta[, .(match_id, gender, team_type, venue_m = venue, team1_name = team1, team2_name = team2)],
           by = "match_id", all.x = TRUE)
d[, is_female := as.numeric(tolower(gender) == "female")]
d[, is_club   := as.numeric(tolower(team_type) == "club")]
d[, team1_id  := paste(team1_name, tolower(as.character(gender)), tolower(as.character(team_type)), sep = "__")]
d[, team2_id  := paste(team2_name, tolower(as.character(gender)), tolower(as.character(team_type)), sep = "__")]

# Strict rolling join for Bowling-Team Delivery Skill (skill_date <= match_date - 1)
# Normalize team key to match t20_team_skill's make_team_id format (lowercase_underscore)
d[, bwl_key1 := make_team_id(team1_name, tolower(as.character(gender)), "t20", tolower(as.character(team_type)))]
d[, bwl_key2 := make_team_id(team2_name, tolower(as.character(gender)), "t20", tolower(as.character(team_type)))]
d[, join_d := match_date - 1L]
j_b1 <- bwl_sk[d[, .(match_id, team_id = bwl_key1, join_d)], roll = TRUE, on = .(team_id, skill_date = join_d)]
j_b2 <- bwl_sk[d[, .(match_id, team_id = bwl_key2, join_d)], roll = TRUE, on = .(team_id, skill_date = join_d)]
message(sprintf("   Bowling-Team Delivery Skill matched %.1f%% of T20 matches!",
                100 * mean(!is.na(j_b1$bwl_runs_sk) & !is.na(j_b2$bwl_runs_sk))))
d[, `:=`(
  t1_bwl_runs_sk = fifelse(is.na(j_b1$bwl_runs_sk), 0.0, j_b1$bwl_runs_sk),
  t2_bwl_runs_sk = fifelse(is.na(j_b2$bwl_runs_sk), 0.0, j_b2$bwl_runs_sk),
  t1_bwl_wkt_sk  = fifelse(is.na(j_b1$bwl_wkt_sk), 0.0, j_b1$bwl_wkt_sk),
  t2_bwl_wkt_sk  = fifelse(is.na(j_b2$bwl_wkt_sk), 0.0, j_b2$bwl_wkt_sk)
)]
d[, `:=`(
  bwl_runs_sk_diff = t1_bwl_runs_sk - t2_bwl_runs_sk,
  bwl_wkt_sk_diff  = t1_bwl_wkt_sk - t2_bwl_wkt_sk
)]

# Join Named-XI pr2 & Phase-Specific RAA for team1 and team2
d <- merge(d, pr2_team, by.x = c("match_id", "team1_name"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("pr2_bat_mean", "pr2_bwl_mean", "pr2_bat_top6", "pr2_bwl_top5"),
         c("t1_pr2_bat", "t1_pr2_bwl", "t1_pr2_bat6", "t1_pr2_bwl5"))
d <- merge(d, pr2_team, by.x = c("match_id", "team2_name"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("pr2_bat_mean", "pr2_bwl_mean", "pr2_bat_top6", "pr2_bwl_top5"),
         c("t2_pr2_bat", "t2_pr2_bwl", "t2_pr2_bat6", "t2_pr2_bwl5"))
d[, `:=`(
  pr2_bat_diff  = t1_pr2_bat - t2_pr2_bat,
  pr2_bwl_diff  = t1_pr2_bwl - t2_pr2_bwl,
  pr2_bat6_diff = t1_pr2_bat6 - t2_pr2_bat6,
  pr2_bwl5_diff = t1_pr2_bwl5 - t2_pr2_bwl5,
  pr2_tot_diff  = (t1_pr2_bat + t1_pr2_bwl) - (t2_pr2_bat + t2_pr2_bwl)
)]

ph_cols <- setdiff(names(xi_phase), c("match_id", "team"))
d <- merge(d, xi_phase, by.x = c("match_id", "team1_name"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, ph_cols, paste0("t1_", ph_cols))
d <- merge(d, xi_phase, by.x = c("match_id", "team2_name"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, ph_cols, paste0("t2_", ph_cols))
for (pc in ph_cols) {
  d[[paste0(pc, "_diff")]] <- d[[paste0("t1_", pc)]] - d[[paste0("t2_", pc)]]
}
# Phase matchup asymmetries: Team1 PP Bat vs Team2 PP Bowl, Team1 Death Bat vs Team2 Death Bowl!
d[, `:=`(
  pp_matchup_diff  = (t1_ph_bat_pp_top5 - t2_ph_bwl_pp_top5) - (t2_ph_bat_pp_top5 - t1_ph_bwl_pp_top5),
  mid_matchup_diff = (t1_ph_bat_mid_top5 - t2_ph_bwl_mid_top5) - (t2_ph_bat_mid_top5 - t1_ph_bwl_mid_top5),
  dth_matchup_diff = (t1_ph_bat_dth_top5 - t2_ph_bwl_dth_top5) - (t2_ph_bat_dth_top5 - t1_ph_bwl_dth_top5)
)]

d <- as.data.table(prepare_prediction_features(as.data.frame(d)))
d <- d[!is.na(team1_wins)]
setorder(d, match_date, match_id)

# 5. Tier-Informed Warm-Started Ridge BT (compare Plain vs Tier-Informed!) ----
message("3. Computing Tier-Informed Warm-Started Ridge BT (2015-2026, 28-day expanding cutoffs)...")
t_r <- proc.time()[[3]]
d[, home_side := fifelse(is.finite(team1_is_home), as.numeric(team1_is_home), 0.0)]

# Build tier_priors map for all team_ids: Full Member Intl = +0.55, Associate Intl = -0.45, Club = 0.0
all_tids <- unique(rbind(
  d[, .(team_id = team1_id, tname = tolower(team1_name), tt = tolower(team_type))],
  d[, .(team_id = team2_id, tname = tolower(team2_name), tt = tolower(team_type))]
))
all_tids <- unique(all_tids, by = "team_id")
all_tids[, prior := fifelse(tt == "club", 0.0, fifelse(tname %in% FULL_MEMBERS, 0.55, -0.45))]
tier_priors <- stats::setNames(all_tids$prior, all_tids$team_id)

compute_ridge_series <- function(dt, priors = NULL) {
  target <- dt[match_year >= 2015L]
  cutoffs <- seq(min(target$match_date), max(target$match_date), by = "28 days")
  out <- vector("list", length(cutoffs))
  prev <- NULL
  for (i in seq_along(cutoffs)) {
    d0 <- cutoffs[i]
    d1 <- if (i < length(cutoffs)) cutoffs[i + 1L] else max(target$match_date) + 1L
    sub <- target[match_date >= d0 & match_date < d1]
    if (nrow(sub) == 0L) next
    fit <- fit_cricket_ridge_bt(dt, as_of_date = d0 - 1L, lambda = 5.0,
                                tier_priors = priors, prev_fit = prev)
    if (nrow(fit$ratings) == 0L) next
    prev <- fit
    rt <- fit$ratings
    m1 <- match(sub$team1_id, rt$team_id); m2 <- match(sub$team2_id, rt$team_id)
    pr1 <- if (!is.null(priors)) fifelse(is.na(priors[sub$team1_id]), 0.0, unname(priors[sub$team1_id])) else 0.0
    pr2 <- if (!is.null(priors)) fifelse(is.na(priors[sub$team2_id]), 0.0, unname(priors[sub$team2_id])) else 0.0
    th1 <- ifelse(is.na(m1), pr1, rt$bt_theta[m1])
    th2 <- ifelse(is.na(m2), pr2, rt$bt_theta[m2])
    v1  <- ifelse(is.na(m1), 1 / fit$lambda, rt$bt_var[m1])
    v2  <- ifelse(is.na(m2), 1 / fit$lambda, rt$bt_var[m2])
    fd1 <- ifelse(is.na(m1), 0.0, rt$bt_fast_delta[m1])
    fd2 <- ifelse(is.na(m2), 0.0, rt$bt_fast_delta[m2])
    eta <- (th1 - th2) + fit$home_adv * sub$home_side
    p_tmp <- predict_cricket_tempered(eta, v1, v2, sigma_form = 0.20)
    out[[i]] <- data.table(
      match_id = sub$match_id,
      r_diff = th1 - th2, r_eta = eta, r_vsum = v1 + v2,
      r_fdiff = fd1 - fd2, r_p = p_tmp
    )
  }
  rbindlist(out)
}

r_plain <- compute_ridge_series(d, priors = NULL)
setnames(r_plain, c("r_diff", "r_eta", "r_vsum", "r_fdiff", "r_p"),
         c("rp_diff", "rp_eta", "rp_vsum", "rp_fdiff", "rp_p"))
r_tier  <- compute_ridge_series(d, priors = tier_priors)
setnames(r_tier, c("r_diff", "r_eta", "r_vsum", "r_fdiff", "r_p"),
         c("rt_diff", "rt_eta", "rt_vsum", "rt_fdiff", "rt_p"))
d <- merge(d, r_plain, by = "match_id", all.x = TRUE)
d <- merge(d, r_tier,  by = "match_id", all.x = TRUE)
message(sprintf("   Both Ridge series computed in %.1fs!", proc.time()[[3]] - t_r))

# Check standalone Plain vs Tier-Informed Ridge on OOS 2022-2026!
oos_r <- d[match_year >= 2022L & !is.na(team1_wins) & !is.na(rt_p)]
cat(sprintf("\nStandalone Ridge BT OOS (2022-2026, n=%d): Plain=%.5f -> Tier-Informed=%.5f (dLL=%+.5f)\n",
            nrow(oos_r), ll_bin(oos_r$team1_wins, oos_r$rp_p), ll_bin(oos_r$team1_wins, oos_r$rt_p),
            ll_bin(oos_r$team1_wins, oos_r$rt_p) - ll_bin(oos_r$team1_wins, oos_r$rp_p)))

# 6. T20 Expanding-Window Ablation Ladder (2022-2026, exact mirror symmetry, tree_method='hist') ----
# Use FULL production numeric feature set from prepare_prediction_features() (same as eval_v6_cricket_oos.R)
excl_t20 <- c("match_id", "match_date", "match_year", "season", "created_at",
              "team1_wins", "actual_margin", "expected_margin", "outcome_winner",
              "team1_won_toss", "toss_elect_bat",
              "team1", "team2", "team1_name", "team2_name", "event_name", "match_type",
              "team1_id", "team2_id", "bwl_key1", "bwl_key2", "join_d", "gender", "team_type", "venue", "venue_m",
              "home_side", "rp_p", "rt_p",
              "t1_pr2_bat", "t1_pr2_bwl", "t1_pr2_bat6", "t1_pr2_bwl5",
              "t2_pr2_bat", "t2_pr2_bwl", "t2_pr2_bat6", "t2_pr2_bwl5")
pr2_cols <- c("pr2_bat_diff", "pr2_bwl_diff", "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_tot_diff")
rp_cols  <- c("rp_diff", "rp_eta", "rp_vsum", "rp_fdiff")
rt_cols  <- c("rt_diff", "rt_eta", "rt_vsum", "rt_fdiff")
phase_cols <- c(paste0(ph_cols, "_diff"), "pp_matchup_diff", "mid_matchup_diff", "dth_matchup_diff")
bwl_sk_cols <- c("t1_bwl_runs_sk", "t2_bwl_runs_sk", "t1_bwl_wkt_sk", "t2_bwl_wkt_sk",
                 "bwl_runs_sk_diff", "bwl_wkt_sk_diff")
new_all <- c(pr2_cols, rp_cols, rt_cols, phase_cols, bwl_sk_cols,
             paste0("t1_", ph_cols), paste0("t2_", ph_cols))
all_num_d <- names(d)[vapply(d, is.numeric, logical(1L))]
base_fcols <- setdiff(all_num_d, c(excl_t20, new_all))

mirror_t20 <- function(df) {
  out <- copy(df)
  nm <- names(out)
  for (c1 in grep("^team1_", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", c1)
    if (c2 %in% nm) { tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp }
  }
  for (c1 in grep("^t1_", nm, value = TRUE)) {
    c2 <- sub("^t1_", "t2_", c1)
    if (c2 %in% nm) { tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp }
  }
  for (dc in grep("(_diff$|_eta$)", nm, value = TRUE)) {
    if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  }
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_wins" %in% nm) out[["team1_wins"]] <- 1.0 - out[["team1_wins"]]
  out
}

eval_years <- 2022:2026
run_t20_arm <- function(fcols, label) {
  t0 <- proc.time()[[3]]
  preds <- list()
  for (yr in eval_years) {
    tr <- d[match_year < yr & !is.na(team1_wins)]
    te <- d[match_year == yr & !is.na(team1_wins)]
    if (nrow(te) == 0L) next
    tr_m <- rbind(tr, mirror_t20(tr))
    age_y <- pmax(0, as.numeric(as.Date(paste0(yr, "-01-01")) - tr_m$match_date) / 365.25)
    w_tr <- 0.5^(age_y / 4.5)

    X_tr <- as.matrix(tr_m[, ..fcols])
    X_te <- as.matrix(te[, ..fcols])
    X_te_m <- as.matrix(mirror_t20(te)[, ..fcols])

    params <- list(
      objective = "binary:logistic", eval_metric = "logloss", tree_method = "hist",
      max_depth = 4L, eta = 0.03, subsample = 0.8, colsample_bytree = 0.7,
      min_child_weight = 20, lambda = 3.0, alpha = 0.5, nthread = 8L
    )
    m <- xgboost::xgb.train(params, xgboost::xgb.DMatrix(X_tr, label = tr_m$team1_wins, weight = w_tr),
                            nrounds = 260L, verbose = 0L)
    p1 <- stats::predict(m, xgboost::xgb.DMatrix(X_te))
    p2 <- stats::predict(m, xgboost::xgb.DMatrix(X_te_m))
    p_sym <- stats::plogis(0.5 * (stats::qlogis(pmin(1 - 1e-6, pmax(1e-6, p1))) -
                                  stats::qlogis(pmin(1 - 1e-6, pmax(1e-6, p2)))))
    preds[[as.character(yr)]] <- data.table(match_id = te$match_id, p = p_sym)
  }
  res <- rbindlist(preds)
  message(sprintf("   [%s] 5-yr T20 expanding XGBoost (n_feat=%d) done in %.1fs", label, length(fcols), proc.time()[[3]] - t0))
  res
}

message("\n4. Running T20 Expanding Ablation Ladder (2022-2026, n=", nrow(oos_r), "):")
p_c0 <- run_t20_arm(base_fcols, "C0_Base_Mirror")
p_c1 <- run_t20_arm(c(base_fcols, rp_cols, pr2_cols), "C1_v6_Round1")
p_c2 <- run_t20_arm(c(base_fcols, rt_cols, pr2_cols), "C2_TierRidge")
p_c3 <- run_t20_arm(c(base_fcols, rt_cols, pr2_cols, phase_cols), "C3_Plus_PhaseXI")
p_c4 <- run_t20_arm(c(base_fcols, rt_cols, pr2_cols, bwl_sk_cols), "C4_Plus_BwlTeamSk")
p_c5 <- run_t20_arm(c(base_fcols, rt_cols, pr2_cols, phase_cols, bwl_sk_cols), "C5_Full_v7_T20")

ev <- oos_r[, .(match_id, match_year, gender, team_type, team1_wins, rt_p)]
ev <- merge(ev, p_c0[, .(match_id, p_c0 = p)], by = "match_id")
ev <- merge(ev, p_c1[, .(match_id, p_c1 = p)], by = "match_id")
ev <- merge(ev, p_c2[, .(match_id, p_c2 = p)], by = "match_id")
ev <- merge(ev, p_c3[, .(match_id, p_c3 = p)], by = "match_id")
ev <- merge(ev, p_c4[, .(match_id, p_c4 = p)], by = "match_id")
ev <- merge(ev, p_c5[, .(match_id, p_c5 = p)], by = "match_id")

# Expanding OOS blend C5 + Tier-Informed Ridge BT
ev[, p_hyb := NA_real_]
for (yr in eval_years) {
  tr <- ev[match_year < yr]
  te_i <- which(ev$match_year == yr)
  w_r <- if (nrow(tr) < 1000L) 0.15 else {
    stats::optimize(function(w) {
      L <- (1 - w) * qlogis(pmin(1 - 1e-6, pmax(1e-6, tr$p_c5))) + w * qlogis(pmin(1 - 1e-6, pmax(1e-6, tr$rt_p)))
      ll_bin(tr$team1_wins, plogis(L))
    }, c(0, 0.5))$minimum
  }
  L_te <- (1 - w_r) * qlogis(pmin(1 - 1e-6, pmax(1e-6, ev$p_c5[te_i]))) +
          w_r * qlogis(pmin(1 - 1e-6, pmax(1e-6, ev$rt_p[te_i])))
  ev$p_hyb[te_i] <- plogis(L_te)
}

cat("\n================ T20 CRICKET OOS 2022-2026 (n=", nrow(ev), ") ================\n", sep = "")
l0_vec <- -(ev$team1_wins * log(pmin(1 - 1e-6, pmax(1e-6, ev$p_c0))) + (1 - ev$team1_wins) * log(pmin(1 - 1e-6, pmax(1e-6, 1 - ev$p_c0))))
l1_vec <- -(ev$team1_wins * log(pmin(1 - 1e-6, pmax(1e-6, ev$p_c1))) + (1 - ev$team1_wins) * log(pmin(1 - 1e-6, pmax(1e-6, 1 - ev$p_c1))))
for (pair in list(
  c("C0_Base_Mirror", "p_c0"),
  c("C1_v6_Round1", "p_c1"),
  c("C2_TierRidge", "p_c2"),
  c("C3_Plus_PhaseXI", "p_c3"),
  c("C4_Plus_BwlTeamSk", "p_c4"),
  c("C5_Full_v7_T20", "p_c5"),
  c("C6_v7_Hybrid_OOS", "p_hyb")
)) {
  p <- pmin(1 - 1e-6, pmax(1e-6, ev[[pair[2]]]))
  lv <- -(ev$team1_wins * log(p) + (1 - ev$team1_wins) * log(1 - p))
  d0 <- lv - l0_vec; d1 <- lv - l1_vec
  p0 <- if (sd(d0) > 1e-12) stats::t.test(d0)$p.value else 1.0
  p1 <- if (sd(d1) > 1e-12) stats::t.test(d1)$p.value else 1.0
  cat(sprintf("%-20s | LL=%.5f | dBase=%+.5f (p=%.4f) | dR1=%+.5f (p=%.4f) | Acc=%.2f%%\n",
              pair[1], mean(lv), mean(d0), p0, mean(d1), p1, 100 * mean((p >= 0.5) == ev$team1_wins)))
}

cat("\n--- T20 Gender x TeamType Cuts (v6_R1 vs v7_Hyb) ---\n")
for (g_k in unique(ev$gender)) {
  for (t_k in unique(ev$team_type)) {
    sub <- ev[gender == g_k & team_type == t_k]
    if (nrow(sub) < 100L) next
    cat(sprintf("  %-6s %-13s (n=%4d): Base=%.5f | v6_R1=%.5f | v7_Hyb=%.5f (dR1=%+.5f)\n",
                g_k, t_k, nrow(sub),
                ll_bin(sub$team1_wins, sub$p_c0),
                ll_bin(sub$team1_wins, sub$p_c1),
                ll_bin(sub$team1_wins, sub$p_hyb),
                ll_bin(sub$team1_wins, sub$p_hyb) - ll_bin(sub$team1_wins, sub$p_c1)))
  }
}

# 7. TEST CRICKET 3-CLASS (Team1 / Draw / Team2) + Venue Draw Rate + Weather Rain ----
message("\n5. Evaluating Test Cricket 3-Class (Venue Historical Draw Rate + 5-Day Rain Forecast)...")
test_m <- meta[tolower(match_type) %in% c("test", "mdm") & match_year >= 2005L]
test_m[, y3 := fifelse(is.na(outcome_winner) | outcome_winner == "" | tolower(outcome_type) == "draw", 2L,
               fifelse(outcome_winner == team1, 1L, 3L))]
setorder(test_m, match_date, match_id)

# Strictly causal venue draw rate (shrunk toward global 0.22 with pseudo=10 matches)
test_m[, is_draw := as.numeric(y3 == 2L)]
test_m[, `:=`(
  v_prev_n = seq_len(.N) - 1L,
  v_prev_d = cumsum(is_draw) - is_draw
), by = venue]
test_m[, venue_draw_rate := (v_prev_d + 10 * 0.22) / (v_prev_n + 10)]

# Join 5-day rain/precipitation from main.venue_weather_daily (days 0..4 of Test match!)
wx <- as.data.table(DBI::dbGetQuery(con, "
  SELECT venue, CAST(date AS DATE) AS wx_date, precip_total, precip_hours, rain_sum, wind_max_kmh, cloud_cover
  FROM main.venue_weather_daily
"))
wx[, wx_date := as.Date(wx_date)]
# Aggregate 5-day match window (match_date .. match_date + 4) per Test match
test_days <- test_m[, .(wx_date = seq(match_date, match_date + 4L, by = "1 day")), by = .(match_id, venue)]
twx <- merge(test_days, wx, by = c("venue", "wx_date"), all.x = TRUE)
twx_agg <- twx[, .(
  wx_days_cov   = sum(!is.na(precip_total)),
  wx_precip_5d  = sum(precip_total, na.rm = TRUE),
  wx_rain_hrs5d = sum(precip_hours, na.rm = TRUE),
  wx_rain_days  = sum(precip_total >= 5.0, na.rm = TRUE),
  wx_cloud_mean = mean(cloud_cover, na.rm = TRUE)
), by = match_id]
test_m <- merge(test_m, twx_agg, by = "match_id", all.x = TRUE)
test_m[wx_days_cov == 0L, `:=`(wx_precip_5d = NA_real_, wx_rain_hrs5d = NA_real_, wx_rain_days = NA_real_)]

# Join Test pre-match features (Elo etc.)
fp_test <- file.path(models_dir, "test_prediction_features.rds")
if (file.exists(fp_test)) {
  obj_tf <- readRDS(fp_test)
  tf <- rbindlist(list(
    if (!is.null(obj_tf$train)) as.data.table(obj_tf$train) else NULL,
    if (!is.null(obj_tf$test))  as.data.table(obj_tf$test)  else NULL
  ), use.names = TRUE, fill = TRUE)
  tf <- unique(tf, by = "match_id")
  tf <- as.data.table(prepare_prediction_features(as.data.frame(tf)))
  keep_tf <- setdiff(names(tf), c("match_date", "venue", "team1", "team2", "match_year", "outcome_winner", "outcome_type", "match_type"))
  test_j <- merge(test_m, tf[, ..keep_tf], by = "match_id", all.x = TRUE)
  test_j <- test_j[!is.na(elo_diff_result)]
  t_base_cols <- intersect(c("elo_diff_result", "team1_elo_result", "team2_elo_result",
                             "team1_is_home", "team2_is_home", "is_neutral_venue",
                             "team1_form_last5", "team2_form_last5", "form_diff"), names(test_j))
  t_vd_cols <- c(t_base_cols, "venue_draw_rate")
  t_wx_cols <- c(t_base_cols, "venue_draw_rate", "wx_precip_5d", "wx_rain_hrs5d", "wx_rain_days", "wx_cloud_mean")

  run_test3 <- function(fcols) {
    out <- list()
    for (yr in 2019:2026) {
      tr <- test_j[match_year < yr]
      te <- test_j[match_year == yr]
      if (nrow(te) == 0L || nrow(tr) < 100L) next
      # Mirror rows (swap team1/team2 -> y3 1<->3, draw 2 unchanged)
      tr_m <- copy(tr)
      if (all(c("team1_elo_result", "team2_elo_result") %in% names(tr_m))) {
        tmp <- tr_m$team1_elo_result; tr_m$team1_elo_result <- tr_m$team2_elo_result; tr_m$team2_elo_result <- tmp
      }
      if (all(c("team1_is_home", "team2_is_home") %in% names(tr_m))) {
        tmp <- tr_m$team1_is_home; tr_m$team1_is_home <- tr_m$team2_is_home; tr_m$team2_is_home <- tmp
      }
      if (all(c("team1_form_last5", "team2_form_last5") %in% names(tr_m))) {
        tmp <- tr_m$team1_form_last5; tr_m$team1_form_last5 <- tr_m$team2_form_last5; tr_m$team2_form_last5 <- tmp
      }
      for (dc in intersect(c("elo_diff_result", "form_diff"), names(tr_m))) tr_m[[dc]] <- -tr_m[[dc]]
      tr_m[, y3 := fifelse(y3 == 1L, 3L, fifelse(y3 == 3L, 1L, 2L))]
      tr_all <- rbind(tr, tr_m)

      params <- list(objective = "multi:softprob", num_class = 3L, eval_metric = "mlogloss",
                     tree_method = "hist", max_depth = 3L, eta = 0.03, subsample = 0.8,
                     colsample_bytree = 0.8, min_child_weight = 15, lambda = 4.0, nthread = 4L)
      m <- xgboost::xgb.train(params, xgboost::xgb.DMatrix(as.matrix(tr_all[, ..fcols]), label = tr_all$y3 - 1L),
                              nrounds = 180L, verbose = 0L)
      P <- stats::predict(m, xgboost::xgb.DMatrix(as.matrix(te[, ..fcols])))
      if (!is.matrix(P)) P <- matrix(P, nrow = nrow(te), ncol = 3L, byrow = TRUE)
      out[[as.character(yr)]] <- data.table(match_id = te$match_id, y3 = te$y3, p1 = P[, 1], pD = P[, 2], p2 = P[, 3],
                                            has_wx = !is.na(te$wx_precip_5d))
    }
    rbindlist(out)
  }

  pt_base <- run_test3(t_base_cols)
  pt_vd   <- run_test3(t_vd_cols)
  pt_wx   <- run_test3(t_wx_cols)
  l_tb <- ll_multi(pt_base$y3, cbind(pt_base$p1, pt_base$pD, pt_base$p2))
  l_tv <- ll_multi(pt_vd$y3,   cbind(pt_vd$p1,   pt_vd$pD,   pt_vd$p2))
  l_tw <- ll_multi(pt_wx$y3,   cbind(pt_wx$p1,   pt_wx$pD,   pt_wx$p2))
  ld_b <- ll_bin(as.numeric(pt_base$y3 == 2L), pt_base$pD)
  ld_v <- ll_bin(as.numeric(pt_vd$y3 == 2L),   pt_vd$pD)
  ld_w <- ll_bin(as.numeric(pt_wx$y3 == 2L),   pt_wx$pD)
  cat(sprintf("\n================ TEST CRICKET 3-CLASS OOS 2019-2026 (n=%d, wx_cov=%.1f%%) ================\n",
              nrow(pt_base), 100 * mean(pt_wx$has_wx)))
  cat(sprintf("  Base Elo 3-Class              : mLL=%.5f | Draw LL=%.5f\n", l_tb, ld_b))
  cat(sprintf("  +VenueDraw (strictly causal)  : mLL=%.5f (dLL=%+.5f) | Draw LL=%.5f (dDraw=%+.5f)\n",
              l_tv, l_tv - l_tb, ld_v, ld_v - ld_b))
  cat(sprintf("  +Oracle 5d Rain (upper bound) : mLL=%.5f (dLL=%+.5f) | Draw LL=%.5f (dDraw=%+.5f)\n",
              l_tw, l_tw - l_tb, ld_w, ld_w - ld_b))
}

message(sprintf("\nTotal Cricket v7 wall time: %.1fs", proc.time()[[3]] - t_all))
