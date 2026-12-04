# eval_v7_cricket_vs_betfair.R
# First-Ever Betfair Exchange Closing-Line Benchmark & Market-Residual Regression
# for Bouncerverse Cricket (T20 OOS 2022-2026) — combining ALL v7 winners:
#   1. Tier-Informed Warm-Started Ridge BT (bouncer::fit_cricket_ridge_bt)
#   2. Named-XI player_rating_v2 Composition
#   3. Phase-Specific Named-XI RAA (PP / Mid / Death from 3.14M cricsheet_ball_raa)
#   4. Strictly-Causal Data-Driven Pace-vs-Spin Bowler Classification x Venue Spin-Friendliness
#      (bouncer::infer_bowler_spin_prob — fixes 0/13,429 NULL bowling_style!)
#
# Benchmark ONLY (never a model input): joins local Betfair Historical Cricket
# MATCH_ODDS closing prices (C:/dev/local_odds_cache/betfair/).

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(Matrix)
  library(xgboost)
  library(oddsdata)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

t_all <- proc.time()[[3]]
message("=== First-Ever Bouncerverse T20 Cricket v7 Combined + Betfair Closing Benchmark ===")

# 1. Refresh/load Betfair Cricket closing parquet from local cache ----
bf_full <- "C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"
bf_snap <- "C:/dev/local_odds_cache/betfair/betfair_cricket_snapshot.parquet"
bf_dir  <- "C:/dev/local_odds_cache/betfair/cricket_bz2"
if (!file.exists(bf_full) && dir.exists(bf_dir)) {
  system2("python", c("C:/dev/oddsdata/inst/scripts/parse_betfair_bz2_fast.py", bf_dir, bf_snap))
}
bf_path <- if (file.exists(bf_full)) bf_full else bf_snap
bf_raw <- as.data.table(read_parquet(bf_path))
mo <- bf_raw[market_type == "MATCH_ODDS" & is.finite(closing_fair_p) & closing_ltp > 1.0]
mo[, n_r := .N, by = market_id]
# Keep clean 2-way cricket matches (T20/ODI; excludes 3-way Test/First-Class with "The Draw")
mo2 <- mo[n_r == 2L]

norm_team <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b)", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|men|xi)\\b", "", s)
  s <- gsub("[^a-z0-9]+", " ", s)
  s <- trimws(gsub("\\s+", " ", s))
  paste0(s, ifelse(is_w, " [w]", " [m]"))
}

mo2[, `:=`(bf_date = as.Date(substr(as.character(open_date), 1, 10)),
           ev_w = grepl("\\b(women|woman|\\(w\\)|wbbl|wpl|womens)\\b", tolower(event_name)))]
mo2[, r_norm := norm_team(runner_name, ifelse(ev_w, "female", "male"))]
# Build both runner orders per market_id for instant exact matching
m_idx <- mo2[, .(r1 = r_norm[1], r2 = r_norm[2],
                 p1 = closing_fair_p[1], p2 = closing_fair_p[2],
                 o1 = closing_ltp[1], o2 = closing_ltp[2],
                 s1 = status[1], s2 = status[2],
                 bf_date = bf_date[1], ev_name = event_name[1]), by = market_id]
bf_pair <- rbind(
  m_idx[, .(market_id, bf_date, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2, bf_s1 = s1, bf_s2 = s2)],
  m_idx[, .(market_id, bf_date, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1, bf_s1 = s2, bf_s2 = s1)]
)
message(sprintf("Loaded %d clean 2-way Betfair Cricket MATCH_ODDS markets (%s to %s)",
                nrow(m_idx), min(m_idx$bf_date, na.rm = TRUE), max(m_idx$bf_date, na.rm = TRUE)))

# 2. Build ALL v7 T20 features cleanly (Tier Ridge + pr2 + Phase XI + Spin-vs-Pace) ----
meta <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, match_date, match_type, gender, team_type, venue AS v_m, team1 AS t1_m, team2 AS t2_m
  FROM cricsheet.matches WHERE match_date IS NOT NULL
"))
meta[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]

# 2a. Phase-Specific Named-XI RAA
bat_ph <- as.data.table(DBI::dbGetQuery(con, "
  SELECT batter_id AS player_id, CAST(match_date AS DATE) AS match_date,
         CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END AS phase,
         COUNT(*) AS balls, SUM(raa) AS sum_raa
  FROM main.cricsheet_ball_raa WHERE LOWER(format) = 't20' AND batter_id IS NOT NULL AND raa IS NOT NULL
  GROUP BY 1, 2, 3
"))
bwl_ph <- as.data.table(DBI::dbGetQuery(con, "
  SELECT bowler_id AS player_id, CAST(match_date AS DATE) AS match_date,
         CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END AS phase,
         COUNT(*) AS balls, SUM(-raa) AS sum_raa
  FROM main.cricsheet_ball_raa WHERE LOWER(format) = 't20' AND bowler_id IS NOT NULL AND raa IS NOT NULL
  GROUP BY 1, 2, 3
"))
shrink_cum <- function(dt, pseudo = 80.0) {
  setorder(dt, player_id, phase, match_date)
  dt[, `:=`(cb = cumsum(as.numeric(balls)), cr = cumsum(as.numeric(sum_raa))), by = .(player_id, phase)]
  dt[, rate := cr / (cb + pseudo)]
  dt[, .(player_id, phase, match_date, rate)]
}
bat_c <- shrink_cum(bat_ph); bwl_c <- shrink_cum(bwl_ph)

sq_t20 <- as.data.table(DBI::dbGetQuery(con, "
  SELECT s.match_id, s.team, s.player_id, CAST(m.match_date AS DATE) AS match_date,
         LOWER(m.gender) AS gender, EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr
  FROM main.match_squads s INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('t20', 'it20') AND m.match_date >= '2015-01-01'
"))
sq_t20[, `:=`(match_date = as.Date(match_date), join_date = as.Date(match_date) - 1L)]

agg_ph <- function(cum_dt, prefix) {
  parts <- lapply(c("pp", "mid", "dth"), function(ph) {
    cs <- cum_dt[phase == ph, .(player_id, match_date, rate)]
    setkey(cs, player_id, match_date)
    j <- cs[sq_t20, roll = TRUE, on = .(player_id, match_date = join_date)]
    j[is.na(rate), rate := 0.0]
    a <- j[, .(top5 = mean(head(sort(rate, decreasing = TRUE), 5L))), by = .(match_id, team)]
    setnames(a, "top5", paste0(prefix, "_", ph))
    a
  })
  Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE), parts)
}
xi_ph <- merge(agg_ph(bat_c, "ph_bat"), agg_ph(bwl_c, "ph_bwl"), by = c("match_id", "team"), all = TRUE)

# 2b. Causal player_rating_v2
snaps <- as.data.table(DBI::dbGetQuery(con, "
  SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
         CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
  FROM main.player_rating_v2_snapshots WHERE LOWER(format) = 't20' AND as_at >= '2015-01-01'
"))
snaps[, snap_date := as.Date(snap_date)]
sw <- dcast(snaps, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
setnames(sw, c(intersect(c("batting", "batter", "bat"), names(sw))[1],
               intersect(c("bowling", "bowler", "bowl"), names(sw))[1]), c("bat_r", "bwl_r"))
setkey(sw, player_id, gender, snap_date)
j_pr2 <- sw[sq_t20, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
pr2_t <- j_pr2[, .(
  pr2_bat6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
  pr2_bwl5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_
), by = .(match_id, team)]

# 2c. Causal Spin-vs-Pace Venue Matchup (bouncer::infer_bowler_spin_prob!)
b_yr <- as.data.table(DBI::dbGetQuery(con, "
  SELECT d.bowler_id, EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr,
         COUNT(*) AS balls, SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets,
         SUM(CASE WHEN LOWER(d.wicket_kind) = 'stumped' THEN 1 ELSE 0 END) AS stumpings,
         SUM(CASE WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over <= 1) OR (LOWER(m.match_type) IN ('odi','odm') AND d.over <= 5) OR (LOWER(m.match_type) IN ('test','mdm') AND d.over <= 15) THEN 1 ELSE 0 END) AS open_over_balls,
         SUM(CASE WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over BETWEEN 6 AND 14) OR (LOWER(m.match_type) IN ('odi','odm') AND d.over BETWEEN 11 AND 39) OR (LOWER(m.match_type) IN ('test','mdm') AND d.over > 20) THEN 1 ELSE 0 END) AS mid_over_balls,
         SUM(CASE WHEN d.noballs > 0 THEN 1 ELSE 0 END) AS noballs,
         SUM(CASE WHEN d.wides > 0 THEN 1 ELSE 0 END) AS wides
  FROM cricsheet.deliveries d INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
  WHERE d.bowler_id IS NOT NULL AND m.match_date IS NOT NULL GROUP BY 1, 2
"))
v_bwl <- as.data.table(DBI::dbGetQuery(con, "
  SELECT m.venue, d.bowler_id, EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr,
         COUNT(*) AS balls, SUM(d.runs_total) AS runs, SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets
  FROM cricsheet.deliveries d INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('t20','it20') AND d.bowler_id IS NOT NULL AND m.venue IS NOT NULL GROUP BY 1, 2, 3
"))
xi_sp_l <- list(); v_sp_l <- list()
for (yr_k in 2016:2026) {
  bp <- b_yr[yr < yr_k, .(balls=sum(balls), wickets=sum(wickets), stumpings=sum(stumpings),
                          open_over_balls=sum(open_over_balls), mid_over_balls=sum(mid_over_balls),
                          noballs=sum(noballs), wides=sum(wides)), by = bowler_id]
  if (nrow(bp) == 0L) next
  sp <- infer_bowler_spin_prob(bp)
  sq_y <- merge(sq_t20[yr == yr_k], sp[, .(player_id = bowler_id, spin_prob, b_balls = balls)], by = "player_id", all.x = TRUE)
  sq_y[is.na(b_balls), b_balls := 0]; sq_y[is.na(spin_prob), spin_prob := 0.38]; sq_y[, bw := sqrt(pmax(0, b_balls))]
  xi_sp_l[[as.character(yr_k)]] <- sq_y[, .(xi_spin_sh = if (sum(bw) > 0) sum(bw * spin_prob) / sum(bw) else 0.38,
                                            xi_n_spin = sum(spin_prob >= 0.60 & b_balls >= 60)), by = .(match_id, team)]
  vb <- merge(v_bwl[yr < yr_k], sp[, .(bowler_id, spin_prob)], by = "bowler_id", all.x = TRUE)
  vb[is.na(spin_prob), spin_prob := 0.38]
  va <- vb[, .(sb = sum(balls * spin_prob), sr = sum(runs * spin_prob), sw = sum(wickets * spin_prob),
               pb = sum(balls * (1 - spin_prob)), pr = sum(runs * (1 - spin_prob)), pw = sum(wickets * (1 - spin_prob))), by = venue]
  va[, venue_spin_adv := (((pr + 300*1.32)/(pb + 300) - (sr + 300*1.25)/(sb + 300)) - 0.07) +
                         12.0 * (((sw + 300*0.045)/(sb + 300) - (pw + 300*0.050)/(pb + 300)) + 0.005)]
  va[, yr := yr_k]
  v_sp_l[[as.character(yr_k)]] <- va[, .(venue, yr, venue_spin_adv)]
}
xi_spin <- rbindlist(xi_sp_l); v_spin <- rbindlist(v_sp_l)

# 3. Assemble master T20 table + Tier-Informed Ridge BT ----
obj <- readRDS("C:/dev/bouncerverse/bouncerdata/models/t20_prediction_features.rds")
d <- unique(rbindlist(list(as.data.table(obj$train), as.data.table(obj$test)), use.names = TRUE, fill = TRUE), by = "match_id")
d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]
d <- merge(d, meta[, .(match_id, gender, team_type, v_m, t1_m, t2_m)], by = "match_id", all.x = TRUE)
d[, `:=`(is_female = as.numeric(tolower(gender) == "female"), is_club = as.numeric(tolower(team_type) == "club"),
         team1_id = paste(t1_m, tolower(gender), tolower(team_type), sep = "__"),
         team2_id = paste(t2_m, tolower(gender), tolower(team_type), sep = "__"))]
d <- as.data.table(prepare_prediction_features(as.data.frame(d)))
d <- d[!is.na(team1_wins)]
setorder(d, match_date, match_id)

# Tier-informed warm-started Ridge BT
FM <- tolower(c("Australia","England","India","New Zealand","Pakistan","South Africa","Sri Lanka","West Indies","Bangladesh","Zimbabwe","Ireland","Afghanistan"))
atids <- unique(rbind(d[, .(team_id = team1_id, tn = tolower(t1_m), tt = tolower(team_type))],
                      d[, .(team_id = team2_id, tn = tolower(t2_m), tt = tolower(team_type))]), by = "team_id")
tp <- stats::setNames(fifelse(atids$tt == "club", 0.0, fifelse(atids$tn %in% FM, 0.55, -0.45)), atids$team_id)
d[, home_side := fifelse(is.finite(team1_is_home), as.numeric(team1_is_home), 0.0)]
cutoffs <- seq(min(d[match_year >= 2015L]$match_date), max(d$match_date), by = "28 days")
r_l <- vector("list", length(cutoffs)); prev <- NULL
for (i in seq_along(cutoffs)) {
  d0 <- cutoffs[i]; d1 <- if (i < length(cutoffs)) cutoffs[i + 1L] else max(d$match_date) + 1L
  sub <- d[match_date >= d0 & match_date < d1]
  if (nrow(sub) == 0L) next
  fit <- fit_cricket_ridge_bt(d, as_of_date = d0 - 1L, lambda = 5.0, tier_priors = tp, prev_fit = prev)
  if (nrow(fit$ratings) == 0L) next
  prev <- fit; rt <- fit$ratings
  m1 <- match(sub$team1_id, rt$team_id); m2 <- match(sub$team2_id, rt$team_id)
  pr1 <- fifelse(is.na(tp[sub$team1_id]), 0, unname(tp[sub$team1_id]))
  pr2 <- fifelse(is.na(tp[sub$team2_id]), 0, unname(tp[sub$team2_id]))
  th1 <- ifelse(is.na(m1), pr1, rt$bt_theta[m1]); th2 <- ifelse(is.na(m2), pr2, rt$bt_theta[m2])
  v1  <- ifelse(is.na(m1), 1/fit$lambda, rt$bt_var[m1]); v2 <- ifelse(is.na(m2), 1/fit$lambda, rt$bt_var[m2])
  fd1 <- ifelse(is.na(m1), 0, rt$bt_fast_delta[m1]); fd2 <- ifelse(is.na(m2), 0, rt$bt_fast_delta[m2])
  eta <- (th1 - th2) + fit$home_adv * sub$home_side
  r_l[[i]] <- data.table(match_id = sub$match_id, rt_diff = th1 - th2, rt_eta = eta, rt_vsum = v1 + v2,
                         rt_fdiff = fd1 - fd2, rt_p = predict_cricket_tempered(eta, v1, v2, sigma_form = 0.20))
}
d <- merge(d, rbindlist(r_l), by = "match_id", all.x = TRUE)

# Join pr2, Phase XI, Spin-vs-Pace
d <- merge(d, pr2_t, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("pr2_bat6", "pr2_bwl5"), c("t1_pr2_bat6", "t1_pr2_bwl5"))
d <- merge(d, pr2_t, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("pr2_bat6", "pr2_bwl5"), c("t2_pr2_bat6", "t2_pr2_bwl5"))
d <- merge(d, xi_ph, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
phn <- setdiff(names(xi_ph), c("match_id", "team"))
setnames(d, phn, paste0("t1_", phn))
d <- merge(d, xi_ph, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, phn, paste0("t2_", phn))
d <- merge(d, xi_spin, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("xi_spin_sh", "xi_n_spin"), c("t1_spin_sh", "t1_n_spin"))
d <- merge(d, xi_spin, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, c("xi_spin_sh", "xi_n_spin"), c("t2_spin_sh", "t2_n_spin"))
d <- merge(d, v_spin, by.x = c("v_m", "match_year"), by.y = c("venue", "yr"), all.x = TRUE)
d[is.na(venue_spin_adv), venue_spin_adv := 0.0]

d[, `:=`(
  pr2_bat6_diff = t1_pr2_bat6 - t2_pr2_bat6,
  pr2_bwl5_diff = t1_pr2_bwl5 - t2_pr2_bwl5,
  pp_bat_diff   = t1_ph_bat_pp - t2_ph_bat_pp,
  mid_bat_diff  = t1_ph_bat_mid - t2_ph_bat_mid,
  dth_bat_diff  = t1_ph_bat_dth - t2_ph_bat_dth,
  pp_bwl_diff   = t1_ph_bwl_pp - t2_ph_bwl_pp,
  mid_bwl_diff  = t1_ph_bwl_mid - t2_ph_bwl_mid,
  dth_bwl_diff  = t1_ph_bwl_dth - t2_ph_bwl_dth,
  spin_sh_diff  = t1_spin_sh - t2_spin_sh,
  n_spin_diff   = t1_n_spin - t2_n_spin,
  spin_x_venue_diff = (t1_spin_sh - t2_spin_sh) * venue_spin_adv
)]

# 4. Run Leak-Free Expanding T20 OOS (2022-2026): Base vs Combined v7 (3-seed) ----
excl <- c("match_id", "match_date", "match_year", "season", "created_at",
          "team1_wins", "actual_margin", "expected_margin", "outcome_winner",
          "team1_won_toss", "toss_elect_bat", "team1", "team2", "t1_m", "t2_m",
          "team1_id", "team2_id", "event_name", "match_type", "gender", "team_type",
          "venue", "v_m", "home_side", "rt_p",
          "t1_pr2_bat6", "t1_pr2_bwl5", "t2_pr2_bat6", "t2_pr2_bwl5",
          paste0("t1_", phn), paste0("t2_", phn), "t1_n_spin", "t2_n_spin")
v7_add <- c("rt_diff", "rt_eta", "rt_vsum", "rt_fdiff",
            "pr2_bat6_diff", "pr2_bwl5_diff",
            "pp_bat_diff", "mid_bat_diff", "dth_bat_diff", "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
            "t1_spin_sh", "t2_spin_sh", "spin_sh_diff", "n_spin_diff", "venue_spin_adv", "spin_x_venue_diff")
all_num <- names(d)[vapply(d, is.numeric, logical(1L))]
base_cols <- setdiff(all_num, c(excl, v7_add))

mirror_d <- function(df) {
  out <- copy(df); nm <- names(out)
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) { tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp }
  }
  for (dc in grep("(_diff$|_eta$)", nm, value = TRUE)) if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_wins" %in% nm) out[["team1_wins"]] <- 1.0 - out[["team1_wins"]]
  out
}

run_oos <- function(fcols, seeds = c(42L, 101L, 777L)) {
  out <- list()
  for (yr in 2022:2026) {
    tr <- d[match_year < yr]; te <- d[match_year == yr]
    tr_m <- rbind(tr, mirror_d(tr))
    w <- 0.5^(pmax(0, as.numeric(as.Date(paste0(yr, "-01-01")) - tr_m$match_date) / 365.25) / 4.5)
    dtr <- xgboost::xgb.DMatrix(as.matrix(tr_m[, ..fcols]), label = tr_m$team1_wins, weight = w)
    d1 <- xgboost::xgb.DMatrix(as.matrix(te[, ..fcols]))
    d2 <- xgboost::xgb.DMatrix(as.matrix(mirror_d(te)[, ..fcols]))
    p_acc <- numeric(nrow(te))
    for (sd_i in seeds) {
      m <- xgboost::xgb.train(
        list(objective = "binary:logistic", eval_metric = "logloss", tree_method = "hist",
             max_depth = 4L, eta = 0.03, subsample = 0.8, colsample_bytree = 0.7,
             min_child_weight = 20, lambda = 3.0, alpha = 0.5, nthread = 8L, seed = sd_i),
        dtr, nrounds = 260L, verbose = 0L
      )
      p1 <- stats::predict(m, d1); p2 <- stats::predict(m, d2)
      p_acc <- p_acc + plogis(0.5 * (qlogis(pmin(1 - 1e-6, pmax(1e-6, p1))) - qlogis(pmin(1 - 1e-6, pmax(1e-6, p2))))) / length(seeds)
    }
    out[[as.character(yr)]] <- data.table(match_id = te$match_id, p = p_acc)
  }
  rbindlist(out)
}

p_base <- run_oos(base_cols, seeds = c(42L, 101L, 777L))
p_v7   <- run_oos(c(base_cols, v7_add), seeds = c(42L, 101L, 777L))

# Betfair-residual-guided v9 Linear-Physics Head (NEVER clips extreme International tails
# like min_child_weight=20 trees! Separate Intl vs Club slopes, strictly expanding OOS 2022-2026!)
lin_cols <- intersect(c(
  "elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
  "pr2_bat6_diff", "pr2_bwl5_diff",
  "pp_bat_diff", "mid_bat_diff", "dth_bat_diff", "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
  "spin_sh_diff", "spin_x_venue_diff", "team1_is_home",
  "bat_scoring_diff", "bowl_economy_diff", "runs_skill_diff", "wicket_skill_diff"
), names(d))

run_linear_physics <- function(cols) {
  out <- list()
  for (yr in 2022:2026) {
    tr_all <- d[match_year < yr]; te_all <- d[match_year == yr]
    p_te <- rep(0.5, nrow(te_all))
    # Separate calibration/slopes for International vs Franchise Club (huge structural split!)
    for (ic in c(0, 1)) {
      tr <- tr_all[is_club == ic]; te_idx <- which(te_all$is_club == ic)
      if (length(te_idx) == 0L || nrow(tr) < 100L) next
      te <- te_all[te_idx]
      # Standardize symmetrically (zero mean, train SD; NA -> 0 neutral diff)
      Xtr <- as.matrix(tr[, ..cols]); Xte <- as.matrix(te[, ..cols])
      sdv <- apply(Xtr, 2, function(z) stats::sd(z, na.rm = TRUE))
      sdv[!is.finite(sdv) | sdv < 1e-6] <- 1.0
      for (j in seq_along(cols)) {
        Xtr[, j] <- ifelse(is.finite(Xtr[, j]), Xtr[, j], 0.0) / sdv[j]
        Xte[, j] <- ifelse(is.finite(Xte[, j]), Xte[, j], 0.0) / sdv[j]
      }
      # Exact mirror symmetry (y, X) + (1-y, -X) => zero intercept by construction!
      Xfit <- rbind(Xtr, -Xtr)
      yfit <- c(tr$team1_wins, 1.0 - tr$team1_wins)
      age_y <- pmax(0, as.numeric(as.Date(paste0(yr, "-01-01")) - tr$match_date) / 365.25)
      wfit <- rep(0.5^(age_y / 5.0), 2L)
      # L2-regularized logistic via BFGS
      lam <- 15.0
      obj <- function(b) {
        eta <- pmin(20, pmax(-20, as.numeric(Xfit %*% b)))
        p <- stats::plogis(eta)
        -sum(wfit * (yfit * log(pmax(1e-7, p)) + (1 - yfit) * log(pmax(1e-7, 1 - p)))) / sum(wfit) +
          0.5 * lam / nrow(tr) * sum(b^2)
      }
      gr <- function(b) {
        eta <- pmin(20, pmax(-20, as.numeric(Xfit %*% b)))
        p <- stats::plogis(eta)
        as.numeric(crossprod(Xfit, wfit * (p - yfit))) / sum(wfit) + (lam / nrow(tr)) * b
      }
      opt <- stats::optim(rep(0, ncol(Xfit)), obj, gr, method = "BFGS")
      p_te[te_idx] <- stats::plogis(as.numeric(Xte %*% opt$par))
    }
    out[[as.character(yr)]] <- data.table(match_id = te_all$match_id, p = p_te)
  }
  rbindlist(out)
}

p_lin <- run_linear_physics(lin_cols)

oos <- merge(d[match_year >= 2022L], p_base[, .(match_id, p_base = p)], by = "match_id")
oos <- merge(oos, p_v7[, .(match_id, p_v7 = p)], by = "match_id")
oos <- merge(oos, p_lin[, .(match_id, p_lin = p)], by = "match_id")

# Strictly expanding OOS logit blend of v9 Linear-Physics + v7 Full XGBoost (separate Intl vs Club!)
lgt_c <- function(p) qlogis(pmin(1 - 1e-6, pmax(1e-6, p)))
llv <- function(y, p) -(y * log(pmin(1 - 1e-6, pmax(1e-6, p))) + (1 - y) * log(pmin(1 - 1e-6, pmax(1e-6, 1 - p))))
oos[, p_v9 := NA_real_]
for (yr in 2022:2026) {
  for (ic in c(0, 1)) {
    tr <- oos[match_year < yr & is_club == ic]
    te_i <- which(oos$match_year == yr & oos$is_club == ic)
    if (length(te_i) == 0L) next
    w_lin <- if (nrow(tr) < 200L) 0.55 else {
      stats::optimize(function(w) mean(llv(tr$team1_wins, plogis(w * lgt_c(tr$p_lin) + (1 - w) * lgt_c(tr$p_v7)))), c(0, 1))$minimum
    }
    oos$p_v9[te_i] <- plogis(w_lin * lgt_c(oos$p_lin[te_i]) + (1 - w_lin) * lgt_c(oos$p_v7[te_i]))
  }
}

l0 <- llv(oos$team1_wins, oos$p_base); l7 <- llv(oos$team1_wins, oos$p_v7)
lln <- llv(oos$team1_wins, oos$p_lin); l9 <- llv(oos$team1_wins, oos$p_v9)
cat(sprintf("\n================ FULL T20 CRICKET OOS 2022-2026 (n=%d) ================\n", nrow(oos)))
cat(sprintf("  Base Leak-Free (3-seed)     : LL=%.5f | Acc=%.2f%%\n", mean(l0), 100 * mean((oos$p_base >= 0.5) == oos$team1_wins)))
cat(sprintf("  v7 Full XGBoost (3-seed)    : LL=%.5f (dLL=%+.5f, p=%.4f) | Acc=%.2f%%\n",
            mean(l7), mean(l7 - l0), stats::t.test(l7 - l0)$p.value, 100 * mean((oos$p_v7 >= 0.5) == oos$team1_wins)))
cat(sprintf("  v9 Linear-Physics (Intl/Clb): LL=%.5f (dLL=%+.5f, p=%.4f) | Acc=%.2f%%\n",
            mean(lln), mean(lln - l0), stats::t.test(lln - l0)$p.value, 100 * mean((oos$p_lin >= 0.5) == oos$team1_wins)))
cat(sprintf("  v9 Hybrid (LinPhys + XGBv7) : LL=%.5f (dLL=%+.5f, p=%.4f) | Acc=%.2f%%\n",
            mean(l9), mean(l9 - l0), stats::t.test(l9 - l0)$p.value, 100 * mean((oos$p_v9 >= 0.5) == oos$team1_wins)))

# 5. Join Betfair Cricket Closing Odds & Run First-Ever Market-Residual Diagnostics! ----
oos[, `:=`(t1_k = norm_team(t1_m, gender), t2_k = norm_team(t2_m, gender))]
jb <- merge(oos, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
jb[, dgap := abs(as.integer(match_date - bf_date))]
jb <- jb[dgap <= 2L & (bf_s1 %in% c("WINNER", "LOSER")) & (bf_s2 %in% c("WINNER", "LOSER"))]
setorder(jb, dgap)
jb <- unique(jb, by = "match_id")

if (nrow(jb) >= 30L) {
  agree <- mean((jb$team1_wins == 1 & jb$bf_s1 == "WINNER") | (jb$team1_wins == 0 & jb$bf_s2 == "WINNER"), na.rm = TRUE)
  jb_ok <- jb[(team1_wins == 1 & bf_s1 == "WINNER") | (team1_wins == 0 & bf_s2 == "WINNER")]
  cat(sprintf("\n================ FIRST-EVER BETFAIR CRICKET CLOSING BENCHMARK (n=%d verified / %d joined, agree=%.2f%%) ================\n",
              nrow(jb_ok), nrow(jb), 100 * agree))
  jb <- jb_ok
  lb0 <- llv(jb$team1_wins, jb$p_base)
  lb7 <- llv(jb$team1_wins, jb$p_v7)
  lbl <- llv(jb$team1_wins, jb$p_lin)
  lb9 <- llv(jb$team1_wins, jb$p_v9)
  lbk <- llv(jb$team1_wins, jb$bf_p1)
  cat(sprintf("  Base (3-seed)     : LL=%.5f | BF=%.5f | vs BF=%+.5f (p=%.4f)\n", mean(lb0), mean(lbk), mean(lb0 - lbk), stats::t.test(lb0 - lbk)$p.value))
  cat(sprintf("  v7 Full XGB       : LL=%.5f | BF=%.5f | vs BF=%+.5f (p=%.4f) | dBase=%+.5f\n", mean(lb7), mean(lbk), mean(lb7 - lbk), stats::t.test(lb7 - lbk)$p.value, mean(lb7 - lb0)))
  cat(sprintf("  v9 Linear-Physics : LL=%.5f | BF=%.5f | vs BF=%+.5f (p=%.4f) | dBase=%+.5f (p=%.4f)\n",
              mean(lbl), mean(lbk), mean(lbl - lbk), stats::t.test(lbl - lbk)$p.value, mean(lbl - lb0), stats::t.test(lbl - lb0)$p.value))
  cat(sprintf("  v9 Hybrid (L+XGB) : LL=%.5f | BF=%.5f | vs BF=%+.5f (p=%.4f) | dBase=%+.5f (p=%.4f)\n",
              mean(lb9), mean(lbk), mean(lb9 - lbk), stats::t.test(lb9 - lbk)$p.value, mean(lb9 - lb0), stats::t.test(lb9 - lb0)$p.value))

  # Cut by Intl vs Club!
  cat("\n--- Betfair Cricket Closing by Intl vs Franchise Club ---\n")
  for (tt_k in unique(jb$team_type)) {
    g <- jb[team_type == tt_k]
    if (nrow(g) < 30L) next
    cat(sprintf("  %-13s (n=%4d): Base=%.5f | v9_Lin=%.5f | v9_Hyb=%.5f (dBase=%+.5f) | Betfair=%.5f (v9 vs BF=%+.5f)\n",
                tt_k, nrow(g), mean(llv(g$team1_wins, g$p_base)), mean(llv(g$team1_wins, g$p_lin)),
                mean(llv(g$team1_wins, g$p_v9)), mean(llv(g$team1_wins, g$p_v9)) - mean(llv(g$team1_wins, g$p_base)),
                mean(llv(g$team1_wins, g$bf_p1)),
                mean(llv(g$team1_wins, g$p_v9)) - mean(llv(g$team1_wins, g$bf_p1))))
  }

  # Market-Residual Regression against Betfair Cricket Closing!
  cat("\n--- Market-Residual Regression: logit(Betfair_Close) - logit(v9_Hyb) ---\n")
  lgt <- function(p) qlogis(pmin(1 - 1e-5, pmax(1e-5, p)))
  mr <- lgt(jb$bf_p1) - lgt(jb$p_v9)
  for (col in c("rt_diff", "rt_fdiff", "pr2_bat6_diff", "pr2_bwl5_diff", "pp_bat_diff",
                "dth_bwl_diff", "spin_sh_diff", "spin_x_venue_diff", "elo_diff_result")) {
    if (!(col %in% names(jb))) next
    x <- jb[[col]]; ok <- is.finite(x) & is.finite(mr)
    if (sum(ok) < 30L || sd(x[ok]) < 1e-9) next
    ct <- stats::cor.test(x[ok], mr[ok])
    cat(sprintf("  %-18s: r=%+.4f, t=%+6.2f (p=%.4f, n=%d)\n", col, ct$estimate, ct$statistic, ct$p.value, sum(ok)))
  }

  # Betfair Closing Edge Ladder (net of 2% commission, max_odds <= 8.0)
  cat("\n--- Betfair Cricket Closing Edge Ladder (max_odds <= 8.0, 2% comm) ---\n")
  for (edge in c(0.02, 0.03, 0.05)) {
    for (pair in list(c("Base_3s", "p_base"), c("v9_Lin", "p_lin"), c("v9_Hyb", "p_v9"))) {
      pA <- jb[[pair[2]]]; pM <- jb$bf_p1; oA <- jb$bf_o1; oB <- jb$bf_o2; yy <- jb$team1_wins
      bA <- (pA - pM >= edge) & (oA <= 8.0)
      bB <- ((1 - pA) - (1 - pM) >= edge) & (oB <= 8.0)
      pnl <- ifelse(bA, ifelse(yy == 1, 0.98 * (oA - 1), -1), 0) +
             ifelse(bB, ifelse(yy == 0, 0.98 * (oB - 1), -1), 0)
      nb <- sum(bA) + sum(bB)
      cat(sprintf("  edge>=%dpp | %-8s: n=%4d, PnL=%+6.2fu, ROI=%+.2f%%\n",
                  as.integer(edge * 100), pair[1], nb, sum(pnl), 100 * sum(pnl) / max(nb, 1L)))
    }
  }
} else {
  cat("Joined only", nrow(jb), "Betfair Cricket matches so far (waiting for more years to finish downloading).\n")
}
message(sprintf("\nTotal Cricket v7 + Betfair wall time: %.1fs", proc.time()[[3]] - t_all))
