# ==============================================================================
# eval_t20_dual_track_betfair_oos.R
# Task 2: Strict Walk-Forward OOS Benchmark (2022-2026; 2027 FROZEN UNTOUCHED)
# Testing Causal Dual-Track Phase-XI + Pace/Spin Lineup Matchup Ratings (Task 1)
# and `sportweather` Toss/Dew Parity on BOTH T20 v12 and v15 Champion Models
# against the exact Betfair Exchange Closing T20 Benchmark (n ~ 1,956 / 2,020)!
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
t0 <- proc.time()[[3]]

bdata_dir <- find_bouncerdata_dir(create = FALSE)
if (is.null(bdata_dir) && dir.exists("C:/dev/bouncerverse/bouncerdata")) {
  bdata_dir <- "C:/dev/bouncerverse/bouncerdata"
}
con <- get_db_connection(path = file.path(bdata_dir, "bouncer.duckdb"), read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

cat("=== Task 2: T20 Dual-Track Phase + Pace/Spin + sportweather Toss/Dew OOS Benchmark ===\n")

# ------------------------------------------------------------------------------
# 1. Load Betfair 2-way Cricket MATCH_ODDS (Closing + Balanced Opening)
# ------------------------------------------------------------------------------
bf_raw <- as.data.table(arrow::read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
mo <- bf_raw[market_type == "MATCH_ODDS" & is.finite(closing_fair_p) & closing_ltp > 1.0 &
               status %in% c("WINNER", "LOSER")]
mo[, n_r := .N, by = market_id]
mo2 <- mo[n_r == 2L]

norm_team <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b|wbbl|wpl|womens)\\b", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|w|men|xi)\\b", " ", s)
  paste0(trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", s))), ifelse(is_w, " [w]", " [m]"))
}

mo2[, `:=`(
  bf_date = as.Date(substr(as.character(open_date), 1, 10)),
  ev_w = grepl("\\b(women|woman|\\(w\\)|wbbl|wpl|womens)\\b", tolower(event_name))
)]
mo2[, r_norm := norm_team(runner_name, ifelse(ev_w, "female", "male"))]

m_idx <- mo2[, .(
  r1 = r_norm[1], r2 = r_norm[2],
  p1 = closing_fair_p[1], p2 = closing_fair_p[2],
  o1 = closing_ltp[1], o2 = closing_ltp[2],
  op1 = opening_ltp[1], op2 = opening_ltp[2],
  s1 = status[1], s2 = status[2],
  bf_date = bf_date[1]
), by = market_id]

bf_pair <- rbind(
  m_idx[, .(market_id, bf_date, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2,
            bf_op1 = op1, bf_op2 = op2, bf_s1 = s1, bf_s2 = s2)],
  m_idx[, .(market_id, bf_date, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1,
            bf_op1 = op2, bf_op2 = op1, bf_s1 = s2, bf_s2 = s1)]
)

# ------------------------------------------------------------------------------
# 2. Load T20 Pre-Match Base Features (strictly <= 2026-12-31, 2027 UNTOUCHED!)
# ------------------------------------------------------------------------------
feat_rds <- readRDS(file.path(bdata_dir, "models", "t20_prediction_features.rds"))
d <- unique(as.data.table(feat_rds$all), by = "match_id")
d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]
d <- d[match_date <= as.Date("2026-12-31")]
stopifnot(max(d$match_date) <= as.Date("2026-12-31"))

# Metadata, fixtures start_time, coords, and full sportweather daily weather
meta_t20 <- as.data.table(DBI::dbGetQuery(con, "
  SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.match_type) AS match_type,
         LOWER(m.gender) AS gender, LOWER(m.team_type) AS team_type,
         m.venue AS v_m, m.team1 AS t1_m, m.team2 AS t2_m,
         m.toss_winner, LOWER(m.toss_decision) AS toss_decision, m.outcome_winner,
         f.start_time, vc.latitude, vc.longitude
  FROM cricsheet.matches m
  LEFT JOIN cricinfo.fixtures f ON CAST(m.match_id AS VARCHAR) = CAST(f.match_id AS VARCHAR)
  LEFT JOIN main.venue_coordinates vc ON m.venue = vc.venue
  WHERE LOWER(m.match_type) IN ('t20', 'it20')
    AND CAST(m.match_date AS DATE) <= DATE '2026-12-31'
"))
meta_t20[, `:=`(
  match_date = as.Date(match_date),
  vk = normalise_cricket_venue_key(v_m)
)]

vw <- as.data.table(DBI::dbGetQuery(con, "
  SELECT venue, CAST(date AS DATE) AS d,
         temp_mean, temp_min, temp_max, humidity_mean, cloud_cover, precip_total
  FROM main.venue_weather_daily
"))
vw[, vk := normalise_cricket_venue_key(venue)]
vw_u <- vw[, .(
  temp_mean     = mean(temp_mean, na.rm = TRUE),
  temp_min      = mean(temp_min, na.rm = TRUE),
  temp_max      = mean(temp_max, na.rm = TRUE),
  humidity_mean = mean(humidity_mean, na.rm = TRUE),
  cloud_cover   = mean(cloud_cover, na.rm = TRUE)
), by = .(vk, d)]

meta_t20 <- merge(meta_t20, vw_u, by.x = c("vk", "match_date"), by.y = c("vk", "d"), all.x = TRUE)
meta_t20[, utc_hr := fifelse(
  !is.na(start_time) & nchar(start_time) >= 16L,
  suppressWarnings(as.numeric(substr(start_time, 12, 13)) + as.numeric(substr(start_time, 15, 16)) / 60.0),
  NA_real_
)]
meta_t20[, local_hr := fifelse(is.finite(utc_hr) & is.finite(longitude), (utc_hr + longitude / 15.0) %% 24.0, NA_real_)]
meta_t20[, is_night := fifelse(is.finite(local_hr), as.numeric(local_hr >= 16.5 | local_hr < 4.0), NA_real_)]

# Compute sportweather dew & swing physics cleanly
sw_phys <- sportweather::sw_cricket_dew_swing_index(
  temp_c          = meta_t20$temp_mean,
  rel_humidity    = meta_t20$humidity_mean,
  cloud_cover_pct = meta_t20$cloud_cover,
  is_night        = fifelse(is.finite(meta_t20$is_night), meta_t20$is_night > 0.5, FALSE)
)
meta_t20[, `:=`(
  sw_dew_index   = fifelse(is.finite(temp_mean) & is.finite(humidity_mean), sw_phys$dew_index, NA_real_),
  sw_swing_index = fifelse(is.finite(temp_mean) & is.finite(humidity_mean), sw_phys$swing_index, NA_real_)
)]

# Strictly antisymmetric post-toss indicators (0.0 pre-toss)
meta_t20[, t1_bats_first := fifelse(
  !is.na(toss_winner) & !is.na(toss_decision) & toss_decision %in% c("bat", "field"),
  fifelse(toss_winner == t1_m, toss_decision == "bat", toss_decision == "field"),
  NA
)]
meta_t20[, `:=`(
  chasing_side    = fifelse(is.na(t1_bats_first), 0.0, fifelse(t1_bats_first, -1.0, 1.0)),
  toss_field_side = fifelse(!is.na(toss_winner) & toss_decision == "field",
                            fifelse(toss_winner == t1_m, 1.0, -1.0), 0.0)
)]

# Guard against team1/team2 orientation swap between t20_prediction_features.rds
# and cricsheet.matches before merging meta_t20 & Named-XI differentials!
d <- align_match_features_orientation(
  features_df = d,
  ref_matches_df = meta_t20,
  match_id_col = "match_id",
  feat_t1 = "team1", feat_t2 = "team2",
  ref_t1 = "t1_m", ref_t2 = "t2_m",
  flip_target = TRUE,
  drop_unmatched = TRUE
)
ori_s <- attr(d, "orientation_summary")
cat(sprintf("  Orientation guard (t20_prediction_features.rds -> cricsheet.matches): same=%d, swapped=%d, dropped_unmatched=%d\n",
            ori_s$n_same, ori_s$n_swapped, ori_s$n_unmatched))

d <- merge(d, meta_t20[, .(match_id, gender, team_type, v_m, t1_m, t2_m,
                           is_night, temp_mean, humidity_mean, sw_dew_index, sw_swing_index,
                           chasing_side, toss_field_side)],
           by = "match_id", all.x = TRUE)

# ------------------------------------------------------------------------------
# 3. Attach Named-XI pr2 + Baseline v12 Phase-XI + Task 1 Dual-Track Phase/PaceSpin XI!
# ------------------------------------------------------------------------------
sq <- as.data.table(DBI::dbGetQuery(con, "
  SELECT s.match_id, s.team, s.player_id, CAST(m.match_date AS DATE) AS match_date,
         LOWER(m.gender) AS gender,
         CASE WHEN s.team = m.team1 THEN m.team2 ELSE m.team1 END AS opponent
  FROM main.match_squads s
  INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('t20', 'it20')
    AND CAST(m.match_date AS DATE) >= DATE '2015-01-01'
    AND CAST(m.match_date AS DATE) <= DATE '2026-12-31'
"))
sq[, `:=`(match_date = as.Date(match_date), join_date = as.Date(match_date) - 1L)]

# 3a. Causal player_rating_v2 snapshots (same as v12/v15)
snaps <- as.data.table(DBI::dbGetQuery(con, "
  SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
         CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
  FROM main.player_rating_v2_snapshots
  WHERE LOWER(format) = 't20' AND as_at >= '2014-01-01' AND as_at <= '2026-12-31'
"))
snaps[, snap_date := as.Date(snap_date)]
# Bridge hex8 Cricsheet player_rating_v2_snapshots <-> numeric ESPN main.match_squads
snaps_aligned <- align_player_id_schemes(
  snaps$player_id, sq$player_id,
  conn = con, context = "eval_t20_dual_track snaps vs match_squads"
)
if (isTRUE(attr(snaps_aligned, "bridged"))) {
  snaps[, player_id := as.character(snaps_aligned)]
  cat(sprintf("  Bridged player_rating_v2_snapshots IDs (%s -> %s): overlap %d -> %d unique players\n",
              attr(snaps_aligned, "src_scheme"), attr(snaps_aligned, "ref_scheme"),
              attr(snaps_aligned, "overlap_before"), attr(snaps_aligned, "overlap_after")))
}
stopifnot(length(intersect(unique(snaps$player_id), unique(sq$player_id))) > 0L)
sw <- dcast(snaps, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
setnames(sw, c(intersect(c("batting", "batter", "bat"), names(sw))[1],
               intersect(c("bowling", "bowler", "bowl"), names(sw))[1]), c("bat_r", "bwl_r"))
setkey(sw, player_id, gender, snap_date)
j_pr2 <- sw[sq, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
pr2_t <- j_pr2[, .(
  pr2_bat6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
  pr2_bwl5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
  pr2_cov  = mean(is.finite(bat_r) | is.finite(bwl_r))
), by = .(match_id, team)]
pr2_m <- merge(
  merge(meta_t20[, .(match_id, t1_m, t2_m)], pr2_t, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE),
  pr2_t, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE, suffixes = c("_1", "_2")
)
pr2_m[, `:=`(pr2_bat6_diff = pr2_bat6_1 - pr2_bat6_2,
             pr2_bwl5_diff = pr2_bwl5_1 - pr2_bwl5_2,
             pr2_cov_diff  = pr2_cov_1  - pr2_cov_2)]
d <- merge(d, pr2_m[, .(match_id, pr2_bat6_diff, pr2_bwl5_diff, pr2_cov_diff)], by = "match_id", all.x = TRUE)

# 3b. Existing flat-cumulative Phase-XI RAA from cricsheet_ball_raa (v12/v15 baseline)
bat_ph <- as.data.table(DBI::dbGetQuery(con, "
  SELECT batter_id AS player_id, CAST(match_date AS DATE) AS match_date,
         CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END AS phase,
         COUNT(*) AS balls, SUM(raa) AS sum_raa
  FROM main.cricsheet_ball_raa
  WHERE LOWER(format) = 't20' AND CAST(match_date AS DATE) <= DATE '2026-12-31'
    AND batter_id IS NOT NULL AND raa IS NOT NULL
  GROUP BY 1, 2, 3
"))
bwl_ph <- as.data.table(DBI::dbGetQuery(con, "
  SELECT bowler_id AS player_id, CAST(match_date AS DATE) AS match_date,
         CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END AS phase,
         COUNT(*) AS balls, SUM(-raa) AS sum_raa
  FROM main.cricsheet_ball_raa
  WHERE LOWER(format) = 't20' AND CAST(match_date AS DATE) <= DATE '2026-12-31'
    AND bowler_id IS NOT NULL AND raa IS NOT NULL
  GROUP BY 1, 2, 3
"))
shrink_cum <- function(dt_p, pseudo = 80.0) {
  setorder(dt_p, player_id, phase, match_date)
  dt_p[, `:=`(cb = cumsum(as.numeric(balls)), cr = cumsum(as.numeric(sum_raa))), by = .(player_id, phase)]
  dt_p[, rate := cr / (cb + pseudo)]
  dt_p[, .(player_id, phase, match_date, rate)]
}
bat_ph_aligned <- align_player_id_schemes(
  bat_ph$player_id, sq$player_id,
  conn = con, context = "eval_t20_dual_track bat_ph vs match_squads"
)
if (isTRUE(attr(bat_ph_aligned, "bridged"))) bat_ph[, player_id := as.character(bat_ph_aligned)]
bwl_ph_aligned <- align_player_id_schemes(
  bwl_ph$player_id, sq$player_id,
  conn = con, context = "eval_t20_dual_track bwl_ph vs match_squads"
)
if (isTRUE(attr(bwl_ph_aligned, "bridged"))) bwl_ph[, player_id := as.character(bwl_ph_aligned)]
stopifnot(length(intersect(unique(bat_ph$player_id), unique(sq$player_id))) > 0L)
bat_c <- shrink_cum(bat_ph); bwl_c <- shrink_cum(bwl_ph)
agg_ph <- function(cum_dt, prefix) {
  parts <- lapply(c("pp", "mid", "dth"), function(ph) {
    cs <- cum_dt[phase == ph, .(player_id, match_date, rate)]
    setkey(cs, player_id, match_date)
    jj <- cs[sq, roll = TRUE, on = .(player_id, match_date = join_date)]
    jj[is.na(rate), rate := 0.0]
    a <- jj[, .(top5 = mean(head(sort(rate, decreasing = TRUE), 5L))), by = .(match_id, team)]
    setnames(a, "top5", paste0(prefix, "_", ph))
    a
  })
  Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE), parts)
}
xi_ph <- merge(agg_ph(bat_c, "ph_bat"), agg_ph(bwl_c, "ph_bwl"), by = c("match_id", "team"), all = TRUE)
phn <- setdiff(names(xi_ph), c("match_id", "team"))
d <- merge(d, xi_ph, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, phn, paste0("t1_", phn))
d <- merge(d, xi_ph, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, phn, paste0("t2_", phn))
d[, `:=`(
  pp_bat_diff  = t1_ph_bat_pp  - t2_ph_bat_pp,
  mid_bat_diff = t1_ph_bat_mid - t2_ph_bat_mid,
  dth_bat_diff = t1_ph_bat_dth - t2_ph_bat_dth,
  pp_bwl_diff  = t1_ph_bwl_pp  - t2_ph_bwl_pp,
  mid_bwl_diff = t1_ph_bwl_mid - t2_ph_bwl_mid,
  dth_bwl_diff = t1_ph_bwl_dth - t2_ph_bwl_dth
)]

# 3c. NEW Task 1 Dual-Track Causal Phase-XI + Wkt-Pres/Take + Pace/Spin Lineup Matchup!
dt_res_path <- file.path(bdata_dir, "parquet", "dual_track_ball_residuals_t20.parquet")
stopifnot(file.exists(dt_res_path))
cat("Aggregating Task 1 Dual-Track causal XI phase + pace/spin matchup features...\n")
dt_balls <- as.data.table(arrow::read_parquet(dt_res_path))
sq_for_dt <- copy(sq)
sq_dt_aligned <- align_player_id_schemes(
  sq_for_dt$player_id, c(as.character(dt_balls$batter_id), as.character(dt_balls$bowler_id)),
  conn = con, context = "eval_t20_dual_track match_squads vs dual_track_ball_residuals"
)
if (isTRUE(attr(sq_dt_aligned, "bridged"))) {
  sq_for_dt[, player_id := as.character(sq_dt_aligned)]
  cat(sprintf("  Bridged match_squads IDs for Dual-Track residuals (%s -> %s): overlap %d -> %d unique players\n",
              attr(sq_dt_aligned, "src_scheme"), attr(sq_dt_aligned, "ref_scheme"),
              attr(sq_dt_aligned, "overlap_before"), attr(sq_dt_aligned, "overlap_after")))
}
stopifnot(length(intersect(unique(sq_for_dt$player_id), unique(as.character(dt_balls$batter_id)))) > 0L)
dt_xi <- aggregate_dual_track_xi_features(dt_balls, sq_for_dt, format = "t20", half_life_days = 730)
dt_cols <- setdiff(names(dt_xi), c("match_id", "team"))
d <- merge(d, dt_xi, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, dt_cols, paste0("t1_", dt_cols))
d <- merge(d, dt_xi, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
setnames(d, dt_cols, paste0("t2_", dt_cols))

d[, `:=`(
  dt_bat_pp_diff       = t1_dt_bat_pp       - t2_dt_bat_pp,
  dt_bat_mid_diff      = t1_dt_bat_mid      - t2_dt_bat_mid,
  dt_bat_dth_diff      = t1_dt_bat_dth      - t2_dt_bat_dth,
  dt_bwl_pp_diff       = t1_dt_bwl_pp       - t2_dt_bwl_pp,
  dt_bwl_mid_diff      = t1_dt_bwl_mid      - t2_dt_bwl_mid,
  dt_bwl_dth_diff      = t1_dt_bwl_dth      - t2_dt_bwl_dth,
  dt_bat_wkt_pres_diff = t1_dt_bat_wkt_pres - t2_dt_bat_wkt_pres,
  dt_bwl_wkt_take_diff = t1_dt_bwl_wkt_take - t2_dt_bwl_wkt_take,
  dt_bat_matchup_diff  = t1_dt_bat_matchup_edge - t2_dt_bat_matchup_edge,
  dt_opp_spin_diff     = t1_dt_opp_spin_share   - t2_dt_opp_spin_share
)]

# Prepare base prediction features, roster-first, Tier Ridge BT, and Kalman EKF
d <- as.data.table(prepare_prediction_features(as.data.frame(d)))
d <- d[!is.na(team1_wins)]
d[, `:=`(
  is_club        = as.numeric(tolower(as.character(team_type)) == "club"),
  is_female      = as.numeric(tolower(as.character(gender)) == "female"),
  team1_id       = paste(t1_m, tolower(gender), tolower(team_type), sep = "__"),
  team2_id       = paste(t2_m, tolower(gender), tolower(team_type), sep = "__"),
  home_side      = fifelse(is.finite(team1_is_home), as.numeric(team1_is_home), 0.0),
  is_night_clean = fifelse(is.finite(is_night), is_night, 0.0)
)]
setorder(d, match_date, match_id)
d <- add_cricket_roster_first_features(d)

# Tier-informed Ridge BT (28-day causal cutoffs, same as v12/v15)
FM <- tolower(c("Australia","England","India","New Zealand","Pakistan","South Africa",
                "Sri Lanka","West Indies","Bangladesh","Zimbabwe","Ireland","Afghanistan"))
atids <- unique(rbind(d[, .(team_id = team1_id, tn = tolower(t1_m), tt = tolower(team_type))],
                      d[, .(team_id = team2_id, tn = tolower(t2_m), tt = tolower(team_type))]), by = "team_id")
tp <- stats::setNames(fifelse(atids$tt == "club", 0.0, fifelse(atids$tn %in% FM, 0.55, -0.45)), atids$team_id)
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
  v1  <- ifelse(is.na(m1), 1 / fit$lambda, rt$bt_var[m1]); v2 <- ifelse(is.na(m2), 1 / fit$lambda, rt$bt_var[m2])
  eta <- (th1 - th2) + fit$home_adv * sub$home_side
  r_l[[i]] <- data.table(match_id = sub$match_id, rt_diff = th1 - th2, rt_eta = eta, rt_vsum = v1 + v2)
}
d <- merge(d, rbindlist(r_l), by = "match_id", all.x = TRUE)
setorder(d, match_date, match_id)
d <- add_cricket_adaptive_kalman_features(d)

# ------------------------------------------------------------------------------
# 4. Walk-Forward Expanding-Year OOS Evaluation (2022-2026)
# ------------------------------------------------------------------------------
clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
llv    <- function(y, p) -(y * log(clip_p(p)) + (1.0 - y) * log(1.0 - clip_p(p)))
lgt    <- function(p) stats::qlogis(clip_p(p))

dt_phase_cols <- c("dt_bat_pp_diff", "dt_bat_mid_diff", "dt_bat_dth_diff",
                   "dt_bwl_pp_diff", "dt_bwl_mid_diff", "dt_bwl_dth_diff",
                   "dt_bat_wkt_pres_diff", "dt_bwl_wkt_take_diff")
dt_kind_cols  <- c("dt_bat_matchup_diff", "dt_opp_spin_diff")
dt_raw_cols   <- grep("^t[12]_dt_", names(d), value = TRUE)
dt_all_new    <- c(dt_phase_cols, dt_kind_cols, dt_raw_cols)

excl_common <- c(
  "match_id", "match_date", "match_year", "season", "created_at", "team1_wins",
  "actual_margin", "expected_margin", "predicted_margin", "unified_margin", "team1_margin",
  "outcome_winner", "outcome_winner_id", "outcome_type", "outcome_binary",
  "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction",
  "team1", "team2", "t1_m", "t2_m", "team1_id", "team2_id", "event_name", "match_type",
  "gender", "team_type", "venue", "v_m", "seg4", "home_side",
  "is_night", "is_night_clean", "temp_mean", "humidity_mean", "sw_dew_index", "sw_swing_index",
  "chasing_side", "toss_field_side",
  "kal_diff", "kal_eta", "kal_vsum", "kal_p", "kal_burst_diff", "kal_fast_eta"
)
num_all <- names(d)[vapply(d, is.numeric, logical(1L))]
fcols_v12_base <- setdiff(num_all, unique(c(excl_common, dt_all_new)))
fcols_v12_ph   <- unique(c(fcols_v12_base, dt_phase_cols))
fcols_v12_all  <- unique(c(fcols_v12_base, dt_phase_cols, dt_kind_cols))

lin_intl_base <- intersect(c("elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
                             "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff",
                             "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
                             "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
                             "team1_is_home", "bat_scoring_diff", "bowl_economy_diff"), names(d))
lin_club_base <- intersect(c("pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "elo_diff_shrunk",
                             "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
                             "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
                             "team1_is_home", "bat_scoring_diff", "bowl_economy_diff"), names(d))

fit_split_lp <- function(tr_dt, ci, cc, lam_i = 8.0, lam_c = 25.0) {
  di <- tr_dt[is_club <= 0.5]; dc <- tr_dt[is_club > 0.5]
  list(
    intl = if (nrow(di) >= 20L) fit_cricket_linear_physics(di, ci, segment_col = "is_female", lambda = lam_i, halflife_years = 5.0) else NULL,
    club = if (nrow(dc) >= 20L) fit_cricket_linear_physics(dc, cc, segment_col = "is_female", lambda = lam_c, halflife_years = 3.5) else NULL
  )
}
pred_split_lp <- function(obj, te_dt) {
  p <- rep(0.5, nrow(te_dt))
  ii <- which(te_dt$is_club <= 0.5); ci <- which(te_dt$is_club > 0.5)
  if (length(ii) > 0L && !is.null(obj$intl)) p[ii] <- predict_cricket_linear_physics(obj$intl, te_dt[ii])
  if (length(ci) > 0L && !is.null(obj$club)) p[ci] <- predict_cricket_linear_physics(obj$club, te_dt[ci])
  p
}

fit_sw_dew_head <- function(tr_dt, off_tr, te_dt, lam = 120.0) {
  # Strictly causal centering of sportweather dew & swing indices on tr_dt ONLY
  d_mu <- mean(tr_dt$sw_dew_index, na.rm = TRUE); if (!is.finite(d_mu)) d_mu <- 0.25
  s_mu <- mean(tr_dt$sw_swing_index, na.rm = TRUE); if (!is.finite(s_mu)) s_mu <- 0.50
  make_X <- function(x) {
    cs <- ifelse(is.finite(x$chasing_side), x$chasing_side, 0.0)
    tf <- ifelse(is.finite(x$toss_field_side), x$toss_field_side, 0.0)
    nt <- ifelse(is.finite(x$is_night_clean), x$is_night_clean, 0.0)
    dw <- ifelse(is.finite(x$sw_dew_index), x$sw_dew_index - d_mu, 0.0)
    sw <- ifelse(is.finite(x$sw_swing_index), x$sw_swing_index - s_mu, 0.0)
    cbind(chase = cs, chase_night = cs * nt, chase_sw_dew = cs * dw,
          toss_field_sw_dew = tf * dw, chase_sw_swing = cs * sw)
  }
  Xtr <- make_X(tr_dt); Xte <- make_X(te_dt)
  w_tr <- 0.5^(pmax(0, max(tr_dt$match_year) - tr_dt$match_year) / 4.5)
  Xdf <- rbind(Xtr, -Xtr); odf <- c(off_tr, -off_tr)
  ydf <- c(tr_dt$team1_wins, 1.0 - tr_dt$team1_wins); wdf <- rep(w_tr, 2L)
  wsum <- sum(wdf); n_tr <- nrow(tr_dt)
  obj <- function(b) {
    eta <- pmin(20, pmax(-20, odf + as.numeric(Xdf %*% b)))
    p <- stats::plogis(eta)
    -sum(wdf * (ydf * log(pmax(1e-7, p)) + (1 - ydf) * log(pmax(1e-7, 1 - p)))) / wsum + 0.5 * (lam / n_tr) * sum(b^2)
  }
  gr <- function(b) {
    eta <- pmin(20, pmax(-20, odf + as.numeric(Xdf %*% b)))
    p <- stats::plogis(eta)
    as.numeric(crossprod(Xdf, wdf * (p - ydf))) / wsum + (lam / n_tr) * b
  }
  b <- stats::optim(rep(0.0, ncol(Xdf)), obj, gr, method = "BFGS")$par
  names(b) <- colnames(Xtr)
  list(delta_te = as.numeric(Xte %*% b), beta = b)
}

oos_list <- list()
for (yr in 2022:2026) {
  ty <- proc.time()[[3]]
  tr <- copy(d[match_year < yr])
  te <- copy(d[match_year == yr])
  cat(sprintf("  [WF Fold %d] train=%d -> test=%d... ", yr, nrow(tr), nrow(te)))

  tr_m <- rbind(tr, mirror_cricket_match_features(tr, flip_target = TRUE))
  te_m <- mirror_cricket_match_features(te, flip_target = FALSE)
  w_tr <- 0.5^(pmax(0, yr - 1L - tr_m$match_year) / 4.5)

  run_xgb3 <- function(cols) {
    dtr  <- xgboost::xgb.DMatrix(as.matrix(tr_m[, ..cols]), label = tr_m$team1_wins, weight = w_tr)
    dte1 <- xgboost::xgb.DMatrix(as.matrix(te[, ..cols]))
    dte2 <- xgboost::xgb.DMatrix(as.matrix(te_m[, ..cols]))
    px <- numeric(nrow(te))
    for (sd_i in c(42L, 101L, 777L)) {
      m <- xgboost::xgb.train(
        list(objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
             eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
             min_child_weight = 25, lambda = 8.0, nthread = 8L, seed = sd_i),
        dtr, nrounds = 220L, verbose = 0L
      )
      px <- px + 0.5 * (stats::predict(m, dte1) + (1.0 - stats::predict(m, dte2))) / 3.0
    }
    px
  }

  w_lin <- fifelse(te$is_club > 0.5, 0.50, 0.70)

  # Arm 0: v12 Baseline
  fl0 <- fit_split_lp(tr, lin_intl_base, lin_club_base)
  p_l0 <- pred_split_lp(fl0, te)
  p_x0 <- run_xgb3(fcols_v12_base)
  p_v12_base <- stats::plogis(w_lin * lgt(p_l0) + (1.0 - w_lin) * lgt(p_x0))

  # Arm 1: v12 + Dual-Track Phase-XI & Wkt-Pres/Take
  fl1 <- fit_split_lp(tr, c(lin_intl_base, dt_phase_cols), c(lin_club_base, dt_phase_cols))
  p_l1 <- pred_split_lp(fl1, te)
  p_x1 <- run_xgb3(fcols_v12_ph)
  p_v12_dt_ph <- stats::plogis(w_lin * lgt(p_l1) + (1.0 - w_lin) * lgt(p_x1))

  # Arm 2: v12 + Dual-Track Phase-XI + Pace/Spin Lineup Matchup
  fl2 <- fit_split_lp(tr, c(lin_intl_base, dt_phase_cols, dt_kind_cols),
                          c(lin_club_base, dt_phase_cols, dt_kind_cols))
  p_l2 <- pred_split_lp(fl2, te)
  p_x2 <- run_xgb3(fcols_v12_all)
  p_v12_dt_all <- stats::plogis(w_lin * lgt(p_l2) + (1.0 - w_lin) * lgt(p_x2))

  # Arm 3: v12 + Dual-Track All + sportweather Toss/Dew Parity Post-Toss Head
  off_tr2 <- lgt(pred_split_lp(fl2, tr))
  sw_res2 <- fit_sw_dew_head(tr, off_tr2, te, lam = 120.0)
  p_v12_dt_sw <- stats::plogis(lgt(p_v12_dt_all) + sw_res2$delta_te)

  # Arm 4: Current Production v15 Champion (WITHOUT Task 1 Dual-Track columns)
  tr_v15_base <- tr[, setdiff(names(tr), dt_all_new), with = FALSE]
  te_v15_base <- te[, setdiff(names(te), dt_all_new), with = FALSE]
  fit_v15_0 <- fit_cricket_t20_v15(tr_v15_base, seeds = c(42L, 101L, 777L), nthread = 8L)
  pr_v15_0  <- predict_cricket_t20_v15(fit_v15_0, te_v15_base)

  # Arm 5: Production v15 + Task 1 Dual-Track Phase + Pace/Spin XI features
  fit_v15_dt <- fit_cricket_t20_v15(tr, seeds = c(42L, 101L, 777L), nthread = 8L)
  pr_v15_dt  <- predict_cricket_t20_v15(fit_v15_dt, te)

  # Arm 6: Arm 5 pre-toss + sportweather Dew/Swing Parity post-toss head
  sw_res5 <- fit_sw_dew_head(tr, lgt(pred_split_lp(fl2, tr)), te, lam = 150.0)
  p_v15_dt_sw <- stats::plogis(pr_v15_dt$eta_pre_toss + sw_res5$delta_te)

  oos_list[[as.character(yr)]] <- data.table(
    match_id        = te$match_id,
    p_v12_base      = p_v12_base,
    p_v12_dt_ph     = p_v12_dt_ph,
    p_v12_dt_all    = p_v12_dt_all,
    p_v12_dt_sw     = p_v12_dt_sw,
    p_v15_pre       = stats::plogis(pr_v15_0$eta_pre_toss),
    p_v15_close     = pr_v15_0$pred_win,
    p_v15_dt_pre    = stats::plogis(pr_v15_dt$eta_pre_toss),
    p_v15_dt_close  = pr_v15_dt$pred_win,
    p_v15_dt_sw     = p_v15_dt_sw
  )
  cat(sprintf("done (%.1fs)\n", proc.time()[[3]] - ty))
}

oos <- merge(d[match_year >= 2022L], rbindlist(oos_list), by = "match_id")

# Paired bootstrap helper (B = 2000)
boot_diff_ci <- function(a, b, B = 2000L, seed = 42L) {
  diff_v <- a - b
  n <- length(diff_v)
  set.seed(seed)
  means <- replicate(B, mean(diff_v[sample.int(n, n, replace = TRUE)]))
  pv <- if (stats::sd(diff_v) > 1e-12) stats::t.test(diff_v)$p.value else 1.0
  list(mean = mean(diff_v), lo = unname(stats::quantile(means, 0.025)),
       hi = unname(stats::quantile(means, 0.975)), p = pv)
}

# Print Full T20 OOS (2022-2026)
cat(sprintf("\n==================== FULL T20 OOS (2022-2026, n=%d) ====================\n", nrow(oos)))
arms <- c("p_v12_base", "p_v12_dt_ph", "p_v12_dt_all", "p_v12_dt_sw",
          "p_v15_pre", "p_v15_close", "p_v15_dt_pre", "p_v15_dt_close", "p_v15_dt_sw")
l_v12_0 <- llv(oos$team1_wins, oos$p_v12_base)
l_v15_0 <- llv(oos$team1_wins, oos$p_v15_close)
for (am in arms) {
  lm <- llv(oos$team1_wins, oos[[am]])
  ref <- if (grepl("^p_v15", am)) l_v15_0 else l_v12_0
  r_lbl <- if (grepl("^p_v15", am)) "vs_v15" else "vs_v12"
  ci <- boot_diff_ci(lm, ref, B = 2000L)
  cat(sprintf("  %-15s | ALL %.5f (%s %+.5f [%+.5f, %+.5f], p=%.4f) | Intl %.5f | Club %.5f\n",
              am, mean(lm), r_lbl, ci$mean, ci$lo, ci$hi, ci$p,
              mean(lm[oos$is_club == 0]), mean(lm[oos$is_club == 1])))
}

# Join onto Betfair Closing & Open
oos[, `:=`(t1_k = norm_team(t1_m, gender), t2_k = norm_team(t2_m, gender))]
jb <- merge(oos, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
jb[, dgap := abs(as.integer(match_date - bf_date))]
jb <- unique(unique(jb[dgap <= 2L][order(dgap)], by = "match_id"), by = "market_id")
jb <- jb[(team1_wins == 1 & bf_s1 == "WINNER") | (team1_wins == 0 & bf_s2 == "WINNER")]

report_bf_cut <- function(dt_sub, title_str) {
  cat(sprintf("\n==================== %s (n=%d) ====================\n", title_str, nrow(dt_sub)))
  l_bf  <- llv(dt_sub$team1_wins, dt_sub$bf_p1)
  l_v12 <- llv(dt_sub$team1_wins, dt_sub$p_v12_base)
  l_v15 <- llv(dt_sub$team1_wins, dt_sub$p_v15_close)
  cat(sprintf("  Betfair Closing LL: %.5f\n", mean(l_bf)))
  for (am in arms) {
    lm <- llv(dt_sub$team1_wins, dt_sub[[am]])
    ci_bf <- boot_diff_ci(lm, l_bf, B = 2000L)
    ref <- if (grepl("^p_v15", am)) l_v15 else l_v12
    r_lbl <- if (grepl("^p_v15", am)) "d_v15" else "d_v12"
    ci_r <- boot_diff_ci(lm, ref, B = 2000L)
    # Capped <=8.0 Betfair Closing ROI (2% comm) at >=3pp
    pm <- dt_sub[[am]]; pb <- dt_sub$bf_p1; o1 <- dt_sub$bf_o1; o2 <- dt_sub$bf_o2; yy <- dt_sub$team1_wins
    b1 <- (pm - pb >= 0.03) & (o1 <= 8.0); b2 <- ((1 - pm) - (1 - pb) >= 0.03) & (o2 <= 8.0)
    pnl <- c(ifelse(yy[b1] == 1, 0.98 * (o1[b1] - 1), -1), ifelse(yy[b2] == 0, 0.98 * (o2[b2] - 1), -1))
    roi3 <- if (length(pnl) > 0) 100 * mean(pnl) else 0.0
    cat(sprintf("  %-15s | LL %.5f | vsBF %+.5f [%+.5f, %+.5f] | %s %+.5f [%+.5f, %+.5f] p=%.4f | >=3pp %+6.2f%% (%db)\n",
                am, mean(lm), ci_bf$mean, ci_bf$lo, ci_bf$hi,
                r_lbl, ci_r$mean, ci_r$lo, ci_r$hi, ci_r$p, roi3, length(pnl)))
  }
}

report_bf_cut(jb, "BETFAIR T20 CLOSING ALL 2022-2026")
report_bf_cut(jb[match_date <= as.Date("2026-12-10")], "BETFAIR T20 CLOSING <= 2026-12-10 (Registry Cut)")
report_bf_cut(jb[match_year >= 2025L], "BETFAIR T20 CLOSING 2025-2026 LOCKED")

# Segment breakdown on ALL Betfair Close
cat("\n--- BETFAIR CLOSE SEGMENT BREAKDOWN (v12_base vs v12_dt_all vs v15_close vs v15_dt_close) ---\n")
for (sg in c("M_intl", "F_intl", "M_club", "F_club")) {
  js <- jb[seg4 == sg]
  if (nrow(js) < 20L) next
  cat(sprintf("  %-7s (n=%4d) | BF %.5f | v12 %.5f -> v12+DT %.5f (%+.5f) | v15 %.5f -> v15+DT %.5f (%+.5f)\n",
              sg, nrow(js),
              mean(llv(js$team1_wins, js$bf_p1)),
              mean(llv(js$team1_wins, js$p_v12_base)),
              mean(llv(js$team1_wins, js$p_v12_dt_all)),
              mean(llv(js$team1_wins, js$p_v12_dt_all) - llv(js$team1_wins, js$p_v12_base)),
              mean(llv(js$team1_wins, js$p_v15_close)),
              mean(llv(js$team1_wins, js$p_v15_dt_close)),
              mean(llv(js$team1_wins, js$p_v15_dt_close) - llv(js$team1_wins, js$p_v15_close))))
}

# Pre-toss Betfair Balanced Opening check (0.98 <= ov <= 1.10; strictly PRE-TOSS arms ONLY!)
jb_op <- jb[is.finite(bf_op1) & is.finite(bf_op2) & bf_op1 > 1.01 & bf_op2 > 1.01]
jb_op[, ov := 1 / bf_op1 + 1 / bf_op2]
jb_op <- jb_op[ov >= 0.98 & ov <= 1.10]
if (nrow(jb_op) >= 50L) {
  jb_op[, bf_op_p1 := (1 / bf_op1) / ov]
  cat(sprintf("\n--- BETFAIR T20 BALANCED OPENING (PRE-TOSS ONLY, n=%d) ---\n", nrow(jb_op)))
  l_op <- llv(jb_op$team1_wins, jb_op$bf_op_p1)
  cat(sprintf("  Betfair Balanced Open LL: %.5f\n", mean(l_op)))
  for (am in c("p_v12_base", "p_v12_dt_ph", "p_v12_dt_all", "p_v15_pre", "p_v15_dt_pre")) {
    lm <- llv(jb_op$team1_wins, jb_op[[am]])
    ci_op <- boot_diff_ci(lm, l_op, B = 2000L)
    cat(sprintf("  %-15s | LL %.5f | vsOpen %+.5f [%+.5f, %+.5f] (p=%.4f)\n",
                am, mean(lm), ci_op$mean, ci_op$lo, ci_op$hi, ci_op$p))
  }
}

cat(sprintf("\nTotal Task 2 runtime: %.1fs\n", proc.time()[[3]] - t0))
