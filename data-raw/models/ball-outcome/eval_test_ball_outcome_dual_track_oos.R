# ==============================================================================
# eval_test_ball_outcome_dual_track_oos.R
# Strictly Time-Forward Expanding-Year OOS Validation (2024-2026;
# 2027 FROZEN UNTOUCHED) of Dual-Track Test Cricket Ball-Outcome Model:
#   - Track A (xruns_geo, xwkt_geo): 100% player-blind Test ball context
#     (innings 1-4, over, ball, ball_age = over %% 80, match_overs_elapsed,
#      approx_day, overs_left, new_ball/middle/old_ball, wickets_in_hand,
#      runs_difference, rrr_pressure, crr_pre, venue/league par, era)
#   - Track B (xruns_full, xwkt_full): anchored on chronological OOF Track A
#     via base_margin + strictly causal (< match_date) two-horizon (1095d/540d)
#     batter/bowler skills, hierarchical new-ball/middle/old-ball phase skills,
#     causal pace-vs-spin matchup skills, and tier-conditioned cold-start priors.
# Reports overall, by-year, by-innings (1-4), and by-ball-age (New/Mid/Old)
# metrics with match-clustered paired bootstrap 95% CIs, plus Top-10 Men's Test
# Batting & Bowling Impact leaders via build_cricket_impact_ratings().
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(arrow)
  library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
t_start <- proc.time()[[3]]

bdata_dir <- "C:/dev/bouncerverse/bouncerdata"
con <- get_db_connection(path = file.path(bdata_dir, "bouncer.duckdb"), read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

# Player metadata
pl_db <- as.data.table(DBI::dbGetQuery(con, "SELECT player_id, player_name, country FROM cricsheet.players"))
pd_path <- file.path(bdata_dir, "blog", "bouncer_player_details.parquet")
if (file.exists(pd_path)) {
  pd <- as.data.table(arrow::read_parquet(pd_path))[, .(player_id = as.character(player_id),
                                                        pd_name = as.character(player_name),
                                                        full_name = as.character(full_name),
                                                        pd_country = as.character(country))]
  pl_meta <- merge(pl_db, pd, by = "player_id", all = TRUE)
  pl_meta[, `:=`(
    player_name = fifelse(!is.na(player_name) & nzchar(player_name), player_name, pd_name),
    country     = fifelse(!is.na(country) & nzchar(country), country, pd_country)
  )]
  pl_meta[, full_name := fifelse(!is.na(full_name) & nzchar(full_name), full_name, player_name)]
  pl_meta <- unique(pl_meta[, .(player_id, player_name, full_name, country)], by = "player_id")
} else {
  pl_meta <- unique(pl_db[, .(player_id, player_name, full_name = player_name, country)], by = "player_id")
}

cat("Loading Test/MDM deliveries (<= 2026-12-31, 2027 strictly untouched)...\n")
types <- "'test', 'mdm'"
ko_src <- .knockout_title_source_sql(con, alias = "m")
q <- sprintf("
  WITH innings_totals AS (
    SELECT d.match_id, d.innings, d.batting_team,
           MAX(d.total_runs) AS innings_total,
           MAX(d.over) + 1.0 AS innings_overs
    FROM cricsheet.deliveries d
    WHERE LOWER(d.match_type) IN (%1$s)
      AND CAST(d.match_date AS DATE) <= DATE '2026-12-31'
      AND d.innings BETWEEN 1 AND 4
    GROUP BY d.match_id, d.innings, d.batting_team
  ),
  match_context AS (
    SELECT DISTINCT
      m.match_id,
      LOWER(m.team_type) AS team_type,
      %2$s
    FROM cricsheet.matches m
    %3$s
    WHERE LOWER(m.match_type) IN (%1$s)
      AND CAST(m.match_date AS DATE) <= DATE '2026-12-31'
  )
  SELECT
    d.delivery_id,
    d.match_id,
    CAST(d.match_date AS DATE) AS match_date,
    LOWER(d.match_type) AS match_type,
    d.innings,
    d.over,
    d.ball,
    d.gender,
    COALESCE(mc.team_type, 'international') AS team_type,
    d.batting_team,
    d.bowling_team,
    d.batter_id,
    d.bowler_id,
    d.runs_batter,
    d.runs_extras,
    CAST(d.is_wicket AS INT) AS is_wicket,
    d.wicket_kind,
    COALESCE(d.wides, 0) AS wides,
    COALESCE(d.noballs, 0) AS noballs,
    (d.wickets_fallen - CAST(d.is_wicket AS INT)) AS wickets_pre,
    (d.total_runs - (d.runs_batter + d.runs_extras)) AS batting_score_pre,
    COALESCE((SELECT SUM(it.innings_total) FROM innings_totals it
              WHERE it.match_id = d.match_id
                AND it.batting_team = d.batting_team
                AND it.innings < d.innings), 0) AS batting_prior_runs,
    COALESCE((SELECT SUM(it.innings_total) FROM innings_totals it
              WHERE it.match_id = d.match_id
                AND it.batting_team = d.bowling_team
                AND it.innings < d.innings), 0) AS bowling_score_pre,
    COALESCE((SELECT SUM(it.innings_overs) FROM innings_totals it
              WHERE it.match_id = d.match_id
                AND it.innings < d.innings), 0.0) AS completed_overs_pre,
    COALESCE(mc.is_knockout, 0) AS is_knockout,
    COALESCE(mc.event_tier, 3) AS event_tier,
    FALSE AS is_free_hit
  FROM cricsheet.deliveries d
  INNER JOIN cricsheet.matches m ON m.match_id = d.match_id
  LEFT JOIN match_context mc ON mc.match_id = d.match_id
  WHERE LOWER(d.match_type) IN (%1$s)
    AND CAST(d.match_date AS DATE) <= DATE '2026-12-31'
    AND COALESCE(m.balls_per_over, 6) = 6
    AND d.innings BETWEEN 1 AND 4
    AND COALESCE(d.wides, 0) = 0
    AND d.runs_batter >= 0 AND d.runs_batter <= 6 AND d.runs_batter <> 5
    AND d.batter_id IS NOT NULL AND d.bowler_id IS NOT NULL
", types,
   .match_context_cases_sql(alias = "m", title_expr = ko_src$title_expr, include_event_group = TRUE),
   ko_src$joins)

dt <- as.data.table(DBI::dbGetQuery(con, q))
stopifnot(max(as.Date(dt$match_date)) <= as.Date("2026-12-31"))

# Exact cumulative pre-delivery match lead/deficit for batting team
dt[, runs_difference := (batting_prior_runs + batting_score_pre) - bowling_score_pre]
dt[, batting_prior_runs := NULL]

ctx <- compute_context_features(con, types)
dt <- merge(dt, ctx, by = "match_id", all.x = TRUE, sort = FALSE)
dt <- prepare_ball_dual_track_features(dt, format = "test")
gc()

cat(sprintf("Loaded %s Test/MDM deliveries (%s matches, %s .. %s)\n",
            format(nrow(dt), big.mark = ","), format(uniqueN(dt$match_id), big.mark = ","),
            as.character(min(dt$match_date)), as.character(max(dt$match_date))))

# Strictly time-forward expanding-year OOS across 2024, 2025, 2026
oos_parts <- list()
oof_geo_all <- data.table(delivery_id = dt$delivery_id, xruns_geo = NA_real_, xwkt_geo = NA_real_)

for (yr in c(2024L, 2025L, 2026L)) {
  ty <- proc.time()[[3]]
  tr <- dt[match_year < yr]
  te <- dt[match_year == yr]
  cat(sprintf("  [Fold %d] train=%s balls (<%d) -> test=%s balls (%d matches)... ",
              yr, format(nrow(tr), big.mark = ","), yr,
              format(nrow(te), big.mark = ","), uniqueN(te$match_id)))

  fit <- fit_ball_outcome_dual_track(
    train_dt       = tr,
    format         = "test",
    oof_start_year = 2016L,
    nrounds_a      = 220L,
    nrounds_b      = 180L,
    nthread        = 6L,
    seed           = 42L
  )

  if (yr == 2024L) {
    m_tr <- match(tr$delivery_id, oof_geo_all$delivery_id)
    oof_geo_all$xruns_geo[m_tr] <- fit$oof_xruns_geo
    oof_geo_all$xwkt_geo[m_tr]  <- fit$oof_xwkt_geo
  }

  xa_te <- as.matrix(te[, fit$track_a_cols, with = FALSE])
  storage.mode(xa_te) <- "double"
  dma_te <- xgboost::xgb.DMatrix(xa_te)
  xr_te_geo <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(fit$runs_a, dma_te))))
  xw_te_geo <- pmin(1.0 - 1e-5, pmax(1e-5, as.numeric(stats::predict(fit$wkt_a, dma_te))))

  m_te <- match(te$delivery_id, oof_geo_all$delivery_id)
  oof_geo_all$xruns_geo[m_te] <- xr_te_geo
  oof_geo_all$xwkt_geo[m_te]  <- xw_te_geo

  hist_for_te <- rbind(
    tr[, .(match_date, over, batter_id, bowler_id, phase, runs_batter, is_wicket,
           wicket_kind, noballs, wides, gender_male, is_club, event_tier,
           xruns_geo = oof_geo_all$xruns_geo[match(tr$delivery_id, oof_geo_all$delivery_id)],
           xwkt_geo  = oof_geo_all$xwkt_geo[match(tr$delivery_id, oof_geo_all$delivery_id)])],
    te[, .(match_date, over, batter_id, bowler_id, phase, runs_batter, is_wicket,
           wicket_kind, noballs, wides, gender_male, is_club, event_tier,
           xruns_geo = xr_te_geo,
           xwkt_geo  = xw_te_geo)]
  )

  sk_te <- compute_causal_ball_skill_state(
    deliveries         = te,
    xruns_geo          = xr_te_geo,
    xwkt_geo           = xw_te_geo,
    format             = "test",
    history_deliveries = hist_for_te
  )

  pred_te <- predict_ball_outcome_dual_track(fit, te, skill_state = sk_te)
  pred_te[, `:=`(
    match_year = yr,
    match_type = te$match_type,
    bowler_kind = sk_te$bowler_kind,
    bowler_spin_prob = sk_te$bowler_spin_prob
  )]
  oos_parts[[as.character(yr)]] <- pred_te

  ev_y <- evaluate_ball_outcome_dual_track(pred_te, n_boot = 0L)$overall
  cat(sprintf("done (%.1fs) | RMSE %.5f->%.5f (%+.5f) | LL %.5f->%.5f (%+.5f)\n",
              proc.time()[[3]] - ty,
              ev_y$rmse_geo, ev_y$rmse_full, ev_y$delta_rmse,
              ev_y$logloss_geo, ev_y$logloss_full, ev_y$delta_logloss))
  rm(fit, xa_te, dma_te, hist_for_te, sk_te); gc()
}

oos_all <- rbindlist(oos_parts)
ev_all  <- evaluate_ball_outcome_dual_track(oos_all, n_boot = 500L, seed = 42L)
ev_intl <- evaluate_ball_outcome_dual_track(oos_all[match_type == "test"], n_boot = 500L, seed = 43L)

print_ev <- function(ev, title) {
  ov <- ev$overall
  cat(sprintf("\n================================================================================\n"))
  cat(sprintf("  %s (n=%s balls, %s matches)\n", title, format(ov$n_balls, big.mark = ","), format(ov$n_matches, big.mark = ",")))
  cat(sprintf("================================================================================\n"))
  cat(sprintf("  Runs RMSE   : Track A %.5f -> Track B %.5f | delta %+.5f (95%% CI [%+.5f, %+.5f])\n",
              ov$rmse_geo, ov$rmse_full, ov$delta_rmse, ov$delta_rmse_ci_lo, ov$delta_rmse_ci_hi))
  cat(sprintf("  Runs MAE    : Track A %.5f -> Track B %.5f | delta %+.5f\n",
              ov$mae_geo, ov$mae_full, ov$mae_full - ov$mae_geo))
  cat(sprintf("  Wkt LogLoss : Track A %.5f -> Track B %.5f | delta %+.5f (95%% CI [%+.5f, %+.5f])\n",
              ov$logloss_geo, ov$logloss_full, ov$delta_logloss, ov$delta_logloss_ci_lo, ov$delta_logloss_ci_hi))
  cat(sprintf("  Wkt Brier   : Track A %.5f -> Track B %.5f | delta %+.5f (95%% CI [%+.5f, %+.5f])\n",
              ov$brier_geo, ov$brier_full, ov$delta_brier, ov$delta_brier_ci_lo, ov$delta_brier_ci_hi))
  cat(sprintf("  Calibration : Runs Actual %.4f | A %.4f | B %.4f || Wkt Actual %.5f | A %.5f | B %.5f\n",
              ov$mean_actual_runs, ov$mean_xruns_geo, ov$mean_xruns_full,
              ov$mean_actual_wkt, ov$mean_xwkt_geo, ov$mean_xwkt_full))

  cat("\n--- BY BALL AGE PHASE (New 0-20 / Middle 20-60 / Old 60-80) ---\n")
  for (i in seq_len(nrow(ev$by_phase))) {
    r <- ev$by_phase[i]
    cat(sprintf("  %-10s n=%9s (%3dm) | RMSE %.5f->%.5f (%+.5f [%+.5f,%+.5f]) | LL %.5f->%.5f (%+.5f [%+.5f,%+.5f]) | Br %.5f->%.5f | CalR %.3f/%.3f/%.3f | CalW %.4f/%.4f/%.4f\n",
                r$slice, format(r$n_balls, big.mark = ","), r$n_matches,
                r$rmse_geo, r$rmse_full, r$delta_rmse, r$delta_rmse_ci_lo, r$delta_rmse_ci_hi,
                r$logloss_geo, r$logloss_full, r$delta_logloss, r$delta_logloss_ci_lo, r$delta_logloss_ci_hi,
                r$brier_geo, r$brier_full,
                r$mean_actual_runs, r$mean_xruns_geo, r$mean_xruns_full,
                r$mean_actual_wkt, r$mean_xwkt_geo, r$mean_xwkt_full))
  }

  cat("\n--- BY INNINGS (1-4) ---\n")
  for (i in seq_len(nrow(ev$by_innings))) {
    r <- ev$by_innings[i]
    cat(sprintf("  %-10s n=%9s (%3dm) | RMSE %.5f->%.5f (%+.5f [%+.5f,%+.5f]) | LL %.5f->%.5f (%+.5f [%+.5f,%+.5f]) | Br %.5f->%.5f | CalR %.3f/%.3f/%.3f | CalW %.4f/%.4f/%.4f\n",
                r$slice, format(r$n_balls, big.mark = ","), r$n_matches,
                r$rmse_geo, r$rmse_full, r$delta_rmse, r$delta_rmse_ci_lo, r$delta_rmse_ci_hi,
                r$logloss_geo, r$logloss_full, r$delta_logloss, r$delta_logloss_ci_lo, r$delta_logloss_ci_hi,
                r$brier_geo, r$brier_full,
                r$mean_actual_runs, r$mean_xruns_geo, r$mean_xruns_full,
                r$mean_actual_wkt, r$mean_xwkt_geo, r$mean_xwkt_full))
  }
}

print_ev(ev_all,  "TEST+MDM POOLED STRICT OOS (2024-2026)")
print_ev(ev_intl, "INTERNATIONAL TEST ONLY STRICT OOS (2024-2026)")

# Build Men's International Test Impact Ratings via build_cricket_impact_ratings()
cat("\nComputing International Test Impact Ratings (build_cricket_impact_ratings, format = 'test')...\n")
dt[, `:=`(xruns_geo = oof_geo_all$xruns_geo, xwkt_geo = oof_geo_all$xwkt_geo)]
dt_intl <- dt[match_type == "test" & is.finite(xruns_geo) & is.finite(xwkt_geo)]

# Attach causal bowler_kind
bwl_sig_day <- dt[, .(
  balls = .N,
  wickets = sum(is_wicket),
  stumpings = sum(tolower(as.character(wicket_kind)) == "stumped", na.rm = TRUE),
  open_over_balls = sum((over %% 80L) <= 15L),
  mid_over_balls  = sum((over %% 80L) >= 20L & (over %% 80L) <= 79L),
  noballs = sum(noballs > 0, na.rm = TRUE),
  wides   = sum(wides > 0, na.rm = TRUE)
), by = .(bowler_id, match_date)]
setorderv(bwl_sig_day, c("bowler_id", "match_date"))
bwl_sig_day[, `:=`(
  cum_balls = cumsum(as.numeric(balls)),
  cum_wk    = cumsum(as.numeric(wickets)),
  cum_st    = cumsum(as.numeric(stumpings)),
  cum_open  = cumsum(as.numeric(open_over_balls)),
  cum_mid   = cumsum(as.numeric(mid_over_balls)),
  cum_nb    = cumsum(as.numeric(noballs)),
  cum_wd    = cumsum(as.numeric(wides))
), by = bowler_id]
sp_all <- infer_bowler_spin_prob(
  bwl_sig_day[, .(bowler_id, balls = cum_balls, wickets = cum_wk, stumpings = cum_st,
                  open_over_balls = cum_open, mid_over_balls = cum_mid, noballs = cum_nb, wides = cum_wd)],
  min_balls = 30L
)
bwl_sp_st <- data.table(bowler_id = bwl_sig_day$bowler_id, match_date = bwl_sig_day$match_date,
                        bowler_spin_prob = sp_all$spin_prob, bowler_kind = sp_all$inferred_style)
setkeyv(bwl_sp_st, c("bowler_id", "match_date"))
ub <- unique(dt_intl[, .(bowler_id, match_date)])
ub[, join_date := match_date - 1L]
jb <- bwl_sp_st[ub, roll = TRUE, on = c(bowler_id = "bowler_id", match_date = "join_date")]
jb[, match_date := ub$match_date]
jb[is.na(bowler_spin_prob), `:=`(bowler_spin_prob = stats::plogis(-0.50), bowler_kind = "pace")]
dt_intl <- merge(dt_intl, jb[, .(bowler_id, match_date, bowler_spin_prob, bowler_kind)],
                 by = c("bowler_id", "match_date"), all.x = TRUE, sort = FALSE)

ratings <- build_cricket_impact_ratings(
  scored_balls      = dt_intl,
  player_meta       = pl_meta,
  format            = "test",
  as_of_date        = max(dt_intl$match_date),
  half_life_days    = 1095,
  min_balls_rank    = 1000L,
  weekly_start_date = "2018-01-01",
  top_n_weekly      = 80L
)

# Active recent Test players (played >= 2024-01-01, qualified >= 1000 balls, eff >= 350 balls)
cur <- ratings$current
cat("\n--- TOP 10 MEN'S TEST BATTING IMPACT (Active >=2024, >=1000 balls, eff>=350, half-life=1095d) ---\n")
top_bat <- head(cur[gender == "male" & !is.na(bat_rank) & bat_eff_balls >= 350 & last_match_date >= as.Date("2024-01-01")][order(-bat_impact_100)], 10L)
print(top_bat[, .(player_name, team, bat_balls, eff = round(bat_eff_balls, 0),
                  raa_r100 = round(bat_raa_runs_100, 2), waa_100 = round(bat_waa_100, 3),
                  impact_100 = round(bat_impact_100, 2),
                  new_ball = round(bat_pp_raa_100, 2), mid = round(bat_mid_raa_100, 2), old_ball = round(bat_dth_raa_100, 2),
                  vs_pace = round(bat_vs_pace_raa_100, 2), vs_spin = round(bat_vs_spin_raa_100, 2))],
      row.names = FALSE)

cat("\n--- TOP 10 MEN'S TEST BOWLING IMPACT (Active >=2024, >=1000 balls, eff>=350, half-life=1095d) ---\n")
top_bwl <- head(cur[gender == "male" & !is.na(bowl_rank) & bowl_eff_balls >= 350 & last_match_date >= as.Date("2024-01-01")][order(-bowl_impact_100)], 10L)
print(top_bwl[, .(player_name, team, style = bowler_style, bowl_balls, eff = round(bowl_eff_balls, 0),
                  raa_r100 = round(bowl_raa_runs_100, 2), waa_100 = round(bowl_waa_100, 3),
                  impact_100 = round(bowl_impact_100, 2),
                  new_ball = round(bowl_pp_raa_100, 2), mid = round(bowl_mid_raa_100, 2), old_ball = round(bowl_dth_raa_100, 2))],
      row.names = FALSE)

cat(sprintf("\nTotal runtime: %.1fs\n", proc.time()[[3]] - t_start))
