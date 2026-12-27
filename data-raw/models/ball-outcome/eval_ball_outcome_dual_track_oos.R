# ==============================================================================
# eval_ball_outcome_dual_track_oos.R
# Strictly Time-Forward OOS Validation (2024-2026; 2027 FROZEN UNTOUCHED) of:
#   - Track A (xruns_geo, xwkt_geo): 100% player-blind ball context
#   - Track B (xruns_full, xwkt_full): anchored on OOF Track A + strictly causal
#     pre-match batter/bowler, phase (PP/Mid/Death), pace-vs-spin matchup, and
#     cold-start debutant prior skills
# Across BOTH T20 and ODI deliveries, plus exporting:
#   - bouncerdata/parquet/cricket_impact_ratings.parquet
#   - bouncerdata/parquet/cricket_impact_ratings_weekly.parquet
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

bdata_dir <- find_bouncerdata_dir(create = FALSE)
if (is.null(bdata_dir) && dir.exists("C:/dev/bouncerverse/bouncerdata")) {
  bdata_dir <- "C:/dev/bouncerverse/bouncerdata"
}
con <- get_db_connection(path = file.path(bdata_dir, "bouncer.duckdb"), read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

out_dir <- file.path(bdata_dir, "parquet")
dir.create(out_dir, recursive = TRUE, showWarnings = FALSE)

# Load player metadata (full_name + country from blog parquet & cricsheet.players)
pl_db <- as.data.table(DBI::dbGetQuery(con, "
  SELECT player_id, player_name, country FROM cricsheet.players
"))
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

# Helper: load clean batter-faced deliveries <= 2026-12-31 (2027 strictly untouched!)
load_format_deliveries <- function(fmt) {
  types <- if (fmt == "t20") "'t20', 'it20'" else "'odi', 'odm'"
  ko_src <- .knockout_title_source_sql(con, alias = "m")
  q <- sprintf("
    WITH innings_totals AS (
      SELECT d.match_id, d.innings, d.batting_team, MAX(d.total_runs) AS innings_total
      FROM cricsheet.deliveries d
      WHERE LOWER(d.match_type) IN (%1$s)
        AND CAST(d.match_date AS DATE) <= DATE '2026-12-31'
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
                  AND it.batting_team = d.bowling_team
                  AND it.innings < d.innings), 0) AS bowling_score_pre,
      COALESCE(mc.is_knockout, 0) AS is_knockout,
      COALESCE(mc.event_tier, 3) AS event_tier,
      COALESCE(d.is_free_hit, FALSE) AS is_free_hit
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON m.match_id = d.match_id
    LEFT JOIN match_context mc ON mc.match_id = d.match_id
    WHERE LOWER(d.match_type) IN (%1$s)
      AND CAST(d.match_date AS DATE) <= DATE '2026-12-31'
      AND COALESCE(m.balls_per_over, 6) = 6
      AND d.innings IN (1, 2)
      AND COALESCE(d.wides, 0) = 0
      AND d.runs_batter >= 0 AND d.runs_batter <= 6 AND d.runs_batter <> 5
      AND d.batter_id IS NOT NULL AND d.bowler_id IS NOT NULL
  ", types,
     .match_context_cases_sql(alias = "m", title_expr = ko_src$title_expr, include_event_group = TRUE),
     ko_src$joins)

  dt <- as.data.table(DBI::dbGetQuery(con, q))
  stopifnot(max(as.Date(dt$match_date)) <= as.Date("2026-12-31"))
  ctx <- compute_context_features(con, types)
  dt <- merge(dt, ctx, by = "match_id", all.x = TRUE, sort = FALSE)
  prepare_ball_dual_track_features(dt, format = fmt)
}

run_format_dual_track <- function(fmt) {
  t0 <- proc.time()[[3]]
  cat(sprintf("\n==============================================================================\n"))
  cat(sprintf("  DUAL-TRACK BALL-OUTCOME STRICT OOS (2024-2026): %s\n", toupper(fmt)))
  cat(sprintf("==============================================================================\n"))

  dt <- load_format_deliveries(fmt)
  cat(sprintf("Loaded %s %s deliveries (%s matches, %s .. %s)\n",
              format(nrow(dt), big.mark = ","), toupper(fmt),
              format(uniqueN(dt$match_id), big.mark = ","),
              as.character(min(dt$match_date)), as.character(max(dt$match_date))))

  # Strictly time-forward expanding-year OOS across 2024, 2025, 2026
  oos_parts <- list()
  oof_geo_all <- data.table(delivery_id = dt$delivery_id,
                            xruns_geo = NA_real_, xwkt_geo = NA_real_)

  for (yr in c(2024L, 2025L, 2026L)) {
    ty <- proc.time()[[3]]
    tr <- dt[match_year < yr]
    te <- dt[match_year == yr]
    cat(sprintf("  [Fold %d] train=%s balls (<%d) -> test=%s balls (%d matches)... ",
                yr, format(nrow(tr), big.mark = ","), yr,
                format(nrow(te), big.mark = ","), uniqueN(te$match_id)))

    fit <- fit_ball_outcome_dual_track(
      train_dt       = tr,
      format         = fmt,
      oof_start_year = 2016L,
      nrounds_a      = 220L,
      nrounds_b      = 180L,
      nthread        = 8L,
      seed           = 42L
    )

    # Save strictly OOF Track A predictions on <=2023 from the first fold
    if (yr == 2024L) {
      m_tr <- match(tr$delivery_id, oof_geo_all$delivery_id)
      oof_geo_all$xruns_geo[m_tr] <- fit$oof_xruns_geo
      oof_geo_all$xwkt_geo[m_tr]  <- fit$oof_xwkt_geo
    }

    # Score Track A on test year strictly OOS
    xa_te <- as.matrix(te[, fit$track_a_cols, with = FALSE])
    storage.mode(xa_te) <- "double"
    dma_te <- xgboost::xgb.DMatrix(xa_te)
    xr_te_geo <- pmin(6.0, pmax(0.0, as.numeric(stats::predict(fit$runs_a, dma_te))))
    xw_te_geo <- pmin(1.0 - 1e-5, pmax(1e-5, as.numeric(stats::predict(fit$wkt_a, dma_te))))

    # Store strictly OOS Track A predictions for this test year
    m_te <- match(te$delivery_id, oof_geo_all$delivery_id)
    oof_geo_all$xruns_geo[m_te] <- xr_te_geo
    oof_geo_all$xwkt_geo[m_te]  <- xw_te_geo

    # Compute strictly causal (< match_date) skills for test year using OOF/OOS Track A history <= yr!
    # Inside te, each match on date d sees ONLY deliveries strictly < d (both from tr and earlier days of yr).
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
      format             = fmt,
      history_deliveries = hist_for_te
    )

    pred_te <- predict_ball_outcome_dual_track(fit, te, skill_state = sk_te)
    pred_te[, `:=`(match_year = yr, bowler_kind = sk_te$bowler_kind, bowler_spin_prob = sk_te$bowler_spin_prob)]
    oos_parts[[as.character(yr)]] <- pred_te

    ev_y <- evaluate_ball_outcome_dual_track(pred_te, n_boot = 0L)$overall
    cat(sprintf("done (%.1fs) | RMSE %.5f->%.5f (%+.5f) | LL %.5f->%.5f (%+.5f)\n",
                proc.time()[[3]] - ty,
                ev_y$rmse_geo, ev_y$rmse_full, ev_y$delta_rmse,
                ev_y$logloss_geo, ev_y$logloss_full, ev_y$delta_logloss))
  }

  oos_all <- rbindlist(oos_parts)
  ev <- evaluate_ball_outcome_dual_track(oos_all, n_boot = 500L, seed = 42L)

  cat(sprintf("\n--- %s POOLED STRICT OOS (2024-2026, n=%s balls, %s matches) ---\n",
              toupper(fmt), format(ev$overall$n_balls, big.mark = ","),
              format(ev$overall$n_matches, big.mark = ",")))
  ov <- ev$overall
  cat(sprintf("  Runs RMSE   : Track A %.5f -> Track B %.5f | delta %+.5f (95%% CI [%+.5f, %+.5f])\n",
              ov$rmse_geo, ov$rmse_full, ov$delta_rmse, ov$delta_rmse_ci_lo, ov$delta_rmse_ci_hi))
  cat(sprintf("  Runs MAE    : Track A %.5f -> Track B %.5f | delta %+.5f\n",
              ov$mae_geo, ov$mae_full, ov$mae_full - ov$mae_geo))
  cat(sprintf("  Wkt LogLoss : Track A %.5f -> Track B %.5f | delta %+.5f (95%% CI [%+.5f, %+.5f])\n",
              ov$logloss_geo, ov$logloss_full, ov$delta_logloss, ov$delta_logloss_ci_lo, ov$delta_logloss_ci_hi))
  cat(sprintf("  Wkt Brier   : Track A %.5f -> Track B %.5f | delta %+.5f (95%% CI [%+.5f, %+.5f])\n",
              ov$brier_geo, ov$brier_full, ov$delta_brier, ov$delta_brier_ci_lo, ov$delta_brier_ci_hi))
  cat(sprintf("  Calibration : Runs Actual %.4f | A %.4f | B %.4f || Wkt Actual %.4f | A %.4f | B %.4f\n",
              ov$mean_actual_runs, ov$mean_xruns_geo, ov$mean_xruns_full,
              ov$mean_actual_wkt, ov$mean_xwkt_geo, ov$mean_xwkt_full))

  cat(sprintf("\n--- %s BY PHASE (2024-2026 OOS) ---\n", toupper(fmt)))
  for (i in seq_len(nrow(ev$by_phase))) {
    r <- ev$by_phase[i]
    cat(sprintf("  %-10s n=%8s | RMSE %.5f->%.5f (%+.5f) | LL %.5f->%.5f (%+.5f) | Br %.5f->%.5f | CalR %.3f/%.3f/%.3f | CalW %.4f/%.4f/%.4f\n",
                r$slice, format(r$n_balls, big.mark = ","),
                r$rmse_geo, r$rmse_full, r$delta_rmse,
                r$logloss_geo, r$logloss_full, r$delta_logloss,
                r$brier_geo, r$brier_full,
                r$mean_actual_runs, r$mean_xruns_geo, r$mean_xruns_full,
                r$mean_actual_wkt, r$mean_xwkt_geo, r$mean_xwkt_full))
  }

  # Attach strictly OOF/OOS Track A predictions & causal bowler_kind across ALL history (<= 2026-12-31)
  dt[, `:=`(
    xruns_geo = oof_geo_all$xruns_geo,
    xwkt_geo  = oof_geo_all$xwkt_geo
  )]
  # Compute strictly causal bowler spin classification across all history
  cat(sprintf("Computing strictly causal bowler pace/spin & Impact Ratings for %s...\n", toupper(fmt)))
  open_lim <- if (fmt == "t20") 1L else 5L
  mid_lo   <- if (fmt == "t20") 6L else 11L
  mid_hi   <- if (fmt == "t20") 14L else 39L
  bwl_sig_day <- dt[, .(
    balls = .N,
    wickets = sum(is_wicket),
    stumpings = sum(tolower(as.character(wicket_kind)) == "stumped", na.rm = TRUE),
    open_over_balls = sum(over <= open_lim),
    mid_over_balls  = sum(over >= mid_lo & over <= mid_hi),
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
  ub <- unique(dt[, .(bowler_id, match_date)])
  ub[, join_date := match_date - 1L]
  jb <- bwl_sp_st[ub, roll = TRUE, on = c(bowler_id = "bowler_id", match_date = "join_date")]
  jb[, match_date := ub$match_date]
  jb[is.na(bowler_spin_prob), `:=`(bowler_spin_prob = stats::plogis(-0.50), bowler_kind = "pace")]
  dt <- merge(dt, jb[, .(bowler_id, match_date, bowler_spin_prob, bowler_kind)],
              by = c("bowler_id", "match_date"), all.x = TRUE, sort = FALSE)

  # Save compact T20 OOF Track A ball residuals for Task 2 (T20 pre-match benchmark!)
  if (fmt == "t20") {
    res_cache <- file.path(out_dir, "dual_track_ball_residuals_t20.parquet")
    arrow::write_parquet(
      dt[, .(match_id, match_date, over, phase, batter_id, bowler_id,
             actual_runs = runs_batter, is_wicket, xruns_geo, xwkt_geo,
             bowler_kind, bowler_spin_prob)],
      res_cache, compression = "snappy"
    )
    cat(sprintf("Saved T20 OOF ball residual cache: %s\n", res_cache))
  }

  # Build Impact Ratings (current + chronological monthly trajectory)
  ratings <- build_cricket_impact_ratings(
    scored_balls      = dt,
    player_meta       = pl_meta,
    format            = fmt,
    as_of_date        = max(dt$match_date),
    half_life_days    = 730,
    min_balls_rank    = if (fmt == "t20") 300L else 400L,
    weekly_start_date = "2018-01-01",
    top_n_weekly      = 120L
  )

  cat(sprintf("Built %s Impact Ratings: current=%d players | weekly=%d player-months (elapsed %.1fs)\n",
              toupper(fmt), nrow(ratings$current), nrow(ratings$weekly), proc.time()[[3]] - t0))

  # Print Top-10 Men's Batting & Bowling (Major-Tier: tier_level <= 2.3 & qualified)
  cat(sprintf("\n--- TOP 10 MEN'S %s BATTING IMPACT (Major-Tier tier<=2.3, qual balls) ---\n", toupper(fmt)))
  top_bat_m <- head(ratings$current[gender == "male" & !is.na(bat_rank) & tier_level <= 2.3][order(-bat_impact_100)], 10L)
  print(top_bat_m[, .(player_name, country, team, bat_balls, bat_raa_runs_100, bat_waa_100, bat_impact_100,
                      bat_pp_raa_100, bat_mid_raa_100, bat_dth_raa_100, bat_vs_pace_raa_100, bat_vs_spin_raa_100)],
        row.names = FALSE)

  cat(sprintf("\n--- TOP 10 MEN'S %s BOWLING IMPACT (Major-Tier tier<=2.3, qual balls) ---\n", toupper(fmt)))
  top_bwl_m <- head(ratings$current[gender == "male" & !is.na(bowl_rank) & tier_level <= 2.3][order(-bowl_impact_100)], 10L)
  print(top_bwl_m[, .(player_name, country, team, bowler_style, bowl_balls, bowl_raa_runs_100, bowl_waa_100, bowl_impact_100,
                      bowl_pp_raa_100, bowl_mid_raa_100, bowl_dth_raa_100)],
        row.names = FALSE)

  list(eval = ev, ratings = ratings)
}

res_t20 <- run_format_dual_track("t20")
res_odi <- run_format_dual_track("odi")

# Combine T20 + ODI and attach Major-Tier qualification flags (FM Intl + Top Franchise Leagues)
cur_all <- rbindlist(list(res_t20$ratings$current, res_odi$ratings$current), use.names = TRUE, fill = TRUE)
wk_all  <- rbindlist(list(res_t20$ratings$weekly,  res_odi$ratings$weekly),  use.names = TRUE, fill = TRUE)

FM_SQL <- "('India','Australia','England','South Africa','New Zealand','Pakistan','West Indies','Sri Lanka','Bangladesh','Afghanistan','Ireland','Zimbabwe')"
MAJ_EV_SQL <- "(
  LOWER(COALESCE(m.event_name, '')) LIKE '%indian premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%big bash%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%pakistan super league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%caribbean premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%sa20%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%women''s premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%international league t20%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%major league cricket%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%vitality blast%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%t20 blast%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%super smash%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%bangladesh premier league%' OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%lanka premier league%' OR
  (LOWER(COALESCE(m.event_name, '')) LIKE '%world cup%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%qualifier%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%sub regional%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%league 2%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%challenge%') OR
  LOWER(COALESCE(m.event_name, '')) LIKE '%champions trophy%' OR
  (LOWER(COALESCE(m.event_name, '')) LIKE '%asia cup%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%qualifier%'
     AND LOWER(COALESCE(m.event_name, '')) NOT LIKE '%emerging%') OR
  (m.team1 IN __FM__ AND m.team2 IN __FM__)
)"
maj_expr <- gsub("__FM__", FM_SQL, MAJ_EV_SQL, fixed = TRUE)
q_maj <- paste0("
  WITH mflag AS (
    SELECT m.match_id,
           CASE WHEN LOWER(m.match_type) IN ('t20','it20') THEN 'T20' ELSE 'ODI' END AS format,
           LOWER(m.gender) AS gender,
           CASE WHEN ", maj_expr, " THEN 1.0 ELSE 0.0 END AS is_maj
    FROM cricsheet.matches m
    WHERE LOWER(m.match_type) IN ('t20','it20','odi','odm')
      AND CAST(m.match_date AS DATE) <= DATE '2026-12-31'
  ),
  bat_m AS (
    SELECT d.batter_id AS player_id, mf.format, mf.gender, COUNT(*) AS n_b, SUM(mf.is_maj) AS maj_b
    FROM cricsheet.deliveries d INNER JOIN mflag mf ON d.match_id = mf.match_id
    WHERE d.batter_id IS NOT NULL GROUP BY 1, 2, 3
  ),
  bwl_m AS (
    SELECT d.bowler_id AS player_id, mf.format, mf.gender, COUNT(*) AS n_b, SUM(mf.is_maj) AS maj_b
    FROM cricsheet.deliveries d INNER JOIN mflag mf ON d.match_id = mf.match_id
    WHERE d.bowler_id IS NOT NULL GROUP BY 1, 2, 3
  )
  SELECT player_id, format, gender,
         SUM(maj_b) / NULLIF(SUM(n_b), 0) AS major_tier_share,
         CAST(SUM(maj_b) AS INTEGER) AS major_tier_balls
  FROM (SELECT * FROM bat_m UNION ALL SELECT * FROM bwl_m) u
  GROUP BY 1, 2, 3
")
maj_dt <- as.data.table(DBI::dbGetQuery(con, q_maj))
maj_dt[, `:=`(player_id = as.character(player_id),
              major_tier_share = round(as.numeric(major_tier_share), 4L),
              major_tier_balls = as.integer(major_tier_balls))]
cur_all <- merge(cur_all, maj_dt, by = c("player_id", "format", "gender"), all.x = TRUE, sort = FALSE)
cur_all[!is.finite(major_tier_share), major_tier_share := 0.0]
cur_all[is.na(major_tier_balls), major_tier_balls := 0L]
cur_all[, is_major_tier := (major_tier_share >= 0.40 & major_tier_balls >= 250L)]
cur_all[, `:=`(bat_rank_major = NA_integer_, bowl_rank_major = NA_integer_)]
for (fm in unique(cur_all$format)) {
  min_b <- if (fm == "T20") 300L else 400L
  for (gn in unique(cur_all$gender)) {
    ib <- which(cur_all$format == fm & cur_all$gender == gn & cur_all$is_major_tier &
                  cur_all$bat_balls >= min_b & cur_all$bat_eff_balls >= 120.0)
    if (length(ib) > 0L) cur_all$bat_rank_major[ib[order(-cur_all$bat_impact_100[ib])]] <- seq_along(ib)
    iw <- which(cur_all$format == fm & cur_all$gender == gn & cur_all$is_major_tier &
                  cur_all$bowl_balls >= min_b & cur_all$bowl_eff_balls >= 120.0)
    if (length(iw) > 0L) cur_all$bowl_rank_major[iw[order(-cur_all$bowl_impact_100[iw])]] <- seq_along(iw)
  }
}
setorderv(cur_all, c("format", "gender", "bat_rank_major", "bowl_rank_major"), na.last = TRUE)

# Verify zero NaN/Inf and zero 2027 dates
stopifnot(max(as.Date(wk_all$period_date), na.rm = TRUE) <= as.Date("2026-12-31"))
for (cc in names(cur_all)) {
  if (is.numeric(cur_all[[cc]])) stopifnot(!any(is.nan(cur_all[[cc]]) | is.infinite(cur_all[[cc]]), na.rm = TRUE))
}
for (cc in names(wk_all)) {
  if (is.numeric(wk_all[[cc]])) stopifnot(!any(is.nan(wk_all[[cc]]) | is.infinite(wk_all[[cc]]), na.rm = TRUE))
}

p_cur <- file.path(out_dir, "cricket_impact_ratings.parquet")
p_wk  <- file.path(out_dir, "cricket_impact_ratings_weekly.parquet")
arrow::write_parquet(cur_all, p_cur, compression = "snappy")
arrow::write_parquet(wk_all,  p_wk,  compression = "snappy")

cat(sprintf("\n=== WROTE PARQUETS ===\n"))
cat(sprintf("  %s (%d rows, %.2f MB)\n", p_cur, nrow(cur_all), file.info(p_cur)$size / 1e6))
cat(sprintf("  %s (%d rows, %.2f MB)\n", p_wk,  nrow(wk_all),  file.info(p_wk)$size / 1e6))
cat(sprintf("Total runtime: %.1fs\n", proc.time()[[3]] - t_start))
