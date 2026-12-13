#!/usr/bin/env Rscript
# Strict Time-Forward Out-of-Sample Evaluation for Layer 4 (team_venue_v3)
#
# Evaluates:
# 1. Expanding quarterly strictly time-forward OOS (2024-01-01 to 2026-10-07,
#    ZERO future leakage) across T20 Men, ODI Men, Test Men, T20 Women, ODI Women:
#    - Team Ridge BT (calculate_team_ratings_v3 + predict_team_matchup_v3)
#      vs Legacy team_elo (strictly pre-match elo_before)
#    - Metrics: Log-Loss, Brier, Accuracy, Mean P(team1) vs Actual team1 Win Rate
# 2. Venue par_score OOS RMSE & MAE predicting next-match 1st-innings score
#    vs causal flat format mean (format_par_score)
# 3. Full latest-data (as_at = NULL) sanity checks:
#    - Top-10 Teams: T20 Men (Intl & Franchise), ODI Men, Test Men
#    - Top-5 highest/lowest scoring venues & Top-5 pace-friendly/spin-friendly venues
#      in T20 Men and Test Men
# 4. Saves summary JSON to scratch/team-venue-v3-oos.json

suppressPackageStartupMessages({
  pkgload::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
  library(data.table)
  library(DBI)
  library(duckdb)
  library(jsonlite)
})

db_path <- "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
out_json <- "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/team-venue-v3-oos.json"

con <- DBI::dbConnect(duckdb::duckdb(), db_path, read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

# Pre-load venue aliases & player details once for speed
va_dt <- bouncer:::.v3_load_venue_aliases(con)
pd_dt <- bouncer:::.v3_load_player_details(player_details = NULL, conn = con)
cat(sprintf("Loaded %d venue aliases and %d styled bowlers from bouncer_player_details.parquet.\n\n",
            nrow(va_dt), nrow(pd_dt)))

# Helper: compute strictly causal home_side for test matches using ONLY prior matches (< cutoff)
compute_test_home_side <- function(prior_matches, test_matches, va_dt) {
  if (nrow(test_matches) == 0L) return(numeric(0))
  # Build lookup strictly on prior_matches
  pm <- copy(prior_matches)
  pm[, t1_type := classify_cricket_team_type(team1, event_name, match_type, team_type)]
  pm[, t2_type := classify_cricket_team_type(team2, event_name, match_type, team_type)]
  pm[, team_type_v3 := fcase(
    t1_type == "international" & t2_type == "international", "international",
    t1_type == "franchise" | t2_type == "franchise",         "franchise",
    default = "domestic"
  )]

  canon_v <- function(v) {
    v <- as.character(v)
    if (nrow(va_dt) > 0L) {
      idx <- match(v, va_dt$alias)
      hit <- !is.na(idx)
      if (any(hit)) v[hit] <- va_dt$canonical_venue[idx[hit]]
    }
    v
  }

  pm_v <- canon_v(pm$venue)
  vc_map <- tryCatch(bouncer:::get_venue_country_map(), error = function(e) list())
  lower_vc <- if (length(vc_map) > 0L) setNames(as.character(vc_map), tolower(names(vc_map))) else character(0)
  if (nrow(va_dt) > 0L && "country" %in% names(va_dt)) {
    va_c <- va_dt[!is.na(country) & nzchar(country)]
    if (nrow(va_c) > 0L) {
      extra <- setNames(va_c$country, tolower(va_c$canonical_venue))
      extra <- extra[!names(extra) %in% names(lower_vc)]
      lower_vc <- c(lower_vc, extra)
    }
  }
  # Causal mode fallback from prior_matches ONLY
  intl_p <- pm[team_type_v3 == "international" & !is.na(pm_v) & nzchar(pm_v)]
  if (nrow(intl_p) > 0L) {
    pv <- canon_v(intl_p$venue)
    unm <- unique(pv[is.na(lower_vc[tolower(pv)])])
    if (length(unm) > 0L) {
      k <- pv %in% unm
      li <- data.table(venue = c(pv[k], pv[k]), team = c(intl_p$team1[k], intl_p$team2[k]))
      ci <- li[, .N, by = .(venue, team)]
      setorder(ci, venue, -N)
      ti <- ci[, .SD[1L], by = venue][N >= 2L]
      if (nrow(ti) > 0L) lower_vc <- c(lower_vc, setNames(ti$team, tolower(ti$venue)))
    }
  }
  # Causal club home venue from prior_matches ONLY
  club_home <- character(0)
  club_p <- pm[team_type_v3 != "international" & !is.na(pm_v) & nzchar(pm_v)]
  if (nrow(club_p) > 0L) {
    cv <- canon_v(club_p$venue)
    lc <- data.table(team = c(club_p$team1, club_p$team2), venue = c(cv, cv))
    cc <- lc[, .N, by = .(team, venue)]
    setorder(cc, team, -N)
    tc <- cc[, .SD[1L], by = team][N >= 2L]
    if (nrow(tc) > 0L) club_home <- setNames(tc$venue, tc$team)
  }

  # Apply to test_matches
  tm <- copy(test_matches)
  tm[, t1_type := classify_cricket_team_type(team1, event_name, match_type, team_type)]
  tm[, t2_type := classify_cricket_team_type(team2, event_name, match_type, team_type)]
  tm[, team_type_v3 := fcase(
    t1_type == "international" & t2_type == "international", "international",
    t1_type == "franchise" | t2_type == "franchise",         "franchise",
    default = "domestic"
  )]
  tv <- canon_v(tm$venue)
  hs <- rep(0.0, nrow(tm))

  ii <- which(tm$team_type_v3 == "international" & !is.na(tv) & nzchar(tv))
  if (length(ii) > 0L) {
    vc <- lower_vc[tolower(tv[ii])]
    h1 <- !is.na(vc) & vc == tm$team1[ii]
    h2 <- !is.na(vc) & vc == tm$team2[ii]
    hs[ii[h1 & !h2]] <-  1.0
    hs[ii[h2 & !h1]] <- -1.0
  }
  ci <- which(tm$team_type_v3 != "international" & !is.na(tv) & nzchar(tv))
  if (length(ci) > 0L && length(club_home) > 0L) {
    h1 <- club_home[tm$team1[ci]]
    h2 <- club_home[tm$team2[ci]]
    is1 <- !is.na(h1) & tv[ci] == h1
    is2 <- !is.na(h2) & tv[ci] == h2
    hs[ci[is1 & !is2]] <-  1.0
    hs[ci[is2 & !is1]] <- -1.0
  }
  hs
}

calc_binary_metrics <- function(p, y) {
  ok <- is.finite(p) & is.finite(y)
  p <- pmin(1 - 1e-6, pmax(1e-6, p[ok]))
  y <- y[ok]
  list(
    n             = length(y),
    log_loss      = -mean(y * log(p) + (1 - y) * log(1 - p)),
    brier         = mean((p - y)^2),
    accuracy      = mean((p >= 0.5) == (y == 1)),
    mean_p_team1  = mean(p),
    actual_t1_wr  = mean(y),
    bias_pp       = 100 * (mean(p) - mean(y))
  )
}

# ============================================================================
# PART 1: STRICT EXPANDING QUARTERLY OOS EVALUATION (2024-01-01 to 2026-10-07)
# ============================================================================
slices <- list(
  list(label = "T20 Men",   format = "t20",  gender = "male",   sigma_form = 0.25),
  list(label = "ODI Men",   format = "odi",  gender = "male",   sigma_form = 0.25),
  list(label = "Test Men",  format = "test", gender = "male",   sigma_form = 0.25),
  list(label = "T20 Women", format = "t20",  gender = "female", sigma_form = 0.25),
  list(label = "ODI Women", format = "odi",  gender = "female", sigma_form = 0.25)
)

cutoffs <- seq(as.Date("2024-01-01"), as.Date("2026-10-01"), by = "3 months")
end_date <- as.Date("2026-10-08") # exclusive upper bound so <= 2026-10-07 included

oos_team_results  <- list()
oos_venue_results <- list()

cat("=========================================================================\n")
cat("  STRICT TIME-FORWARD QUARTERLY OOS EVALUATION (2024-01-01 to 2026-10-07)\n")
cat("=========================================================================\n\n")

for (sl in slices) {
  fmt <- sl$format
  gen <- sl$gender
  mt_list <- paste(bouncer:::.v3_sql_quote(bouncer:::.v3_format_match_types(fmt)), collapse = ", ")
  defs <- bouncer:::.V3_FORMAT_DEFAULTS[[fmt]][[gen]]

  # Load all matches for this slice (for splitting strictly by cutoff)
  all_m <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT
      m.match_id,
      CAST(m.match_date AS DATE) AS match_date,
      m.match_type,
      m.venue,
      m.gender,
      m.team_type,
      m.team1,
      m.team2,
      m.event_name,
      m.balls_per_over,
      m.outcome_type,
      m.outcome_winner,
      mi.total_runs AS inn1_runs,
      mi.total_wickets AS inn1_wickets,
      CAST(mi.total_overs AS DOUBLE) AS inn1_overs
    FROM cricsheet.matches m
    LEFT JOIN cricsheet.match_innings mi
      ON m.match_id = mi.match_id AND mi.innings = 1 AND COALESCE(mi.is_super_over, FALSE) = FALSE
    WHERE LOWER(m.match_type) IN (%s)
      AND LOWER(m.gender) = '%s'
      AND CAST(m.match_date AS DATE) <= DATE '2026-10-07'
    ORDER BY m.match_date, m.match_id
  ", mt_list, gen)))
  all_m[, match_date := as.Date(match_date)]

  # Pre-load TRUE strictly pre-match legacy team_elo for 2024-2026.
  # NOTE: Audit discovered that main.team_elo.elo_before stores POST-match
  # (pre-normalization) Elo (jumping +20 on wins / -20 on losses before the match).
  # The true causal pre-match Elo is LAG(elo_after) over (team_id ORDER BY match_date, match_id).
  elo_dt <- as.data.table(DBI::dbGetQuery(con, sprintf("
    WITH ordered AS (
      SELECT
        team_id,
        match_id,
        CAST(match_date AS DATE) AS match_date,
        elo_before,
        elo_after,
        LAG(elo_after) OVER (PARTITION BY team_id ORDER BY match_date, match_id) AS true_elo_before
      FROM main.team_elo
      WHERE LOWER(format) = '%s'
        AND LOWER(gender) = '%s'
        AND played_in_match = TRUE
    )
    SELECT match_id, team_id, COALESCE(true_elo_before, 1500.0) AS elo_before
    FROM ordered
    WHERE match_date >= DATE '2024-01-01'
      AND match_date <= DATE '2026-10-07'
  ", fmt, gen)))

  team_preds_list  <- list()
  venue_preds_list <- list()

  for (q_idx in seq_along(cutoffs)) {
    c_start <- cutoffs[q_idx]
    c_end   <- if (q_idx < length(cutoffs)) cutoffs[q_idx + 1L] else end_date
    as_at_q <- c_start - 1L

    test_m <- all_m[match_date >= c_start & match_date < c_end]
    if (nrow(test_m) == 0L) next
    prior_m <- all_m[match_date <= as_at_q]

    # 1. Fit Team Ridge BT strictly <= as_at_q (cold start ensures full 60-step CG convergence)
    tr_q <- calculate_team_ratings_v3(
      format = fmt,
      gender = gen,
      conn   = con,
      as_at  = as_at_q
    )

    # Decided matches for win probability evaluation
    dec_m <- test_m[!is.na(outcome_winner) & outcome_winner %in% c(team1, team2) &
                    ifelse(is.na(balls_per_over), 6L, balls_per_over) == 6L]
    if (nrow(dec_m) > 0L) {
      hs_test <- compute_test_home_side(prior_m, dec_m, va_dt)
      pred_v3 <- predict_team_matchup_v3(
        team1        = dec_m$team1,
        team2        = dec_m$team2,
        team_ratings = tr_q,
        home_side    = hs_test,
        format       = fmt,
        sigma_form   = sl$sigma_form
      )

      # Join TRUE pre-match legacy team_elo without reordering dec_m
      t1_id <- bouncer:::make_team_id_vec(dec_m$team1, gen, fmt, dec_m$team_type)
      t2_id <- bouncer:::make_team_id_vec(dec_m$team2, gen, fmt, dec_m$team_type)
      elo_key <- paste0(elo_dt$match_id, "|", elo_dt$team_id)
      elo1 <- elo_dt$elo_before[match(paste0(dec_m$match_id, "|", t1_id), elo_key)]
      elo2 <- elo_dt$elo_before[match(paste0(dec_m$match_id, "|", t2_id), elo_key)]
      p_elo <- ifelse(is.finite(elo1) & is.finite(elo2),
                      1 / (1 + 10^((elo2 - elo1) / 400)), NA_real_)

      # Also compute canonical alphabetical team-order probabilities to separate
      # Cricsheet's post-toss batting-first team1 ordering from true model bias
      flip <- dec_m$team1 > dec_m$team2
      y_raw <- as.numeric(dec_m$outcome_winner == dec_m$team1)
      y_abc <- ifelse(flip, 1.0 - y_raw, y_raw)
      p_v3_abc  <- ifelse(flip, 1.0 - pred_v3$p_team1, pred_v3$p_team1)
      p_elo_abc <- ifelse(flip, 1.0 - p_elo, p_elo)

      team_preds_list[[length(team_preds_list) + 1L]] <- data.table(
        match_id   = dec_m$match_id,
        match_date = dec_m$match_date,
        is_intl    = classify_cricket_team_type(dec_m$team1, dec_m$event_name, dec_m$match_type, dec_m$team_type) == "international" &
                     classify_cricket_team_type(dec_m$team2, dec_m$event_name, dec_m$match_type, dec_m$team_type) == "international",
        y          = y_raw,
        p_v3       = pred_v3$p_team1,
        p_elo      = p_elo,
        y_abc      = y_abc,
        p_v3_abc   = p_v3_abc,
        p_elo_abc  = p_elo_abc
      )
    }

    # 2. Fit Venue Profiles strictly <= as_at_q & evaluate par_score on valid 1st innings
    vp_q <- calculate_venue_profiles_v3(
      format         = fmt,
      gender         = gen,
      conn           = con,
      as_at          = as_at_q,
      player_details = pd_dt
    )
    v_test <- test_m[
      ifelse(is.na(balls_per_over), 6L, balls_per_over) == 6L &
        !is.na(venue) & nzchar(venue) &
        is.finite(inn1_runs) & inn1_runs > 0 &
        (is.na(inn1_overs) | inn1_overs >= defs$min_overs | (!is.na(inn1_wickets) & inn1_wickets >= 10L))
    ]
    if (nrow(v_test) > 0L) {
      vp_pred <- get_venue_profile_or_default(
        venue          = v_test$venue,
        venue_profiles = vp_q,
        format         = fmt,
        gender         = gen,
        conn           = con
      )
      venue_preds_list[[length(venue_preds_list) + 1L]] <- data.table(
        match_id   = v_test$match_id,
        actual     = v_test$inn1_runs,
        pred_eb    = vp_pred$par_score,
        pred_flat  = vp_pred$format_par_score,
        is_default = vp_pred$is_default
      )
    }
  }

  tp <- rbindlist(team_preds_list)
  tp_matched <- tp[is.finite(p_v3) & is.finite(p_elo)]
  m_v3      <- calc_binary_metrics(tp_matched$p_v3,      tp_matched$y)
  m_elo     <- calc_binary_metrics(tp_matched$p_elo,     tp_matched$y)
  m_v3_abc  <- calc_binary_metrics(tp_matched$p_v3_abc,  tp_matched$y_abc)
  m_elo_abc <- calc_binary_metrics(tp_matched$p_elo_abc, tp_matched$y_abc)

  vp_all <- rbindlist(venue_preds_list)
  v_rmse_eb   <- sqrt(mean((vp_all$pred_eb   - vp_all$actual)^2))
  v_mae_eb    <- mean(abs(vp_all$pred_eb     - vp_all$actual))
  v_rmse_flat <- sqrt(mean((vp_all$pred_flat - vp_all$actual)^2))
  v_mae_flat  <- mean(abs(vp_all$pred_flat   - vp_all$actual))

  oos_team_results[[sl$label]] <- list(
    format          = fmt,
    gender          = gen,
    n_matches       = m_v3$n,
    v3_ridge_bt     = m_v3,
    legacy_elo_true = m_elo,
    v3_abc_order    = list(mean_p = m_v3_abc$mean_p_team1, actual_wr = m_v3_abc$actual_t1_wr, bias_pp = m_v3_abc$bias_pp),
    elo_abc_order   = list(mean_p = m_elo_abc$mean_p_team1, actual_wr = m_elo_abc$actual_t1_wr, bias_pp = m_elo_abc$bias_pp),
    delta_ll        = m_v3$log_loss - m_elo$log_loss,
    delta_brier     = m_v3$brier    - m_elo$brier,
    delta_acc       = m_v3$accuracy - m_elo$accuracy
  )
  oos_venue_results[[sl$label]] <- list(
    format        = fmt,
    gender        = gen,
    n_innings     = nrow(vp_all),
    pct_seen_v    = round(100 * mean(!vp_all$is_default), 1),
    eb_rmse       = v_rmse_eb,
    flat_rmse     = v_rmse_flat,
    delta_rmse    = v_rmse_eb - v_rmse_flat,
    eb_mae        = v_mae_eb,
    flat_mae      = v_mae_flat,
    delta_mae     = v_mae_eb - v_mae_flat
  )

  cat(sprintf(
    "%-10s (n=%4d) | v3 BT    LL=%.4f Brier=%.4f Acc=%.1f%% | Raw P(t1)=%.3f vs %.3f | ABC bias=%+.2fpp\n",
    sl$label, m_v3$n, m_v3$log_loss, m_v3$brier, 100 * m_v3$accuracy,
    m_v3$mean_p_team1, m_v3$actual_t1_wr, m_v3_abc$bias_pp
  ))
  cat(sprintf(
    "%-10s          | True ELO LL=%.4f Brier=%.4f Acc=%.1f%% | Raw P(t1)=%.3f vs %.3f | ABC bias=%+.2fpp | dLL=%+.4f\n",
    "", m_elo$log_loss, m_elo$brier, 100 * m_elo$accuracy,
    m_elo$mean_p_team1, m_elo$actual_t1_wr, m_elo_abc$bias_pp,
    m_v3$log_loss - m_elo$log_loss
  ))
  cat(sprintf(
    "%-10s Venue par_score (n=%4d, %.1f%% seen) | EB RMSE=%.2f vs Flat=%.2f (d=%.2f) | EB MAE=%.2f vs Flat=%.2f\n\n",
    "", nrow(vp_all), 100 * mean(!vp_all$is_default),
    v_rmse_eb, v_rmse_flat, v_rmse_eb - v_rmse_flat, v_mae_eb, v_mae_flat
  ))
}

# ============================================================================
# PART 2: FULL LATEST DATA SANITY CHECKS (as_at = NULL)
# ============================================================================
cat("=========================================================================\n")
cat("  FULL LATEST-DATA SANITY CHECKS (as_at = NULL)\n")
cat("=========================================================================\n\n")

t20_m <- calculate_team_ratings_v3("t20",  "male", conn = con, as_at = NULL)
odi_m <- calculate_team_ratings_v3("odi",  "male", conn = con, as_at = NULL)
tst_m <- calculate_team_ratings_v3("test", "male", conn = con, as_at = NULL)

show_cols <- c("rank", "team", "team_bouncer_rating", "team_bat_raa", "team_bowl_raa",
               "elo_equiv", "bt_se", "form_delta", "matches", "win_pct_last10")

fmt_top10 <- function(dt, title) {
  cat("--- ", title, " ---\n", sep = "")
  sub <- copy(dt[seq_len(min(.N, 10L)), ..show_cols])
  sub[, `:=`(
    team_bouncer_rating = round(team_bouncer_rating, 2),
    team_bat_raa        = round(team_bat_raa, 2),
    team_bowl_raa       = round(team_bowl_raa, 2),
    elo_equiv           = round(elo_equiv, 1),
    bt_se               = round(bt_se, 3),
    form_delta          = round(form_delta, 2),
    win_pct_last10      = round(100 * win_pct_last10, 1)
  )]
  print(sub, row.names = FALSE)
  cat("\n")
  sub
}

top10_t20_intl <- fmt_top10(t20_m[team_type == "international"], "TOP 10 T20 MEN (INTERNATIONAL)")
top10_t20_fran <- fmt_top10(t20_m[team_type == "franchise"],     "TOP 10 T20 MEN (FRANCHISE)")
top10_odi_intl <- fmt_top10(odi_m[team_type == "international"], "TOP 10 ODI MEN (INTERNATIONAL)")
top10_tst_intl <- fmt_top10(tst_m[team_type == "international"], "TOP 10 TEST MEN (INTERNATIONAL)")

# Verify zero mislabelled Ranji/domestic teams inside team_type == "international"
bad_intl_test <- tst_m[team_type == "international" & team %in% c("Tamil Nadu", "Railways", "Yorkshire", "New South Wales", "Victoria")]
cat(sprintf("Sanity check — domestic teams mislabelled international in Test Men: %d\n\n", nrow(bad_intl_test)))

# Venue sanity checks
vp_t20 <- calculate_venue_profiles_v3("t20",  "male", conn = con, as_at = NULL, player_details = pd_dt)
vp_tst <- calculate_venue_profiles_v3("test", "male", conn = con, as_at = NULL, player_details = pd_dt)

show_v_cols <- c("venue", "par_score", "run_factor", "wicket_factor", "pace_vs_spin_edge",
                 "chase_bias", "draw_rate", "matches")

print_venue_extremes <- function(vp, label, min_m) {
  sub <- copy(vp[matches >= min_m])
  fmt_v <- function(d) {
    d <- copy(d[, ..show_v_cols])
    d[, `:=`(
      par_score         = round(par_score, 1),
      run_factor        = round(run_factor, 2),
      wicket_factor     = round(wicket_factor, 2),
      pace_vs_spin_edge = round(pace_vs_spin_edge, 2),
      chase_bias        = round(chase_bias, 3),
      draw_rate         = round(draw_rate, 3)
    )]
    d
  }
  cat(sprintf("--- %s VENUES (matches >= %d, format_par = %.1f) ---\n",
              label, min_m, vp$format_par_score[1]))
  hi_sc <- fmt_v(sub[order(-par_score)][1:min(.N, 5L)])
  lo_sc <- fmt_v(sub[order(par_score)][1:min(.N, 5L)])
  hi_pc <- fmt_v(sub[order(-pace_vs_spin_edge)][1:min(.N, 5L)])
  hi_sp <- fmt_v(sub[order(pace_vs_spin_edge)][1:min(.N, 5L)])
  cat("Top-5 Highest-Scoring:\n"); print(hi_sc, row.names = FALSE)
  cat("Top-5 Lowest-Scoring:\n");  print(lo_sc, row.names = FALSE)
  cat("Top-5 Most Pace-Friendly (+edge):\n"); print(hi_pc, row.names = FALSE)
  cat("Top-5 Most Spin-Friendly (-edge):\n"); print(hi_sp, row.names = FALSE)
  cat("\n")
  list(
    format_par_score = round(vp$format_par_score[1], 1),
    highest_scoring  = hi_sc,
    lowest_scoring   = lo_sc,
    pace_friendly    = hi_pc,
    spin_friendly    = hi_sp
  )
}

v_san_t20 <- print_venue_extremes(vp_t20, "T20 MEN",  min_m = 25L)
v_san_tst <- print_venue_extremes(vp_tst, "TEST MEN", min_m = 10L)

# Save summary JSON
dir.create(dirname(out_json), recursive = TRUE, showWarnings = FALSE)
summary_payload <- list(
  generated_at         = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
  oos_window           = c("2024-01-01", "2026-10-07"),
  oos_cadence          = "quarterly_strictly_time_forward",
  styled_bowlers_count = nrow(pd_dt),
  legacy_elo_audit     = paste(
    "main.team_elo.elo_before stores post-match (pre-normalization) Elo;",
    "OOS comparison uses strictly causal LAG(elo_after) OVER (PARTITION BY team_id ORDER BY match_date, match_id)."
  ),
  oos_team_metrics     = oos_team_results,
  oos_venue_metrics    = oos_venue_results,
  latest_top10_teams   = list(
    t20_men_intl      = top10_t20_intl,
    t20_men_franchise = top10_t20_fran,
    odi_men_intl      = top10_odi_intl,
    test_men_intl     = top10_tst_intl
  ),
  latest_venue_sanity  = list(
    t20_men  = v_san_t20,
    test_men = v_san_tst
  )
)
jsonlite::write_json(summary_payload, out_json, pretty = TRUE, auto_unbox = TRUE, na = "null")
cat("Saved summary JSON to:", out_json, "\n")
