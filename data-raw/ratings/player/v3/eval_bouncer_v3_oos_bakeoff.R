#!/usr/bin/env Rscript
# Strict Time-Forward OOS Bake-Off & Live Verification for Bouncer v3
#
# Evaluates Layers 0, 1, and 3 across 5 format-gender buckets:
#   t20-male, odi-male, test-male, t20-female, odi-female
# over expanding annual origins 2018-01-01 .. 2025-01-01, forward windows
# next_1 / next_5 / next_10 matches, splits within_comp / overall / switchers,
# and roles: Overall (Bat + Bowl + Field), Batters, and Bowlers.
#
# Models compared head-to-head on BOTH raw situational and raw flat forward RAA:
#   1. bouncer_v3 : situational lambda + zero-sum fielding + separate component priors
#   2. rating_v2  : old lumped flat-lambda rating (single k)
#   3. value_v2   : old quality x opportunity value (bat_prior=40, bowl_prior=5, opp_prior=2)
#   4. career_raw : expanding raw career mean
#   5. last10_raw : trailing 10-match raw mean
#
# Also runs full live verification (as_at = NULL) across all 6 published buckets
# (including test_intl-male), checks component priors & spot-check anchors, and
# verifies fix_wp_batting_perspective() + compute_ball_wpa_v3() on real
# main.bouncer_wp_from_cricsheet data.
#
# Database is opened STRICTLY with read_only = TRUE.

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(jsonlite)

  .self <- tryCatch(normalizePath(sys.frame(1)$ofile), error = function(e) NA_character_)
  if (is.na(.self)) {
    a <- commandArgs(trailingOnly = FALSE)
    .self <- sub("^--file=", "", a[grepl("^--file=", a)])[1]
  }
  .pkg <- normalizePath(file.path(dirname(.self), "..", "..", "..", ".."))
  stopifnot(file.exists(file.path(.pkg, "DESCRIPTION")))
  devtools::load_all(.pkg, quiet = TRUE)
})

DB_PATH <- Sys.getenv(
  "BOUNCER_DB",
  "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
)
OUT_JSON <- Sys.getenv(
  "OOS_V3_OUT",
  "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/rating-validation-oos-v3.json"
)
dir.create(dirname(OUT_JSON), recursive = TRUE, showWarnings = FALSE)

EVAL_YEARS <- 2018L:2025L
MIN_PRIOR <- 10L
MIN_ROLE_BALLS <- 60L
HORIZONS <- c(1L, 5L, 10L)

BUCKETS <- list(
  list(format = "t20",  gender = "male"),
  list(format = "odi",  gender = "male"),
  list(format = "test", gender = "male"),
  list(format = "t20",  gender = "female"),
  list(format = "odi",  gender = "female")
)

# ---------------------------------------------------------------------------
# Fast strictly-prior O(N) predictor engine on unified player x match table
# ---------------------------------------------------------------------------
compute_unified_strictly_prior <- function(pm, cutoff, next_cutoff,
                                           priors_v3, targets_v3,
                                           priors_v2, targets_v2,
                                           val2_par,
                                           decay_v3 = 1095,
                                           decay_bat_v2 = 1095,
                                           decay_bowl_v2 = 1825) {
  active_pids <- unique(pm[match_date >= cutoff & match_date < next_cutoff, player_id])
  if (!length(active_pids)) return(data.table())

  sub <- pm[player_id %in% active_pids & match_date < next_cutoff]
  setorder(sub, player_id, match_date, match_id)

  keep_p <- sub[, .N, by = player_id][N > MIN_PRIOR, player_id]
  if (!length(keep_p)) return(data.table())
  sub <- sub[player_id %in% keep_p]

  k_br <- priors_v3$bat_run;   t_br <- targets_v3$bat_run
  k_bw <- priors_v3$bat_wkt;   t_bw <- targets_v3$bat_wkt
  k_we <- priors_v3$bowl_econ; t_we <- targets_v3$bowl_econ
  k_ww <- priors_v3$bowl_wkt;  t_ww <- targets_v3$bowl_wkt
  k_fl <- priors_v3$field;     t_fl <- 0.0

  k_v2b <- priors_v2$bat;  t_v2b <- targets_v2$bat
  k_v2w <- priors_v2$bowl; t_v2w <- targets_v2$bowl

  rb_v2 <- val2_par$bat$r;  nb_v2 <- val2_par$bat$n
  rw_v2 <- val2_par$bowl$r; nw_v2 <- val2_par$bowl$n

  res <- sub[, {
    n <- .N
    in_win <- (match_date >= cutoff) & (match_date < next_cutoff)
    out_idx <- which(in_win)
    m_out <- length(out_idx)
    if (m_out == 0L) {
      NULL
    } else {
      dates <- as.numeric(match_date)
      cs_raw_sit_all  <- c(0.0, cumsum(raw_sit_all))
      cs_raw_sit_bat  <- c(0.0, cumsum(raw_sit_bat))
      cs_raw_sit_bowl <- c(0.0, cumsum(raw_sit_bowl))
      cs_raw_flt_all  <- c(0.0, cumsum(raw_flt_all))
      cs_raw_flt_bat  <- c(0.0, cumsum(raw_flt_bat))
      cs_raw_flt_bowl <- c(0.0, cumsum(raw_flt_bowl))
      cs_bb <- c(0L, cumsum(as.integer(bat_balls)))
      cs_wb <- c(0L, cumsum(as.integer(bowl_balls)))

      v3_all <- v3_bat <- v3_bowl <- rep(NA_real_, m_out)
      v2_all <- v2_bat <- v2_bowl <- rep(NA_real_, m_out)
      vl_all <- vl_bat <- vl_bowl <- rep(NA_real_, m_out)
      cr_sit_all <- cr_sit_bat <- cr_sit_bowl <- rep(NA_real_, m_out)
      l10_sit_all <- l10_sit_bat <- l10_sit_bowl <- rep(NA_real_, m_out)
      cr_flt_all <- cr_flt_bat <- cr_flt_bowl <- rep(NA_real_, m_out)
      l10_flt_all <- l10_flt_bat <- l10_flt_bowl <- rep(NA_real_, m_out)

      n_pr <- b_pr <- w_pr <- integer(m_out)
      prev_c <- rep(NA_character_, m_out)

      # Decayed accumulators (v3 unified decay)
      sv_br <- 0; sv_bw <- 0; sv_we <- 0; sv_ww <- 0; sv_fl <- 0; sw_v3 <- 0
      sw_bat_v3 <- 0; sw_bowl_v3 <- 0
      # Decayed accumulators (v2 bat: per-innings, decay 1095; v2 bowl: per-match, decay 1825)
      sv_v2b <- 0; sw_v2b <- 0
      sv_v2w <- 0; sw_v2w <- 0
      # Decayed accumulators (value_v2: per-match bat 1095, bowl 1825)
      sv_vlb <- 0; sn_vlb <- 0; sw_vlb <- 0
      sv_vlw <- 0; sn_vlw <- 0; sw_vlw <- 0

      prev_d <- NA_real_
      last_comp_seen <- NA_character_
      h_len <- 0L
      i <- 1L; o_ptr <- 1L

      while (i <= n && o_ptr <= m_out) {
        d_cur <- dates[i]
        j <- i
        while (j < n && dates[j + 1L] == d_cur) j <- j + 1L

        if (!is.na(prev_d)) {
          dt_d <- d_cur - prev_d
          a_v3 <- exp(-dt_d / decay_v3)
          sv_br <- sv_br * a_v3; sv_bw <- sv_bw * a_v3
          sv_we <- sv_we * a_v3; sv_ww <- sv_ww * a_v3
          sv_fl <- sv_fl * a_v3; sw_v3 <- sw_v3 * a_v3
          sw_bat_v3 <- sw_bat_v3 * a_v3; sw_bowl_v3 <- sw_bowl_v3 * a_v3

          a_b2 <- exp(-dt_d / decay_bat_v2)
          sv_v2b <- sv_v2b * a_b2; sw_v2b <- sw_v2b * a_b2
          sv_vlb <- sv_vlb * a_b2; sn_vlb <- sn_vlb * a_b2; sw_vlb <- sw_vlb * a_b2

          a_w2 <- exp(-dt_d / decay_bowl_v2)
          sv_v2w <- sv_v2w * a_w2; sw_v2w <- sw_v2w * a_w2
          sv_vlw <- sv_vlw * a_w2; sn_vlw <- sn_vlw * a_w2; sw_vlw <- sw_vlw * a_w2
        }

        for (k in i:j) {
          if (in_win[k]) {
            n_pr[o_ptr] <- h_len
            b_pr[o_ptr] <- cs_bb[h_len + 1L]
            w_pr[o_ptr] <- cs_wb[h_len + 1L]
            if (h_len >= MIN_PRIOR) {
              # 1. bouncer_v3 (separate component shrinkage, participation-scaled targets)
              p_bat_cur  <- if (sw_v3 > 0) sw_bat_v3  / sw_v3 else 0
              p_bowl_cur <- if (sw_v3 > 0) sw_bowl_v3 / sw_v3 else 0
              b_r <- (sv_br + k_br * p_bat_cur  * t_br) / (sw_v3 + k_br) +
                     (sv_bw + k_bw * p_bat_cur  * t_bw) / (sw_v3 + k_bw)
              w_r <- (sv_we + k_we * p_bowl_cur * t_we) / (sw_v3 + k_we) +
                     (sv_ww + k_ww * p_bowl_cur * t_ww) / (sw_v3 + k_ww)
              f_r <- (sv_fl + k_fl * t_fl) / (sw_v3 + k_fl)
              v3_bat[o_ptr]  <- b_r
              v3_bowl[o_ptr] <- w_r
              v3_all[o_ptr]  <- b_r + w_r + f_r

              # 2. rating_v2 (old lumped flat-lambda rating)
              r2b <- (sv_v2b + k_v2b * t_v2b) / (sw_v2b + k_v2b)
              r2w <- (sv_v2w + k_v2w * t_v2w) / (sw_v2w + k_v2w)
              v2_bat[o_ptr]  <- r2b
              v2_bowl[o_ptr] <- r2w
              # Scale per-innings bat by empirical bat-rate for overall comparison
              v2_all[o_ptr]  <- (if (b_pr[o_ptr] > 0L) r2b else 0) +
                                (if (w_pr[o_ptr] > 0L) r2w else 0)

              # 3. value_v2 (bat_prior=40, bowl_prior=5, opp_prior=2)
              vb_val <- ((sv_vlb + 40 * nb_v2 * rb_v2) / (sn_vlb + 40 * nb_v2)) *
                        ((sn_vlb + 2 * nb_v2) / (sw_vlb + 2))
              vw_val <- ((sv_vlw + 5 * nw_v2 * rw_v2) / (sn_vlw + 5 * nw_v2)) *
                        ((sn_vlw + 2 * nw_v2) / (sw_vlw + 2))
              vl_bat[o_ptr]  <- vb_val
              vl_bowl[o_ptr] <- vw_val
              vl_all[o_ptr]  <- vb_val + vw_val

              # 4. career_raw & 5. last10_raw
              cr_sit_all[o_ptr]  <- cs_raw_sit_all[h_len + 1L]  / h_len
              cr_sit_bat[o_ptr]  <- cs_raw_sit_bat[h_len + 1L]  / h_len
              cr_sit_bowl[o_ptr] <- cs_raw_sit_bowl[h_len + 1L] / h_len
              l10_sit_all[o_ptr]  <- (cs_raw_sit_all[h_len + 1L]  - cs_raw_sit_all[h_len - 9L])  / 10.0
              l10_sit_bat[o_ptr]  <- (cs_raw_sit_bat[h_len + 1L]  - cs_raw_sit_bat[h_len - 9L])  / 10.0
              l10_sit_bowl[o_ptr] <- (cs_raw_sit_bowl[h_len + 1L] - cs_raw_sit_bowl[h_len - 9L]) / 10.0

              cr_flt_all[o_ptr]  <- cs_raw_flt_all[h_len + 1L]  / h_len
              cr_flt_bat[o_ptr]  <- cs_raw_flt_bat[h_len + 1L]  / h_len
              cr_flt_bowl[o_ptr] <- cs_raw_flt_bowl[h_len + 1L] / h_len
              l10_flt_all[o_ptr]  <- (cs_raw_flt_all[h_len + 1L]  - cs_raw_flt_all[h_len - 9L])  / 10.0
              l10_flt_bat[o_ptr]  <- (cs_raw_flt_bat[h_len + 1L]  - cs_raw_flt_bat[h_len - 9L])  / 10.0
              l10_flt_bowl[o_ptr] <- (cs_raw_flt_bowl[h_len + 1L] - cs_raw_flt_bowl[h_len - 9L]) / 10.0

              prev_c[o_ptr] <- last_comp_seen
            }
            o_ptr <- o_ptr + 1L
          }
        }

        if (o_ptr <= m_out) {
          blk <- i:j
          sv_br <- sv_br + sum(v_bat_run[blk])
          sv_bw <- sv_bw + sum(v_bat_wkt[blk])
          sv_we <- sv_we + sum(v_bowl_econ[blk])
          sv_ww <- sv_ww + sum(v_bowl_wkt[blk])
          sv_fl <- sv_fl + sum(v_field[blk])
          sw_v3 <- sw_v3 + length(blk)
          sw_bat_v3  <- sw_bat_v3  + sum(bat_balls[blk] > 0L)
          sw_bowl_v3 <- sw_bowl_v3 + sum(bowl_balls[blk] > 0L)

          b_did <- bat_balls[blk] > 0L
          if (any(b_did)) {
            sv_v2b <- sv_v2b + sum(v_v2_bat[blk][b_did])
            sw_v2b <- sw_v2b + sum(b_did)
          }
          sv_v2w <- sv_v2w + sum(v_v2_bowl[blk])
          sw_v2w <- sw_v2w + length(blk)

          sv_vlb <- sv_vlb + sum(v_v2_bat[blk])
          sn_vlb <- sn_vlb + sum(bat_balls[blk])
          sw_vlb <- sw_vlb + length(blk)

          sv_vlw <- sv_vlw + sum(v_v2_bowl[blk])
          sn_vlw <- sn_vlw + sum(bowl_balls[blk])
          sw_vlw <- sw_vlw + length(blk)

          h_len <- h_len + length(blk)
          last_comp_seen <- comp[j]
          prev_d <- d_cur
        }
        i <- j + 1L
      }

      .(
        match_id   = match_id[out_idx],
        match_date = match_date[out_idx],
        comp       = comp[out_idx],
        prev_comp  = prev_c,
        n_prior    = n_pr,
        prior_bat_balls  = b_pr,
        prior_bowl_balls = w_pr,
        batted_now = bat_balls[out_idx] > 0L,
        bouncer_v3_all  = v3_all,  bouncer_v3_bat  = v3_bat,  bouncer_v3_bowl  = v3_bowl,
        rating_v2_all   = v2_all,  rating_v2_bat   = v2_bat,  rating_v2_bowl   = v2_bowl,
        value_v2_all    = vl_all,  value_v2_bat    = vl_bat,  value_v2_bowl    = vl_bowl,
        career_sit_all  = cr_sit_all,  career_sit_bat  = cr_sit_bat,  career_sit_bowl  = cr_sit_bowl,
        last10_sit_all  = l10_sit_all, last10_sit_bat  = l10_sit_bat, last10_sit_bowl  = l10_sit_bowl,
        career_flt_all  = cr_flt_all,  career_flt_bat  = cr_flt_bat,  career_flt_bowl  = cr_flt_bowl,
        last10_flt_all  = l10_flt_all, last10_flt_bat  = l10_flt_bat, last10_flt_bowl  = l10_flt_bowl
      )
    }
  }, by = player_id]

  res[n_prior >= MIN_PRIOR]
}

# ---------------------------------------------------------------------------
# Scoring helpers (pooled and D-P37 within-comp)
# ---------------------------------------------------------------------------
score_pooled <- function(dt, target_col, pred_map) {
  y <- dt[[target_col]]
  ok_y <- is.finite(y)
  out <- list()
  for (nm in names(pred_map)) {
    yhat <- dt[[pred_map[[nm]]]]
    ok <- ok_y & is.finite(yhat)
    n <- sum(ok)
    if (n < 30L) {
      out[[nm]] <- list(n = as.integer(n), spearman_r = NA_real_, rmse = NA_real_)
    } else {
      yy <- y[ok]; pp <- yhat[ok]
      out[[nm]] <- list(
        n = as.integer(n),
        spearman_r = round(suppressWarnings(stats::cor(pp, yy, method = "spearman")), 5),
        rmse = round(sqrt(mean((yy - pp)^2)), 4)
      )
    }
  }
  out
}

score_within <- function(dt, target_col, pred_map, min_comp_n = 50L) {
  y <- dt[[target_col]]
  d_ok <- dt[is.finite(y) & !is.na(comp) & nzchar(comp)]
  keep_c <- d_ok[, .N, by = comp][N >= min_comp_n, comp]
  d_ok <- d_ok[comp %in% keep_c]
  out <- list()
  for (nm in names(pred_map)) {
    pcol <- pred_map[[nm]]
    sub <- d_ok[is.finite(get(pcol))]
    if (nrow(sub) < min_comp_n) {
      out[[nm]] <- list(n = 0L, n_comps = 0L, spearman_r = NA_real_, rmse = NA_real_)
      next
    }
    by_c <- sub[, {
      if (.N < min_comp_n) NULL else {
        sp <- suppressWarnings(stats::cor(get(pcol), get(target_col), method = "spearman"))
        if (!is.finite(sp)) NULL else .(n = .N, sp = sp)
      }
    }, by = comp]
    if (!nrow(by_c)) {
      out[[nm]] <- list(n = 0L, n_comps = 0L, spearman_r = NA_real_, rmse = NA_real_)
      next
    }
    sp_w <- sum(by_c$n * by_c$sp) / sum(by_c$n)
    sub_u <- sub[comp %in% by_c$comp]
    out[[nm]] <- list(
      n = as.integer(sum(by_c$n)),
      n_comps = as.integer(nrow(by_c)),
      spearman_r = round(sp_w, 5),
      rmse = round(sqrt(mean((sub_u[[target_col]] - sub_u[[pcol]])^2)), 4)
    )
  }
  out
}

add_lifts <- function(res_list) {
  sp_v2 <- res_list$rating_v2$spearman_r
  sp_vl <- res_list$value_v2$spearman_r
  sp_cr <- res_list$career_raw$spearman_r
  sp_l10 <- res_list$last10_raw$spearman_r
  for (nm in names(res_list)) {
    sp <- res_list[[nm]]$spearman_r
    res_list[[nm]]$lift_vs_rating_v2_pct <- if (is.finite(sp) && is.finite(sp_v2) && abs(sp_v2) > 1e-6) round(100 * (sp - sp_v2) / abs(sp_v2), 2) else NA_real_
    res_list[[nm]]$lift_vs_value_v2_pct  <- if (is.finite(sp) && is.finite(sp_vl) && abs(sp_vl) > 1e-6) round(100 * (sp - sp_vl) / abs(sp_vl), 2) else NA_real_
    res_list[[nm]]$lift_vs_career_pct    <- if (is.finite(sp) && is.finite(sp_cr) && abs(sp_cr) > 1e-6) round(100 * (sp - sp_cr) / abs(sp_cr), 2) else NA_real_
    res_list[[nm]]$lift_vs_last10_pct    <- if (is.finite(sp) && is.finite(sp_l10) && abs(sp_l10) > 1e-6) round(100 * (sp - sp_l10) / abs(sp_l10), 2) else NA_real_
  }
  res_list
}

# ---------------------------------------------------------------------------
# Connect READ-ONLY
# ---------------------------------------------------------------------------
cat("=== Bouncer v3 Strict Time-Forward OOS Bake-Off & Live Verification ===\n")
cat(sprintf("DB (read_only = TRUE): %s\n", DB_PATH))
cat(sprintf("JSON Output:           %s\n\n", OUT_JSON))
flush.console()

conn <- DBI::dbConnect(duckdb::duckdb(), dbdir = DB_PATH, read_only = TRUE)
on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
id_map <- build_player_id_map(conn)

oos_results <- list()
summary_rows <- list()

for (bk in BUCKETS) {
  fmt <- bk$format
  gen <- bk$gender
  bkey <- paste0(fmt, "-", gen)
  flat_lam <- get_raa_lambda(fmt)
  cat(sprintf("\n================ OOS: %s ================\n", toupper(bkey)))
  t0_bk <- Sys.time()

  comp_sql <- .competition_sql(fmt)
  q <- sprintf("
    SELECT
      r.delivery_id,
      r.match_id,
      r.match_date,
      r.innings_number,
      r.over_number,
      r.ball_number,
      r.batter_id,
      r.bowler_id,
      r.actual_runs,
      r.is_wicket,
      r.raa_run,
      r.waa,
      r.raa,
      %s AS comp,
      d.batting_team,
      d.bowling_team,
      COALESCE(d.wickets_fallen, 0) AS wickets_fallen,
      COALESCE(d.total_runs, 0)     AS total_runs,
      COALESCE(d.runs_total, 0)     AS runs_total,
      d.wicket_kind,
      d.player_out_id,
      d.fielder1_id,
      d.fielder2_id,
      COALESCE(d.fielder1_is_sub, FALSE) AS fielder1_is_sub,
      COALESCE(d.fielder2_is_sub, FALSE) AS fielder2_is_sub,
      COALESCE(d.byes, 0)    AS byes,
      COALESCE(d.legbyes, 0) AS legbyes,
      COALESCE(d.wides, 0)   AS wides,
      COALESCE(d.noballs, 0) AS noballs
    FROM main.cricsheet_ball_raa r
    JOIN cricsheet.matches m ON m.match_id = r.match_id
    JOIN cricsheet.deliveries d ON d.delivery_id = r.delivery_id
    WHERE r.format = '%s' AND r.gender = '%s'
  ", comp_sql, toupper(fmt), gen)

  b <- as.data.table(DBI::dbGetQuery(conn, q))
  canonicalise_player_ids(
    b, id_map,
    cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id")
  )
  b[, match_date := as.Date(match_date)]
  b[is.na(comp), comp := "unknown"]
  b[, wickets_pre := pmax(0L, as.integer(wickets_fallen) - as.integer(is_wicket))]
  b[, runs_pre := pmax(0, as.numeric(total_runs) - as.numeric(runs_total))]
  if (fmt == "test") b <- .compute_test_lead_pre(b) else b[, lead_pre := 0]

  cat(sprintf("Loaded %s balls (%s matches, %s to %s)\n",
              format(nrow(b), big.mark = ","), format(uniqueN(b$match_id), big.mark = ","),
              min(b$match_date), max(b$match_date)))
  flush.console()

  # Fixed ground-truth targets (both situational and flat) computed on raw ball values
  lam_eval <- fit_situational_lambda(fmt, gen, conn = conn, as_at = NULL)
  bv_eval_sit <- compute_ball_values_v3(b, format = fmt, lambda_obj = lam_eval, verify_conservation = TRUE)
  bv_eval_flt <- compute_ball_values_v3(b, format = fmt, lambda_obj = NULL,     verify_conservation = TRUE)

  # Build fixed unified appearance table for raw forward targets
  m_meta_all <- b[, .(match_date = match_date[1L], comp = comp[1L]), by = match_id]
  mk_raw_pm <- function(bv_obj) {
    # Add back expected fielding share of wickets per ball so the raw bowler
    # target is zero-mean (matching -bat_wkt) rather than penalising high-volume
    # bowlers for the ~18-20% fielding split centered separately in rf_c.
    bw_fld_off <- mean(-bv_obj$bat_wkt - bv_obj$bowl_wkt)
    br <- bv_obj[, .(rb_r = sum(bat_run), bat_balls = .N), by = .(player_id = batter_id, match_id)]
    bw <- bv_obj[, .(rb_w = sum(bat_wkt)), by = .(player_id = batter_credit_id, match_id)]
    wl <- bv_obj[, .(rw_e = sum(bowl_econ), rw_w = sum(bowl_wkt + bw_fld_off), bowl_balls = .N), by = .(player_id = bowler_id, match_id)]
    f1 <- bv_obj[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id), .(rf = sum(field1_net)), by = .(player_id = fielder1_credit_id, match_id)]
    f2 <- bv_obj[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id), .(rf = sum(field2_net)), by = .(player_id = fielder2_credit_id, match_id)]
    fl <- rbindlist(list(f1, f2))[, .(rf = sum(rf)), by = .(player_id, match_id)]
    ap <- unique(rbindlist(list(
      br[, .(player_id, match_id)], bw[, .(player_id, match_id)],
      wl[, .(player_id, match_id)], fl[, .(player_id, match_id)],
      bv_obj[!is.na(keeper_id) & nzchar(keeper_id), .(player_id = keeper_id, match_id)]
    )))
    ap <- ap[!is.na(player_id) & nzchar(player_id)]
    pm_r <- merge(ap, m_meta_all, by = "match_id", all.x = TRUE)
    pm_r <- merge(pm_r, br, by = c("player_id", "match_id"), all.x = TRUE)
    pm_r <- merge(pm_r, bw, by = c("player_id", "match_id"), all.x = TRUE)
    pm_r <- merge(pm_r, wl, by = c("player_id", "match_id"), all.x = TRUE)
    pm_r <- merge(pm_r, fl, by = c("player_id", "match_id"), all.x = TRUE)
    for (cc in c("rb_r", "rb_w", "rw_e", "rw_w", "rf", "bat_balls", "bowl_balls")) {
      idx_na <- which(is.na(pm_r[[cc]]))
      if (length(idx_na)) set(pm_r, idx_na, cc, 0)
    }
    # Center fielding pool mean and raw bowl_wkt fielding share mean for fair raw targets
    pm_r[, rf_c := rf - mean(rf)]
    pm_r[, `:=`(
      raw_bat  = rb_r + rb_w,
      raw_bowl = rw_e + rw_w,
      raw_all  = (rb_r + rb_w) + (rw_e + rw_w) + rf_c
    )]
    pm_r[, .(player_id, match_id, match_date, raw_bat, raw_bowl, raw_all, bat_balls, bowl_balls)]
  }

  pm_tgt_sit <- mk_raw_pm(bv_eval_sit)
  pm_tgt_flt <- mk_raw_pm(bv_eval_flt)
  setnames(pm_tgt_sit, c("raw_bat", "raw_bowl", "raw_all"), c("sit_bat", "sit_bowl", "sit_all"))
  setnames(pm_tgt_flt, c("raw_bat", "raw_bowl", "raw_all"), c("flt_bat", "flt_bowl", "flt_all"))
  pm_tgt <- merge(pm_tgt_sit, pm_tgt_flt[, .(player_id, match_id, flt_bat, flt_bowl, flt_all)],
                  by = c("player_id", "match_id"), all = TRUE)
  setorder(pm_tgt, player_id, match_date, match_id)
  pm_tgt[, idx := seq_len(.N), by = player_id]

  for (col_t in c("sit_all", "sit_bat", "sit_bowl", "flt_all", "flt_bat", "flt_bowl")) {
    for (H in HORIZONS) {
      pm_tgt[, (paste0("fwd_", col_t, "_", H)) := {
        cs <- cumsum(get(col_t)); k <- idx + H - 1L; out <- rep(NA_real_, .N); ok <- k <= .N
        if (any(ok)) out[ok] <- (cs[k[ok]] - c(0, cs)[idx[ok]]) / H
        out
      }, by = player_id]
    }
  }
  rm(bv_eval_sit, bv_eval_flt, pm_tgt_sit, pm_tgt_flt); gc(FALSE)

  ref_comps <- default_competition_reference(fmt, gen)
  year_preds <- list()

  for (Y in EVAL_YEARS) {
    t0_y <- Sys.time()
    cutoff <- as.Date(sprintf("%d-01-01", Y))
    next_cutoff <- as.Date(sprintf("%d-01-01", Y + 1L))

    b_upto <- b[match_date < next_cutoff]
    tr_mask <- b_upto$match_date < cutoff
    n_tr <- sum(tr_mask)
    n_ev <- nrow(b_upto) - n_tr
    if (n_tr < 5000L || n_ev == 0L) next

    # 1. Strictly causal situational lambda fitted on match_date <= cutoff - 1
    lam_tr <- fit_situational_lambda(fmt, gen, conn = conn, as_at = cutoff - 1L)
    bv_y <- compute_ball_values_v3(b_upto, format = fmt, lambda_obj = lam_tr, verify_conservation = TRUE)

    # 2. Strictly causal competition factors (runs & survival bases)
    fac_runs <- tryCatch(
      suppressMessages(fit_competition_factors(conn, fmt, gen, id_map = id_map, as_at = cutoff - 1L, basis = "runs")),
      error = function(e) data.table(comp = ref_comps, factor = 1.0)
    )
    fac_surv <- tryCatch(
      suppressMessages(fit_competition_factors(conn, fmt, gen, id_map = id_map, as_at = cutoff - 1L, basis = "survival")),
      error = function(e) data.table(comp = ref_comps, factor = 1.0)
    )
    cf_r <- setNames(fac_runs$factor, fac_runs$comp)[bv_y$comp]; cf_r[is.na(cf_r) | !is.finite(cf_r) | cf_r <= 0] <- 1.0
    cf_s <- setNames(fac_surv$factor, fac_surv$comp)[bv_y$comp]; cf_s[is.na(cf_s) | !is.finite(cf_s) | cf_s <= 0] <- 1.0

    # 3. Strictly causal two-way opponent effects fitted ONLY on tr_mask
    Y_tr <- cbind(
      run = bv_y$raa_run[tr_mask],
      waa = bv_y$waa[tr_mask],
      v2  = bv_y$raa[tr_mask]
    )
    eff <- .fit_two_way_matrix_v3(bv_y$batter_id[tr_mask], bv_y$bowler_id[tr_mask], Y_tr,
                                  prior_balls = 60, iterations = 20L)

    bwl_i <- match(bv_y$bowler_id, rownames(eff$bowler))
    bat_i <- match(bv_y$batter_id, rownames(eff$batter))

    get_oe <- function(mat, idx, col) {
      v <- mat[idx, col]; v[is.na(v)] <- 0
      v
    }
    oe_bwl_run <- get_oe(eff$bowler, bwl_i, "run")
    oe_bat_run <- get_oe(eff$batter, bat_i, "run")
    oe_bwl_waa <- get_oe(eff$bowler, bwl_i, "waa")
    oe_bat_waa <- get_oe(eff$batter, bat_i, "waa")
    # v2 keeps uncentered opponent effect (matches production calculate_player_rating_v2)
    oe_bwl_v2 <- eff$bowler[bwl_i, "v2"]; oe_bwl_v2[is.na(oe_bwl_v2)] <- 0
    oe_bat_v2 <- eff$batter[bat_i, "v2"]; oe_bat_v2[is.na(oe_bat_v2)] <- 0

    adj_causal <- function(v0, id_vec, id_name, cfac, sgn) {
      tr_dt <- data.table(comp = bv_y$comp[tr_mask], pid = id_vec[tr_mask], v0 = v0[tr_mask])
      setnames(tr_dt, "pid", id_name)
      offs <- tryCatch(
        suppressMessages(fit_competition_offsets(tr_dt, id_name, "v0", ref_comps)),
        error = function(e) data.table(comp = ref_comps, m_here = 0, m_ref = 0)
      )
      mh <- setNames(offs$m_here, offs$comp)[bv_y$comp]; mh[is.na(mh)] <- 0
      mr <- setNames(offs$m_ref,  offs$comp)[bv_y$comp]; mr[is.na(mr)] <- 0
      sgn * .competition_adjust(v0, mh, mr, cfac)
    }

    # v3 channels
    adj_bat_run   <- adj_causal(bv_y$bat_run - oe_bwl_run,    bv_y$batter_id, "batter_id", cf_r,  1.0)
    adj_bowl_econ <- adj_causal((-bv_y$bowl_econ) - oe_bat_run, bv_y$bowler_id, "bowler_id", cf_r, -1.0)

    lam_u <- bv_y$lambda_used
    bat_waa_eff  <- bv_y$bat_wkt / lam_u
    bowl_waa_eff <- (-bv_y$bowl_wkt) / lam_u
    # Strictly causal fielding-share centering computed on tr_mask only!
    fld_wkt_off <- mean(bat_waa_eff[tr_mask] - bowl_waa_eff[tr_mask])
    bowl_waa_eff <- bowl_waa_eff + fld_wkt_off

    adj_bat_wkt  <- lam_u * adj_causal(bat_waa_eff  - oe_bwl_waa, bv_y$batter_credit_id, "batter_id", cf_s,  1.0)
    adj_bowl_wkt <- lam_u * adj_causal(bowl_waa_eff - oe_bat_waa, bv_y$bowler_id,        "bowler_id", cf_s, -1.0)

    # v2 channels (flat lambda, lumped RAA)
    adj_v2_bat  <- adj_causal(bv_y$raa - oe_bwl_v2, bv_y$batter_id, "batter_id", cf_r,  1.0)
    adj_v2_bowl <- adj_causal(bv_y$raa - oe_bat_v2, bv_y$bowler_id, "bowler_id", cf_r, -1.0)

    bv_y[, `:=`(
      adj_bat_run = adj_bat_run, adj_bat_wkt = adj_bat_wkt,
      adj_bowl_econ = adj_bowl_econ, adj_bowl_wkt = adj_bowl_wkt,
      adj_v2_bat = adj_v2_bat, adj_v2_bowl = adj_v2_bowl
    )]

    # Build unified player x match table for b_upto
    m_meta <- bv_y[, .(match_date = match_date[1L], comp = comp[1L]), by = match_id]
    br <- bv_y[, .(
      v_bat_run = sum(adj_bat_run), v_v2_bat = sum(adj_v2_bat),
      raw_br = sum(bat_run), raw_flt_bat = sum(raa), bat_balls = .N
    ), by = .(player_id = batter_id, match_id)]
    bw <- bv_y[, .(
      v_bat_wkt = sum(adj_bat_wkt), raw_bw = sum(bat_wkt)
    ), by = .(player_id = batter_credit_id, match_id)]
    raw_bw_off_tr <- mean(-bv_y$bat_wkt[tr_mask] - bv_y$bowl_wkt[tr_mask])
    wl <- bv_y[, .(
      v_bowl_econ = sum(adj_bowl_econ), v_bowl_wkt = sum(adj_bowl_wkt),
      v_v2_bowl = sum(adj_v2_bowl),
      raw_we = sum(bowl_econ), raw_ww = sum(bowl_wkt + raw_bw_off_tr),
      raw_flt_bowl = -sum(raa), bowl_balls = .N
    ), by = .(player_id = bowler_id, match_id)]
    f1 <- bv_y[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id), .(v_fld = sum(field1_net)), by = .(player_id = fielder1_credit_id, match_id)]
    f2 <- bv_y[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id), .(v_fld = sum(field2_net)), by = .(player_id = fielder2_credit_id, match_id)]
    fl <- rbindlist(list(f1, f2))[, .(v_field_raw = sum(v_fld)), by = .(player_id, match_id)]

    ap <- unique(rbindlist(list(
      br[, .(player_id, match_id)], bw[, .(player_id, match_id)],
      wl[, .(player_id, match_id)], fl[, .(player_id, match_id)],
      bv_y[!is.na(keeper_id) & nzchar(keeper_id), .(player_id = keeper_id, match_id)]
    )))
    ap <- ap[!is.na(player_id) & nzchar(player_id)]

    pm <- merge(ap, m_meta, by = "match_id", all.x = TRUE)
    pm <- merge(pm, br, by = c("player_id", "match_id"), all.x = TRUE)
    pm <- merge(pm, bw, by = c("player_id", "match_id"), all.x = TRUE)
    pm <- merge(pm, wl, by = c("player_id", "match_id"), all.x = TRUE)
    pm <- merge(pm, fl, by = c("player_id", "match_id"), all.x = TRUE)

    zcols <- c("v_bat_run", "v_bat_wkt", "v_bowl_econ", "v_bowl_wkt",
               "v_v2_bat", "v_v2_bowl", "v_field_raw",
               "raw_br", "raw_bw", "raw_we", "raw_ww", "raw_flt_bat", "raw_flt_bowl",
               "bat_balls", "bowl_balls")
    for (cc in zcols) {
      idx_na <- which(is.na(pm[[cc]]))
      if (length(idx_na)) set(pm, idx_na, cc, 0)
    }

    # Strictly causal fielding pool centering from match_date < cutoff
    fld_mean_tr <- pm[match_date < cutoff, mean(v_field_raw)]
    pm[, v_field := v_field_raw - fld_mean_tr]
    pm[, `:=`(
      raw_sit_bat  = raw_br + raw_bw,
      raw_sit_bowl = raw_we + raw_ww,
      raw_sit_all  = raw_br + raw_bw + raw_we + raw_ww + v_field,
      raw_flt_all  = raw_flt_bat + raw_flt_bowl + v_field
    )]

    # Strictly causal priors & debut targets on pm_tr (match_date < cutoff)
    pm_tr <- pm[match_date < cutoff]
    setorder(pm_tr, player_id, match_date, match_id)
    d_idx <- pm_tr[, .I[seq_len(min(.N, 10L))], by = player_id]$V1
    pm_deb <- pm_tr[d_idx]

    bat_act  <- pm_tr[, .(bb = sum(bat_balls)),  by = player_id][bb > 0, player_id]
    bowl_act <- pm_tr[, .(wb = sum(bowl_balls)), by = player_id][wb > 0, player_id]

    p_br <- .derive_component_prior_v3(pm_tr, "v_bat_run",   active_pids = bat_act)
    p_bw <- .derive_component_prior_v3(pm_tr, "v_bat_wkt",   active_pids = bat_act)
    p_we <- .derive_component_prior_v3(pm_tr, "v_bowl_econ", active_pids = bowl_act)
    p_ww <- .derive_component_prior_v3(pm_tr, "v_bowl_wkt",  active_pids = bowl_act)
    p_fl <- .derive_component_prior_v3(pm_tr, "v_field",     active_pids = NULL)

    priors_v3 <- list(bat_run = p_br$k, bat_wkt = p_bw$k, bowl_econ = p_we$k, bowl_wkt = p_ww$k, field = p_fl$k)
    pm_deb_bat  <- pm_deb[bat_balls > 0L]
    pm_deb_bowl <- pm_deb[bowl_balls > 0L]
    targets_v3 <- list(
      bat_run   = if (nrow(pm_deb_bat)  > 0L) pm_deb_bat[,  mean(v_bat_run)]   else pm_deb[, mean(v_bat_run)],
      bat_wkt   = if (nrow(pm_deb_bat)  > 0L) pm_deb_bat[,  mean(v_bat_wkt)]   else pm_deb[, mean(v_bat_wkt)],
      bowl_econ = if (nrow(pm_deb_bowl) > 0L) pm_deb_bowl[, mean(v_bowl_econ)] else pm_deb[, mean(v_bowl_econ)],
      bowl_wkt  = if (nrow(pm_deb_bowl) > 0L) pm_deb_bowl[, mean(v_bowl_wkt)]  else pm_deb[, mean(v_bowl_wkt)],
      field     = 0.0
    )

    # rating_v2 causal priors & debut targets
    pm_tr_v2b <- pm_tr[bat_balls > 0L, .(player_id, match_id, match_date, v = v_v2_bat)]
    setorder(pm_tr_v2b, player_id, match_date, match_id)
    t_v2b <- pm_tr_v2b[pm_tr_v2b[, .I[seq_len(min(.N, 10L))], by = player_id]$V1, mean(v)]
    k_v2b <- tryCatch(suppressMessages(suppressWarnings(derive_shrinkage_prior(pm_tr_v2b)$k)), error = function(e) 20)
    if (!is.finite(k_v2b) || k_v2b < 1 || k_v2b > 500) k_v2b <- 20

    pm_tr_v2w <- pm_tr[player_id %in% bowl_act, .(player_id, match_id, match_date, v = v_v2_bowl)]
    setorder(pm_tr_v2w, player_id, match_date, match_id)
    t_v2w <- pm_tr_v2w[pm_tr_v2w[, .I[seq_len(min(.N, 10L))], by = player_id]$V1, mean(v)]
    k_v2w <- tryCatch(suppressMessages(suppressWarnings(derive_shrinkage_prior(pm_tr_v2w)$k)), error = function(e) 20)
    if (!is.finite(k_v2w) || k_v2w < 1 || k_v2w > 500) k_v2w <- 20

    priors_v2  <- list(bat = k_v2b, bowl = k_v2w)
    targets_v2 <- list(bat = t_v2b, bowl = t_v2w)

    # value_v2 causal population parameters (exact calculate_player_value_v2)
    val2_par <- list(
      bat  = list(r = pm_tr[, sum(v_v2_bat)  / pmax(sum(bat_balls), 1)],  n = pm_tr[, mean(bat_balls)]),
      bowl = list(r = pm_tr[, sum(v_v2_bowl) / pmax(sum(bowl_balls), 1)], n = pm_tr[, mean(bowl_balls)])
    )

    pr_y <- compute_unified_strictly_prior(
      pm, cutoff, next_cutoff,
      priors_v3, targets_v3, priors_v2, targets_v2, val2_par,
      decay_v3 = switch(fmt, t20 = 1095, odi = 1460, test = 1825)
    )
    if (nrow(pr_y)) {
      pr_y[, eval_year := Y]
      year_preds[[as.character(Y)]] <- pr_y
    }
    cat(sprintf("  Year %d done in %.1fs (k_v3: br=%.0f bw=%.0f we=%.0f ww=%.0f fl=%.0f)\n",
                Y, as.numeric(difftime(Sys.time(), t0_y, units = "secs")),
                p_br$k, p_bw$k, p_we$k, p_ww$k, p_fl$k))
    flush.console()
  }

  eval_all <- rbindlist(year_preds, use.names = TRUE, fill = TRUE)
  if (!nrow(eval_all)) next

  eval_all <- merge(eval_all, pm_tgt[, !c("bat_balls", "bowl_balls", "idx")],
                    by = c("player_id", "match_id", "match_date"), all.x = TRUE)
  eval_all[, is_switcher := !is.na(prev_comp) & !is.na(comp) & (comp != prev_comp)]

  role_defs <- list(
    overall = list(
      dt = eval_all,
      pred_sit = c(bouncer_v3 = "bouncer_v3_all", rating_v2 = "rating_v2_all", value_v2 = "value_v2_all",
                   career_raw = "career_sit_all", last10_raw = "last10_sit_all"),
      pred_flt = c(bouncer_v3 = "bouncer_v3_all", rating_v2 = "rating_v2_all", value_v2 = "value_v2_all",
                   career_raw = "career_flt_all", last10_raw = "last10_flt_all"),
      tgt_sit_pfx = "fwd_sit_all_", tgt_flt_pfx = "fwd_flt_all_"
    ),
    batter = list(
      dt = eval_all[batted_now == TRUE & prior_bat_balls >= MIN_ROLE_BALLS],
      pred_sit = c(bouncer_v3 = "bouncer_v3_bat", rating_v2 = "rating_v2_bat", value_v2 = "value_v2_bat",
                   career_raw = "career_sit_bat", last10_raw = "last10_sit_bat"),
      pred_flt = c(bouncer_v3 = "bouncer_v3_bat", rating_v2 = "rating_v2_bat", value_v2 = "value_v2_bat",
                   career_raw = "career_flt_bat", last10_raw = "last10_flt_bat"),
      tgt_sit_pfx = "fwd_sit_bat_", tgt_flt_pfx = "fwd_flt_bat_"
    ),
    bowler = list(
      dt = eval_all[prior_bowl_balls >= MIN_ROLE_BALLS],
      pred_sit = c(bouncer_v3 = "bouncer_v3_bowl", rating_v2 = "rating_v2_bowl", value_v2 = "value_v2_bowl",
                   career_raw = "career_sit_bowl", last10_raw = "last10_sit_bowl"),
      pred_flt = c(bouncer_v3 = "bouncer_v3_bowl", rating_v2 = "rating_v2_bowl", value_v2 = "value_v2_bowl",
                   career_raw = "career_flt_bowl", last10_raw = "last10_flt_bowl"),
      tgt_sit_pfx = "fwd_sit_bowl_", tgt_flt_pfx = "fwd_flt_bowl_"
    )
  )

  oos_results[[bkey]] <- list()
  for (rname in names(role_defs)) {
    rd <- role_defs[[rname]]
    sub_dt <- rd$dt
    role_out <- list(
      n_rows = as.integer(nrow(sub_dt)),
      n_players = as.integer(uniqueN(sub_dt$player_id)),
      targets = list(situational = list(), flat = list())
    )
    for (tmode in c("situational", "flat")) {
      pmap <- if (tmode == "situational") rd$pred_sit else rd$pred_flt
      tpfx <- if (tmode == "situational") rd$tgt_sit_pfx else rd$tgt_flt_pfx
      for (H in HORIZONS) {
        hkey <- paste0("next_", H)
        tcol <- paste0(tpfx, H)
        role_out$targets[[tmode]][[hkey]] <- list(
          within_comp = add_lifts(score_within(sub_dt, tcol, pmap, min_comp_n = 50L)),
          overall     = add_lifts(score_pooled(sub_dt, tcol, pmap)),
          switchers   = add_lifts(score_pooled(sub_dt[is_switcher == TRUE], tcol, pmap))
        )
      }
    }
    oos_results[[bkey]][[rname]] <- role_out

    # Collect compact next_10 & next_1 headline summary rows (both situational & flat)
    for (tmode in c("situational", "flat")) {
      for (hkey in c("next_1", "next_5", "next_10")) {
        wc <- role_out$targets[[tmode]][[hkey]]$within_comp
        ov <- role_out$targets[[tmode]][[hkey]]$overall
        sw <- role_out$targets[[tmode]][[hkey]]$switchers
        summary_rows[[length(summary_rows) + 1L]] <- data.table(
          bucket = bkey, role = rname, target = tmode, horizon = hkey,
          wc_n = wc$bouncer_v3$n,
          wc_v3 = wc$bouncer_v3$spearman_r, wc_v2 = wc$rating_v2$spearman_r,
          wc_val2 = wc$value_v2$spearman_r, wc_car = wc$career_raw$spearman_r, wc_l10 = wc$last10_raw$spearman_r,
          ov_v3 = ov$bouncer_v3$spearman_r, ov_v2 = ov$rating_v2$spearman_r,
          ov_val2 = ov$value_v2$spearman_r, ov_car = ov$career_raw$spearman_r, ov_l10 = ov$last10_raw$spearman_r,
          sw_v3 = sw$bouncer_v3$spearman_r, sw_v2 = sw$rating_v2$spearman_r, sw_val2 = sw$value_v2$spearman_r
        )
      }
    }
  }
  cat(sprintf("Completed OOS %s in %.1fs\n", toupper(bkey),
              as.numeric(difftime(Sys.time(), t0_bk, units = "secs"))))
  flush.console()
}

sum_dt <- rbindlist(summary_rows)
cat("\n================ OOS SUMMARY: NEXT_10 WITHIN-COMP (SITUATIONAL TARGET) ================\n")
print(sum_dt[target == "situational" & horizon == "next_10",
             .(bucket, role, n = wc_n, v3 = wc_v3, v2 = wc_v2, val2 = wc_val2, car = wc_car, l10 = wc_l10)])
cat("\n================ OOS SUMMARY: NEXT_10 WITHIN-COMP (FLAT TARGET) ================\n")
print(sum_dt[target == "flat" & horizon == "next_10",
             .(bucket, role, n = wc_n, v3 = wc_v3, v2 = wc_v2, val2 = wc_val2, car = wc_car, l10 = wc_l10)])
cat("\n================ OOS SUMMARY: NEXT_10 OVERALL (SITUATIONAL TARGET) ================\n")
print(sum_dt[target == "situational" & horizon == "next_10",
             .(bucket, role, v3 = ov_v3, v2 = ov_v2, val2 = ov_val2, car = ov_car, l10 = ov_l10)])
cat("\n================ OOS SUMMARY: NEXT_10 SWITCHERS (SITUATIONAL TARGET) ================\n")
print(sum_dt[target == "situational" & horizon == "next_10",
             .(bucket, role, v3 = sw_v3, v2 = sw_v2, val2 = sw_val2)])
flush.console()

# ---------------------------------------------------------------------------
# Live Full-Data Verification across ALL 6 Buckets (as_at = NULL)
# ---------------------------------------------------------------------------
cat("\n================ LIVE FULL-DATA VERIFICATION (6 BUCKETS) ================\n")
LIVE_BUCKETS <- list(
  list(key = "t20-male",       format = "t20",  gender = "male",   mtf = NULL),
  list(key = "t20-female",     format = "t20",  gender = "female", mtf = NULL),
  list(key = "odi-male",       format = "odi",  gender = "male",   mtf = NULL),
  list(key = "odi-female",     format = "odi",  gender = "female", mtf = NULL),
  list(key = "test-male",      format = "test", gender = "male",   mtf = NULL),
  list(key = "test_intl-male", format = "test", gender = "male",   mtf = "test")
)

live_out <- list()
for (lb in LIVE_BUCKETS) {
  t0_l <- Sys.time()
  res <- calculate_bouncer_v3_ratings(
    format = lb$format, gender = lb$gender, conn = conn,
    as_at = NULL, match_type_filter = lb$mtf, id_map = id_map,
    decay_days = 1095, use_situational_lambda = TRUE, ageing = "two_part"
  )
  cp <- attr(res, "component_priors")
  q <- res[provisional == FALSE]
  cat(sprintf("\n--- %s (%d players, %d non-provisional, %.1fs) ---\n",
              lb$key, nrow(res), nrow(q),
              as.numeric(difftime(Sys.time(), t0_l, units = "secs"))))
  cat(sprintf("Priors: bat_run=%.1f bat_wkt=%.1f bowl_econ=%.1f bowl_wkt=%.1f field=%.1f\n",
              cp$bat_run$k, cp$bat_wkt$k, cp$bowl_econ$k, cp$bowl_wkt$k, cp$field$k))

  top10_ov <- q[seq_len(min(10L, .N)), .(
    rank = seq_len(min(10L, .N)), player_id, player_name,
    bouncer_rating = round(bouncer_rating, 2), bat_rating = round(bat_rating, 2),
    bowl_rating = round(bowl_rating, 2), field_rating = round(field_rating, 2),
    effective_matches, is_wk, main_comp
  )]
  qb <- q[bat_balls >= 100L][order(-bat_rating)]
  top10_bat <- qb[seq_len(min(10L, .N)), .(
    rank = seq_len(min(10L, .N)), player_id, player_name,
    bat_rating = round(bat_rating, 2), bat_run = round(bat_run_rating, 2),
    bat_wkt = round(bat_wkt_rating, 2), bouncer_rating = round(bouncer_rating, 2),
    bat_avg = round(bat_avg, 1), bat_sr = round(bat_sr, 1), effective_matches
  )]
  qw <- q[bowl_balls >= 100L][order(-bowl_rating)]
  top10_bowl <- qw[seq_len(min(10L, .N)), .(
    rank = seq_len(min(10L, .N)), player_id, player_name,
    bowl_rating = round(bowl_rating, 2), bowl_econ = round(bowl_econ_rating, 2),
    bowl_wkt = round(bowl_wkt_rating, 2), bouncer_rating = round(bouncer_rating, 2),
    bowl_avg = round(bowl_avg, 1), econ = round(bowl_econ_raw, 2), effective_matches
  )]

  if (lb$key %in% c("t20-male", "test_intl-male")) {
    cat("\nTop 10 Overall (non-provisional):\n"); print(top10_ov)
    cat("\nTop 10 Batters (non-provisional):\n"); print(top10_bat)
    cat("\nTop 10 Bowlers (non-provisional):\n"); print(top10_bowl)
  }

  spots <- if (lb$key == "t20-male") {
    res[player_id %in% c("9d430b40", "462411b3", "5f547c8b") | grepl("Usman Tariq", player_name, ignore.case = TRUE),
        .(player_id, player_name, bouncer = round(bouncer_rating, 2), bat = round(bat_rating, 2),
          bowl = round(bowl_rating, 2), bowl_econ = round(bowl_econ_rating, 2), bowl_wkt = round(bowl_wkt_rating, 2),
          field = round(field_rating, 2), eff_m = effective_matches, matches, is_wk, provisional)]
  } else if (lb$key == "test_intl-male") {
    res[player_id %in% c("a343262c", "4ae1755b", "30a45b23", "4bbfddd5", "69d03465") |
          grepl("SPD Smith|JE Root|HC Brook|Dinusha|AT Carey", player_name, ignore.case = TRUE),
        .(player_id, player_name, bouncer = round(bouncer_rating, 2), bat = round(bat_rating, 2),
          bowl = round(bowl_rating, 2), field = round(field_rating, 2),
          eff_m = effective_matches, matches, is_wk, provisional)]
  } else NULL

  if (!is.null(spots)) {
    cat("\nSpot checks:\n"); print(spots)
  }

  live_out[[lb$key]] <- list(
    n_players = as.integer(nrow(res)),
    n_qualified = as.integer(nrow(q)),
    max_additive_err = max(abs(res$bouncer_rating - (res$bat_rating + res$bowl_rating + res$field_rating))),
    component_priors = lapply(cp, function(x) list(
      k = round(x$k, 2), k_raw = round(x$k_raw, 2), method = x$method,
      target = round(x$target, 4), s2_within = round(x$s2_within, 3)
    )),
    top10_overall = top10_ov,
    top10_batters = top10_bat,
    top10_bowlers = top10_bowl,
    spot_checks = spots
  )
  flush.console()
}

# ---------------------------------------------------------------------------
# Real WP Perspective & Career WPA Verification (main.bouncer_wp_from_cricsheet)
# ---------------------------------------------------------------------------
cat("\n================ REAL WP PERSPECTIVE & WPA VERIFICATION ================\n")
wp_t20 <- as.data.table(DBI::dbGetQuery(conn, "
  SELECT wp.delivery_id, wp.match_id, wp.innings_number, wp.batter_id, wp.bowler_id,
         wp.win_prob_before, wp.win_prob_after, wp.delta_wp,
         d.is_wicket, d.wicket_kind, d.fielder1_id, d.fielder2_id,
         COALESCE(d.fielder1_is_sub, FALSE) AS fielder1_is_sub,
         COALESCE(d.fielder2_is_sub, FALSE) AS fielder2_is_sub,
         d.player_out_id, COALESCE(d.wides, 0) AS wides, d.runs_batter
  FROM main.bouncer_wp_from_cricsheet wp
  JOIN cricsheet.deliveries d ON d.delivery_id = wp.delivery_id
  WHERE wp.format = 'T20' AND wp.gender = 'male' AND wp.delta_wp IS NOT NULL
"))
canonicalise_player_ids(wp_t20, id_map, cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id"))

wpa_res <- compute_ball_wpa_v3(wp_t20, verify_conservation = TRUE)
wp_sign_check <- wpa_res[, .(
  n = .N,
  raw_dwp_wicket   = round(mean(delta_wp[is_wicket == TRUE], na.rm = TRUE), 5),
  fixed_dwp_wicket = round(mean(delta_wp_bat[is_wicket == TRUE], na.rm = TRUE), 5),
  fixed_wpa_bat_wkt  = round(mean(wpa_bat[is_wicket == TRUE], na.rm = TRUE), 5),
  fixed_wpa_bowl_wkt = round(mean(wpa_bowl[is_wicket == TRUE], na.rm = TRUE), 5),
  fixed_dwp_boundary = round(mean(delta_wp_bat[runs_batter >= 4L], na.rm = TRUE), 5)
), by = innings_number][order(innings_number)]
print(wp_sign_check)

# Career bowling WPA before vs after fix for Bumrah, Narine, Rashid Khan (5f547c8b)
target_pids <- c("462411b3", "9d430b40", "5f547c8b")
nm_t <- as.data.table(DBI::dbGetQuery(conn, "
  SELECT player_id, ANY_VALUE(player_name) AS player_name
  FROM cricsheet.players WHERE player_id IN ('462411b3', '9d430b40', '5f547c8b')
  GROUP BY player_id
"))
wp_stars <- wpa_res[bowler_id %in% target_pids, .(
  balls_bowled = .N,
  broken_raw_bowl_wpa = round(sum(-delta_wp, na.rm = TRUE), 3),
  fixed_bowl_wpa      = round(sum(wpa_bowl, na.rm = TRUE), 3)
), by = .(player_id = bowler_id)]
wp_stars <- merge(wp_stars, nm_t, by = "player_id", all.x = TRUE)
print(wp_stars[, .(player_id, player_name, balls_bowled, broken_raw_bowl_wpa, fixed_bowl_wpa)])
stopifnot(all(wp_stars$fixed_bowl_wpa > 0))
stopifnot(all(wp_sign_check$fixed_wpa_bat_wkt < 0))
stopifnot(all(wp_sign_check$fixed_wpa_bowl_wkt > 0))

# Save full JSON
payload <- list(
  generated_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
  eval_years = as.integer(EVAL_YEARS),
  horizons = as.integer(HORIZONS),
  oos_bakeoff = oos_results,
  oos_summary_table = sum_dt,
  live_verification = live_out,
  wp_verification = list(
    innings_sign_check = wp_sign_check,
    star_bowlers_t20 = wp_stars[, .(player_id, player_name, balls_bowled, broken_raw_bowl_wpa, fixed_bowl_wpa)],
    max_wpa_conservation_err = max(abs(wpa_res[, wpa_bat + wpa_bowl + wpa_field + wpa_team_extra]))
  )
)

jsonlite::write_json(payload, OUT_JSON, auto_unbox = TRUE, pretty = TRUE, na = "null")
cat(sprintf("\nSaved full validation JSON to %s\n", OUT_JSON))
cat("=== DONE ===\n")
