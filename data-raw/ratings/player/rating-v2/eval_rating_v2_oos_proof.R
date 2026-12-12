#!/usr/bin/env Rscript
# Strict Time-Forward Out-of-Sample (OOS) Player Rating Baseline Proof
#
# Strictly causal evaluation across 5 format-gender buckets x 2 roles (10 cells):
#   T20 Men, ODI Men, Test Men, T20 Women, ODI Women (batter & bowler).
#
# Zero-lookahead protocol (DECISIONS.md D-P3, D-P37 & player_rating_v2.R):
#   - Expanding annual origins Y in 2018..2026 (cutoff = YYYY-01-01).
#   - Every global parameter (two-way opponent effects, competition factors,
#     competition offsets, situational lambda(state) surface, debut shrinkage
#     target, split-half/ANOVA shrinkage prior k) is fitted STRICTLY on
#     deliveries with match_date < cutoff.
#   - For every player-match t in [cutoff, next_cutoff), every predictor uses
#     STRICTLY prior matches (match_date < match_date_t), evaluated via exact
#     O(N) exponential decay recurrence grouped by match_date (no same-day leak).
#   - Every target is FORWARD RAW UNADJUSTED OUTPUT (never an adjusted target,
#     per D-P3 / D-P34) over next-1, next-5, and next-10 matches.
#   - Bowlers require >= 60 strictly-prior balls bowled (excludes pure batters
#     with 0 balls bowled while retaining zero-bowling matches of actual bowlers
#     per D-P26).
#
# Models compared:
#   1. rating_v2              Production Rating v2 pipeline (opp + comp + decay + debut prior)
#   2. raa_situational_lambda Same pipeline with causal state-dependent lambda(state)
#   3. raa_only               Run-rate/economy component (raa_run) through Rating v2
#   4. waa_only_runs          Survival/strike component (waa priced at flat lambda) through Rating v2
#   5. tsa                    Team Score Added (delta_ps from bouncer_wp_from_cricsheet)
#   6. career_raw_avg         All prior matches raw mean
#   7. last5_raw_avg          Last-5 prior matches raw mean
#   8. last10_raw_avg         Last-10 prior matches raw mean
#   9. last20_raw_avg         Last-20 prior matches raw mean
#  10. decayed_raw_avg        Time-decayed raw mean (no opponent/comp adjustment, no shrinkage)
#
# Splits reported (D-P3 / D-P37):
#   - overall:        pooled across all qualifying player-matches
#   - within_comp:    n-weighted mean of per-competition Spearman r across
#                     competitions with n >= 50 (comparing aggregated r ONCE per D-P37)
#   - comp_switchers: matches where comp_t != prev_comp (e.g. BBL -> IPL -> Internationals)
#
# Usage (PowerShell):
#   Rscript data-raw/ratings/player/rating-v2/eval_rating_v2_oos_proof.R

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
  "OOS_PROOF_OUT",
  "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/rating-validation-oos.json"
)
dir.create(dirname(OUT_JSON), recursive = TRUE, showWarnings = FALSE)

EVAL_YEARS <- 2018L:2026L
MIN_PRIOR <- 10L
MIN_BOWLER_PRIOR_BALLS <- 60L
HORIZONS <- c(1L, 5L, 10L)

BUCKETS <- list(
  list(format = "t20",  gender = "male"),
  list(format = "odi",  gender = "male"),
  list(format = "test", gender = "male"),
  list(format = "t20",  gender = "female"),
  list(format = "odi",  gender = "female")
)

# ---------------------------------------------------------------------------
# Fast exact matrix version of fit_two_way_effects() (verified to <= 1.2e-15)
# ---------------------------------------------------------------------------
fit_two_way_matrix <- function(batter_id, bowler_id, Y_mat,
                               prior_balls = 60, iterations = 20L) {
  u_bat <- unique(batter_id)
  u_bwl <- unique(bowler_id)
  bi <- match(batter_id, u_bat)
  wi <- match(bowler_id, u_bwl)
  nb <- tabulate(bi, length(u_bat))
  nw <- tabulate(wi, length(u_bwl))
  k <- ncol(Y_mat)
  ae <- matrix(0.0, nrow = length(u_bat), ncol = k)
  be <- matrix(0.0, nrow = length(u_bwl), ncol = k)
  inv_nb <- 1.0 / (nb + prior_balls)
  inv_nw <- 1.0 / (nw + prior_balls)
  for (it in seq_len(iterations)) {
    ae <- rowsum(Y_mat - be[wi, , drop = FALSE], bi, reorder = TRUE) * inv_nb
    be <- rowsum(Y_mat - ae[bi, , drop = FALSE], wi, reorder = TRUE) * inv_nw
  }
  rownames(ae) <- u_bat
  rownames(be) <- u_bwl
  colnames(ae) <- colnames(Y_mat)
  colnames(be) <- colnames(Y_mat)
  list(batter = ae, bowler = be)
}

# ---------------------------------------------------------------------------
# Causal situational lambda(state) surface fitter
# ---------------------------------------------------------------------------
fit_causal_situational_lambda <- function(b_train, format) {
  fmt <- tolower(format)
  flat_lam <- get_raa_lambda(fmt)

  if (fmt %in% c("t20", "odi")) {
    max_balls <- if (fmt == "t20") 120L else 300L
    d1 <- b_train[innings_number == 1L & !is.na(wickets_pre) & wickets_pre >= 0L & wickets_pre <= 9L]
    if (nrow(d1) < 2000L) {
      return(list(type = "flat", flat = flat_lam, max_balls = max_balls))
    }
    inn_fin <- d1[, .(inn_final = max(total_runs, na.rm = TRUE)), by = match_id]
    d1 <- merge(d1[, .(match_id, over_number, ball_number, runs_pre, wickets_pre)], inn_fin, by = "match_id")
    d1[, balls_rem := pmax(1L, pmin(max_balls, max_balls - (as.integer(over_number) * 6L + as.integer(ball_number) - 1L)))]
    d1[, wih := 10L - as.integer(wickets_pre)]
    d1[, rem_runs := pmax(0, inn_final - runs_pre)]

    cells <- d1[, .(exp_runs = mean(rem_runs), n = .N), by = .(balls_rem, wih)][n >= 15L]

    params <- rbindlist(lapply(1:10, function(w) {
      s <- cells[wih == w]
      if (nrow(s) < 5L) return(NULL)
      z0 <- max(s$exp_runs, 1) * 1.1
      fit <- tryCatch(
        stats::nls(exp_runs ~ Z * (1 - exp(-b * balls_rem)), data = s,
                   weights = s$n, start = list(Z = z0, b = 0.01),
                   control = stats::nls.control(warnOnly = TRUE, maxiter = 150)),
        error = function(e) NULL
      )
      if (is.null(fit)) return(NULL)
      cf <- stats::coef(fit)
      if (!all(is.finite(cf)) || cf[["Z"]] <= 0 || cf[["b"]] <= 0) return(NULL)
      data.table(wih = w, Z = unname(cf[["Z"]]), b = unname(cf[["b"]]))
    }))

    if (nrow(params) < 8L) {
      return(list(type = "flat", flat = flat_lam, max_balls = max_balls))
    }
    params <- merge(data.table(wih = 1:10), params, by = "wih", all.x = TRUE)
    params[, Z := stats::approx(wih[!is.na(Z)], Z[!is.na(Z)], xout = wih, rule = 2)$y]
    params[, b := stats::approx(wih[!is.na(b)], b[!is.na(b)], xout = wih, rule = 2)$y]
    setorder(params, wih)
    params[, Z := cummax(Z)]

    grid <- CJ(balls_rem = 1:max_balls, wih = 0:10)
    grid <- merge(grid, params, by = "wih", all.x = TRUE)
    grid[, exp_runs := ifelse(wih == 0L, 0, Z * (1 - exp(-b * balls_rem)))]
    setorder(grid, balls_rem, wih)
    grid[, exp_runs := cummax(exp_runs), by = balls_rem]
    grid[, lam := pmax(0, exp_runs - shift(exp_runs, 1L, fill = 0)), by = balls_rem]
    return(list(type = "lo_grid", grid = grid[wih >= 1L, .(balls_rem, wih, lam)],
                flat = flat_lam, max_balls = max_balls))
  } else {
    d1 <- b_train[!is.na(wickets_pre) & wickets_pre >= 0L & wickets_pre <= 9L]
    if (nrow(d1) < 5000L) {
      return(list(type = "flat", flat = flat_lam, max_balls = 2700L))
    }
    inn_fin <- d1[, .(inn_final = max(total_runs, na.rm = TRUE)), by = .(match_id, innings_number)]
    d1 <- merge(d1[, .(match_id, innings_number, over_number, runs_pre, wickets_pre)],
                inn_fin, by = c("match_id", "innings_number"))
    d1[, wih := 10L - as.integer(wickets_pre)]
    d1[, obin := pmin(4L, as.integer(floor(over_number / 30)))]
    d1[, rem_runs := pmax(0, inn_final - runs_pre)]

    g <- d1[, .(exp_runs = mean(rem_runs), n = .N), by = .(obin, wih)]
    g <- merge(CJ(obin = 0:4, wih = 0:10), g, by = c("obin", "wih"), all.x = TRUE)
    g[wih == 0L, exp_runs := 0]
    g[, exp_runs := {
      ok <- !is.na(exp_runs)
      if (sum(ok) >= 2L) stats::approx(wih[ok], exp_runs[ok], xout = wih, rule = 2)$y else 0
    }, by = obin]
    setorder(g, obin, wih)
    g[, exp_runs := cummax(exp_runs), by = obin]
    g[, lam := pmax(0, exp_runs - shift(exp_runs, 1L, fill = 0)), by = obin]
    return(list(type = "test_grid", grid = g[wih >= 1L, .(obin, wih, lam)], flat = flat_lam))
  }
}

lookup_situational_lambda <- function(dt, surf) {
  if (surf$type == "flat") return(rep(surf$flat, nrow(dt)))
  wih <- pmin(10L, pmax(1L, 10L - as.integer(dt$wickets_pre)))
  if (surf$type == "lo_grid") {
    br <- pmax(1L, pmin(surf$max_balls,
      surf$max_balls - (as.integer(dt$over_number) * 6L + as.integer(dt$ball_number) - 1L)))
    key_grid <- surf$grid$balls_rem * 100L + surf$grid$wih
    idx <- match(br * 100L + wih, key_grid)
    out <- surf$grid$lam[idx]
    out[is.na(out)] <- surf$flat
    return(out)
  } else {
    obin <- pmin(4L, as.integer(floor(dt$over_number / 30)))
    key_grid <- surf$grid$obin * 100L + surf$grid$wih
    idx <- match(obin * 100L + wih, key_grid)
    out <- surf$grid$lam[idx]
    out[is.na(out)] <- surf$flat
    out[dt$innings_number == 4L] <- out[dt$innings_number == 4L] * 0.75
    return(out)
  }
}

# ---------------------------------------------------------------------------
# Fast exact O(N) strictly-prior (< match_date_t) causal predictor engine
# ---------------------------------------------------------------------------
compute_strictly_prior_preds <- function(pm, cutoff, next_cutoff, decay_days,
                                         priors, targets, has_tsa = FALSE,
                                         min_prior_balls = 0L) {
  active_pids <- unique(pm[match_date >= cutoff & match_date < next_cutoff, player_id])
  if (!length(active_pids)) return(data.table())

  sub <- pm[player_id %in% active_pids & match_date < next_cutoff]
  setorder(sub, player_id, match_date, match_id)

  keep_p <- sub[, .(n = .N, b = sum(balls)), by = player_id][
    n > MIN_PRIOR & b >= min_prior_balls, player_id]
  if (!length(keep_p)) return(data.table())
  sub <- sub[player_id %in% keep_p]

  res <- sub[, {
    n <- .N
    in_win <- (match_date >= cutoff) & (match_date < next_cutoff)
    out_idx <- which(in_win)
    m_out <- length(out_idx)
    if (m_out == 0L) {
      NULL
    } else {
      dates <- as.numeric(match_date)
      cs_raw <- c(0.0, cumsum(v_raw))
      cs_balls <- c(0L, cumsum(as.integer(balls)))

      p_v2 <- rep(NA_real_, m_out)
      p_sit <- rep(NA_real_, m_out)
      p_run <- rep(NA_real_, m_out)
      p_waa <- rep(NA_real_, m_out)
      p_waa_r <- rep(NA_real_, m_out)
      p_tsa <- rep(NA_real_, m_out)
      p_car <- rep(NA_real_, m_out)
      p_l5  <- rep(NA_real_, m_out)
      p_l10 <- rep(NA_real_, m_out)
      p_l20 <- rep(NA_real_, m_out)
      p_dec <- rep(NA_real_, m_out)
      n_pr  <- integer(m_out)
      b_pr  <- integer(m_out)
      prev_c <- rep(NA_character_, m_out)

      sv_v2 <- 0; sv_sit <- 0; sv_run <- 0; sv_waa <- 0; sv_waa_r <- 0
      sv_tsa <- 0; sw_tsa <- 0; sv_raw <- 0; sw <- 0
      prev_d <- NA_real_
      last_comp_seen <- NA_character_
      h_len <- 0L
      i <- 1L; o_ptr <- 1L

      while (i <= n && o_ptr <= m_out) {
        d_cur <- dates[i]
        j <- i
        while (j < n && dates[j + 1L] == d_cur) j <- j + 1L

        if (!is.na(prev_d)) {
          alpha <- exp(-(d_cur - prev_d) / decay_days)
          sv_v2 <- sv_v2 * alpha; sv_sit <- sv_sit * alpha
          sv_run <- sv_run * alpha; sv_waa <- sv_waa * alpha
          sv_waa_r <- sv_waa_r * alpha; sv_raw <- sv_raw * alpha
          sw <- sw * alpha; sv_tsa <- sv_tsa * alpha; sw_tsa <- sw_tsa * alpha
        }

        for (k in i:j) {
          if (in_win[k]) {
            n_pr[o_ptr] <- h_len
            b_pr[o_ptr] <- cs_balls[h_len + 1L]
            if (h_len >= MIN_PRIOR && b_pr[o_ptr] >= min_prior_balls) {
              p_v2[o_ptr]    <- (sv_v2 + priors$v2 * targets$v2) / (sw + priors$v2)
              p_sit[o_ptr]   <- (sv_sit + priors$sit * targets$sit) / (sw + priors$sit)
              p_run[o_ptr]   <- (sv_run + priors$run * targets$run) / (sw + priors$run)
              p_waa[o_ptr]   <- (sv_waa + priors$waa * targets$waa) / (sw + priors$waa)
              p_waa_r[o_ptr] <- (sv_waa_r + priors$waa_r * targets$waa_r) / (sw + priors$waa_r)
              if (has_tsa && sw_tsa > 0) {
                p_tsa[o_ptr] <- (sv_tsa + priors$tsa * targets$tsa) / (sw_tsa + priors$tsa)
              }
              p_car[o_ptr] <- cs_raw[h_len + 1L] / h_len
              p_l5[o_ptr]  <- (cs_raw[h_len + 1L] - cs_raw[h_len - 4L]) / 5.0
              p_l10[o_ptr] <- (cs_raw[h_len + 1L] - cs_raw[h_len - 9L]) / 10.0
              k20 <- min(h_len, 20L)
              p_l20[o_ptr] <- (cs_raw[h_len + 1L] - cs_raw[h_len - k20 + 1L]) / k20
              p_dec[o_ptr] <- if (sw > 0) sv_raw / sw else p_car[o_ptr]
              prev_c[o_ptr] <- last_comp_seen
            }
            o_ptr <- o_ptr + 1L
          }
        }

        if (o_ptr <= m_out) {
          blk <- i:j
          sv_v2    <- sv_v2 + sum(v_v2[blk])
          sv_sit   <- sv_sit + sum(v_sit[blk])
          sv_run   <- sv_run + sum(v_run[blk])
          sv_waa   <- sv_waa + sum(v_waa[blk])
          sv_waa_r <- sv_waa_r + sum(v_waa_r[blk])
          sv_raw   <- sv_raw + sum(v_raw[blk])
          sw       <- sw + length(blk)
          if (has_tsa) {
            ft <- is.finite(v_tsa[blk])
            if (any(ft)) {
              sv_tsa <- sv_tsa + sum(v_tsa[blk][ft])
              sw_tsa <- sw_tsa + sum(ft)
            }
          }
          h_len <- h_len + length(blk)
          last_comp_seen <- comp[j]
          prev_d <- d_cur
        }
        i <- j + 1L
      }

      .(
        match_id    = match_id[out_idx],
        match_date  = match_date[out_idx],
        comp        = comp[out_idx],
        prev_comp   = prev_c,
        n_prior     = n_pr,
        prior_balls = b_pr,
        rating_v2              = p_v2,
        raa_situational_lambda = p_sit,
        raa_only               = p_run,
        waa_only               = p_waa,
        waa_only_runs          = p_waa_r,
        tsa                    = p_tsa,
        career_raw_avg         = p_car,
        last5_raw_avg          = p_l5,
        last10_raw_avg         = p_l10,
        last20_raw_avg         = p_l20,
        decayed_raw_avg        = p_dec
      )
    }
  }, by = player_id]

  res[n_prior >= MIN_PRIOR & prior_balls >= min_prior_balls]
}

safe_prior_and_target <- function(pm_train, col, min_career_balls = 0L) {
  if (min_career_balls > 0L) {
    keep <- pm_train[, .(b = sum(balls)), by = player_id][b >= min_career_balls, player_id]
    pm_train <- pm_train[player_id %in% keep]
  }
  d <- pm_train[is.finite(get(col)), .(player_id, match_id, match_date, v = get(col))]
  if (nrow(d) < 100L) return(list(k = 20, target = 0))
  setorder(d, player_id, match_date, match_id)
  debut <- d[d[, .I[seq_len(min(.N, 10L))], by = player_id]$V1, mean(v)]
  k <- tryCatch(
    suppressMessages(derive_shrinkage_prior(d)$k),
    error = function(e) 20
  )
  if (!is.finite(k) || k < 1 || k > 500) k <- 20
  if (!is.finite(debut)) debut <- 0
  list(k = k, target = debut)
}

# Pooled scoring (for overall and comp_switchers)
score_block <- function(dt, target_col, pred_cols) {
  y <- dt[[target_col]]
  ok_y <- is.finite(y)

  base_res <- list()
  for (p in pred_cols) {
    yhat <- dt[[p]]
    ok <- ok_y & is.finite(yhat)
    n <- sum(ok)
    if (n < 30L) {
      base_res[[p]] <- list(n = as.integer(n), spearman_r = NA_real_,
                            rmse = NA_real_, r2 = NA_real_)
    } else {
      yy <- y[ok]; pp <- yhat[ok]
      sp <- suppressWarnings(stats::cor(pp, yy, method = "spearman"))
      mse <- mean((yy - pp)^2)
      rmse <- sqrt(mse)
      vy <- stats::var(yy)
      r2 <- if (is.finite(vy) && vy > 0) 1 - mse / vy else NA_real_
      base_res[[p]] <- list(
        n = as.integer(n),
        spearman_r = round(sp, 5),
        rmse = round(rmse, 4),
        r2 = round(r2, 5)
      )
    }
  }

  sp_car <- base_res[["career_raw_avg"]]$spearman_r
  sp_l10 <- base_res[["last10_raw_avg"]]$spearman_r
  for (p in pred_cols) {
    sp <- base_res[[p]]$spearman_r
    base_res[[p]]$lift_vs_career_pct <- if (is.finite(sp) && is.finite(sp_car) && abs(sp_car) > 1e-6) {
      round(100 * (sp - sp_car) / abs(sp_car), 2)
    } else NA_real_
    base_res[[p]]$lift_vs_last10_pct <- if (is.finite(sp) && is.finite(sp_l10) && abs(sp_l10) > 1e-6) {
      round(100 * (sp - sp_l10) / abs(sp_l10), 2)
    } else NA_real_
  }
  base_res
}

# True Within-Competition scoring per D-P3 / D-P37:
# Compute Spearman r inside each competition with n >= 50, aggregate correlations
# with n-weights, and compute % lift ONCE from the aggregated correlations.
score_within_comp <- function(dt, target_col, pred_cols, min_comp_n = 50L) {
  y <- dt[[target_col]]
  dt_ok <- dt[is.finite(y) & !is.na(comp) & nzchar(comp)]
  comp_n <- dt_ok[, .N, by = comp][N >= min_comp_n, comp]
  dt_ok <- dt_ok[comp %in% comp_n]

  base_res <- list()
  for (p in pred_cols) {
    sub <- dt_ok[is.finite(get(p))]
    if (nrow(sub) < min_comp_n) {
      base_res[[p]] <- list(n = as.integer(nrow(sub)), n_comps = 0L,
                            spearman_r = NA_real_, rmse = NA_real_, r2 = NA_real_)
      next
    }
    by_c <- sub[, {
      if (.N < min_comp_n) NULL else {
        yy <- get(target_col); pp <- get(p)
        sp <- suppressWarnings(stats::cor(pp, yy, method = "spearman"))
        if (!is.finite(sp)) NULL else .(n = .N, sp = sp)
      }
    }, by = comp]
    if (!nrow(by_c)) {
      base_res[[p]] <- list(n = 0L, n_comps = 0L,
                            spearman_r = NA_real_, rmse = NA_real_, r2 = NA_real_)
      next
    }
    sp_w <- sum(by_c$n * by_c$sp) / sum(by_c$n)
    sub_used <- sub[comp %in% by_c$comp]
    yy <- sub_used[[target_col]]; pp <- sub_used[[p]]
    mse <- mean((yy - pp)^2)
    vy <- stats::var(yy)
    base_res[[p]] <- list(
      n = as.integer(sum(by_c$n)),
      n_comps = as.integer(nrow(by_c)),
      spearman_r = round(sp_w, 5),
      rmse = round(sqrt(mse), 4),
      r2 = round(if (is.finite(vy) && vy > 0) 1 - mse / vy else NA_real_, 5)
    )
  }

  sp_car <- base_res[["career_raw_avg"]]$spearman_r
  sp_l10 <- base_res[["last10_raw_avg"]]$spearman_r
  for (p in pred_cols) {
    sp <- base_res[[p]]$spearman_r
    base_res[[p]]$lift_vs_career_pct <- if (is.finite(sp) && is.finite(sp_car) && abs(sp_car) > 1e-6) {
      round(100 * (sp - sp_car) / abs(sp_car), 2)
    } else NA_real_
    base_res[[p]]$lift_vs_last10_pct <- if (is.finite(sp) && is.finite(sp_l10) && abs(sp_l10) > 1e-6) {
      round(100 * (sp - sp_l10) / abs(sp_l10), 2)
    } else NA_real_
  }
  base_res
}

# ---------------------------------------------------------------------------
# Main evaluation loop
# ---------------------------------------------------------------------------
cat("=== Strict Time-Forward OOS Player Rating Baseline Proof (D-P3 / D-P37) ===\n")
cat(sprintf("DB (read_only=TRUE): %s\n", DB_PATH))
cat(sprintf("Output JSON:         %s\n\n", OUT_JSON))
flush.console()

conn <- DBI::dbConnect(duckdb::duckdb(), dbdir = DB_PATH, read_only = TRUE)
on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

id_map <- build_player_id_map(conn)

all_results <- list()
summary_rows <- list()

for (bk in BUCKETS) {
  fmt <- bk$format
  gen <- bk$gender
  bkey <- paste0(fmt, "-", gen)
  flat_lam <- get_raa_lambda(fmt)
  cat(sprintf("\n================ %s ================\n", toupper(bkey)))
  t0_bk <- Sys.time()

  comp_sql <- .competition_sql(fmt)
  q <- sprintf("
    SELECT
      r.match_id,
      r.match_date,
      r.innings_number,
      r.over_number,
      r.ball_number,
      r.batter_id,
      r.bowler_id,
      r.raa_run,
      r.waa,
      r.raa_wicket,
      r.raa,
      r.is_wicket,
      GREATEST(0, COALESCE(d.wickets_fallen, 0) - r.is_wicket) AS wickets_pre,
      COALESCE(d.total_runs, 0) - COALESCE(d.runs_total, 0) AS runs_pre,
      COALESCE(d.total_runs, 0) AS total_runs,
      %s AS comp,
      wp.delta_ps
    FROM main.cricsheet_ball_raa r
    JOIN cricsheet.matches m ON m.match_id = r.match_id
    JOIN cricsheet.deliveries d ON d.delivery_id = r.delivery_id
    LEFT JOIN main.bouncer_wp_from_cricsheet wp ON wp.delivery_id = r.delivery_id
    WHERE r.format = '%s' AND r.gender = '%s'
  ", comp_sql, toupper(fmt), gen)

  b <- as.data.table(DBI::dbGetQuery(conn, q))
  canonicalise_player_ids(b, id_map)
  b[, match_date := as.Date(match_date)]
  b[is.na(comp), comp := "unknown"]
  has_tsa <- sum(is.finite(b$delta_ps)) > 5000L

  cat(sprintf("Loaded %s balls (%s matches, %s to %s, has_tsa=%s)\n",
              format(nrow(b), big.mark = ","),
              format(uniqueN(b$match_id), big.mark = ","),
              min(b$match_date), max(b$match_date), has_tsa))
  flush.console()

  # Precompute forward RAW unadjusted targets per role
  raw_targets <- list()
  for (role in c("batter", "bowler")) {
    id_col <- if (role == "batter") "batter_id" else "bowler_id"
    sgn <- if (role == "batter") 1.0 else -1.0

    pm_raw <- b[, .(
      v_raw       = sgn * sum(raa),
      v_raw_run   = sgn * sum(raa_run),
      v_raw_waa   = sgn * sum(waa),
      v_raw_waa_r = sgn * sum(raa_wicket),
      v_raw_tsa   = if (any(is.finite(delta_ps))) sgn * sum(delta_ps, na.rm = TRUE) else NA_real_,
      balls       = .N
    ), by = c(player_id = id_col, "match_id", "match_date")]

    if (role == "bowler") {
      # Keep zero-bowling matches ONLY for players who actually bowl in this bucket
      ever_bowled <- unique(pm_raw$player_id)
      app <- unique(rbindlist(list(
        b[batter_id %in% ever_bowled, .(player_id = batter_id, match_id, match_date)],
        b[, .(player_id = bowler_id, match_id, match_date)]
      )))
      pm_raw <- merge(app, pm_raw, by = c("player_id", "match_id", "match_date"), all.x = TRUE)
      for (cc in c("v_raw", "v_raw_run", "v_raw_waa", "v_raw_waa_r", "balls")) {
        set(pm_raw, which(is.na(pm_raw[[cc]])), cc, 0)
      }
    }

    setorder(pm_raw, player_id, match_date, match_id)
    pm_raw[, idx := seq_len(.N), by = player_id]

    for (H in HORIZONS) {
      pm_raw[, (paste0("fwd_raw_", H)) := {
        cs <- cumsum(v_raw); k <- idx + H - 1L; out <- rep(NA_real_, .N); ok <- k <= .N
        if (any(ok)) out[ok] <- (cs[k[ok]] - c(0, cs)[idx[ok]]) / H; out
      }, by = player_id]
      pm_raw[, (paste0("fwd_run_", H)) := {
        cs <- cumsum(v_raw_run); k <- idx + H - 1L; out <- rep(NA_real_, .N); ok <- k <= .N
        if (any(ok)) out[ok] <- (cs[k[ok]] - c(0, cs)[idx[ok]]) / H; out
      }, by = player_id]
      pm_raw[, (paste0("fwd_waa_", H)) := {
        cs <- cumsum(v_raw_waa); k <- idx + H - 1L; out <- rep(NA_real_, .N); ok <- k <= .N
        if (any(ok)) out[ok] <- (cs[k[ok]] - c(0, cs)[idx[ok]]) / H; out
      }, by = player_id]
      pm_raw[, (paste0("fwd_waa_r_", H)) := {
        cs <- cumsum(v_raw_waa_r); k <- idx + H - 1L; out <- rep(NA_real_, .N); ok <- k <= .N
        if (any(ok)) out[ok] <- (cs[k[ok]] - c(0, cs)[idx[ok]]) / H; out
      }, by = player_id]
      if (has_tsa) {
        pm_raw[, (paste0("fwd_tsa_", H)) := {
          ok_v <- is.finite(v_raw_tsa); vv <- ifelse(ok_v, v_raw_tsa, 0)
          cs <- cumsum(vv); cc <- cumsum(as.integer(ok_v))
          k <- idx + H - 1L; out <- rep(NA_real_, .N); ok <- k <= .N
          if (any(ok)) {
            cnt <- cc[k[ok]] - c(0L, cc)[idx[ok]]
            good <- cnt == H
            if (any(good)) {
              ii <- which(ok)[good]
              out[ii] <- (cs[k[ii]] - c(0, cs)[idx[ii]]) / H
            }
          }
          out
        }, by = player_id]
      }
    }
    raw_targets[[role]] <- pm_raw
  }

  preds_by_role <- list(batter = list(), bowler = list())
  ref_comps <- default_competition_reference(fmt, gen)

  for (Y in EVAL_YEARS) {
    t0_y <- Sys.time()
    cutoff <- as.Date(sprintf("%d-01-01", Y))
    next_cutoff <- as.Date(sprintf("%d-01-01", Y + 1L))
    b_upto <- b[match_date < next_cutoff]
    tr_mask <- b_upto$match_date < cutoff
    n_tr <- sum(tr_mask)
    n_ev <- nrow(b_upto) - n_tr
    if (n_tr < 5000L || n_ev == 0L) next

    bt <- b_upto[tr_mask]

    surf <- fit_causal_situational_lambda(bt, fmt)
    lam_sit <- lookup_situational_lambda(b_upto, surf)
    raa_sit_all <- b_upto$raa_run + lam_sit * b_upto$waa

    fac_runs <- tryCatch(
      suppressMessages(fit_competition_factors(
        conn, fmt, gen, id_map = id_map, as_at = cutoff - 1L, basis = "runs"
      )),
      error = function(e) data.table(comp = ref_comps, factor = 1.0)
    )
    fac_surv <- tryCatch(
      suppressMessages(fit_competition_factors(
        conn, fmt, gen, id_map = id_map, as_at = cutoff - 1L, basis = "survival"
      )),
      error = function(e) data.table(comp = ref_comps, factor = 1.0)
    )
    fmap_runs <- setNames(fac_runs$factor, fac_runs$comp)
    fmap_surv <- setNames(fac_surv$factor, fac_surv$comp)

    Y_tr <- cbind(
      v2  = bt$raa,
      sit = raa_sit_all[tr_mask],
      run = bt$raa_run,
      waa = bt$waa
    )
    eff_mat <- fit_two_way_matrix(bt$batter_id, bt$bowler_id, Y_tr,
                                  prior_balls = 60, iterations = 20L)

    eff_tsa <- if (has_tsa && sum(is.finite(bt$delta_ps)) >= 3000L) {
      ok_t <- is.finite(bt$delta_ps)
      fit_two_way_matrix(bt$batter_id[ok_t], bt$bowler_id[ok_t],
                         matrix(bt$delta_ps[ok_t], ncol = 1L, dimnames = list(NULL, "tsa")),
                         prior_balls = 60, iterations = 20L)
    } else NULL

    cf_r <- fmap_runs[b_upto$comp]; cf_r[is.na(cf_r) | !is.finite(cf_r) | cf_r <= 0] <- 1.0
    cf_s <- fmap_surv[b_upto$comp]; cf_s[is.na(cf_s) | !is.finite(cf_s) | cf_s <= 0] <- 1.0

    for (role in c("batter", "bowler")) {
      id_col  <- if (role == "batter") "batter_id" else "bowler_id"
      opp_col <- if (role == "batter") "bowler_id" else "batter_id"
      opp_key <- if (role == "batter") "bowler" else "batter"
      sgn     <- if (role == "batter") 1.0 else -1.0
      decay_d <- if (role == "batter") 1095 else 1825
      min_b   <- if (role == "bowler") MIN_BOWLER_PRIOR_BALLS else 0L

      opp_mat <- eff_mat[[opp_key]]
      opp_idx <- match(b_upto[[opp_col]], rownames(opp_mat))

      apply_adj_col <- function(raw_vec, col_name, cfac) {
        oe <- opp_mat[opp_idx, col_name]
        oe[is.na(oe)] <- 0
        v0 <- raw_vec - oe
        tr_dt <- data.table(comp = b_upto$comp[tr_mask], pid = b_upto[[id_col]][tr_mask], v0 = v0[tr_mask])
        setnames(tr_dt, "pid", id_col)
        offs <- tryCatch(
          suppressMessages(fit_competition_offsets(tr_dt, id_col, "v0", ref_comps)),
          error = function(e) data.table(comp = ref_comps, m_here = 0, m_ref = 0)
        )
        mh <- setNames(offs$m_here, offs$comp)[b_upto$comp]; mh[is.na(mh)] <- 0
        mr <- setNames(offs$m_ref,  offs$comp)[b_upto$comp]; mr[is.na(mr)] <- 0
        sgn * .competition_adjust(v0, mh, mr, cfac)
      }

      v_v2    <- apply_adj_col(b_upto$raa,     "v2",  cf_r)
      v_sit   <- apply_adj_col(raa_sit_all,    "sit", cf_r)
      v_run   <- apply_adj_col(b_upto$raa_run, "run", cf_r)
      v_waa   <- apply_adj_col(b_upto$waa,     "waa", cf_s)
      v_waa_r <- flat_lam * v_waa

      v_tsa <- if (!is.null(eff_tsa)) {
        fin_tsa <- is.finite(b_upto$delta_ps)
        ot_mat <- eff_tsa[[opp_key]]
        oi <- match(b_upto[[opp_col]], rownames(ot_mat))
        oe <- ot_mat[oi, 1L]; oe[is.na(oe)] <- 0
        v0 <- ifelse(fin_tsa, b_upto$delta_ps - oe, NA_real_)
        tr_ok <- tr_mask & fin_tsa
        tr_dt <- data.table(comp = b_upto$comp[tr_ok], pid = b_upto[[id_col]][tr_ok], v0 = v0[tr_ok])
        setnames(tr_dt, "pid", id_col)
        offs <- tryCatch(
          suppressMessages(fit_competition_offsets(tr_dt, id_col, "v0", ref_comps)),
          error = function(e) data.table(comp = ref_comps, m_here = 0, m_ref = 0)
        )
        mh <- setNames(offs$m_here, offs$comp)[b_upto$comp]; mh[is.na(mh)] <- 0
        mr <- setNames(offs$m_ref,  offs$comp)[b_upto$comp]; mr[is.na(mr)] <- 0
        ifelse(fin_tsa, sgn * .competition_adjust(v0, mh, mr, cf_r), NA_real_)
      } else rep(NA_real_, nrow(b_upto))

      b_tmp <- data.table(
        player_id  = b_upto[[id_col]],
        match_id   = b_upto$match_id,
        match_date = b_upto$match_date,
        comp       = b_upto$comp,
        v_v2 = v_v2, v_sit = v_sit, v_run = v_run,
        v_waa = v_waa, v_waa_r = v_waa_r, v_tsa = v_tsa,
        v_raw = sgn * b_upto$raa
      )

      pm <- b_tmp[, .(
        v_v2    = sum(v_v2),
        v_sit   = sum(v_sit),
        v_run   = sum(v_run),
        v_waa   = sum(v_waa),
        v_waa_r = sum(v_waa_r),
        v_tsa   = if (any(is.finite(v_tsa))) sum(v_tsa, na.rm = TRUE) else NA_real_,
        v_raw   = sum(v_raw),
        balls   = .N,
        comp    = comp[1L]
      ), by = .(player_id, match_id, match_date)]

      if (role == "bowler") {
        # Include zero-bowling matches ONLY for players who have bowled
        ever_b <- unique(pm$player_id)
        app <- unique(rbindlist(list(
          b_upto[batter_id %in% ever_b, .(player_id = batter_id, match_id, match_date, comp)],
          b_upto[, .(player_id = bowler_id, match_id, match_date, comp)]
        )))
        app <- app[, .(comp = comp[1L]), by = .(player_id, match_id, match_date)]
        pm <- merge(app, pm[, !"comp"], by = c("player_id", "match_id", "match_date"), all.x = TRUE)
        for (cc in c("v_v2", "v_sit", "v_run", "v_waa", "v_waa_r", "v_raw", "balls")) {
          set(pm, which(is.na(pm[[cc]])), cc, 0)
        }
      }

      pm_tr <- pm[match_date < cutoff]
      pt_v2    <- safe_prior_and_target(pm_tr, "v_v2",    min_career_balls = min_b)
      pt_sit   <- safe_prior_and_target(pm_tr, "v_sit",   min_career_balls = min_b)
      pt_run   <- safe_prior_and_target(pm_tr, "v_run",   min_career_balls = min_b)
      pt_waa   <- safe_prior_and_target(pm_tr, "v_waa",   min_career_balls = min_b)
      pt_waa_r <- safe_prior_and_target(pm_tr, "v_waa_r", min_career_balls = min_b)
      pt_tsa   <- if (!is.null(eff_tsa)) safe_prior_and_target(pm_tr, "v_tsa", min_career_balls = min_b) else list(k = 20, target = 0)

      priors  <- list(v2 = pt_v2$k, sit = pt_sit$k, run = pt_run$k,
                      waa = pt_waa$k, waa_r = pt_waa_r$k, tsa = pt_tsa$k)
      targets <- list(v2 = pt_v2$target, sit = pt_sit$target, run = pt_run$target,
                      waa = pt_waa$target, waa_r = pt_waa_r$target, tsa = pt_tsa$target)

      pr_y <- compute_strictly_prior_preds(
        pm, cutoff, next_cutoff, decay_d, priors, targets,
        has_tsa = !is.null(eff_tsa), min_prior_balls = min_b
      )
      if (nrow(pr_y)) {
        pr_y[, eval_year := Y]
        preds_by_role[[role]][[as.character(Y)]] <- pr_y
      }
    }
    cat(sprintf("  Year %d done in %.1f s\n", Y,
                as.numeric(difftime(Sys.time(), t0_y, units = "secs"))))
    flush.console()
  }

  pred_cols_combined <- c(
    "rating_v2", "raa_situational_lambda", "raa_only", "waa_only_runs",
    if (has_tsa) "tsa",
    "career_raw_avg", "last5_raw_avg", "last10_raw_avg", "last20_raw_avg", "decayed_raw_avg"
  )

  for (role in c("batter", "bowler")) {
    eval_dt <- rbindlist(preds_by_role[[role]], use.names = TRUE, fill = TRUE)
    if (!nrow(eval_dt)) next

    eval_dt <- merge(eval_dt, raw_targets[[role]],
                     by = c("player_id", "match_id", "match_date"), all.x = TRUE)
    # D-P3 switcher definition: match competition != immediately preceding match competition
    eval_dt[, is_switcher := !is.na(prev_comp) & !is.na(comp) & (comp != prev_comp)]

    cell_key <- paste0(bkey, "_", role)
    cell_out <- list(
      bucket = bkey,
      format = fmt,
      gender = gen,
      role = role,
      eval_years = range(eval_dt$eval_year),
      total_player_matches = as.integer(nrow(eval_dt)),
      unique_players = as.integer(uniqueN(eval_dt$player_id)),
      switcher_share = round(mean(eval_dt$is_switcher), 4),
      horizons = list(),
      component_self_prediction = list()
    )

    for (H in HORIZONS) {
      h_key <- paste0("next_", H)
      tgt_col <- paste0("fwd_raw_", H)

      h_res <- list(
        overall        = score_block(eval_dt, tgt_col, pred_cols_combined),
        within_comp    = score_within_comp(eval_dt, tgt_col, pred_cols_combined, min_comp_n = 50L),
        comp_switchers = score_block(eval_dt[is_switcher == TRUE], tgt_col, pred_cols_combined)
      )
      cell_out$horizons[[h_key]] <- h_res

      comp_self <- list()
      comp_self$raa_only_to_fwd_run <- score_within_comp(eval_dt, paste0("fwd_run_", H),
                                                         c("raa_only", "rating_v2", "career_raw_avg", "last10_raw_avg"))[["raa_only"]]
      comp_self$waa_only_to_fwd_waa <- score_within_comp(eval_dt, paste0("fwd_waa_", H),
                                                         c("waa_only", "rating_v2", "career_raw_avg", "last10_raw_avg"))[["waa_only"]]
      if (has_tsa) {
        comp_self$tsa_to_fwd_tsa <- score_within_comp(eval_dt, paste0("fwd_tsa_", H),
                                                      c("tsa", "rating_v2", "career_raw_avg", "last10_raw_avg"))[["tsa"]]
      }
      cell_out$component_self_prediction[[h_key]] <- comp_self

      ov <- h_res$overall
      wc <- h_res$within_comp
      sw <- h_res$comp_switchers
      summary_rows[[length(summary_rows) + 1L]] <- data.table(
        bucket = bkey, role = role, horizon = h_key,
        n_all = ov$rating_v2$n,
        ov_v2 = ov$rating_v2$spearman_r,
        ov_sit = ov$raa_situational_lambda$spearman_r,
        ov_car = ov$career_raw_avg$spearman_r,
        ov_l10 = ov$last10_raw_avg$spearman_r,
        wc_n = wc$rating_v2$n,
        wc_v2 = wc$rating_v2$spearman_r,
        wc_sit = wc$raa_situational_lambda$spearman_r,
        wc_car = wc$career_raw_avg$spearman_r,
        wc_l10 = wc$last10_raw_avg$spearman_r,
        wc_lift_car = wc$rating_v2$lift_vs_career_pct,
        wc_lift_l10 = wc$rating_v2$lift_vs_last10_pct,
        sw_n = sw$rating_v2$n,
        sw_v2 = sw$rating_v2$spearman_r,
        sw_car = sw$career_raw_avg$spearman_r,
        sw_lift_car = sw$rating_v2$lift_vs_career_pct
      )
    }

    all_results[[cell_key]] <- cell_out
  }

  rm(b, raw_targets, preds_by_role); gc(verbose = FALSE)
  cat(sprintf("Finished %s in %.1f s.\n", toupper(bkey),
              as.numeric(difftime(Sys.time(), t0_bk, units = "secs"))))
  flush.console()
}

sum_dt <- rbindlist(summary_rows)
cat("\n================ SUMMARY: STRICTLY CAUSAL OOS SPEARMAN (D-P3 / D-P37) ================\n")
print(sum_dt, nrows = 100)

payload <- list(
  generated_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
  methodology = list(
    protocol = "Strictly causal annual expanding-window refit (2018-2026); zero lookahead",
    target = "Forward RAW unadjusted per-match RVAA (DECISIONS.md D-P3; never adjusted target)",
    min_prior_matches = MIN_PRIOR,
    min_bowler_prior_balls = MIN_BOWLER_PRIOR_BALLS,
    horizons = HORIZONS,
    decay_days = list(batter = 1095L, bowler = 1825L),
    flat_lambda = list(t20 = 9.0, odi = 23.0, test = 33.0),
    within_comp_definition = "n-weighted mean of per-competition Spearman r across competitions with n >= 50; % lift computed once from aggregated r (D-P37)",
    switcher_definition = "match competition != immediately preceding match competition (D-P3)"
  ),
  buckets = all_results
)

jsonlite::write_json(payload, OUT_JSON, auto_unbox = TRUE, pretty = TRUE, na = "null")
cat(sprintf("\nWrote OOS proof JSON: %s (%.1f KB)\n", OUT_JSON, file.size(OUT_JSON) / 1024))
