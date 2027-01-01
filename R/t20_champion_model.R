#' Cricket T20 v15 Production Champion Model (Split Intl/Club Mirrored XGB + Rich Linear-Physics)
#'
#' Production implementation of the six compounding OOS-verified T20 upgrades
#' (`b82b410`, `m2_split_xgb_intl_club`: locked 2025-2026 OOS LogLoss
#' `0.57580 -> 0.56509`, `-0.01071 LL`, `p < 0.0001`, `-35.2%` Betfair Close gap):
#' \enumerate{
#'   \item **M1 Mirror Fix & Rich Linear-Physics**: Exact antisymmetric mirroring
#'     via [mirror_cricket_match_features()] (fixing all `*_advantage`,
#'     `bat_advantage_*`, and `elo_diff_*` sign negations) plus expanded
#'     batting/bowling/form/H2H linear-physics differentials with expanding-year
#'     CV regularization.
#'   \item **H4 Death/Powerplay x Venue Run-Rate Nonlinearities**: Six
#'     antisymmetric phase-venue and death-synergy terms from
#'     [add_cricket_phase_asymmetry_features()].
#'   \item **H2 Franchise Churn Down-Weighting & `pr2`-Active Club Head**:
#'     CV-tuned club Elo inclusion/regularization plus a dedicated `pr2`-active
#'     club specialist head blended in logit space when Named-XI ratings are
#'     available.
#'   \item **M2 Dedicated Split Intl & Roster-First Club Mirrored XGBoost**:
#'     Multi-seed mirrored XGBoost ensembles trained separately on International
#'     matches and on Franchise Club matches (dropping raw stale team Elo and
#'     `total_advantage` for club), alongside a pooled mirrored XGBoost ensemble.
#'   \item **H3 4-Segment 3-Learner Logit Stacker**: Expanding-year OOF
#'     antisymmetric temperature & blend calibration across `M_intl`, `F_intl`,
#'     `M_club`, and `F_club` combining Linear-Physics, Pooled Mirrored XGB,
#'     and Split Intl/Club Mirrored XGB.
#'   \item **H1 Walk-Forward Post-Toss Dew/Night Chasing Offset**: Exact
#'     antisymmetric L2-regularized 4-feature chasing/night/humidity/toss-field
#'     offset tuned via leave-one-year-out CV. Degrades cleanly to exact `0.0`
#'     pre-toss when toss is unknown and activates cleanly post-toss.
#' }
#'
#' @name t20-champion-v15
NULL

utils::globalVariables(c(
  "..dew_cols", "..fc_x", "..fcols", "..fcols_club_xgb",
  "elo_diff_clean", "elo_mov_att", "elo_mov_diff",
  "eta_base", "eta_lin", "eta_xgb", "eta_xsp",
  "exp_log_diff", "fm_diff", "is_fm_pair",
  "match_year", "min_prior_g", "pr2_bat6_diff", "pr2_bwl5_diff",
  "seg4", "seg6", "t1_fm", "t2_fm"
))

.T20_V15_SEG6_NAMES <- c(
  "M_club", "F_club", "M_intl_fm", "F_intl_fm", "M_intl_assoc", "F_intl_assoc"
)

# Internal helper: canonicalize team name for T20 Intl tier/Elo identity
.t20_v15_canon_team <- function(x) {
  s <- as.character(normalize_cricket_team_alias(x))
  s[is.na(s)] <- ""
  s <- tolower(trimws(s))
  s <- gsub("\\s+women('s)?$", "", s)
  s <- gsub("\\s*\\(women\\)$", "", s)
  s <- gsub("\\s+men('s)?$", "", s)
  gsub("\\s+", " ", trimws(s))
}

# Internal helper: derive t1_fm, t2_fm, and seg6 on T20 feature frame
.t20_v15_derive_seg6 <- function(dt) {
  n <- nrow(dt)
  fm_low <- tolower(.JBB_FULL_MEMBERS)
  t1_col <- if (all(c("t1_m", "t2_m") %in% names(dt))) "t1_m" else if (all(c("team1", "team2") %in% names(dt))) "team1" else NULL
  t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL

  if (!("t1_fm" %in% names(dt))) {
    t1_fm_v <- if (!is.null(t1_col)) .t20_v15_canon_team(dt[[t1_col]]) %in% fm_low else rep(FALSE, n)
    dt[, t1_fm := as.logical(t1_fm_v)]
  } else {
    dt[, t1_fm := as.logical(as.numeric(t1_fm) > 0.5)]
  }
  if (!("t2_fm" %in% names(dt))) {
    t2_fm_v <- if (!is.null(t2_col)) .t20_v15_canon_team(dt[[t2_col]]) %in% fm_low else rep(FALSE, n)
    dt[, t2_fm := as.logical(t2_fm_v)]
  } else {
    dt[, t2_fm := as.logical(as.numeric(t2_fm) > 0.5)]
  }

  ic  <- as.numeric(dt$is_club) > 0.5
  isf <- as.numeric(dt$is_female) > 0.5
  bfm <- dt$t1_fm & dt$t2_fm
  dt[, seg6 := ifelse(
    ic & !isf, "M_club",
    ifelse(
      ic & isf, "F_club",
      ifelse(
        !isf & bfm, "M_intl_fm",
        ifelse(!isf, "M_intl_assoc", ifelse(bfm, "F_intl_fm", "F_intl_assoc"))
      )
    )
  )]
  dt
}

# Internal helper: strictly causal (< match_date) zero-NA tier-anchored T20I Elo
# (FM = 1900, Assoc = 1200, adaptive debutant K = 28 * (1 + 1.5 * exp(-g / 5)))
.t20_v15_compute_intl_tier_elo <- function(dt,
                                           K_base = 28.0,
                                           fm_init = 1900.0,
                                           assoc_init = 1200.0,
                                           home_adv = 25.0) {
  n <- nrow(dt)
  empty_state <- data.table::data.table(
    team_key = character(0L),
    rating = numeric(0L),
    rating_mov = numeric(0L),
    games = integer(0L)
  )
  t1_col <- if (all(c("t1_m", "t2_m") %in% names(dt))) "t1_m" else if (all(c("team1", "team2") %in% names(dt))) "team1" else NULL
  t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL

  fallback_elo <- function(d) {
    ed <- if ("elo_diff_result" %in% names(d)) {
      v <- as.numeric(d$elo_diff_result); ifelse(is.finite(v), v, 0.0)
    } else rep(0.0, nrow(d))
    g1 <- if ("t1_prior_g" %in% names(d)) {
      v <- as.numeric(d$t1_prior_g); ifelse(is.finite(v), pmax(0.0, v), 0.0)
    } else rep(0.0, nrow(d))
    g2 <- if ("t2_prior_g" %in% names(d)) {
      v <- as.numeric(d$t2_prior_g); ifelse(is.finite(v), pmax(0.0, v), 0.0)
    } else rep(0.0, nrow(d))
    mg <- pmin(g1, g2)
    if (!("elo_diff_clean" %in% names(d))) d[, elo_diff_clean := ed]
    if (!("elo_mov_diff" %in% names(d)))   d[, elo_mov_diff := ed]
    if (!("elo_mov_att" %in% names(d)))    d[, elo_mov_att := ed / sqrt(1.0 + 3.0 / (mg + 1.0))]
    if (!("exp_log_diff" %in% names(d)))   d[, exp_log_diff := log1p(g1) - log1p(g2)]
    if (!("min_prior_g" %in% names(d)))    d[, min_prior_g := mg]
    if (!("fm_diff" %in% names(d)))        d[, fm_diff := as.numeric(t1_fm) - as.numeric(t2_fm)]
    d
  }

  idx_i <- which(as.numeric(dt$is_club) <= 0.5)
  if (n == 0L || is.null(t1_col) || !("match_date" %in% names(dt)) || length(idx_i) == 0L) {
    return(list(data = fallback_elo(dt), state = empty_state))
  }

  dt <- fallback_elo(dt)
  dts <- as.Date(dt$match_date[idx_i])
  mids <- if ("match_id" %in% names(dt)) as.character(dt$match_id[idx_i]) else as.character(idx_i)
  g_v <- ifelse(as.numeric(dt$is_female[idx_i]) > 0.5, "female", "male")
  c1 <- .t20_v15_canon_team(dt[[t1_col]][idx_i])
  c2 <- .t20_v15_canon_team(dt[[t2_col]][idx_i])
  k1_all <- paste0(c1, "|", g_v, "|international")
  k2_all <- paste0(c2, "|", g_v, "|international")
  fm1_all <- as.logical(dt$t1_fm[idx_i])
  fm2_all <- as.logical(dt$t2_fm[idx_i])
  y_all <- if ("team1_wins" %in% names(dt)) as.numeric(dt$team1_wins[idx_i]) else rep(NA_real_, length(idx_i))
  ha_all <- if ("team1_is_home" %in% names(dt)) {
    v <- as.numeric(dt$team1_is_home[idx_i]); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, length(idx_i))
  mg_all <- if ("actual_margin" %in% names(dt)) as.numeric(dt$actual_margin[idx_i]) else rep(NA_real_, length(idx_i))

  ord <- order(dts, mids)
  ds_ord <- as.numeric(dts[ord])
  e_std <- new.env(hash = TRUE, parent = emptyenv())
  e_mov <- new.env(hash = TRUE, parent = emptyenv())
  e_cnt <- new.env(hash = TRUE, parent = emptyenv())
  get_or <- function(env, key, def) if (exists(key, env, inherits = FALSE)) get(key, env, inherits = FALSE) else def

  e1_v <- numeric(length(idx_i)); e2_v <- numeric(length(idx_i))
  m1_v <- numeric(length(idx_i)); m2_v <- numeric(length(idx_i))
  n1_v <- integer(length(idx_i)); n2_v <- integer(length(idx_i))

  n_i <- length(ord)
  pos <- 1L
  while (pos <= n_i) {
    dc <- ds_ord[pos]
    end_pos <- pos
    if (is.finite(dc)) {
      while (end_pos < n_i && is.finite(ds_ord[end_pos + 1L]) && ds_ord[end_pos + 1L] == dc) {
        end_pos <- end_pos + 1L
      }
    }
    for (m in pos:end_pos) {
      ii <- ord[m]
      in1 <- if (fm1_all[ii]) fm_init else assoc_init
      in2 <- if (fm2_all[ii]) fm_init else assoc_init
      e1_v[ii] <- get_or(e_std, k1_all[ii], in1)
      e2_v[ii] <- get_or(e_std, k2_all[ii], in2)
      m1_v[ii] <- get_or(e_mov, k1_all[ii], in1)
      m2_v[ii] <- get_or(e_mov, k2_all[ii], in2)
      n1_v[ii] <- get_or(e_cnt, k1_all[ii], 0L)
      n2_v[ii] <- get_or(e_cnt, k2_all[ii], 0L)
    }
    for (m in pos:end_pos) {
      ii <- ord[m]
      yi <- y_all[ii]
      if (!is.finite(yi) || !(yi %in% c(0, 1)) || !nzchar(c1[ii]) || !nzchar(c2[ii])) next
      in1 <- if (fm1_all[ii]) fm_init else assoc_init
      in2 <- if (fm2_all[ii]) fm_init else assoc_init
      r1 <- get_or(e_std, k1_all[ii], in1); r2 <- get_or(e_std, k2_all[ii], in2)
      mv1 <- get_or(e_mov, k1_all[ii], in1); mv2 <- get_or(e_mov, k2_all[ii], in2)
      g1 <- get_or(e_cnt, k1_all[ii], 0L);  g2 <- get_or(e_cnt, k2_all[ii], 0L)

      K1 <- K_base * (1.0 + 1.5 * exp(-g1 / 5.0))
      K2 <- K_base * (1.0 + 1.5 * exp(-g2 / 5.0))
      p_s <- 1.0 / (1.0 + 10.0^(-((r1 - r2) + home_adv * ha_all[ii]) / 400.0))
      assign(k1_all[ii], r1 + K1 * (yi - p_s), e_std)
      assign(k2_all[ii], r2 - K2 * (yi - p_s), e_std)

      mov_mult <- if (is.finite(mg_all[ii])) min(1.75, max(0.65, 0.70 + 0.35 * log1p(abs(mg_all[ii]) / 15.0))) else 1.0
      p_m <- 1.0 / (1.0 + 10.0^(-((mv1 - mv2) + home_adv * ha_all[ii]) / 400.0))
      assign(k1_all[ii], mv1 + (K1 * mov_mult) * (yi - p_m), e_mov)
      assign(k2_all[ii], mv2 - (K2 * mov_mult) * (yi - p_m), e_mov)
      assign(k1_all[ii], g1 + 1L, e_cnt)
      assign(k2_all[ii], g2 + 1L, e_cnt)
    }
    pos <- end_pos + 1L
  }

  mg_i <- pmin(as.numeric(n1_v), as.numeric(n2_v))
  dt[idx_i, `:=`(
    elo1_clean     = e1_v,
    elo2_clean     = e2_v,
    elo_diff_clean = e1_v - e2_v,
    elo_mov1_clean = m1_v,
    elo_mov2_clean = m2_v,
    elo_mov_diff   = m1_v - m2_v,
    elo_mov_att    = (m1_v - m2_v) / sqrt(1.0 + 3.0 / (mg_i + 1.0)),
    n1_prior       = as.numeric(n1_v),
    n2_prior       = as.numeric(n2_v),
    exp_log_diff   = log1p(as.numeric(n1_v)) - log1p(as.numeric(n2_v)),
    min_prior_g    = mg_i,
    fm_diff        = as.numeric(fm1_all) - as.numeric(fm2_all)
  )]

  keys <- ls(e_std, all.names = TRUE)
  st_dt <- if (length(keys) > 0L) {
    data.table::data.table(
      team_key   = keys,
      rating     = vapply(keys, function(k) get(k, e_std, inherits = FALSE), numeric(1L)),
      rating_mov = vapply(keys, function(k) get(k, e_mov, inherits = FALSE), numeric(1L)),
      games      = vapply(keys, function(k) get(k, e_cnt, inherits = FALSE), integer(1L))
    )
  } else empty_state

  list(data = dt, state = st_dt)
}

# Internal helper: row-independent serving lookup for zero-NA tier-anchored T20I Elo
.t20_v15_apply_intl_tier_elo <- function(dt, intl_elo_state = NULL, fm_init = 1900.0, assoc_init = 1200.0) {
  n <- nrow(dt)
  ed_fb <- if ("elo_diff_result" %in% names(dt)) {
    v <- as.numeric(dt$elo_diff_result); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, n)
  g1_fb <- if ("t1_prior_g" %in% names(dt)) {
    v <- as.numeric(dt$t1_prior_g); ifelse(is.finite(v), pmax(0.0, v), 0.0)
  } else rep(0.0, n)
  g2_fb <- if ("t2_prior_g" %in% names(dt)) {
    v <- as.numeric(dt$t2_prior_g); ifelse(is.finite(v), pmax(0.0, v), 0.0)
  } else rep(0.0, n)
  mg_fb <- pmin(g1_fb, g2_fb)

  if (!("elo_diff_clean" %in% names(dt))) dt[, elo_diff_clean := ed_fb]
  if (!("elo_mov_diff" %in% names(dt)))   dt[, elo_mov_diff := ed_fb]
  if (!("elo_mov_att" %in% names(dt)))    dt[, elo_mov_att := ed_fb / sqrt(1.0 + 3.0 / (mg_fb + 1.0))]
  if (!("exp_log_diff" %in% names(dt)))   dt[, exp_log_diff := log1p(g1_fb) - log1p(g2_fb)]
  if (!("min_prior_g" %in% names(dt)))    dt[, min_prior_g := mg_fb]
  if (!("fm_diff" %in% names(dt)))        dt[, fm_diff := as.numeric(t1_fm) - as.numeric(t2_fm)]

  t1_col <- if (all(c("t1_m", "t2_m") %in% names(dt))) "t1_m" else if (all(c("team1", "team2") %in% names(dt))) "team1" else NULL
  t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL
  idx_i <- which(as.numeric(dt$is_club) <= 0.5)
  if (length(idx_i) == 0L || is.null(t1_col) || is.null(intl_elo_state)) return(dt)

  st <- data.table::as.data.table(intl_elo_state)
  g_v <- ifelse(as.numeric(dt$is_female[idx_i]) > 0.5, "female", "male")
  c1 <- .t20_v15_canon_team(dt[[t1_col]][idx_i])
  c2 <- .t20_v15_canon_team(dt[[t2_col]][idx_i])
  k1 <- paste0(c1, "|", g_v, "|international")
  k2 <- paste0(c2, "|", g_v, "|international")
  fm1 <- as.logical(dt$t1_fm[idx_i])
  fm2 <- as.logical(dt$t2_fm[idx_i])
  in1 <- ifelse(fm1, fm_init, assoc_init)
  in2 <- ifelse(fm2, fm_init, assoc_init)

  i1 <- if (nrow(st) > 0L) match(k1, st$team_key) else rep(NA_integer_, length(idx_i))
  i2 <- if (nrow(st) > 0L) match(k2, st$team_key) else rep(NA_integer_, length(idx_i))
  r1 <- ifelse(!is.na(i1), as.numeric(st$rating[i1]), in1)
  r2 <- ifelse(!is.na(i2), as.numeric(st$rating[i2]), in2)
  mv1 <- ifelse(!is.na(i1), as.numeric(st$rating_mov[i1]), in1)
  mv2 <- ifelse(!is.na(i2), as.numeric(st$rating_mov[i2]), in2)
  gg1 <- ifelse(!is.na(i1), as.numeric(st$games[i1]), 0.0)
  gg2 <- ifelse(!is.na(i2), as.numeric(st$games[i2]), 0.0)
  mg <- pmin(gg1, gg2)

  dt[idx_i, `:=`(
    elo1_clean     = r1,
    elo2_clean     = r2,
    elo_diff_clean = r1 - r2,
    elo_mov1_clean = mv1,
    elo_mov2_clean = mv2,
    elo_mov_diff   = mv1 - mv2,
    elo_mov_att    = (mv1 - mv2) / sqrt(1.0 + 3.0 / (mg + 1.0)),
    n1_prior       = gg1,
    n2_prior       = gg2,
    exp_log_diff   = log1p(gg1) - log1p(gg2),
    min_prior_g    = mg,
    fm_diff        = as.numeric(fm1) - as.numeric(fm2)
  )]
  dt
}

# Internal helper: fit antisymmetric L2 logistic ridge with optional extra weights
.t20_v15_fit_anti_ridge <- function(dt_tr, cols, lam = 50.0, hl_yrs = 5.0, max_yr = 2024L, extra_w = NULL) {
  df_tr <- as.data.frame(dt_tr)
  n <- nrow(df_tr)
  p <- length(cols)
  if (n == 0L || p == 0L) {
    return(list(b_raw = stats::setNames(numeric(p), cols), cols = cols))
  }
  X <- matrix(0.0, nrow = n, ncol = p)
  colnames(X) <- cols
  for (j in seq_len(p)) {
    cc <- cols[j]
    if (cc %in% names(df_tr)) {
      v <- suppressWarnings(as.numeric(df_tr[[cc]]))
      v[!is.finite(v)] <- 0.0
      X[, j] <- v
    }
  }
  w <- 0.5^(pmax(0.0, as.numeric(max_yr) - as.numeric(df_tr$match_year)) / hl_yrs)
  w[!is.finite(w)] <- 1.0
  if (!is.null(extra_w)) w <- w * as.numeric(extra_w)
  sdv <- apply(X, 2L, function(z) {
    nz <- z[is.finite(z) & abs(z) > 1e-9]
    s <- if (length(nz) >= 20L) stats::sd(nz) else stats::sd(z)
    if (!is.finite(s) || s < 1e-4) 1.0 else s
  })
  Xs <- sweep(X, 2L, sdv, "/")
  Xm <- rbind(Xs, -Xs)
  ym <- c(as.numeric(df_tr$team1_wins), 1.0 - as.numeric(df_tr$team1_wins))
  wm <- rep(w, 2L)
  ws <- sum(wm)
  obj <- function(b) {
    pr <- stats::plogis(pmin(20.0, pmax(-20.0, as.numeric(Xm %*% b))))
    -sum(wm * (ym * log(pmax(1e-7, pr)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - pr)))) / ws +
      0.5 * (lam / n) * sum(b^2)
  }
  gr <- function(b) {
    pr <- stats::plogis(pmin(20.0, pmax(-20.0, as.numeric(Xm %*% b))))
    as.numeric(crossprod(Xm, wm * (pr - ym))) / ws + (lam / n) * b
  }
  opt <- stats::optim(rep(0.0, p), obj, gr, method = "BFGS")
  list(b_raw = stats::setNames(opt$par / sdv, cols), cols = cols)
}

.t20_v15_pred_anti_ridge <- function(fit, dt_te) {
  n <- nrow(dt_te)
  if (n == 0L || is.null(fit) || length(fit$cols) == 0L) return(rep(0.0, n))
  df_te <- as.data.frame(dt_te)
  X <- matrix(0.0, nrow = n, ncol = length(fit$cols))
  for (j in seq_along(fit$cols)) {
    cc <- fit$cols[j]
    if (cc %in% names(df_te)) {
      v <- suppressWarnings(as.numeric(df_te[[cc]]))
      v[!is.finite(v)] <- 0.0
      X[, j] <- v
    }
  }
  pmin(20.0, pmax(-20.0, as.numeric(X %*% fit$b_raw)))
}

# Internal helper: fit residual mirrored XGBoost with base_margin = eta_lin (M2/M3)
.t20_v15_fit_resid_mir_xgb <- function(dt_tr,
                                       anti_cols,
                                       ctx_cols,
                                       base_eta,
                                       nrounds = 70L,
                                       max_depth = 2L,
                                       lam = 45.0,
                                       mcw = 45,
                                       hl_yrs = 5.0,
                                       seeds = c(42L, 101L, 777L),
                                       nthread = 4L) {
  all_c <- c(anti_cols, ctx_cols)
  X1 <- .build_aligned_xgb_matrix(dt_tr, all_c)
  X2 <- X1
  if (length(anti_cols) > 0L) X2[, seq_along(anti_cols)] <- -X2[, seq_along(anti_cols)]
  Xm <- rbind(X1, X2)
  ym <- c(as.numeric(dt_tr$team1_wins), 1.0 - as.numeric(dt_tr$team1_wins))
  bm <- c(as.numeric(base_eta), -as.numeric(base_eta))
  max_yr <- max(dt_tr$match_year, na.rm = TRUE)
  wm <- rep(0.5^(pmax(0.0, max_yr - dt_tr$match_year) / hl_yrs), 2L)
  dtr <- xgboost::xgb.DMatrix(Xm, label = ym, weight = wm)
  xgboost::setinfo(dtr, "base_margin", bm)
  mods <- lapply(seeds, function(sd_i) {
    xgboost::xgb.train(
      params = list(
        objective = "binary:logistic", tree_method = "hist",
        max_depth = as.integer(max_depth), eta = 0.025,
        subsample = 0.8, colsample_bytree = 0.65,
        min_child_weight = mcw, lambda = lam,
        nthread = as.integer(nthread), seed = as.integer(sd_i)
      ),
      data = dtr, nrounds = as.integer(nrounds), verbose = 0L
    )
  })
  list(mods = mods, anti_cols = anti_cols, ctx_cols = ctx_cols, all_cols = all_c)
}

# Internal helper: predict exact antisymmetric logit from residual mirrored XGBoost
.t20_v15_pred_resid_mir_xgb <- function(fit, dt_te, base_eta) {
  n <- nrow(dt_te)
  if (n == 0L) return(numeric(0L))
  if (is.null(fit) || is.null(fit$mods) || length(fit$mods) == 0L) return(as.numeric(base_eta))
  X1 <- .build_aligned_xgb_matrix(dt_te, fit$all_cols)
  X2 <- X1
  if (length(fit$anti_cols) > 0L) X2[, seq_along(fit$anti_cols)] <- -X2[, seq_along(fit$anti_cols)]
  d1 <- xgboost::xgb.DMatrix(X1)
  d2 <- xgboost::xgb.DMatrix(X2)
  delta <- numeric(n)
  k <- 0L
  for (m_raw in fit$mods) {
    m <- .ensure_xgb_booster(m_raw)
    if (is.null(m)) next
    delta <- delta + 0.5 * (
      stats::predict(m, d1, outputmargin = TRUE) -
        stats::predict(m, d2, outputmargin = TRUE)
    )
    k <- k + 1L
  }
  if (k > 0L) delta <- delta / k
  pmin(20.0, pmax(-20.0, as.numeric(base_eta) + delta))
}


# Internal helper: ensure a stored XGBoost booster is deserialized for prediction
.ensure_xgb_booster <- function(m) {
  if (is.null(m)) return(NULL)
  if (is.raw(m)) return(xgboost::xgb.load.raw(m))
  m
}

# Internal helper: serialize a list of xgb.Booster objects to raw UBJ bytes
.serialize_xgb_list <- function(models) {
  if (is.null(models)) return(NULL)
  lapply(models, function(m) {
    if (is.null(m)) return(NULL)
    if (is.raw(m)) return(m)
    xgboost::xgb.save.raw(m, raw_format = "ubj")
  })
}

# Internal helper: deserialize a list of raw UBJ bytes back to xgb.Booster objects
.unserialize_xgb_list <- function(models) {
  if (is.null(models)) return(NULL)
  lapply(models, .ensure_xgb_booster)
}

# Internal helper: build numeric matrix with exact feature column alignment
.build_aligned_xgb_matrix <- function(df, cols) {
  n <- nrow(df)
  mat <- matrix(NA_real_, nrow = n, ncol = length(cols))
  colnames(mat) <- cols
  nm <- names(df)
  for (j in seq_along(cols)) {
    cc <- cols[j]
    if (cc %in% nm) {
      mat[, j] <- as.numeric(df[[cc]])
    }
  }
  mat
}

# Internal helper: predict exact mirrored probability average from XGBoost ensemble
.predict_mirrored_xgb_ensemble <- function(models, df, df_mir, cols) {
  n <- nrow(df)
  if (n == 0L || is.null(models) || length(models) == 0L) return(rep(0.5, n))
  d1 <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(df, cols))
  d2 <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(df_mir, cols))
  p <- numeric(n)
  k <- 0L
  for (m_raw in models) {
    m <- .ensure_xgb_booster(m_raw)
    if (is.null(m)) next
    p <- p + 0.5 * (stats::predict(m, d1) + (1.0 - stats::predict(m, d2)))
    k <- k + 1L
  }
  if (k == 0L) return(rep(0.5, n))
  p / k
}


#' Serialize Cricket T20 v15 Model for Persistent RDS Storage
#'
#' Converts all embedded `xgb.Booster` external pointers to portable UBJ raw
#' byte vectors via `xgboost::xgb.save.raw()` so the model object survives
#' `saveRDS()` / `readRDS()` across R sessions.
#'
#' @param object A fitted `"cricket_t20_v15"` object from [fit_cricket_t20_v15()].
#' @return A `"cricket_t20_v15"` object safe to persist with `saveRDS()`.
#' @export
serialize_cricket_t20_v15 <- function(object) {
  if (!inherits(object, "cricket_t20_v15")) {
    stop("`object` must be of class 'cricket_t20_v15'.", call. = FALSE)
  }
  out <- object
  out$xgb_models      <- .serialize_xgb_list(out$xgb_models)
  out$xgb_intl_models <- .serialize_xgb_list(out$xgb_intl_models)
  out$xgb_club_models <- .serialize_xgb_list(out$xgb_club_models)
  if (!is.null(out$xgb_intl_resid_models) && !is.null(out$xgb_intl_resid_models$mods)) {
    out$xgb_intl_resid_models$mods <- .serialize_xgb_list(out$xgb_intl_resid_models$mods)
  }
  out$serialized      <- TRUE
  out
}


#' Save a Fitted Cricket T20 v15 Model to Disk
#'
#' Serializes all XGBoost boosters to portable UBJ bytes and writes the full
#' `"cricket_t20_v15"` object via `saveRDS()`.
#'
#' @param object A fitted `"cricket_t20_v15"` object from [fit_cricket_t20_v15()].
#' @param path Destination `.rds` file path.
#' @return Invisibly returns `path`.
#' @export
save_cricket_t20_v15 <- function(object, path) {
  ser <- serialize_cricket_t20_v15(object)
  saveRDS(ser, path)
  invisible(path)
}


#' Load a Saved Cricket T20 v15 Model from Disk
#'
#' Reads a persisted `"cricket_t20_v15"` `.rds` file and restores all embedded
#' `xgb.Booster` pointers via `xgboost::xgb.load.raw()`.
#'
#' @param path Path to a `.rds` file written by [save_cricket_t20_v15()].
#' @return A ready-to-predict `"cricket_t20_v15"` object.
#' @export
load_cricket_t20_v15 <- function(path) {
  if (!file.exists(path)) {
    stop(sprintf("Cricket T20 v15 model file not found: %s", path), call. = FALSE)
  }
  obj <- readRDS(path)
  if (!inherits(obj, "cricket_t20_v15")) {
    stop("Loaded RDS object is not of class 'cricket_t20_v15'.", call. = FALSE)
  }
  obj$xgb_models      <- .unserialize_xgb_list(obj$xgb_models)
  obj$xgb_intl_models <- .unserialize_xgb_list(obj$xgb_intl_models)
  obj$xgb_club_models <- .unserialize_xgb_list(obj$xgb_club_models)
  if (!is.null(obj$xgb_intl_resid_models) && !is.null(obj$xgb_intl_resid_models$mods)) {
    obj$xgb_intl_resid_models$mods <- .unserialize_xgb_list(obj$xgb_intl_resid_models$mods)
  }
  obj$serialized      <- FALSE
  obj
}


#' Fit Cricket T20 v15 Production Champion Model
#'
#' Fits the complete 6-component T20 match prediction champion strictly on
#' historical training rows (`team1_wins` in `{0, 1}`):
#' rich antisymmetric Split Intl/Club Linear-Physics with CV-tuned regularization
#' and H2 `pr2`-active club head, H4 phase x venue run-rate nonlinearities,
#' pooled + dedicated split Intl/Club multi-seed Mirrored XGBoost (M1+M2),
#' H3 4-segment 3-learner logit stacker, and H1 walk-forward post-toss dew/night
#' chasing offset.
#'
#' @param train_df Data frame or `data.table` of historical labelled T20 matches.
#' @param seeds Integer vector of random seeds for multi-seed Mirrored XGBoost
#'   ensembles (default `c(42L, 101L, 777L)`).
#' @param nthread Integer number of CPU threads for XGBoost (default `4L`).
#' @param min_cv_rows Minimum total labelled rows required to run full
#'   expanding-year OOF cross-validation for stacker and dew weights (default
#'   `400L`). Smaller datasets fall back cleanly to segment priors and strong
#'   regularization while preserving exact antisymmetry.
#' @return An object of class `"cricket_t20_v15"`.
#' @export
fit_cricket_t20_v15 <- function(train_df,
                                seeds = c(42L, 101L, 777L),
                                nthread = 4L,
                                min_cv_rows = 400L) {
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    stop("xgboost package is required for fit_cricket_t20_v15().", call. = FALSE)
  }

  dt <- data.table::copy(data.table::as.data.table(train_df))
  if (!("team1_wins" %in% names(dt))) {
    stop("`train_df` must contain numeric binary target column `team1_wins`.", call. = FALSE)
  }
  dt[, team1_wins := as.numeric(team1_wins)]
  dt <- dt[is.finite(team1_wins) & team1_wins %in% c(0, 1)]
  if (nrow(dt) < 20L) {
    stop("Need at least 20 labelled T20 matches to fit cricket_t20_v15.", call. = FALSE)
  }

  # Standardize metadata columns if absent
  if (!("match_date" %in% names(dt))) {
    dt[, match_date := as.Date("2024-01-01")]
  } else {
    dt[, match_date := as.Date(match_date)]
  }
  if (!("match_year" %in% names(dt))) {
    dt[, match_year := as.integer(format(match_date, "%Y"))]
  } else {
    dt[, match_year := as.integer(match_year)]
  }
  if (!("is_club" %in% names(dt))) {
    dt[, is_club := if ("team_type" %in% names(dt)) as.numeric(tolower(as.character(team_type)) == "club") else 0.0]
  } else {
    dt[, is_club := ifelse(is.finite(as.numeric(is_club)), as.numeric(is_club), 0.0)]
  }
  if (!("is_female" %in% names(dt))) {
    dt[, is_female := if ("gender" %in% names(dt)) as.numeric(tolower(as.character(gender)) == "female") else 0.0]
  } else {
    dt[, is_female := ifelse(is.finite(as.numeric(is_female)), as.numeric(is_female), 0.0)]
  }

  # Men's Club zero-sum Elo + canonical franchise aliases (leaves Intl & F_club DB Elos untouched)
  mens_club_elo_state <- NULL
  mens_club_elo_K <- 20.0
  mens_club_elo_regress <- 0.35
  mens_club_elo_gap_days <- 90.0
  has_team_names <- all(c("t1_m", "t2_m") %in% names(dt)) || all(c("team1", "team2") %in% names(dt))
  if (has_team_names && ("match_date" %in% names(dt)) &&
      sum(dt$is_club > 0.5 & dt$is_female < 0.5) >= 20L) {
    mc_elo <- compute_mens_club_elo_zero_sum(
      dt,
      K = mens_club_elo_K,
      season_regress = mens_club_elo_regress,
      gap_days = mens_club_elo_gap_days
    )
    dt <- apply_mens_club_elo_zero_sum(
      dt,
      elo_res = mc_elo,
      K = mens_club_elo_K,
      season_regress = mens_club_elo_regress,
      gap_days = mens_club_elo_gap_days
    )
    mens_club_elo_state <- mc_elo$state
  }

  # Wave 4: seg6 classification + zero-NA tier-anchored T20I Elo (FM=1900, Assoc=1200, adaptive K) & exp_log_diff
  dt <- .t20_v15_derive_seg6(dt)
  intl_elo_res <- .t20_v15_compute_intl_tier_elo(dt, K_base = 28.0, fm_init = 1900.0, assoc_init = 1200.0, home_adv = 25.0)
  dt <- intl_elo_res$data
  intl_elo_state <- intl_elo_res$state

  # H4: Antisymmetric death/PP x venue run-rate nonlinearities
  dt <- add_cricket_phase_asymmetry_features(dt, vrr_mu = NULL)
  vrr_mu <- attr(dt, "vrr_mu")
  if (is.null(vrr_mu) || !is.finite(vrr_mu)) vrr_mu <- 0.0

  clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
  lgt    <- function(p) stats::qlogis(clip_p(p))

  # Strictly pre-toss numeric feature set for Mirrored XGBoost
  excl_base <- c(
    "match_id", "match_date", "match_year", "season", "created_at", "team1_wins",
    "actual_margin", "expected_margin", "predicted_margin", "unified_margin", "team1_margin",
    "outcome_winner", "outcome_winner_id", "outcome_type", "outcome_binary",
    "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction",
    "team1", "team2", "t1_m", "t2_m", "team1_id", "team2_id", "event_name", "match_type",
    "gender", "team_type", "venue", "v_m", "venue_key", "seg4", "seg6", "home_side", "event_month",
    "t1_fm", "t2_fm", "is_fm_pair",
    "row_key", "is_upcoming", "chaser_team", "inn1_runs", "longitude", "local_start_hour",
    "is_night", "is_night_clean", "has_start_time", "has_wx",
    "humidity_mean", "temp_min", "temp_max", "diurnal_range",
    "chasing_side", "toss_field_side", "chose_to_field",
    "base_pred_win", "base_pred_margin"
  )
  num_cols <- names(dt)[vapply(dt, is.numeric, logical(1L))]
  # Exclude all post-toss chase_x_* interactions from pre-toss XGBoost
  chase_inter_cols <- grep("^chase_x_", num_cols, value = TRUE)
  fcols <- setdiff(num_cols, unique(c(excl_base, chase_inter_cols)))
  # Drop all-NA or constant zero columns so XGBoost DMatrix stays clean
  fcols <- fcols[vapply(fcols, function(cc) {
    v <- dt[[cc]]
    any(is.finite(v))
  }, logical(1L))]
  if (length(fcols) == 0L) {
    stop("No valid numeric pre-toss features found in `train_df`.", call. = FALSE)
  }

  # M1 Rich Linear-Physics feature sets (International vs Franchise Club)
  lin_intl <- intersect(c(
    "elo_diff_clean", "elo_mov_diff", "elo_mov_att", "exp_log_diff", "fm_diff",
    "elo_diff_result", "rt_eta", "rt_diff",
    "kal_eta", "kal_diff", "kal_burst_diff",
    "dr_t", "dw_t", "dr_t_gs", "dw_t_gs", "pp_dr_t_gs",
    "pr2_wbat8_diff", "pr2_wbwl6_diff", "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "pp_bat_vrr_diff", "dth_bwl_vrr_diff", "dth_bat_vrr_diff",
    "dth_syn_diff", "dth_bwl_sq_diff", "pp_bat_sq_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "form_diff", "h2h_advantage"
  ), names(dt))

  # Wave 4 M2/M3 linear-first International feature sets (zero-NA tier-anchored Elo + exp_log_diff)
  lin_intl_assoc_cols <- intersect(c(
    "dr_t_gs", "dw_t_gs", "dr_gs_att", "pp_dr_t_gs", "dr_t", "dw_t",
    "elo_diff_clean", "elo_mov_diff", "elo_mov_att",
    "kal_eta", "kal_diff", "exp_log_diff", "fm_diff",
    "rt_eta", "pr2_wbat8_diff", "pr2_wbwl6_diff", "pr2_bat6_diff", "pr2_bwl5_diff",
    "pr2_cov_diff", "xi_stars_diff", "form21_diff", "form_diff", "h2h_advantage",
    "team_runs_skill_diff", "team_wicket_skill_diff", "team1_is_home"
  ), names(dt))
  lin_intl_ffm_cols <- intersect(c(
    "pr2_wbat8_diff", "pr2_wbwl6_diff", "pr2_bat6_diff", "pr2_bwl5_diff", "xi_stars_diff",
    "dr_t_gs", "dw_t_gs", "pp_dr_t_gs", "dr_t", "dw_t",
    "elo_diff_clean", "elo_mov_diff", "kal_eta", "h2h_advantage", "team1_is_home"
  ), names(dt))
  lin_intl_fassoc_cols <- intersect(c(
    "dr_t_gs", "dw_t_gs", "dr_gs_att", "dr_t", "dw_t",
    "elo_diff_clean", "elo_mov_diff", "elo_mov_att",
    "kal_eta", "exp_log_diff", "fm_diff", "h2h_advantage",
    "pr2_wbat8_diff", "pr2_bat6_diff", "team1_is_home"
  ), names(dt))
  resid_ctx_cols <- intersect(c("is_female", "is_fm_pair", "min_prior_g", "kal_vsum"), names(dt))

  lin_club <- intersect(c(
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff", "elo_diff_shrunk",
    "kal_eta", "kal_fast_eta", "kal_burst_diff",
    "dr_t", "dw_t",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "pp_bat_vrr_diff", "dth_bwl_vrr_diff", "dth_bat_vrr_diff",
    "dth_syn_diff", "dth_bwl_sq_diff", "pp_bat_sq_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "form_diff", "h2h_advantage"
  ), names(dt))

  lin_club_no_elo <- setdiff(lin_club, "elo_diff_shrunk")
  if (length(lin_club_no_elo) == 0L) lin_club_no_elo <- lin_club

  di <- dt[is_club <= 0.5]
  dc <- dt[is_club > 0.5]
  max_yr <- max(dt$match_year, na.rm = TRUE)
  use_full_cv <- nrow(dt) >= as.integer(min_cv_rows)

  # ---- 1. International Linear-Physics (expanding-year CV lambda_intl) ----
  best_intl_lam <- 8.0
  fit_intl <- NULL
  if (nrow(di) >= 20L && length(lin_intl) > 0L) {
    if (use_full_cv) {
      intl_cv_yrs <- sort(unique(di$match_year[di$match_year >= (max_yr - 3L) & di$match_year <= max_yr]))
      if (length(intl_cv_yrs) >= 2L) {
        intl_lam_grid <- c(8.0, 20.0, 45.0, 100.0, 220.0)
        intl_cv_ll <- vapply(intl_lam_grid, function(lam_g) {
          ll_v <- numeric(0L)
          for (yr in intl_cv_yrs) {
            tr_i <- di[match_year < yr]
            va_i <- di[match_year == yr]
            if (nrow(tr_i) < 100L || nrow(va_i) < 20L) next
            fi_g <- fit_cricket_linear_physics(tr_i, lin_intl, segment_col = "is_female",
                                               lambda = lam_g, halflife_years = 5.0)
            pv <- clip_p(predict_cricket_linear_physics(fi_g, va_i))
            yy <- as.numeric(va_i$team1_wins)
            ll_v <- c(ll_v, -(yy * log(pv) + (1.0 - yy) * log(1.0 - pv)))
          }
          if (length(ll_v) == 0L) Inf else mean(ll_v)
        }, numeric(1L))
        if (any(is.finite(intl_cv_ll))) {
          best_intl_lam <- intl_lam_grid[which.min(intl_cv_ll)]
        }
      }
    }
    fit_intl <- fit_cricket_linear_physics(di, lin_intl, segment_col = "is_female",
                                           lambda = best_intl_lam, halflife_years = 5.0)
  }

  # Helper: fit Wave 4 seg6 linear-first International Ridge sub-heads
  fit_intl_seg6_heads <- function(di_sub, ref_yr) {
    out_h <- list()
    if (nrow(di_sub) < 20L) return(out_h)
    sub_mfm <- di_sub[seg6 == "M_intl_fm"]
    if (nrow(sub_mfm) >= 30L && length(lin_intl) > 0L) {
      out_h$M_intl_fm <- .t20_v15_fit_anti_ridge(sub_mfm, lin_intl, lam = 80.0, hl_yrs = 4.5, max_yr = ref_yr)
    }
    sub_fi <- di_sub[is_female > 0.5]
    if (nrow(sub_fi) >= 20L && length(lin_intl_ffm_cols) > 0L) {
      w_ffm <- ifelse(sub_fi$seg6 == "F_intl_fm", 3.0, 0.5)
      out_h$F_intl_fm <- .t20_v15_fit_anti_ridge(sub_fi, lin_intl_ffm_cols, lam = 35.0, hl_yrs = 5.0,
                                                 max_yr = ref_yr, extra_w = w_ffm)
    }
    sub_mass <- di_sub[seg6 == "M_intl_assoc"]
    if (nrow(sub_mass) >= 20L && length(lin_intl_assoc_cols) > 0L) {
      out_h$M_intl_assoc <- .t20_v15_fit_anti_ridge(sub_mass, lin_intl_assoc_cols, lam = 50.0, hl_yrs = 5.0, max_yr = ref_yr)
    }
    sub_fass <- di_sub[seg6 == "F_intl_assoc"]
    if (nrow(sub_fass) >= 20L && length(lin_intl_fassoc_cols) > 0L) {
      out_h$F_intl_assoc <- .t20_v15_fit_anti_ridge(sub_fass, lin_intl_fassoc_cols, lam = 55.0, hl_yrs = 5.0, max_yr = ref_yr)
    } else if (nrow(sub_fi) >= 20L && length(lin_intl_fassoc_cols) > 0L) {
      out_h$F_intl_assoc <- .t20_v15_fit_anti_ridge(sub_fi, lin_intl_fassoc_cols, lam = 55.0, hl_yrs = 5.0, max_yr = ref_yr)
    }
    out_h
  }

  pred_intl_seg6_lin <- function(df_i, heads, fallback_fit) {
    m <- nrow(df_i)
    if (m == 0L) return(numeric(0L))
    eta <- if (!is.null(fallback_fit)) {
      lgt(predict_cricket_linear_physics(fallback_fit, df_i))
    } else rep(0.0, m)
    for (sn in c("M_intl_fm", "F_intl_fm", "M_intl_assoc", "F_intl_assoc")) {
      if (!is.null(heads[[sn]])) {
        ii_s <- which(df_i$seg6 == sn)
        if (length(ii_s) > 0L) eta[ii_s] <- .t20_v15_pred_anti_ridge(heads[[sn]], df_i[ii_s])
      }
    }
    eta
  }

  fit_intl_seg6 <- fit_intl_seg6_heads(di, max_yr)

  # ---- 2. H2: Franchise Club Linear-Physics & pr2-Active Specialist Head ----
  best_club_lam <- 25.0
  best_club_cols <- lin_club
  best_pr2_lam <- 150.0
  best_pr2_cols <- lin_club_no_elo
  best_alpha_pr2 <- 0.0
  fit_club <- NULL
  fit_club_pr2 <- NULL

  has_pr2_cols <- all(c("pr2_bat6_diff", "pr2_bwl5_diff") %in% names(dc))

  if (nrow(dc) >= 20L && length(lin_club) > 0L) {
    if (use_full_cv) {
      club_cv_yrs <- sort(unique(dc$match_year[dc$match_year >= (max_yr - 3L) & dc$match_year <= max_yr]))
      if (length(club_cv_yrs) >= 2L) {
        club_grid <- expand.grid(
          lam = c(25.0, 60.0, 150.0, 350.0, 700.0),
          use_elo = c(FALSE, TRUE),
          stringsAsFactors = FALSE
        )
        club_cv_ll <- vapply(seq_len(nrow(club_grid)), function(g) {
          lam_g <- club_grid$lam[g]
          cols_g <- if (club_grid$use_elo[g]) lin_club else lin_club_no_elo
          if (length(cols_g) == 0L) return(Inf)
          ll_v <- numeric(0L)
          for (yr in club_cv_yrs) {
            tr_c <- dc[match_year < yr]
            va_c <- dc[match_year == yr]
            if (nrow(tr_c) < 100L || nrow(va_c) < 20L) next
            fc_g <- fit_cricket_linear_physics(tr_c, cols_g, segment_col = "is_female",
                                               lambda = lam_g, halflife_years = 3.5)
            pv <- clip_p(predict_cricket_linear_physics(fc_g, va_c))
            yy <- as.numeric(va_c$team1_wins)
            ll_v <- c(ll_v, -(yy * log(pv) + (1.0 - yy) * log(1.0 - pv)))
          }
          if (length(ll_v) == 0L) Inf else mean(ll_v)
        }, numeric(1L))
        if (any(is.finite(club_cv_ll))) {
          best_cg <- which.min(club_cv_ll)
          best_club_lam <- club_grid$lam[best_cg]
          best_club_cols <- if (club_grid$use_elo[best_cg]) lin_club else lin_club_no_elo
        }
      }

      # Tune pr2-active club specialist head strictly causally on <= (max_yr - 1) -> max_yr
      if (has_pr2_cols) {
        dc_pr2_pre <- dc[match_year <= (max_yr - 1L) & is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
        dc_pr2_cur <- dc[match_year == max_yr & is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
        if (nrow(dc_pr2_pre) >= 100L && nrow(dc_pr2_cur) >= 50L && nrow(dc[match_year <= (max_yr - 1L)]) >= 100L) {
          fc_base_pre <- fit_cricket_linear_physics(dc[match_year <= (max_yr - 1L)], best_club_cols,
                                                    segment_col = "is_female", lambda = best_club_lam,
                                                    halflife_years = 3.5)
          e_base_cur <- lgt(predict_cricket_linear_physics(fc_base_pre, dc_pr2_cur))
          yy_cur <- as.numeric(dc_pr2_cur$team1_wins)
          p_b0 <- clip_p(stats::plogis(e_base_cur))
          best_ll_cur <- mean(-(yy_cur * log(p_b0) + (1.0 - yy_cur) * log(1.0 - p_b0)))
          pr2_grid <- expand.grid(lam = c(40.0, 100.0, 250.0, 600.0), use_elo = c(FALSE, TRUE),
                                  stringsAsFactors = FALSE)
          for (g in seq_len(nrow(pr2_grid))) {
            cols_p <- if (pr2_grid$use_elo[g]) lin_club else lin_club_no_elo
            if (length(cols_p) == 0L) next
            fp_pre <- fit_cricket_linear_physics(dc_pr2_pre, cols_p, segment_col = "is_female",
                                                 lambda = pr2_grid$lam[g], halflife_years = 3.5)
            e_p_cur <- lgt(predict_cricket_linear_physics(fp_pre, dc_pr2_cur))
            for (al in seq(0.2, 1.0, by = 0.2)) {
              pv <- clip_p(stats::plogis((1.0 - al) * e_base_cur + al * e_p_cur))
              ll_val <- mean(-(yy_cur * log(pv) + (1.0 - yy_cur) * log(1.0 - pv)))
              if (ll_val < best_ll_cur - 1e-5) {
                best_ll_cur <- ll_val
                best_pr2_lam <- pr2_grid$lam[g]
                best_pr2_cols <- cols_p
                best_alpha_pr2 <- al
              }
            }
          }
        }
      }
    }

    fit_club <- fit_cricket_linear_physics(dc, best_club_cols, segment_col = "is_female",
                                           lambda = best_club_lam, halflife_years = 3.5)
    if (has_pr2_cols && best_alpha_pr2 > 0) {
      dc_pr2_all <- dc[is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
      if (nrow(dc_pr2_all) >= 100L) {
        fit_club_pr2 <- fit_cricket_linear_physics(dc_pr2_all, best_pr2_cols, segment_col = "is_female",
                                                   lambda = best_pr2_lam, halflife_years = 3.5)
      }
    }
  }

  pred_club_lin <- function(df_c, fc_main, fc_p2, al_p2) {
    if (is.null(fc_main)) return(rep(0.5, nrow(df_c)))
    e_m <- lgt(predict_cricket_linear_physics(fc_main, df_c))
    if (!is.null(fc_p2) && al_p2 > 0 && all(c("pr2_bat6_diff", "pr2_bwl5_diff") %in% names(df_c))) {
      has_p2 <- is.finite(df_c$pr2_bat6_diff) & is.finite(df_c$pr2_bwl5_diff)
      if (any(has_p2)) {
        e_p <- lgt(predict_cricket_linear_physics(fc_p2, df_c[has_p2]))
        e_m[has_p2] <- (1.0 - al_p2) * e_m[has_p2] + al_p2 * e_p
      }
    }
    clip_p(stats::plogis(e_m))
  }

  # ---- 3. M1 + M2: Pooled + Split Intl/Club Multi-Seed Mirrored XGBoost ----
  n_seeds_use <- if (use_full_cv) seeds else seeds[1L]
  mcw_pool <- if (nrow(dt) >= 400L) 25 else max(3, floor(nrow(dt) / 25))
  nr_pool  <- if (nrow(dt) >= 400L) 220L else 60L

  tr_m <- rbind(dt, mirror_cricket_match_features(dt, flip_target = TRUE))
  w_tr <- 0.5^(pmax(0, max_yr - tr_m$match_year) / 4.5)
  dtr <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_m, fcols),
                              label = tr_m$team1_wins, weight = w_tr)

  xgb_models <- lapply(n_seeds_use, function(sd_i) {
    xgboost::xgb.train(
      params = list(
        objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
        eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
        min_child_weight = mcw_pool, lambda = 8.0, nthread = as.integer(nthread),
        seed = as.integer(sd_i)
      ),
      data = dtr, nrounds = nr_pool, verbose = 0L
    )
  })

  # Roster-first Club XGBoost drops raw stale team Elo and total_advantage
  fcols_club_xgb <- setdiff(fcols, c(
    "elo_diff_result", "elo_diff_roster", "total_advantage",
    "team1_elo_result", "team2_elo_result", "team1_elo_roster", "team2_elo_roster",
    "team1_elo_scaled", "team2_elo_scaled"
  ))
  if (length(fcols_club_xgb) == 0L) fcols_club_xgb <- fcols

  xgb_intl_models <- NULL
  if (nrow(di) >= 40L) {
    mcw_i <- if (nrow(di) >= 400L) 25 else max(3, floor(nrow(di) / 20))
    nr_i  <- if (nrow(di) >= 400L) 190L else 50L
    tr_mi <- rbind(di, mirror_cricket_match_features(di, flip_target = TRUE))
    w_ti <- 0.5^(pmax(0, max_yr - tr_mi$match_year) / 5.0)
    dtr_i <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mi, fcols),
                                  label = tr_mi$team1_wins, weight = w_ti)
    xgb_intl_models <- lapply(n_seeds_use, function(sd_i) {
      xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = mcw_i, lambda = 12.0, nthread = as.integer(nthread),
          seed = as.integer(sd_i)
        ),
        data = dtr_i, nrounds = nr_i, verbose = 0L
      )
    })
  }

  # Wave 4 M2/M3: Residual Mirrored XGBoost with base_margin = eta_lin for International
  # (replaces saturated standalone trees on intl_assoc!)
  xgb_intl_resid_models <- NULL
  if (nrow(di) >= 40L && length(lin_intl_assoc_cols) > 0L) {
    di_res <- data.table::copy(di)
    di_res[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
    e_tr_intl_lin <- pred_intl_seg6_lin(di_res, fit_intl_seg6, fit_intl)
    mcw_res <- if (nrow(di_res) >= 400L) 45 else max(3, floor(nrow(di_res) / 15))
    nr_res  <- if (nrow(di_res) >= 400L) 70L else 35L
    ctx_use <- intersect(c("is_female", "is_fm_pair", "min_prior_g", "kal_vsum"), names(di_res))
    xgb_intl_resid_models <- .t20_v15_fit_resid_mir_xgb(
      di_res,
      anti_cols = lin_intl_assoc_cols,
      ctx_cols = ctx_use,
      base_eta = e_tr_intl_lin,
      nrounds = nr_res,
      max_depth = 2L,
      lam = 45.0,
      mcw = mcw_res,
      hl_yrs = 5.0,
      seeds = n_seeds_use,
      nthread = nthread
    )
  }

  xgb_club_models <- NULL
  if (nrow(dc) >= 40L) {
    mcw_c <- if (nrow(dc) >= 400L) 35 else max(3, floor(nrow(dc) / 20))
    nr_c  <- if (nrow(dc) >= 400L) 180L else 50L
    tr_mc <- rbind(dc, mirror_cricket_match_features(dc, flip_target = TRUE))
    w_tc <- 0.5^(pmax(0, max_yr - tr_mc$match_year) / 3.5)
    dtr_c <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mc, fcols_club_xgb),
                                  label = tr_mc$team1_wins, weight = w_tc)
    xgb_club_models <- lapply(n_seeds_use, function(sd_i) {
      xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = mcw_c, lambda = 15.0, nthread = as.integer(nthread),
          seed = as.integer(sd_i)
        ),
        data = dtr_c, nrounds = nr_c, verbose = 0L
      )
    })
  }

  # Linear mapping from linear-physics logit to actual_margin (when available)
  p_tr_lin <- rep(0.5, nrow(dt))
  ii_all <- which(dt$is_club <= 0.5)
  ci_all <- which(dt$is_club > 0.5)
  if (length(ii_all) > 0L && (!is.null(fit_intl) || length(fit_intl_seg6) > 0L)) {
    p_tr_lin[ii_all] <- clip_p(stats::plogis(pred_intl_seg6_lin(dt[ii_all], fit_intl_seg6, fit_intl)))
  }
  if (length(ci_all) > 0L && !is.null(fit_club)) {
    p_tr_lin[ci_all] <- pred_club_lin(dt[ci_all], fit_club, fit_club_pr2, best_alpha_pr2)
  }
  m_int <- 0.0
  m_slope <- 25.0
  if ("actual_margin" %in% names(dt)) {
    ok_m <- is.finite(as.numeric(dt$actual_margin))
    if (sum(ok_m) >= 20L && stats::sd(lgt(p_tr_lin[ok_m])) > 1e-6) {
      m_fit <- stats::lm(y ~ x, data = data.frame(
        y = as.numeric(dt$actual_margin[ok_m]),
        x = lgt(p_tr_lin[ok_m])
      ))
      mc <- stats::coef(m_fit)
      if (all(is.finite(mc))) {
        m_int <- unname(mc[1L])
        m_slope <- unname(mc[2L])
      }
    }
  }

  # ---- 4. H1 + H3 + M2: Expanding-Year OOF Stacker & Post-Toss Dew Offset ----
  hum_raw <- if ("humidity_mean" %in% names(dt)) as.numeric(dt$humidity_mean) else numeric(0L)
  hum_ok <- hum_raw[is.finite(hum_raw)]
  hum_mu <- if (length(hum_ok) > 10L) mean(hum_ok) else 72.0
  hum_sd <- if (length(hum_ok) > 10L) max(1.0, stats::sd(hum_ok)) else 10.0

  make_dew_X <- function(df_in) {
    n_in <- nrow(df_in)
    cs <- if ("chasing_side" %in% names(df_in)) {
      v <- as.numeric(df_in$chasing_side); ifelse(is.finite(v), v, 0.0)
    } else rep(0.0, n_in)
    nt <- if ("is_night_clean" %in% names(df_in)) {
      v <- as.numeric(df_in$is_night_clean); ifelse(is.finite(v), v, 0.0)
    } else if ("is_night" %in% names(df_in)) {
      v <- as.numeric(df_in$is_night); ifelse(is.finite(v), v, 0.0)
    } else rep(0.0, n_in)
    tf <- if ("toss_field_side" %in% names(df_in)) {
      v <- as.numeric(df_in$toss_field_side); ifelse(is.finite(v), v, 0.0)
    } else rep(0.0, n_in)
    hm <- if ("humidity_mean" %in% names(df_in)) as.numeric(df_in$humidity_mean) else rep(NA_real_, n_in)
    zh <- ifelse(is.finite(hm), (hm - hum_mu) / hum_sd, 0.0)
    cbind(
      chase = cs,
      chase_night = cs * nt,
      chase_night_hum = cs * nt * zh,
      toss_field_night = tf * nt
    )
  }

  seg_names <- .T20_V15_SEG6_NAMES
  # Franchise M_club / F_club preserve exact 3-learner stacker;
  # intl_assoc drops saturated standalone XGB (weight 0 on eta_xgb) in favour of
  # linear-first antisymmetric Ridge + residual mirrored XGB (base_margin = eta_lin)!
  seg_priors <- list(
    M_club       = c(0.45, 0.30, 0.25),
    F_club       = c(0.45, 0.30, 0.25),
    M_intl_fm    = c(0.45, 0.25, 0.30),
    F_intl_fm    = c(0.35, 0.15, 0.50),
    M_intl_assoc = c(0.25, 0.00, 0.75),
    F_intl_assoc = c(0.25, 0.00, 0.75)
  )
  dew_cols <- c("chase", "chase_night", "chase_night_hum", "toss_field_night")

  fit_seg_ab <- function(sub_dt, lam_cal) {
    out <- list()
    for (sn in seg_names) {
      p0 <- seg_priors[[sn]]
      sd_s <- sub_dt[seg6 == sn]
      if (nrow(sd_s) < 30L) {
        out[[sn]] <- p0
        next
      }
      el <- sd_s$eta_lin; ex <- sd_s$eta_xgb; es <- sd_s$eta_xsp; yy <- sd_s$y
      elm <- c(el, -el); exm <- c(ex, -ex); esm <- c(es, -es); ym <- c(yy, 1.0 - yy)
      n_obs <- nrow(sd_s)
      is_assoc_s <- sn %in% c("M_intl_assoc", "F_intl_assoc")
      hi_b <- if (is_assoc_s) c(1.6, 0.0, 1.6) else c(1.6, 1.6, 1.6)
      obj <- function(ab) {
        et <- pmin(20.0, pmax(-20.0, ab[1] * elm + ab[2] * exm + ab[3] * esm))
        p <- stats::plogis(et)
        -mean(ym * log(pmax(1e-7, p)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - p))) +
          0.5 * (lam_cal / n_obs) * sum((ab - p0)^2)
      }
      gr <- function(ab) {
        et <- pmin(20.0, pmax(-20.0, ab[1] * elm + ab[2] * exm + ab[3] * esm))
        p <- stats::plogis(et)
        d <- (p - ym) / length(ym)
        c(sum(d * elm), sum(d * exm), sum(d * esm)) + (lam_cal / n_obs) * (ab - p0)
      }
      opt <- stats::optim(p0, obj, gr, method = "L-BFGS-B",
                          lower = c(0.0, 0.0, 0.0), upper = hi_b)
      out[[sn]] <- opt$par
    }
    out
  }

  apply_seg_ab <- function(df_in, ab_map) {
    et <- numeric(nrow(df_in))
    for (sn in seg_names) {
      idx <- which(df_in$seg6 == sn)
      if (length(idx) > 0L) {
        ab <- ab_map[[sn]]
        et[idx] <- ab[1] * df_in$eta_lin[idx] + ab[2] * df_in$eta_xgb[idx] + ab[3] * df_in$eta_xsp[idx]
      }
    }
    et
  }

  fit_dew_beta <- function(sub_dt, lam) {
    X <- as.matrix(sub_dt[, ..dew_cols])
    storage.mode(X) <- "double"
    X[!is.finite(X)] <- 0.0
    if (nrow(X) < 20L || max(abs(X)) < 1e-9) return(rep(0.0, ncol(X)))
    e0 <- sub_dt$eta_base
    yy <- sub_dt$y
    Xm <- rbind(X, -X)
    em <- c(e0, -e0)
    ym <- c(yy, 1.0 - yy)
    n_obs <- nrow(X)
    obj <- function(b) {
      et <- pmin(20.0, pmax(-20.0, em + as.numeric(Xm %*% b)))
      p <- stats::plogis(et)
      -mean(ym * log(pmax(1e-7, p)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - p))) +
        0.5 * (lam / n_obs) * sum(b^2)
    }
    gr <- function(b) {
      et <- pmin(20.0, pmax(-20.0, em + as.numeric(Xm %*% b)))
      p <- stats::plogis(et)
      as.numeric(crossprod(Xm, p - ym)) / length(ym) + (lam / n_obs) * b
    }
    stats::optim(rep(0.0, ncol(X)), obj, gr, method = "BFGS")$par
  }

  cv_years <- sort(unique(dt$match_year[dt$match_year >= (max_yr - 4L) & dt$match_year <= max_yr]))
  oof_dt <- NULL

  if (use_full_cv && length(cv_years) >= 2L) {
    oof_list <- vector("list", length(cv_years))
    for (k in seq_along(cv_years)) {
      yr <- cv_years[k]
      tr_k <- dt[match_year < yr]
      va_k <- dt[match_year == yr]
      if (nrow(tr_k) < 200L || nrow(va_k) < 20L) next

      tr_ik <- tr_k[is_club <= 0.5]
      tr_ck <- tr_k[is_club > 0.5]

      fi_k <- if (nrow(tr_ik) >= 20L && length(lin_intl) > 0L) {
        fit_cricket_linear_physics(tr_ik, lin_intl, segment_col = "is_female",
                                   lambda = best_intl_lam, halflife_years = 5.0)
      } else NULL
      fc_k <- if (nrow(tr_ck) >= 20L && length(best_club_cols) > 0L) {
        fit_cricket_linear_physics(tr_ck, best_club_cols, segment_col = "is_female",
                                   lambda = best_club_lam, halflife_years = 3.5)
      } else NULL
      fc_p2_k <- NULL
      if (has_pr2_cols && best_alpha_pr2 > 0 && nrow(tr_ck) >= 100L) {
        tr_ck_pr2 <- tr_ck[is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
        if (nrow(tr_ck_pr2) >= 100L) {
          fc_p2_k <- fit_cricket_linear_physics(tr_ck_pr2, best_pr2_cols, segment_col = "is_female",
                                                lambda = best_pr2_lam, halflife_years = 3.5)
        }
      }

      i_v <- which(va_k$is_club <= 0.5)
      c_v <- which(va_k$is_club > 0.5)
      fi_seg6_k <- fit_intl_seg6_heads(tr_ik, yr - 1L)
      pl_v <- rep(0.5, nrow(va_k))
      if (length(i_v) > 0L && (!is.null(fi_k) || length(fi_seg6_k) > 0L)) {
        pl_v[i_v] <- clip_p(stats::plogis(pred_intl_seg6_lin(va_k[i_v], fi_seg6_k, fi_k)))
      }
      if (length(c_v) > 0L && !is.null(fc_k)) pl_v[c_v] <- pred_club_lin(va_k[c_v], fc_k, fc_p2_k, best_alpha_pr2)

      tr_mk <- rbind(tr_k, mirror_cricket_match_features(tr_k, flip_target = TRUE))
      w_mk <- 0.5^(pmax(0, (yr - 1L) - tr_mk$match_year) / 4.5)
      dtr_k <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mk, fcols),
                                    label = tr_mk$team1_wins, weight = w_mk)
      xm_k <- xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = 25, lambda = 8.0, nthread = as.integer(nthread), seed = 42L
        ),
        data = dtr_k, nrounds = 220L, verbose = 0L
      )
      va_mir <- mirror_cricket_match_features(va_k)
      px_v <- .predict_mirrored_xgb_ensemble(list(xm_k), va_k, va_mir, fcols)

      # Wave 4: Residual Mirrored XGB (base_margin = eta_lin) on Intl; Split Club XGB on Club
      px_s_v <- px_v
      if (length(i_v) > 0L && nrow(tr_ik) >= 100L && length(lin_intl_assoc_cols) > 0L) {
        tr_ik_r <- data.table::copy(tr_ik)
        va_ik_r <- data.table::copy(va_k[i_v])
        tr_ik_r[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
        va_ik_r[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
        e_tr_ik <- pred_intl_seg6_lin(tr_ik_r, fi_seg6_k, fi_k)
        e_va_ik <- lgt(pl_v[i_v])
        ctx_k <- intersect(c("is_female", "is_fm_pair", "min_prior_g", "kal_vsum"), names(tr_ik_r))
        fx_res_k <- .t20_v15_fit_resid_mir_xgb(
          tr_ik_r, anti_cols = lin_intl_assoc_cols, ctx_cols = ctx_k,
          base_eta = e_tr_ik, nrounds = 70L, max_depth = 2L, lam = 45.0,
          mcw = 45, hl_yrs = 5.0, seeds = 42L, nthread = nthread
        )
        px_s_v[i_v] <- clip_p(stats::plogis(.t20_v15_pred_resid_mir_xgb(fx_res_k, va_ik_r, e_va_ik)))
      }
      if (length(c_v) > 0L && nrow(tr_ck) >= 100L) {
        tr_mck <- rbind(tr_ck, mirror_cricket_match_features(tr_ck, flip_target = TRUE))
        w_mck <- 0.5^(pmax(0, (yr - 1L) - tr_mck$match_year) / 3.5)
        dtr_ck <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mck, fcols_club_xgb),
                                       label = tr_mck$team1_wins, weight = w_mck)
        xm_ck <- xgboost::xgb.train(
          params = list(
            objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
            eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
            min_child_weight = 35, lambda = 15.0, nthread = as.integer(nthread), seed = 42L
          ),
          data = dtr_ck, nrounds = 180L, verbose = 0L
        )
        px_s_v[c_v] <- .predict_mirrored_xgb_ensemble(list(xm_ck), va_k[c_v], va_mir[c_v], fcols_club_xgb)
      }

      oof_list[[k]] <- cbind(
        data.table::data.table(
          match_year = va_k$match_year,
          is_club = as.numeric(va_k$is_club),
          seg6 = as.character(va_k$seg6),
          y = as.numeric(va_k$team1_wins),
          eta_lin = as.numeric(lgt(pl_v)),
          eta_xgb = as.numeric(lgt(px_v)),
          eta_xsp = as.numeric(lgt(px_s_v))
        ),
        data.table::as.data.table(make_dew_X(va_k))
      )
    }
    oof_parts <- Filter(Negate(is.null), oof_list)
    if (length(oof_parts) > 0L) {
      oof_dt <- data.table::rbindlist(oof_parts, use.names = TRUE)
    }
  }

  best_cal_lam <- 1e6
  seg_ab <- seg_priors
  best_lam <- 600.0
  dew_beta <- rep(0.0, length(dew_cols))
  names(dew_beta) <- dew_cols

  if (!is.null(oof_dt) && nrow(oof_dt) >= 100L) {
    oof_cal <- oof_dt[match_year >= (max_yr - 3L)]
    cal_years <- sort(unique(oof_cal$match_year))
    if (length(cal_years) >= 2L) {
      cal_lam_grid <- c(5.0, 15.0, 40.0, 100.0, 250.0, 600.0, 1e6)
      cal_cv_ll <- vapply(cal_lam_grid, function(lc) {
        ll_all <- numeric(0L)
        for (yr in cal_years) {
          ab_k <- fit_seg_ab(oof_cal[match_year != yr], lc)
          va_o <- oof_cal[match_year == yr]
          pv <- clip_p(stats::plogis(apply_seg_ab(va_o, ab_k)))
          ll_all <- c(ll_all, -(va_o$y * log(pv) + (1.0 - va_o$y) * log(1.0 - pv)))
        }
        mean(ll_all)
      }, numeric(1L))
      best_cal_lam <- cal_lam_grid[which.min(cal_cv_ll)]
      seg_ab <- fit_seg_ab(oof_cal, best_cal_lam)
    }
    oof_dt[, eta_base := apply_seg_ab(oof_dt, seg_ab)]

    dew_years <- sort(unique(oof_dt$match_year))
    if (length(dew_years) >= 2L) {
      lam_grid <- c(5, 15, 40, 100, 250, 600, 2000, 1e6)
      cv_ll <- vapply(lam_grid, function(lam) {
        ll_all <- numeric(0L)
        for (yr in dew_years) {
          tr_o <- oof_dt[match_year != yr]
          va_o <- oof_dt[match_year == yr]
          b_k <- fit_dew_beta(tr_o, lam)
          et_v <- va_o$eta_base + as.numeric(as.matrix(va_o[, ..dew_cols]) %*% b_k)
          pv <- clip_p(stats::plogis(et_v))
          ll_all <- c(ll_all, -(va_o$y * log(pv) + (1.0 - va_o$y) * log(1.0 - pv)))
        }
        mean(ll_all)
      }, numeric(1L))
      best_lam <- lam_grid[which.min(cv_ll)]
      dew_beta <- fit_dew_beta(oof_dt, best_lam)
      names(dew_beta) <- dew_cols
    } else {
      dew_beta <- fit_dew_beta(oof_dt, best_lam)
      names(dew_beta) <- dew_cols
    }
  } else {
    # Small-sample fallback (e.g. unit tests): fit dew offset with strong L2 shrinkage
    dew_tr <- cbind(
      data.table::data.table(
        y = as.numeric(dt$team1_wins),
        eta_base = as.numeric(lgt(p_tr_lin))
      ),
      data.table::as.data.table(make_dew_X(dt))
    )
    dew_beta <- fit_dew_beta(dew_tr, lam = 600.0)
    names(dew_beta) <- dew_cols
  }

  structure(
    list(
      name            = "v15_t20_split_xgb",
      fit_intl        = fit_intl,
      fit_intl_seg6   = fit_intl_seg6,
      fit_club        = fit_club,
      fit_club_pr2    = fit_club_pr2,
      alpha_pr2       = best_alpha_pr2,
      best_intl_lam   = best_intl_lam,
      best_club_lam   = best_club_lam,
      xgb_models      = xgb_models,
      xgb_intl_models = xgb_intl_models,
      xgb_intl_resid_models = xgb_intl_resid_models,
      xgb_club_models = xgb_club_models,
      fcols           = fcols,
      fcols_club_xgb  = fcols_club_xgb,
      seg_ab          = seg_ab,
      seg_scheme      = "seg6",
      cal_lam         = best_cal_lam,
      vrr_mu          = vrr_mu,
      m_int           = m_int,
      m_slope         = m_slope,
      hum_mu          = hum_mu,
      hum_sd          = hum_sd,
      dew_beta        = dew_beta,
      dew_lam         = best_lam,
      mens_club_elo_state    = mens_club_elo_state,
      mens_club_elo_K        = mens_club_elo_K,
      mens_club_elo_regress  = mens_club_elo_regress,
      mens_club_elo_gap_days = mens_club_elo_gap_days,
      intl_elo_state         = intl_elo_state,
      n_train         = nrow(dt),
      n_oof           = if (is.null(oof_dt)) 0L else nrow(oof_dt),
      serialized      = FALSE
    ),
    class = "cricket_t20_v15"
  )
}


#' Predict Win Probabilities & Margins from a Cricket T20 v15 Champion Model
#'
#' Generates strictly row-independent, exact orientation-antisymmetric win
#' probabilities (`P(A, B) + P(B, A) == 1.0`) and margin projections.
#' Pre-toss matches (where `chasing_side` and `toss_field_side` are `0` or `NA`)
#' receive an exact `0.0` H1 dew/night offset; post-toss matches activate the
#' antisymmetric H1 offset cleanly.
#'
#' @param object Fitted `"cricket_t20_v15"` model from [fit_cricket_t20_v15()]
#'   or [load_cricket_t20_v15()].
#' @param newdata Data frame or `data.table` of matches to score.
#' @return A `data.table` with columns `match_id`, `pred_win`, `pred_margin`,
#'   `eta_pre_toss`, and `dew_offset`.
#' @export
predict_cricket_t20_v15 <- function(object, newdata) {
  if (!inherits(object, "cricket_t20_v15")) {
    stop("`object` must be of class 'cricket_t20_v15'.", call. = FALSE)
  }
  te <- data.table::copy(data.table::as.data.table(newdata))
  n <- nrow(te)
  if (n == 0L) {
    return(data.table::data.table(
      match_id = character(0L),
      pred_win = numeric(0L),
      pred_margin = numeric(0L),
      eta_pre_toss = numeric(0L),
      dew_offset = numeric(0L)
    ))
  }

  if (!("is_club" %in% names(te))) {
    te[, is_club := if ("team_type" %in% names(te)) as.numeric(tolower(as.character(team_type)) == "club") else 0.0]
  } else {
    te[, is_club := ifelse(is.finite(as.numeric(is_club)), as.numeric(is_club), 0.0)]
  }
  if (!("is_female" %in% names(te))) {
    te[, is_female := if ("gender" %in% names(te)) as.numeric(tolower(as.character(gender)) == "female") else 0.0]
  } else {
    te[, is_female := ifelse(is.finite(as.numeric(is_female)), as.numeric(is_female), 0.0)]
  }

  # Apply persisted Men's Club zero-sum Elo state (backward-compatible if NULL on legacy RDS)
  if (!is.null(object$mens_club_elo_state)) {
    te <- apply_mens_club_elo_zero_sum(
      te,
      elo_state      = object$mens_club_elo_state,
      K              = if (!is.null(object$mens_club_elo_K)) object$mens_club_elo_K else 20.0,
      season_regress = if (!is.null(object$mens_club_elo_regress)) object$mens_club_elo_regress else 0.35,
      gap_days       = if (!is.null(object$mens_club_elo_gap_days)) object$mens_club_elo_gap_days else 90.0
    )
  }

  # Wave 4: seg6 classification + zero-NA tier-anchored T20I Elo state lookup
  te <- .t20_v15_derive_seg6(te)
  if (!is.null(object$intl_elo_state) || identical(object$seg_scheme, "seg6")) {
    te <- .t20_v15_apply_intl_tier_elo(te, intl_elo_state = object$intl_elo_state)
  }

  # H4: add phase-venue nonlinearities using strictly training vrr_mu
  te <- add_cricket_phase_asymmetry_features(te, vrr_mu = object$vrr_mu)

  clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
  lgt    <- function(p) stats::qlogis(clip_p(p))

  # 1. Pooled Mirrored XGBoost
  te_mir <- mirror_cricket_match_features(te, flip_target = FALSE)
  p_xgb <- .predict_mirrored_xgb_ensemble(object$xgb_models, te, te_mir, object$fcols)

  # 2. Split Intl/Club Linear-Physics (+ Wave 4 seg6 Intl linear-first heads & H2 pr2 club head)
  p_lin <- p_xgb
  ii <- which(te$is_club <= 0.5)
  ci <- which(te$is_club > 0.5)
  if (length(ii) > 0L) {
    eta_i <- if (!is.null(object$fit_intl)) {
      lgt(predict_cricket_linear_physics(object$fit_intl, te[ii]))
    } else rep(0.0, length(ii))
    if (!is.null(object$fit_intl_seg6) && length(object$fit_intl_seg6) > 0L) {
      te_i <- te[ii]
      for (sn in c("M_intl_fm", "F_intl_fm", "M_intl_assoc", "F_intl_assoc")) {
        if (!is.null(object$fit_intl_seg6[[sn]])) {
          ii_s <- which(te_i$seg6 == sn)
          if (length(ii_s) > 0L) {
            eta_i[ii_s] <- .t20_v15_pred_anti_ridge(object$fit_intl_seg6[[sn]], te_i[ii_s])
          }
        }
      }
    }
    p_lin[ii] <- clip_p(stats::plogis(eta_i))
  }
  if (length(ci) > 0L && !is.null(object$fit_club)) {
    te_c <- te[ci]
    e_m <- lgt(predict_cricket_linear_physics(object$fit_club, te_c))
    if (!is.null(object$fit_club_pr2) && object$alpha_pr2 > 0 &&
        all(c("pr2_bat6_diff", "pr2_bwl5_diff") %in% names(te_c))) {
      has_p2 <- is.finite(te_c$pr2_bat6_diff) & is.finite(te_c$pr2_bwl5_diff)
      if (any(has_p2)) {
        e_p <- lgt(predict_cricket_linear_physics(object$fit_club_pr2, te_c[has_p2]))
        e_m[has_p2] <- (1.0 - object$alpha_pr2) * e_m[has_p2] + object$alpha_pr2 * e_p
      }
    }
    p_lin[ci] <- clip_p(stats::plogis(e_m))
  }

  # 3. Residual Mirrored XGBoost (base_margin = eta_lin) on Intl; Split Club XGBoost on Club
  p_xsp <- p_xgb
  if (length(ii) > 0L) {
    if (!is.null(object$xgb_intl_resid_models)) {
      te_ix <- data.table::copy(te[ii])
      te_ix[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
      p_xsp[ii] <- clip_p(stats::plogis(
        .t20_v15_pred_resid_mir_xgb(object$xgb_intl_resid_models, te_ix, lgt(p_lin[ii]))
      ))
    } else if (!is.null(object$xgb_intl_models)) {
      p_xsp[ii] <- .predict_mirrored_xgb_ensemble(
        object$xgb_intl_models, te[ii], te_mir[ii], object$fcols
      )
    }
  }
  if (length(ci) > 0L && !is.null(object$xgb_club_models)) {
    p_xsp[ci] <- .predict_mirrored_xgb_ensemble(
      object$xgb_club_models, te[ci], te_mir[ci], object$fcols_club_xgb
    )
  }

  # 4. seg6 (or legacy seg4) 3-Learner Logit Stacker
  eta_lin <- lgt(p_lin)
  eta_xgb <- lgt(p_xgb)
  eta_xsp <- lgt(p_xsp)
  use_seg6 <- identical(object$seg_scheme, "seg6") ||
    all(c("M_intl_fm", "M_intl_assoc") %in% names(object$seg_ab))
  seg_te <- if (use_seg6) {
    as.character(te$seg6)
  } else {
    paste0(ifelse(te$is_female > 0.5, "F", "M"), "_",
           ifelse(te$is_club > 0.5, "club", "intl"))
  }
  eta_pre <- numeric(n)
  for (sn in names(object$seg_ab)) {
    idx <- which(seg_te == sn)
    if (length(idx) > 0L) {
      ab <- object$seg_ab[[sn]]
      eta_pre[idx] <- ab[1] * eta_lin[idx] + ab[2] * eta_xgb[idx] + ab[3] * eta_xsp[idx]
    }
  }

  # 5. H1 Post-Toss Dew/Night Chasing Offset (exact 0.0 pre-toss)
  cs <- if ("chasing_side" %in% names(te)) {
    v <- as.numeric(te$chasing_side); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, n)
  nt <- if ("is_night_clean" %in% names(te)) {
    v <- as.numeric(te$is_night_clean); ifelse(is.finite(v), v, 0.0)
  } else if ("is_night" %in% names(te)) {
    v <- as.numeric(te$is_night); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, n)
  tf <- if ("toss_field_side" %in% names(te)) {
    v <- as.numeric(te$toss_field_side); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, n)
  hm <- if ("humidity_mean" %in% names(te)) as.numeric(te$humidity_mean) else rep(NA_real_, n)
  zh <- ifelse(is.finite(hm), (hm - object$hum_mu) / object$hum_sd, 0.0)

  X_dew <- cbind(cs, cs * nt, cs * nt * zh, tf * nt)
  dew_off <- as.numeric(X_dew %*% object$dew_beta)
  eta <- eta_pre + dew_off

  p_win <- clip_p(stats::plogis(eta))
  pred_margin <- object$m_int + object$m_slope * eta
  m_ids <- if ("match_id" %in% names(te)) as.character(te$match_id) else as.character(seq_len(n))

  data.table::data.table(
    match_id     = m_ids,
    pred_win     = p_win,
    pred_margin  = as.numeric(pred_margin),
    eta_pre_toss = as.numeric(eta_pre),
    dew_offset   = as.numeric(dew_off)
  )
}
