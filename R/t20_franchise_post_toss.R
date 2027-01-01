#' Cricket T20 A3_Hybrid Clean Confirmed-XI + Post-Toss Match Odds Model
#'
#' Production implementation of the locked-OOS winner **`A3_Hybrid`** for
#' Cricket T20 `MATCH_ODDS` (trained strictly on `match_date <= 2024-12-31`,
#' verified one-shot on locked `2025-2026` Franchise T20 `n = 366`: `-19.3 bps`
#' vs Betfair Close, `+9.75%` / `+7.96%` ex-Best at `6%` AU `1/3` Kelly;
#' `+7.56%` / `+6.78%` ex-Best across `1,568` OOS matches `2020-2026`,
#' `p = 0.0052`).
#'
#' Architecture & Regime Router:
#' \enumerate{
#'   \item **Regime 1 (`"club"`, Men's & Women's Franchise T20)**: Routes to
#'     clean Confirmed-XI + Post-Toss `A2` (16-feature antisymmetric L2 logistic
#'     ridge `fl_club` + 3-seed mirrored XGBoost `fx_club`, stacked per segment
#'     `M_club` / `F_club` via `w2_seg`, plus 5-feature antisymmetric post-toss
#'     head `f_pt_a2`: `chasing_side`, `chase_x_venue_eb`,
#'     `chase_x_ev45_chase`, `chase_night`, `chase_night_hum`). Zero unadjusted
#'     phase-RAA pollution.
#'   \item **Regime 2 (`"intl_fm"`, Full Member vs Full Member T20I)**: Routes
#'     to clean Confirmed-XI + Post-Toss `A2` (`fl_fm` + `fx_intl` + `f_pt_a2`).
#'   \item **Regime 3 (`"intl_assoc"`, Associate / FM-vs-Assoc T20I)**: Routes
#'     to `A1` (`v15` + JBB + Kalman pre-toss + 7-feature post-toss/T-20m head
#'     `f_pt_a1`), cleanly fenced off from live Franchise T20 deployment via
#'     [is_franchise_t20_match()].
#' }
#'
#' Guarantees:
#' \itemize{
#'   \item Exact Team 1 <-> Team 2 orientation symmetry
#'     (`max(|P(A, B) + P(B, A) - 1|) < 1e-12`).
#'   \item Exact zero post-toss shift when toss outcome is `NA` or unknown.
#'   \item Strictly causal Confirmed-XI ball-share weighting (`W_BAT8`,
#'     `W_BWL6`) with 25th-percentile debutant imputation.
#' }
#'
#' @name t20-franchise-post-toss
NULL

utils::globalVariables(c(
  "is_fm_pair", "regime3", "seg5"
))

# Internal: ICC Full Member national sides (lowercase canonical names)
.A3_FULL_MEMBERS <- tolower(c(
  "Australia", "England", "India", "New Zealand", "Pakistan",
  "South Africa", "Sri Lanka", "West Indies", "Bangladesh",
  "Zimbabwe", "Ireland", "Afghanistan"
))

# Internal: Franchise T20 competition regex (admits Men's & Women's Franchise T20)
.A3_FRANCHISE_T20_EVENT_REGEX <- paste(c(
  "Indian Premier League", "\\bIPL\\b",
  "Women's Premier League", "\\bWPL\\b",
  "Big Bash League", "\\bBBL\\b",
  "Women's Big Bash League", "\\bWBBL\\b",
  "Pakistan Super League", "\\bPSL\\b",
  "Caribbean Premier League", "\\bCPL\\b", "\\bWCPL\\b",
  "\\bSA20\\b",
  "Mzansi Super League",
  "International League T20", "\\bILT20\\b",
  "Major League Cricket", "\\bMLC\\b",
  "Lanka Premier League", "\\bLPL\\b",
  "Bangladesh Premier League", "\\bBPL\\b",
  "Vitality Blast", "NatWest T20 Blast", "Friends Life t20", "\\bT20 Blast\\b",
  "Super Smash", "HRV Twenty20", "HRV Cup",
  "The Hundred",
  "Women's T20 Challenge", "Women's Cricket Super League",
  "Charlotte Edwards Cup",
  "CSA T20 Challenge", "Ram Slam T20", "MiWAY T20", "CSA Pro20",
  "Nepal Premier League",
  "FairBreak",
  "European T20 Premier League",
  "Global T20",
  "T20 Blaze",
  "Champions League Twenty20",
  "New Zealand Cricket Women's Twenty20",
  "Syed Mushtaq Ali",
  "Major Clubs T20",
  "Inter-Provincial Twenty20"
), collapse = "|")

# Internal: Explicitly non-T20 or International event patterns (fenced off)
.A3_NON_T20_EVENT_REGEX <- paste(c(
  "Ranji Trophy", "Duleep Trophy", "Irani Cup", "Vijay Hazare", "Deodhar Trophy",
  "Sheffield Shield", "County Championship", "Bob Willis Trophy", "Plunket Shield",
  "Logan Cup", "Pro50", "Ford Trophy", "One-Day Cup", "Marsh Cup",
  "Rachael Heyhoe Flint", "Heyhoe Flint", "Super50", "Regional Four Day",
  "Quaid-e-Azam", "CSA 4-Day", "CSA Provincial", "Momentum One Day",
  "Currie Cup", "National Cricket League", "Bangladesh Cricket League",
  "Dhaka Premier", "Hallyburton Johnstone", "Ashes", "Border-Gavaskar",
  "World Test Championship", "Champions Trophy", "CWC Challenge",
  "Cricket World Cup League", "50-over", "\\bODI\\b", "\\bTest\\b", "First-Class"
), collapse = "|")

.A3_INTL_T20_EVENT_REGEX <- paste(c(
  "\\bICC\\b", "T20 World Cup", "World Twenty20", "World T20",
  "Asia Cup", "\\bT20I\\b", "Twenty20 International", "Tour of",
  "\\bin (India|Australia|England|Pakistan|South Africa|New Zealand|Sri Lanka|West Indies|Bangladesh|Zimbabwe|Ireland|Afghanistan|United Arab Emirates|Scotland|Netherlands|Nepal|Oman|Namibia|USA|Canada)\\b",
  "Tri-Nation", "Tri-Series", "Quadrangular", "Bilateral",
  "Kwibuka", "Valletta Cup", "Continental Cup", "Commonwealth Games",
  "Asian Cricket Council", "\\bACC\\b", "East Asia Cup", "Gulf T20",
  "West Africa Trophy", "Sub Regional", "Regional Final", "Qualifier",
  "Kalahari", "Balkan Cup", "Nordic Cup", "Central Europe Cup",
  "Pacific Games", "African Games", "South American", "SEA Games"
), collapse = "|")

.A3_YOUTH_DEV_REGEX <- paste(c(
  "Under-19", "\\bU19\\b", "\\bU-19\\b", "\\bYouth\\b", "Emerging",
  "Academy", "Development", "Board President", "Chairman's", "Governor's",
  "\\bA$", "\\bB$", "\\bXI$"
), collapse = "|")

.a3_clip_p <- function(p) {
  pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
}

.a3_lgt <- function(p) {
  stats::qlogis(.a3_clip_p(p))
}

.a3_norm_team_base <- function(x) {
  s <- trimws(as.character(x))
  s[is.na(s)] <- ""
  s <- trimws(sub("\\s+(Women|Men|W)$", "", s, ignore.case = TRUE))
  s <- trimws(sub("\\s*\\((Women|W|Men|M)\\)$", "", s, ignore.case = TRUE))
  s
}

.a3_is_full_member_vec <- function(team_vec) {
  if (is.null(team_vec)) return(logical(0L))
  base <- tolower(.a3_norm_team_base(normalize_cricket_team_alias(as.character(team_vec))))
  base %in% .A3_FULL_MEMBERS
}

# Internal: fit exact antisymmetric L2 logistic ridge (matching 14_locked_2025_2026_oneshot.R)
.a3_fit_anti_ridge <- function(dt_tr, cols, lam = 60.0, hl_yrs = 4.5, max_yr = 2024L, off_vec = NULL) {
  df_tr <- as.data.frame(dt_tr)
  n <- nrow(df_tr)
  p <- length(cols)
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

  if (n == 0L) {
    return(list(
      b_raw = stats::setNames(rep(0.0, p), cols),
      b_std = stats::setNames(rep(0.0, p), cols),
      cols  = cols
    ))
  }

  yrs <- if ("match_year" %in% names(df_tr)) as.numeric(df_tr$match_year) else rep(as.numeric(max_yr), n)
  yrs[!is.finite(yrs)] <- as.numeric(max_yr)
  w <- 0.5^(pmax(0.0, as.numeric(max_yr) - yrs) / hl_yrs)

  sdv <- apply(X, 2L, function(z) {
    nz <- z[is.finite(z) & abs(z) > 1e-9]
    s <- if (length(nz) >= 20L) stats::sd(nz) else stats::sd(z)
    if (!is.finite(s) || s < 1e-4) 1.0 else s
  })
  Xs <- sweep(X, 2L, sdv, "/")
  Xm <- rbind(Xs, -Xs)
  y  <- as.numeric(df_tr$team1_wins)
  ym <- c(y, 1.0 - y)
  wm <- rep(w, 2L)
  ws <- sum(wm)
  om <- if (is.null(off_vec)) rep(0.0, 2L * n) else c(as.numeric(off_vec), -as.numeric(off_vec))

  obj <- function(b) {
    pr <- stats::plogis(pmin(20.0, pmax(-20.0, om + as.numeric(Xm %*% b))))
    -sum(wm * (ym * log(pmax(1e-7, pr)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - pr)))) / ws +
      0.5 * (lam / n) * sum(b^2)
  }
  gr <- function(b) {
    pr <- stats::plogis(pmin(20.0, pmax(-20.0, om + as.numeric(Xm %*% b))))
    as.numeric(crossprod(Xm, wm * (pr - ym))) / ws + (lam / n) * b
  }
  opt <- stats::optim(rep(0.0, p), obj, gr, method = "BFGS")
  list(
    b_raw = stats::setNames(opt$par / sdv, cols),
    b_std = stats::setNames(opt$par, cols),
    cols  = cols
  )
}

# Internal: score antisymmetric L2 logistic ridge
.a3_pred_anti_ridge <- function(fit, dt_te) {
  df_te <- as.data.frame(dt_te)
  n <- nrow(df_te)
  if (n == 0L) return(numeric(0L))
  cols <- fit$cols
  p <- length(cols)
  X <- matrix(0.0, nrow = n, ncol = p)
  for (j in seq_len(p)) {
    cc <- cols[j]
    if (cc %in% names(df_te)) {
      v <- suppressWarnings(as.numeric(df_te[[cc]]))
      v[!is.finite(v)] <- 0.0
      X[, j] <- v
    }
  }
  as.numeric(X %*% unname(fit$b_raw[cols]))
}

# Internal: fit exact mirrored XGBoost ensemble (matching 14_locked_2025_2026_oneshot.R)
.a3_fit_mir_xgb <- function(dt_tr, anti_c, ctx_c, nrounds = 150L, max_depth = 3L,
                            lam = 20.0, mcw = 35, hl_yrs = 4.0,
                            seeds = c(42L, 101L, 777L), nthread = 4L) {
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    return(NULL)
  }
  df_tr <- as.data.frame(dt_tr)
  n <- nrow(df_tr)
  if (n < 10L) return(NULL)
  all_c <- c(anti_c, ctx_c)
  X1 <- matrix(NA_real_, nrow = n, ncol = length(all_c))
  colnames(X1) <- all_c
  for (j in seq_along(all_c)) {
    cc <- all_c[j]
    if (cc %in% names(df_tr)) X1[, j] <- suppressWarnings(as.numeric(df_tr[[cc]]))
  }
  X2 <- X1
  X2[, seq_along(anti_c)] <- -X2[, seq_along(anti_c)]
  Xm <- rbind(X1, X2)
  y  <- as.numeric(df_tr$team1_wins)
  ym <- c(y, 1.0 - y)
  yrs <- if ("match_year" %in% names(df_tr)) as.numeric(df_tr$match_year) else rep(2024.0, n)
  max_yr <- max(yrs, na.rm = TRUE)
  wm <- rep(0.5^(pmax(0.0, max_yr - yrs) / hl_yrs), 2L)
  dtr <- xgboost::xgb.DMatrix(Xm, label = ym, weight = wm)
  mods <- lapply(as.integer(seeds), function(sd) {
    xgboost::xgb.train(
      params = list(
        objective        = "binary:logistic",
        tree_method      = "hist",
        max_depth        = as.integer(max_depth),
        eta              = 0.03,
        subsample        = 0.8,
        colsample_bytree = 0.65,
        min_child_weight = mcw,
        lambda           = lam,
        nthread          = as.integer(nthread),
        seed             = sd
      ),
      data    = dtr,
      nrounds = as.integer(nrounds),
      verbose = 0L
    )
  })
  list(mods = mods, anti_c = anti_c, all_c = all_c)
}

# Internal: score exact mirrored XGBoost ensemble
.a3_pred_mir_xgb <- function(fit, dt_te) {
  n <- nrow(dt_te)
  if (n == 0L) return(numeric(0L))
  if (is.null(fit) || is.null(fit$mods) || length(fit$mods) == 0L) return(rep(0.0, n))
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    stop("xgboost package is required to score XGBoost boosters inside a t20_a3_hybrid model.", call. = FALSE)
  }
  df_te <- as.data.frame(dt_te)
  all_c <- fit$all_c
  X1 <- matrix(NA_real_, nrow = n, ncol = length(all_c))
  colnames(X1) <- all_c
  for (j in seq_along(all_c)) {
    cc <- all_c[j]
    if (cc %in% names(df_te)) X1[, j] <- suppressWarnings(as.numeric(df_te[[cc]]))
  }
  X2 <- X1
  X2[, seq_along(fit$anti_c)] <- -X2[, seq_along(fit$anti_c)]
  d1 <- xgboost::xgb.DMatrix(X1)
  d2 <- xgboost::xgb.DMatrix(X2)
  p <- numeric(n)
  k <- 0L
  for (m_raw in fit$mods) {
    m <- if (is.raw(m_raw)) xgboost::xgb.load.raw(m_raw) else m_raw
    if (is.null(m)) next
    p <- p + 0.5 * (stats::predict(m, d1) + (1.0 - stats::predict(m, d2)))
    k <- k + 1L
  }
  if (k == 0L) return(rep(0.0, n))
  .a3_lgt(p / k)
}

# Internal: fit 5-segment antisymmetric logit stacker
.a3_fit_stack_seg <- function(tr_dt, e_cols, seg_col = "seg5",
                              lam_prior = 40.0, prior_w = c(0.55, 0.45)) {
  out <- list()
  segs <- unique(as.character(tr_dt[[seg_col]]))
  for (sg in segs) {
    sub <- tr_dt[get(seg_col) == sg]
    if (nrow(sub) < 60L) {
      out[[sg]] <- prior_w
      next
    }
    E <- as.matrix(as.data.frame(sub)[, e_cols, drop = FALSE])
    storage.mode(E) <- "double"
    E[!is.finite(E)] <- 0.0
    Em <- rbind(E, -E)
    ym <- c(sub$team1_wins, 1.0 - sub$team1_wins)
    n <- nrow(E)
    obj <- function(w) {
      pr <- stats::plogis(pmin(20.0, pmax(-20.0, as.numeric(Em %*% w))))
      -mean(ym * log(pmax(1e-7, pr)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - pr))) +
        0.5 * (lam_prior / n) * sum((w - prior_w)^2)
    }
    gr <- function(w) {
      pr <- stats::plogis(pmin(20.0, pmax(-20.0, as.numeric(Em %*% w))))
      as.numeric(crossprod(Em, pr - ym)) / length(ym) + (lam_prior / n) * (w - prior_w)
    }
    out[[sg]] <- stats::optim(
      prior_w, obj, gr,
      method = "L-BFGS-B",
      lower = rep(0.0, length(e_cols)),
      upper = rep(1.4, length(e_cols))
    )$par
  }
  # Ensure all 5 canonical segments exist
  for (sg in c("M_club", "F_club", "M_intl_fm", "M_intl_assoc", "F_intl")) {
    if (is.null(out[[sg]])) out[[sg]] <- prior_w
  }
  out
}

# Internal: score 5-segment stacker
.a3_pred_stack_seg <- function(w_map, te_dt, e_cols, seg_col = "seg5") {
  E <- as.matrix(as.data.frame(te_dt)[, e_cols, drop = FALSE])
  storage.mode(E) <- "double"
  E[!is.finite(E)] <- 0.0
  et <- numeric(nrow(te_dt))
  sg_v <- as.character(te_dt[[seg_col]])
  for (sg in names(w_map)) {
    ii <- which(sg_v == sg)
    if (length(ii) > 0L) {
      et[ii] <- as.numeric(E[ii, , drop = FALSE] %*% w_map[[sg]])
    }
  }
  et
}

# Internal: resolve regime3 and seg5 columns from match metadata
.a3_derive_regime_cols <- function(dt) {
  n <- nrow(dt)
  nms <- names(dt)

  is_club_v <- if ("is_club" %in% nms) {
    v <- suppressWarnings(as.numeric(dt$is_club))
    ifelse(is.finite(v), v, 0.0)
  } else if ("team_type" %in% nms) {
    as.numeric(tolower(trimws(as.character(dt$team_type))) %in% c("club", "franchise"))
  } else if (any(c("event_name", "team1", "team2") %in% nms)) {
    as.numeric(is_franchise_t20_match(
      event_name = if ("event_name" %in% nms) dt$event_name else NULL,
      team1      = if ("team1" %in% nms) dt$team1 else if ("t1_m" %in% nms) dt$t1_m else NULL,
      team2      = if ("team2" %in% nms) dt$team2 else if ("t2_m" %in% nms) dt$t2_m else NULL,
      team_type  = if ("team_type" %in% nms) dt$team_type else NULL,
      match_type = if ("match_type" %in% nms) dt$match_type else rep("T20", n),
      gender     = if ("gender" %in% nms) dt$gender else NULL
    ))
  } else {
    rep(0.0, n)
  }

  is_female_v <- if ("is_female" %in% nms) {
    v <- suppressWarnings(as.numeric(dt$is_female))
    ifelse(is.finite(v), v, 0.0)
  } else if ("gender" %in% nms) {
    as.numeric(tolower(trimws(as.character(dt$gender))) %in% c("female", "women", "woman", "f"))
  } else {
    rep(0.0, n)
  }

  t1_fm_v <- if ("t1_fm" %in% nms) {
    as.logical(dt$t1_fm)
  } else if ("t1_can" %in% nms) {
    .a3_is_full_member_vec(dt$t1_can)
  } else if ("team1" %in% nms) {
    .a3_is_full_member_vec(dt$team1)
  } else if ("t1_m" %in% nms) {
    .a3_is_full_member_vec(dt$t1_m)
  } else {
    rep(FALSE, n)
  }
  t1_fm_v[is.na(t1_fm_v)] <- FALSE

  t2_fm_v <- if ("t2_fm" %in% nms) {
    as.logical(dt$t2_fm)
  } else if ("t2_can" %in% nms) {
    .a3_is_full_member_vec(dt$t2_can)
  } else if ("team2" %in% nms) {
    .a3_is_full_member_vec(dt$team2)
  } else if ("t2_m" %in% nms) {
    .a3_is_full_member_vec(dt$t2_m)
  } else {
    rep(FALSE, n)
  }
  t2_fm_v[is.na(t2_fm_v)] <- FALSE

  regime3_v <- if ("regime3" %in% nms && all(as.character(dt$regime3) %in% c("club", "intl_fm", "intl_assoc"))) {
    as.character(dt$regime3)
  } else {
    ifelse(is_club_v > 0.5, "club", ifelse(t1_fm_v & t2_fm_v, "intl_fm", "intl_assoc"))
  }

  seg5_v <- if ("seg5" %in% nms && all(as.character(dt$seg5) %in% c("M_club", "F_club", "M_intl_fm", "M_intl_assoc", "F_intl"))) {
    as.character(dt$seg5)
  } else {
    ifelse(
      is_club_v > 0.5 & is_female_v < 0.5, "M_club",
      ifelse(
        is_club_v > 0.5 & is_female_v > 0.5, "F_club",
        ifelse(
          is_female_v < 0.5 & t1_fm_v & t2_fm_v, "M_intl_fm",
          ifelse(is_female_v < 0.5, "M_intl_assoc", "F_intl")
        )
      )
    )
  }

  dt[, `:=`(
    is_club   = is_club_v,
    is_female = is_female_v,
    t1_fm     = t1_fm_v,
    t2_fm     = t2_fm_v,
    regime3   = regime3_v,
    seg5      = seg5_v
  )]
  dt
}

# Internal: derive antisymmetric post-toss columns from either pre-computed or raw toss/venue/weather inputs
.a3_ensure_post_toss_cols <- function(dt) {
  n <- nrow(dt)
  nms <- names(dt)

  # 1. chasing_side (+1 if team1 chases, -1 if team2 chases, 0 if unknown)
  if ("chasing_side" %in% nms) {
    cs <- suppressWarnings(as.numeric(dt$chasing_side))
    cs[!is.finite(cs)] <- 0.0
  } else if (all(c("toss_winner", "toss_decision") %in% nms)) {
    tw <- tolower(trimws(as.character(dt$toss_winner)))
    td <- tolower(trimws(as.character(dt$toss_decision)))
    ok_t <- !is.na(tw) & tw %in% c("team1", "team2") & !is.na(td) & td %in% c("bat", "field", "bowl", "chase")
    t1_bat <- ifelse(tw == "team1", td == "bat", td != "bat")
    cs <- ifelse(ok_t, ifelse(t1_bat, -1.0, 1.0), 0.0)
  } else {
    cs <- rep(0.0, n)
  }
  has_toss_v <- if ("has_toss" %in% nms) {
    as.logical(dt$has_toss) & (abs(cs) > 0.5)
  } else {
    abs(cs) > 0.5
  }
  has_toss_v[is.na(has_toss_v)] <- FALSE
  cs[!has_toss_v] <- 0.0

  # 2. chase_x_venue_eb
  if ("chase_x_venue_eb" %in% nms) {
    cxv <- suppressWarnings(as.numeric(dt$chase_x_venue_eb))
    cxv[!is.finite(cxv) | !has_toss_v] <- 0.0
  } else if ("venue_chase_eb" %in% nms) {
    veb <- suppressWarnings(as.numeric(dt$venue_chase_eb))
    veb[!is.finite(veb)] <- 0.0
    cxv <- ifelse(has_toss_v, cs * veb, 0.0)
  } else if (all(c("venue_chase_rate", "venue_matches") %in% nms)) {
    vc <- suppressWarnings(as.numeric(dt$venue_chase_rate))
    vc <- ifelse(is.finite(vc), pmin(0.85, pmax(0.15, vc)), 0.50)
    vm <- suppressWarnings(as.numeric(dt$venue_matches))
    vm <- ifelse(is.finite(vm) & vm > 0.0, vm, 0.0)
    p_eb <- (vm * vc + 20.0 * 0.50) / (vm + 20.0)
    veb <- stats::qlogis(p_eb) - stats::qlogis(0.50)
    cxv <- ifelse(has_toss_v, cs * veb, 0.0)
  } else {
    cxv <- rep(0.0, n)
  }

  # 3. chase_x_ev45_chase
  if ("chase_x_ev45_chase" %in% nms) {
    cxe <- suppressWarnings(as.numeric(dt$chase_x_ev45_chase))
    cxe[!is.finite(cxe) | !has_toss_v] <- 0.0
  } else if ("ev45_chase_eb" %in% nms) {
    ev45 <- suppressWarnings(as.numeric(dt$ev45_chase_eb))
    ev45[!is.finite(ev45)] <- 0.0
    cxe <- ifelse(has_toss_v, cs * ev45, 0.0)
  } else {
    cxe <- rep(0.0, n)
  }

  # 4. chase_night
  if ("chase_night" %in% nms) {
    cn <- suppressWarnings(as.numeric(dt$chase_night))
    cn[!is.finite(cn) | !has_toss_v] <- 0.0
  } else {
    in_v <- if ("is_night_clean" %in% nms) {
      suppressWarnings(as.numeric(dt$is_night_clean))
    } else if ("is_night" %in% nms) {
      suppressWarnings(as.numeric(dt$is_night))
    } else {
      rep(0.0, n)
    }
    in_v[!is.finite(in_v)] <- 0.0
    cn <- ifelse(has_toss_v, cs * in_v, 0.0)
  }

  # 5. chase_night_hum
  if ("chase_night_hum" %in% nms) {
    cnh <- suppressWarnings(as.numeric(dt$chase_night_hum))
    cnh[!is.finite(cnh) | !has_toss_v] <- 0.0
  } else if ("humidity_mean" %in% nms) {
    hum <- suppressWarnings(as.numeric(dt$humidity_mean))
    cnh <- ifelse(has_toss_v & is.finite(hum), cn * ((hum - 72.0) / 10.0), 0.0)
  } else {
    cnh <- rep(0.0, n)
  }

  dt[, `:=`(
    has_toss           = has_toss_v,
    chasing_side       = cs,
    chase_x_venue_eb   = cxv,
    chase_x_ev45_chase = cxe,
    chase_night        = cn,
    chase_night_hum    = cnh
  )]
  dt
}


#' Identify Franchise T20 Matches Eligible for A3_Hybrid Post-Toss Scoring
#'
#' Vectorized classifier returning `TRUE` for Men's and Women's Franchise T20
#' competitions (IPL, WPL, BBL, WBBL, SA20, CPL, WCPL, PSL, MLC, BPL, ILT20,
#' LPL, Vitality Blast / T20 Blast, The Hundred, Super Smash, CSA T20
#' Challenge, Mzansi Super League, Charlotte Edwards Cup, Nepal Premier League,
#' FairBreak, Global T20, etc.) and strictly `FALSE` for International T20Is
#' (Associate T20Is, Women's Intl T20Is, Men's Full Member T20Is), non-T20
#' formats (ODI, Test, List A, First-Class), and youth/reserve fixtures.
#'
#' Used by [reprice_cricket_post_toss()] and downstream live pricing consumers
#' to route Franchise T20 matches into the locked-OOS winner `A3_Hybrid` engine
#' while fencing off Associate and Women's International T20Is.
#'
#' @param event_name Optional character vector of competition/tournament names.
#' @param team1 Optional character vector of Team 1 names.
#' @param team2 Optional character vector of Team 2 names.
#' @param team_type Optional character vector of raw database `team_type`
#'   values (`"club"`, `"franchise"`, `"international"`).
#' @param match_type Optional character vector of match types (`"T20"`,
#'   `"IT20"`, `"ODI"`, `"ODM"`, `"Test"`, `"MDM"`).
#' @param gender Optional character vector (`"male"`, `"female"`). Note that
#'   both Men's and Women's Franchise T20 leagues (e.g. WBBL, WPL, The Hundred
#'   Women, Women's Super Smash) return `TRUE`, while Women's International
#'   T20Is return `FALSE`.
#' @return Logical vector indicating whether each match is an eligible
#'   Franchise T20 match (`FALSE` when inputs are missing or ambiguous).
#' @export
is_franchise_t20_match <- function(event_name = NULL,
                                   team1 = NULL,
                                   team2 = NULL,
                                   team_type = NULL,
                                   match_type = NULL,
                                   gender = NULL) {
  lens <- c(
    length(event_name), length(team1), length(team2),
    length(team_type), length(match_type), length(gender)
  )
  n <- max(c(0L, lens))
  if (n == 0L) return(logical(0L))

  rec <- function(x) {
    if (is.null(x) || length(x) == 0L) return(rep(NA_character_, n))
    rep_len(as.character(x), n)
  }

  ev <- trimws(rec(event_name)); ev[is.na(ev)] <- ""
  t1 <- trimws(rec(team1));      t1[is.na(t1)] <- ""
  t2 <- trimws(rec(team2));      t2[is.na(t2)] <- ""
  tt <- tolower(trimws(rec(team_type)));  tt[is.na(tt)] <- ""
  mt <- tolower(trimws(rec(match_type))); mt[is.na(mt)] <- ""

  # 1. Hard fence: explicit non-T20 match_type or IT20 international match_type
  is_non_t20_mt <- nzchar(mt) & grepl("odi|odm|test|mdm|list|first|fc|50", mt)
  is_it20_mt    <- mt %in% c("it20", "t20i")
  is_intl_tt    <- tt == "international"

  # 2. Event-level classification
  is_fran_ev   <- nzchar(ev) & grepl(.A3_FRANCHISE_T20_EVENT_REGEX, ev, ignore.case = TRUE)
  is_non_t20_ev <- nzchar(ev) & grepl(.A3_NON_T20_EVENT_REGEX, ev, ignore.case = TRUE) & !is_fran_ev
  is_intl_ev   <- nzchar(ev) & grepl(.A3_INTL_T20_EVENT_REGEX, ev, ignore.case = TRUE) & !is_fran_ev
  is_youth_ev  <- (nzchar(ev) & grepl(.A3_YOUTH_DEV_REGEX, ev, ignore.case = TRUE)) |
    (nzchar(t1) & grepl(.A3_YOUTH_DEV_REGEX, t1, ignore.case = TRUE)) |
    (nzchar(t2) & grepl(.A3_YOUTH_DEV_REGEX, t2, ignore.case = TRUE))

  # 3. Team-level classification (strip trailing Women/Men and expand UAE/USA/PNG aliases)
  t1_base <- .a3_norm_team_base(t1)
  t2_base <- .a3_norm_team_base(t2)
  expand_intl_alias <- function(s) {
    sl <- tolower(s)
    sl <- ifelse(sl %in% c("uae", "u.a.e."), "united arab emirates", sl)
    sl <- ifelse(sl %in% c("usa", "u.s.a.", "united states"), "united states of america", sl)
    sl <- ifelse(sl %in% c("png", "p.n.g."), "papua new guinea", sl)
    sl
  }
  intl_set <- tolower(.V3_INTERNATIONAL_TEAMS)
  t1_intl <- nzchar(t1_base) & (expand_intl_alias(t1_base) %in% intl_set)
  t2_intl <- nzchar(t2_base) & (expand_intl_alias(t2_base) %in% intl_set)
  both_intl_teams <- t1_intl & t2_intl

  t1_fran <- nzchar(t1_base) & grepl(.V3_FRANCHISE_TEAM_REGEX, t1_base, ignore.case = TRUE)
  t2_fran <- nzchar(t2_base) & grepl(.V3_FRANCHISE_TEAM_REGEX, t2_base, ignore.case = TRUE)
  any_fran_team <- t1_fran | t2_fran

  is_club_tt <- tt %in% c("club", "franchise")

  # Hard exclusions always win (non-T20, IT20, explicit international, youth/dev, or national vs national)
  fenced_out <- is_non_t20_mt | is_it20_mt | is_intl_tt | is_non_t20_ev | is_intl_ev | is_youth_ev | both_intl_teams

  # Positive admission: explicit Franchise T20 league, franchise team name, or club team_type (when not fenced out)
  admitted <- is_fran_ev | any_fran_team | is_club_tt

  as.logical(!fenced_out & admitted)
}


#' Frozen `<= 2024-12-31` Parameters for the T20 `A3_Hybrid` Match Odds Model
#'
#' Returns the exact double-precision parameters fit strictly on
#' `match_date <= 2024-12-31` in `14_locked_2025_2026_oneshot.R` (verified
#' one-shot on locked `2025-2026` Franchise T20 `n = 366`: `-19.3 bps` vs
#' Betfair Close, `+9.75%` / `+7.96%` ex-Best at `6%` AU `1/3` Kelly):
#' \itemize{
#'   \item `fl_club`, `fl_fm`, `fl_assoc`: Regime-specific antisymmetric L2
#'     logistic ridge coefficients (zero unadjusted phase-RAA features).
#'   \item `w2_seg`: 5-segment `(e_lin, e_xgb)` logit stacker weights fit on
#'     strictly causal `2016-2024` expanding-year OOF predictions.
#'   \item `f_pt_a2`: 5-feature antisymmetric post-toss ridge head
#'     (`chasing_side`, `chase_x_venue_eb`, `chase_x_ev45_chase`,
#'     `chase_night`, `chase_night_hum`) for `club` and `intl_fm`.
#'   \item `f_pt_a1`: 7-feature antisymmetric post-toss/T-20m head for the
#'     `intl_assoc` fallback arm.
#'   \item `w_bat8`, `w_bwl6`: Normalized Confirmed-XI ball-share weights for
#'     top-8 batters and top-6 bowlers.
#' }
#'
#' @return Named list of frozen `<= 2024-12-31` parameters and feature specs.
#' @export
get_t20_a3_hybrid_params <- function() {
  w_bat8 <- c(1.00, 1.00, 0.95, 0.90, 0.85, 0.75, 0.55, 0.35)
  w_bat8 <- w_bat8 / sum(w_bat8)
  w_bwl6 <- c(1.00, 1.00, 0.95, 0.90, 0.80, 0.40)
  w_bwl6 <- w_bwl6 / sum(w_bwl6)

  cols_club_pars <- c(
    "pr2_wbat8_diff", "pr2_wbwl6_diff", "pr2_bat11_diff", "pr2_bwl11_diff",
    "xi_stars_diff", "xi_front_bwl_diff", "pr2_cov_diff",
    "xi_turnover_diff", "b2b_diff",
    "dr_t", "dw_t", "kal_fast_eta", "form21_diff", "series14_h2h_diff",
    "bat_scoring_top5_diff", "team1_is_home"
  )
  cols_fm_pars <- c(
    "pr2_wbat8_diff", "pr2_wbwl6_diff", "pr2_bat11_diff", "pr2_bwl11_diff",
    "xi_stars_diff", "xi_front_bwl_diff", "pr2_cov_diff",
    "xi_turnover_diff", "b2b_diff",
    "dr_t", "dw_t", "elo_diff_result", "kal_eta", "form21_diff", "series14_h2h_diff",
    "team1_is_home"
  )
  cols_assoc_pars <- c(
    "elo_diff_result", "rt_eta", "dr_t", "dw_t", "kal_eta", "kal_burst_diff",
    "pr2_wbat8_diff", "pr2_wbwl6_diff", "pr2_cov_diff",
    "form_diff", "form21_diff", "series14_h2h_diff", "h2h_advantage",
    "team_runs_skill_diff", "team_wicket_skill_diff", "team1_is_home"
  )
  pt_cols_core <- c(
    "chasing_side", "chase_x_venue_eb", "chase_x_ev45_chase",
    "chase_night", "chase_night_hum"
  )
  pt_t20m_a1 <- c(
    "chasing_side", "chase_x_venue_eb", "chase_x_ev45_chase",
    "chase_night", "chase_night_hum", "xi_turnover_diff", "b2b_diff"
  )

  b_club <- c(
    pr2_wbat8_diff        =  0.118634665427021,
    pr2_wbwl6_diff        =  0.154743818205804,
    pr2_bat11_diff        =  0.000683690452981366,
    pr2_bwl11_diff        = -0.00767792900723043,
    xi_stars_diff         =  0.0122373978422621,
    xi_front_bwl_diff     = -0.00328436415398316,
    pr2_cov_diff          =  1.39425604007986,
    xi_turnover_diff      = -0.517903727071033,
    b2b_diff              = -0.0845627770954499,
    dr_t                  =  3.8741608200201,
    dw_t                  = -1.27789897624964,
    kal_fast_eta          =  0.0441173866895511,
    form21_diff           =  0.731569484714707,
    series14_h2h_diff     =  0.260117384169148,
    bat_scoring_top5_diff =  0.311333847075549,
    team1_is_home         =  0.0259978513586024
  )

  b_fm <- c(
    pr2_wbat8_diff    =  0.121884034012059,
    pr2_wbwl6_diff    =  0.0602286192371556,
    pr2_bat11_diff    =  0.01881411352443,
    pr2_bwl11_diff    =  0.00962726849221475,
    xi_stars_diff     =  0.0414748871443834,
    xi_front_bwl_diff = -0.0346803572176302,
    pr2_cov_diff      =  0.395691568434573,
    xi_turnover_diff  = -0.630175857993413,
    b2b_diff          =  0.013083698740356,
    dr_t              = -0.14735675098602,
    dw_t              =  0.371910537839929,
    elo_diff_result   =  0.00120483365808351,
    kal_eta           =  0.103926171431353,
    form21_diff       =  0.219741907316363,
    series14_h2h_diff = -0.0810039568044345,
    team1_is_home     =  0.135065115790756
  )

  b_assoc <- c(
    elo_diff_result        =  0.00237012474109801,
    rt_eta                 = -0.219220026083833,
    dr_t                   =  1.32372185218568,
    dw_t                   = -0.283179303132445,
    kal_eta                =  0.235061068873668,
    kal_burst_diff         = -0.171123316528277,
    pr2_wbat8_diff         =  0.231501420178083,
    pr2_wbwl6_diff         =  0.145136635399904,
    pr2_cov_diff           =  0.987113777231836,
    form_diff              = -0.271625863459427,
    form21_diff            =  1.20119901232759,
    series14_h2h_diff      = -0.531952849660076,
    h2h_advantage          =  0.640717092864381,
    team_runs_skill_diff   =  1.06253538463626,
    team_wicket_skill_diff =  1.43992111347174,
    team1_is_home          =  0.153378831246617
  )

  w2_seg <- list(
    M_intl_fm    = c(0.559998968992693, 0.372334013161748),
    M_club       = c(0.605407255057800, 0.488080554550191),
    M_intl_assoc = c(0.609678579577600, 0.536080754284403),
    F_club       = c(0.693091542859658, 0.630490762416797),
    F_intl       = c(0.788397124983424, 0.513336100170359)
  )

  b_pt_a2 <- c(
    chasing_side       =  0.157989293505903,
    chase_x_venue_eb   =  0.245590029617053,
    chase_x_ev45_chase =  0.106158521707414,
    chase_night        = -0.104925244651306,
    chase_night_hum    =  0.235076869090364
  )

  b_pt_a1 <- c(
    chasing_side       =  0.148432436018679,
    chase_x_venue_eb   =  0.263575350504267,
    chase_x_ev45_chase =  0.118331066891822,
    chase_night        = -0.0982316420972985,
    chase_night_hum    =  0.192215861924451,
    xi_turnover_diff   = -0.363959916582984,
    b2b_diff           = -0.105614375461754
  )

  list(
    version         = "a3_hybrid_clean_xi_post_toss_pre2025",
    engine          = "a3_hybrid_clean_xi_post_toss",
    fit_cutoff_date = as.Date("2024-12-31"),
    hum_center      = 72.0,
    hum_scale       = 10.0,
    w_bat8          = w_bat8,
    w_bwl6          = w_bwl6,
    cols_club_pars  = cols_club_pars,
    cols_fm_pars    = cols_fm_pars,
    cols_assoc_pars = cols_assoc_pars,
    pt_cols_core    = pt_cols_core,
    pt_t20m_a1      = pt_t20m_a1,
    fl_club         = list(b_raw = b_club,  cols = cols_club_pars),
    fl_fm           = list(b_raw = b_fm,    cols = cols_fm_pars),
    fl_assoc        = list(b_raw = b_assoc, cols = cols_assoc_pars),
    w2_seg          = w2_seg,
    f_pt_a2         = list(b_raw = b_pt_a2, cols = pt_cols_core),
    f_pt_a1         = list(b_raw = b_pt_a1, cols = pt_t20m_a1)
  )
}


#' Compute Strictly-Causal T20 Confirmed-XI `pr2` Differentials for A3_Hybrid
#'
#' Computes the exact Stage-2 ball-share-weighted and debutant-imputed
#' Confirmed-XI differential features consumed by `A3_Hybrid`:
#' `pr2_wbat8_diff`, `pr2_wbwl6_diff`, `pr2_bat11_diff`, `pr2_bwl11_diff`,
#' `xi_stars_diff`, `xi_front_bwl_diff`, `pr2_cov_diff`, and
#' `xi_turnover_diff`.
#'
#' Unrated debutants or fillers in either confirmed XI are imputed to the
#' strictly prior 25th-percentile replacement level (`q25_bat`, `q25_bwl`)
#' rather than skipped. Swapping `(xi_team1, expected_xi_team1)` with
#' `(xi_team2, expected_xi_team2)` negates every differential identically.
#'
#' @param xi_team1,xi_team2 Character vectors of confirmed Playing XI
#'   `player_id`s for Team 1 and Team 2.
#' @param pr2_ratings Data frame of strictly prior (`< match_date`) `pr2`
#'   player ratings containing `id_col`, `bat_col`, and `bowl_col` (and
#'   optionally `gender_col`).
#' @param gender Optional gender filter (`"male"` or `"female"`) applied when
#'   `gender_col` exists in `pr2_ratings` (default `"male"`).
#' @param expected_xi_team1,expected_xi_team2 Optional character vectors of
#'   each team's previous/expected XI `player_id`s for `xi_turnover_diff`.
#' @param id_col,bat_col,bowl_col,gender_col Column names in `pr2_ratings`
#'   (defaults `"player_id"`, `"bat_r"`, `"bwl_r"`, `"gender"`).
#' @param q25_bat,q25_bwl,q50_bwl,q65_bat,q65_bwl Optional explicit strictly
#'   prior population quantiles for debutant imputation and star/frontline
#'   thresholds. When `NULL`, computed from `pr2_ratings` (after optional
#'   `gender` filtering).
#' @return Named list of orientation-antisymmetric `A3_Hybrid` Confirmed-XI
#'   features (`pr2_wbat8_diff`, `pr2_wbwl6_diff`, `pr2_bat11_diff`,
#'   `pr2_bwl11_diff`, `xi_stars_diff`, `xi_front_bwl_diff`, `pr2_cov_diff`,
#'   `xi_turnover_diff`, `xi_confirmed`, `has_any_pr2`).
#' @export
compute_t20_confirmed_xi_features <- function(xi_team1,
                                              xi_team2,
                                              pr2_ratings,
                                              gender = "male",
                                              expected_xi_team1 = NULL,
                                              expected_xi_team2 = NULL,
                                              id_col = "player_id",
                                              bat_col = "bat_r",
                                              bowl_col = "bwl_r",
                                              gender_col = "gender",
                                              q25_bat = NULL,
                                              q25_bwl = NULL,
                                              q50_bwl = NULL,
                                              q65_bat = NULL,
                                              q65_bwl = NULL) {
  params <- get_t20_a3_hybrid_params()
  x1 <- unique(as.character(xi_team1[!is.na(xi_team1) & nzchar(as.character(xi_team1))]))
  x2 <- unique(as.character(xi_team2[!is.na(xi_team2) & nzchar(as.character(xi_team2))]))
  xi_conf <- length(x1) >= 11L && length(x2) >= 11L

  empty_out <- list(
    pr2_wbat8_diff    = NA_real_,
    pr2_wbwl6_diff    = NA_real_,
    pr2_bat11_diff    = NA_real_,
    pr2_bwl11_diff    = NA_real_,
    xi_stars_diff     = 0.0,
    xi_front_bwl_diff = 0.0,
    pr2_cov_diff      = 0.0,
    xi_turnover_diff  = 0.0,
    xi_confirmed      = xi_conf,
    has_any_pr2       = FALSE
  )

  if (length(x1) == 0L || length(x2) == 0L || is.null(pr2_ratings) || nrow(pr2_ratings) == 0L) {
    return(empty_out)
  }

  pr <- as.data.frame(pr2_ratings, stringsAsFactors = FALSE)
  if (!is.null(gender) && !is.na(gender) && gender_col %in% names(pr)) {
    g_sub <- pr[tolower(as.character(pr[[gender_col]])) == tolower(as.character(gender)), , drop = FALSE]
    if (nrow(g_sub) > 0L) pr <- g_sub
  }

  ids <- as.character(pr[[id_col]])
  bat_all <- if (bat_col %in% names(pr)) suppressWarnings(as.numeric(pr[[bat_col]])) else rep(NA_real_, nrow(pr))
  bwl_all <- if (bowl_col %in% names(pr)) suppressWarnings(as.numeric(pr[[bowl_col]])) else rep(NA_real_, nrow(pr))

  # Deduplicate by player_id cleanly (mean if duplicates exist)
  if (anyDuplicated(ids)) {
    pr_dt <- data.table::data.table(id = ids, b = bat_all, w = bwl_all)[,
      .(b = mean(b, na.rm = TRUE), w = mean(w, na.rm = TRUE)),
      by = id
    ]
    ids <- pr_dt$id
    bat_all <- ifelse(is.nan(pr_dt$b), NA_real_, pr_dt$b)
    bwl_all <- ifelse(is.nan(pr_dt$w), NA_real_, pr_dt$w)
  }

  bat_map <- stats::setNames(bat_all, ids)
  bwl_map <- stats::setNames(bwl_all, ids)

  safe_q <- function(vals, prob, override) {
    if (!is.null(override) && is.finite(override)) return(as.numeric(override))
    fv <- vals[is.finite(vals)]
    if (length(fv) == 0L) return(0.0)
    as.numeric(stats::quantile(fv, probs = prob, na.rm = TRUE, names = FALSE))
  }
  q25_b <- safe_q(bat_all, 0.25, q25_bat)
  q25_w <- safe_q(bwl_all, 0.25, q25_bwl)
  q50_w <- safe_q(bwl_all, 0.50, q50_bwl)
  q65_b <- safe_q(bat_all, 0.65, q65_bat)
  q65_w <- safe_q(bwl_all, 0.65, q65_bwl)

  w_topk <- function(x, w) {
    v <- sort(x[is.finite(x)], decreasing = TRUE)
    k <- min(length(v), length(w))
    if (k == 0L) return(NA_real_)
    sum(v[seq_len(k)] * w[seq_len(k)]) / sum(w[seq_len(k)])
  }

  score_side <- function(xi, exp_xi) {
    br <- unname(bat_map[xi])
    wr <- unname(bwl_map[xi])
    br[!is.finite(br)] <- NA_real_
    wr[!is.finite(wr)] <- NA_real_

    bat_imp <- ifelse(is.finite(br), br, q25_b)
    bwl_imp <- ifelse(is.finite(wr), wr, q25_w)
    is_r_b  <- is.finite(br)
    is_r_w  <- is.finite(wr)

    has_any <- any(is_r_b | is_r_w)
    turn <- NA_real_
    if (!is.null(exp_xi)) {
      ex <- unique(as.character(exp_xi[!is.na(exp_xi) & nzchar(as.character(exp_xi))]))
      if (length(ex) > 0L && length(xi) > 0L) {
        turn <- 1.0 - mean(xi %in% ex)
      }
    }

    list(
      wbat8       = w_topk(bat_imp, params$w_bat8),
      wbwl6       = w_topk(bwl_imp, params$w_bwl6),
      bat11       = if (any(is_r_b)) sum(br[is_r_b]) else NA_real_,
      bwl11       = if (any(is_r_w)) sum(wr[is_r_w]) else NA_real_,
      n_stars     = sum((is_r_b & br >= q65_b) + (is_r_w & wr >= q65_w)),
      n_front_bwl = sum(is_r_w & wr >= q50_w),
      cov         = mean(is_r_b | is_r_w),
      turnover    = turn,
      has_any     = has_any
    )
  }

  s1 <- score_side(x1, expected_xi_team1)
  s2 <- score_side(x2, expected_xi_team2)
  both_pr2 <- isTRUE(s1$has_any) && isTRUE(s2$has_any)

  turn_diff <- if (is.finite(s1$turnover) && is.finite(s2$turnover)) {
    s1$turnover - s2$turnover
  } else {
    0.0
  }

  list(
    pr2_wbat8_diff    = if (both_pr2) s1$wbat8 - s2$wbat8 else NA_real_,
    pr2_wbwl6_diff    = if (both_pr2) s1$wbwl6 - s2$wbwl6 else NA_real_,
    pr2_bat11_diff    = if (is.finite(s1$bat11) && is.finite(s2$bat11)) s1$bat11 - s2$bat11 else NA_real_,
    pr2_bwl11_diff    = if (is.finite(s1$bwl11) && is.finite(s2$bwl11)) s1$bwl11 - s2$bwl11 else NA_real_,
    xi_stars_diff     = as.numeric(s1$n_stars - s2$n_stars),
    xi_front_bwl_diff = as.numeric(s1$n_front_bwl - s2$n_front_bwl),
    pr2_cov_diff      = as.numeric(s1$cov - s2$cov),
    xi_turnover_diff  = as.numeric(turn_diff),
    xi_confirmed      = xi_conf,
    has_any_pr2       = both_pr2
  )
}


#' Fit T20 `A3_Hybrid` Clean Confirmed-XI + Post-Toss Match Odds Model
#'
#' Fits the complete locked-OOS `A3_Hybrid` 3-regime model strictly on
#' historical labelled T20 matches (`team1_wins` in `{0, 1}`), reproducing the
#' exact training pipeline in `14_locked_2025_2026_oneshot.R`:
#' \enumerate{
#'   \item Expanding-year strictly-causal OOF predictions across
#'     `min_oof_year .. max_train_year` to fit the 5-segment `(e_lin, e_xgb)`
#'     logit stacker (`w2_seg`) and the 5-feature antisymmetric post-toss ridge
#'     head (`f_pt_a2`).
#'   \item Full-train antisymmetric linear ridges (`fl_club`, `fl_fm`,
#'     `fl_assoc`) and multi-seed mirrored XGBoost ensembles (`fx_club`,
#'     `fx_intl`).
#'   \item Optional `A1` Associate fallback routing (`a1_model` + `f_pt_a1`).
#' }
#'
#' @param train_df Data frame or `data.table` of historical labelled T20
#'   matches containing `team1_wins` (`0`/`1`), `match_year` (or `match_date`),
#'   regime metadata (`is_club`, `is_female`, `t1_fm`, `t2_fm` or team/event
#'   columns), and Stage-2 Confirmed-XI + post-toss features.
#' @param a1_model Optional fitted `"cricket_t20_v15"` model (from
#'   [fit_cricket_t20_v15()]) used for `intl_assoc` regime routing. When `NULL`,
#'   `intl_assoc` falls back cleanly to `fl_assoc` + `fx_intl`.
#' @param a1_oof Optional `data.frame` with `match_id`, `match_year`, and
#'   `e_v15j_pre` for refitting the `A1` 7-feature post-toss head `f_pt_a1`.
#'   When `NULL`, retains the frozen `<= 2024-12-31` `f_pt_a1` coefficients.
#' @param seeds Integer vector of random seeds for multi-seed mirrored XGBoost
#'   (default `c(42L, 101L, 777L)`).
#' @param nthread Integer number of CPU threads for XGBoost (default `4L`).
#' @param min_oof_year First OOF calendar year for stacker and post-toss head
#'   fitting (default `2016L`).
#' @param max_train_year Optional strict upper calendar-year cutoff (e.g.
#'   `2024L` to match the `<= 2024-12-31` locked holdout split). Defaults to
#'   `NULL` (uses all years in `train_df`).
#' @param fit_xgb Logical. Whether to fit the mirrored XGBoost ensembles
#'   `fx_club` and `fx_intl` (default `TRUE`; set `FALSE` for linear-only
#'   testing or environments without `xgboost`).
#' @return An S3 object of class `"t20_a3_hybrid"`.
#' @export
fit_t20_franchise_post_toss_model <- function(train_df,
                                              a1_model = NULL,
                                              a1_oof = NULL,
                                              seeds = c(42L, 101L, 777L),
                                              nthread = 4L,
                                              min_oof_year = 2016L,
                                              max_train_year = NULL,
                                              fit_xgb = TRUE) {
  params <- get_t20_a3_hybrid_params()
  dt <- data.table::copy(data.table::as.data.table(train_df))
  if (!("team1_wins" %in% names(dt))) {
    stop("`train_df` must contain numeric binary target column `team1_wins`.", call. = FALSE)
  }
  dt[, team1_wins := as.numeric(team1_wins)]
  dt <- dt[is.finite(team1_wins) & team1_wins %in% c(0, 1)]
  if (nrow(dt) < 20L) {
    stop("Need at least 20 labelled T20 matches to fit t20_a3_hybrid.", call. = FALSE)
  }

  if (!("match_year" %in% names(dt))) {
    if ("match_date" %in% names(dt)) {
      dt[, match_year := as.integer(format(as.Date(match_date), "%Y"))]
    } else {
      dt[, match_year := 2024L]
    }
  } else {
    dt[, match_year := as.integer(match_year)]
  }
  if (!is.null(max_train_year)) {
    dt <- dt[match_year <= as.integer(max_train_year)]
  }
  if (!("match_id" %in% names(dt))) {
    dt[, match_id := as.character(seq_len(.N))]
  }

  dt <- .a3_derive_regime_cols(dt)
  dt <- .a3_ensure_post_toss_cols(dt)

  max_yr <- max(dt$match_year, na.rm = TRUE)
  use_xgb <- isTRUE(fit_xgb) && requireNamespace("xgboost", quietly = TRUE)

  cols_club  <- params$cols_club_pars
  cols_fm    <- params$cols_fm_pars
  cols_assoc <- params$cols_assoc_pars
  pt_core    <- params$pt_cols_core
  pt_a1      <- params$pt_t20m_a1
  ctx_club   <- c("is_female", "match_quality", "venue_run_skill")
  ctx_intl   <- c("is_female", "is_fm_pair", "match_quality", "venue_run_skill")
  anti_intl  <- union(cols_fm, cols_assoc)

  # 1. Strictly causal expanding-year OOF for w2_seg & f_pt_a2
  oof_years <- sort(unique(dt$match_year[dt$match_year >= as.integer(min_oof_year)]))
  oof_a2_list <- list()
  for (yr in oof_years) {
    tr_k <- dt[match_year < yr]
    va_k <- dt[match_year == yr]
    if (nrow(tr_k) < 40L || nrow(va_k) == 0L) next
    el <- numeric(nrow(va_k))
    ex <- numeric(nrow(va_k))
    sds <- if (yr >= 2020L) as.integer(seeds) else as.integer(seeds[1L])

    for (rg in c("club", "intl_fm", "intl_assoc")) {
      ib <- which(va_k$regime3 == rg)
      if (length(ib) == 0L) next
      tr_r <- tr_k[regime3 == rg]
      if (nrow(tr_r) < 10L) next

      if (rg == "club") {
        fl <- .a3_fit_anti_ridge(tr_r, cols_club, lam = 120.0, hl_yrs = 3.5, max_yr = yr - 1L)
        el[ib] <- .a3_pred_anti_ridge(fl, va_k[ib])
        if (use_xgb) {
          fx <- .a3_fit_mir_xgb(tr_r, cols_club, ctx_club, nrounds = 150L, max_depth = 3L,
                                lam = 20.0, mcw = 35, hl_yrs = 3.5, seeds = sds, nthread = nthread)
          ex[ib] <- .a3_pred_mir_xgb(fx, va_k[ib])
        }
      } else if (rg == "intl_fm") {
        fl <- .a3_fit_anti_ridge(tr_r, cols_fm, lam = 80.0, hl_yrs = 4.5, max_yr = yr - 1L)
        el[ib] <- .a3_pred_anti_ridge(fl, va_k[ib])
        if (use_xgb) {
          tr_i <- data.table::copy(tr_k[is_club <= 0.5])
          va_i <- data.table::copy(va_k[ib])
          tr_i[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
          va_i[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
          fx <- .a3_fit_mir_xgb(tr_i, anti_intl, ctx_intl, nrounds = 180L, max_depth = 3L,
                                lam = 15.0, mcw = 25, hl_yrs = 5.0, seeds = sds, nthread = nthread)
          ex[ib] <- .a3_pred_mir_xgb(fx, va_i)
        }
      } else {
        fl <- .a3_fit_anti_ridge(tr_r, cols_assoc, lam = 40.0, hl_yrs = 5.0, max_yr = yr - 1L)
        el[ib] <- .a3_pred_anti_ridge(fl, va_k[ib])
        if (use_xgb) {
          tr_i <- data.table::copy(tr_k[is_club <= 0.5])
          va_i <- data.table::copy(va_k[ib])
          tr_i[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
          va_i[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
          fx <- .a3_fit_mir_xgb(tr_i, anti_intl, ctx_intl, nrounds = 180L, max_depth = 3L,
                                lam = 15.0, mcw = 25, hl_yrs = 5.0, seeds = sds, nthread = nthread)
          ex[ib] <- .a3_pred_mir_xgb(fx, va_i)
        }
      }
    }
    oof_a2_list[[as.character(yr)]] <- data.table::data.table(
      match_id = va_k$match_id, match_year = yr, e_lin = el, e_xgb = ex
    )
  }

  # 2. Fit stacker w2_seg & post-toss head f_pt_a2 on OOF (fallback cleanly on small datasets)
  if (length(oof_a2_list) > 0L) {
    oof_a2 <- data.table::rbindlist(oof_a2_list)
    tr_oof_a2 <- merge(dt[match_year >= as.integer(min_oof_year)], oof_a2, by = c("match_id", "match_year"))
    if (use_xgb) {
      w2_seg <- .a3_fit_stack_seg(tr_oof_a2, c("e_lin", "e_xgb"), seg_col = "seg5",
                                  lam_prior = 40.0, prior_w = c(0.55, 0.45))
      e2_oof_tr <- .a3_pred_stack_seg(w2_seg, tr_oof_a2, c("e_lin", "e_xgb"), seg_col = "seg5")
    } else {
      w2_seg <- list(
        M_club = c(1.0, 0.0), F_club = c(1.0, 0.0),
        M_intl_fm = c(1.0, 0.0), M_intl_assoc = c(1.0, 0.0), F_intl = c(1.0, 0.0)
      )
      e2_oof_tr <- tr_oof_a2$e_lin
    }
    f_pt_a2 <- .a3_fit_anti_ridge(tr_oof_a2, pt_core, lam = 40.0, hl_yrs = 6.0,
                                  max_yr = max_yr, off_vec = e2_oof_tr)
    n_oof <- nrow(tr_oof_a2)
  } else {
    w2_seg <- if (use_xgb) {
      params$w2_seg
    } else {
      list(
        M_club = c(1.0, 0.0), F_club = c(1.0, 0.0),
        M_intl_fm = c(1.0, 0.0), M_intl_assoc = c(1.0, 0.0), F_intl = c(1.0, 0.0)
      )
    }
    f_pt_a2 <- .a3_fit_anti_ridge(dt, pt_core, lam = 40.0, hl_yrs = 6.0, max_yr = max_yr)
    n_oof <- 0L
  }

  # 3. Optional A1 post-toss head
  f_pt_a1 <- params$f_pt_a1
  if (!is.null(a1_oof) && all(c("match_id", "match_year", "e_v15j_pre") %in% names(a1_oof))) {
    tr_oof_a1 <- merge(dt[match_year >= as.integer(min_oof_year)],
                       data.table::as.data.table(a1_oof),
                       by = c("match_id", "match_year"))
    if (nrow(tr_oof_a1) >= 40L) {
      f_pt_a1 <- .a3_fit_anti_ridge(tr_oof_a1, pt_a1, lam = 60.0, hl_yrs = 6.0,
                                    max_yr = max_yr, off_vec = tr_oof_a1$e_v15j_pre)
    }
  }

  # 4. Fit full base learners across all training rows
  fl_club  <- .a3_fit_anti_ridge(dt[regime3 == "club"],       cols_club,  lam = 120.0, hl_yrs = 3.5, max_yr = max_yr)
  fl_fm    <- .a3_fit_anti_ridge(dt[regime3 == "intl_fm"],    cols_fm,    lam = 80.0,  hl_yrs = 4.5, max_yr = max_yr)
  fl_assoc <- .a3_fit_anti_ridge(dt[regime3 == "intl_assoc"], cols_assoc, lam = 40.0,  hl_yrs = 5.0, max_yr = max_yr)

  fx_club <- NULL
  fx_intl <- NULL
  if (use_xgb) {
    dt_club <- dt[regime3 == "club"]
    if (nrow(dt_club) >= 20L) {
      fx_club <- .a3_fit_mir_xgb(dt_club, cols_club, ctx_club, nrounds = 150L, max_depth = 3L,
                                 lam = 20.0, mcw = 35, hl_yrs = 3.5, seeds = seeds, nthread = nthread)
    }
    dt_intl <- data.table::copy(dt[is_club <= 0.5])
    if (nrow(dt_intl) >= 20L) {
      dt_intl[, is_fm_pair := as.numeric(t1_fm & t2_fm)]
      fx_intl <- .a3_fit_mir_xgb(dt_intl, anti_intl, ctx_intl, nrounds = 180L, max_depth = 3L,
                                 lam = 15.0, mcw = 25, hl_yrs = 5.0, seeds = seeds, nthread = nthread)
    }
  }

  structure(
    list(
      version        = "a3_hybrid_clean_xi_post_toss",
      engine         = "a3_hybrid_clean_xi_post_toss",
      fl_club        = fl_club,
      fl_fm          = fl_fm,
      fl_assoc       = fl_assoc,
      fx_club        = fx_club,
      fx_intl        = fx_intl,
      w2_seg         = w2_seg,
      f_pt_a2        = f_pt_a2,
      f_pt_a1        = f_pt_a1,
      a1_model       = a1_model,
      max_train_year = as.integer(max_yr),
      n_train        = nrow(dt),
      n_oof          = as.integer(n_oof),
      has_xgb        = !is.null(fx_club) || !is.null(fx_intl),
      serialized     = FALSE
    ),
    class = "t20_a3_hybrid"
  )
}


#' Serialize T20 `A3_Hybrid` Model for Persistent RDS Storage
#'
#' Converts embedded `xgb.Booster` external pointers to portable UBJ raw byte
#' vectors so a fitted `"t20_a3_hybrid"` object survives `saveRDS()` /
#' `readRDS()` across R sessions.
#'
#' @param object A fitted `"t20_a3_hybrid"` object from
#'   [fit_t20_franchise_post_toss_model()].
#' @return A `"t20_a3_hybrid"` object safe to save with `saveRDS()`.
#' @export
serialize_t20_a3_hybrid <- function(object) {
  if (!inherits(object, "t20_a3_hybrid")) {
    stop("`object` must be of class 't20_a3_hybrid'.", call. = FALSE)
  }
  out <- object
  if (!is.null(out$fx_club) && !is.null(out$fx_club$mods)) {
    out$fx_club$mods <- .serialize_xgb_list(out$fx_club$mods)
  }
  if (!is.null(out$fx_intl) && !is.null(out$fx_intl$mods)) {
    out$fx_intl$mods <- .serialize_xgb_list(out$fx_intl$mods)
  }
  if (!is.null(out$a1_model) && inherits(out$a1_model, "cricket_t20_v15")) {
    out$a1_model <- serialize_cricket_t20_v15(out$a1_model)
  }
  out$serialized <- TRUE
  out
}


#' Save a Fitted T20 `A3_Hybrid` Model to Disk
#'
#' Serializes all embedded XGBoost boosters via [serialize_t20_a3_hybrid()] and
#' writes the model object to `path` via `saveRDS()`.
#'
#' @param object A fitted `"t20_a3_hybrid"` object.
#' @param path Destination `.rds` file path.
#' @return Invisibly returns `path`.
#' @export
save_t20_a3_hybrid <- function(object, path) {
  ser <- serialize_t20_a3_hybrid(object)
  saveRDS(ser, path)
  invisible(path)
}


#' Load a Saved T20 `A3_Hybrid` Model from Disk
#'
#' Reads a persisted `"t20_a3_hybrid"` `.rds` file and restores embedded
#' `xgb.Booster` handles via `xgboost::xgb.load.raw()`.
#'
#' @param path Path to a `.rds` file written by [save_t20_a3_hybrid()].
#' @return A ready-to-predict `"t20_a3_hybrid"` object.
#' @export
load_t20_a3_hybrid <- function(path) {
  if (!file.exists(path)) {
    stop(sprintf("T20 A3_Hybrid model file not found: %s", path), call. = FALSE)
  }
  obj <- readRDS(path)
  if (!inherits(obj, "t20_a3_hybrid")) {
    stop("Loaded RDS object is not of class 't20_a3_hybrid'.", call. = FALSE)
  }
  if (!is.null(obj$fx_club) && !is.null(obj$fx_club$mods)) {
    obj$fx_club$mods <- .unserialize_xgb_list(obj$fx_club$mods)
  }
  if (!is.null(obj$fx_intl) && !is.null(obj$fx_intl$mods)) {
    obj$fx_intl$mods <- .unserialize_xgb_list(obj$fx_intl$mods)
  }
  if (!is.null(obj$a1_model) && inherits(obj$a1_model, "cricket_t20_v15")) {
    obj$a1_model$xgb_models      <- .unserialize_xgb_list(obj$a1_model$xgb_models)
    obj$a1_model$xgb_intl_models <- .unserialize_xgb_list(obj$a1_model$xgb_intl_models)
    obj$a1_model$xgb_club_models <- .unserialize_xgb_list(obj$a1_model$xgb_club_models)
    obj$a1_model$serialized      <- FALSE
  }
  obj$serialized <- FALSE
  obj
}


#' Predict T20 Match Odds with the `A3_Hybrid` Clean Confirmed-XI + Post-Toss Model
#'
#' Scores one or more T20 matches using the exact locked-OOS `A3_Hybrid`
#' architecture (strictly orientation-antisymmetric: `P(A, B) + P(B, A) == 1.0`
#' to `< 1e-12`, exact `0.0` post-toss shift when toss is `NA`).
#'
#' Supports three operating modes (`mode = "auto"` selects automatically):
#' \enumerate{
#'   \item **`"full_model"`**: Uses a fitted `"t20_a3_hybrid"` object from
#'     [fit_t20_franchise_post_toss_model()] / [load_t20_a3_hybrid()],
#'     routing `club` and `intl_fm` through `A2` (`[fl + fx]` stacked via
#'     `w2_seg` + `f_pt_a2`) and `intl_assoc` through `A1` (if `a1_model` is
#'     attached) or `fl_assoc`/`fx_intl` + `f_pt_a1`.
#'   \item **`"post_toss_head"`**: Applies the frozen `<= 2024-12-31`
#'     `A3_Hybrid` post-toss head (`f_pt_a2` for `club`/`intl_fm`, `f_pt_a1`
#'     for `intl_assoc`) directly on top of a caller-supplied pre-toss win
#'     probability `pre_toss_p1` (or `newdata$p_team1_pre`).
#'   \item **`"linear_plus_pt"`**: Scores the frozen `<= 2024-12-31` clean
#'     Confirmed-XI antisymmetric linear ridge (`fl_club` / `fl_fm` /
#'     `fl_assoc`) plus the exact `A3_Hybrid` post-toss head (`f_pt_a2` /
#'     `f_pt_a1`) with zero external model file dependencies.
#' }
#'
#' @param newdata Data frame or `data.table` of T20 matches to score. Accepts
#'   either pre-computed antisymmetric post-toss columns (`chasing_side`,
#'   `chase_x_venue_eb`, `chase_x_ev45_chase`, `chase_night`,
#'   `chase_night_hum`) or raw live inputs (`toss_winner`, `toss_decision`,
#'   `venue_chase_eb` or `venue_chase_rate` + `venue_matches`,
#'   `ev45_chase_eb`, `is_night` / `is_night_clean`, `humidity_mean`).
#' @param model Optional fitted `"t20_a3_hybrid"` model object. When `NULL`,
#'   uses the frozen `<= 2024-12-31` parameters from
#'   [get_t20_a3_hybrid_params()].
#' @param pre_toss_p1 Optional numeric vector of pre-toss Team 1 win
#'   probabilities in `(0, 1)` (used in `"post_toss_head"` mode or `"auto"`
#'   when `model` is `NULL`).
#' @param mode Operating mode: `"auto"` (default), `"full_model"`,
#'   `"linear_plus_pt"`, or `"post_toss_head"`.
#' @return A `data.table` with columns `match_id`, `pred_win`,
#'   `pred_win_pre_toss`, `eta_pre_toss`, `pt_logit_shift`, `eta_post_toss`,
#'   `fair_odds_1`, `fair_odds_2`, `regime3`, `seg5`, `is_franchise_t20`, and
#'   `t20_model_engine`.
#' @export
predict_t20_post_toss_xi_match_odds <- function(newdata,
                                                model = NULL,
                                                pre_toss_p1 = NULL,
                                                mode = c("auto", "full_model", "linear_plus_pt", "post_toss_head")) {
  mode <- match.arg(mode)
  te <- data.table::copy(data.table::as.data.table(newdata))
  n <- nrow(te)

  if (n == 0L) {
    return(data.table::data.table(
      match_id          = character(0L),
      pred_win          = numeric(0L),
      pred_win_pre_toss = numeric(0L),
      eta_pre_toss      = numeric(0L),
      pt_logit_shift    = numeric(0L),
      eta_post_toss     = numeric(0L),
      fair_odds_1       = numeric(0L),
      fair_odds_2       = numeric(0L),
      regime3           = character(0L),
      seg5              = character(0L),
      is_franchise_t20  = logical(0L),
      t20_model_engine  = character(0L)
    ))
  }

  params <- get_t20_a3_hybrid_params()
  if (!is.null(model) && !inherits(model, "t20_a3_hybrid")) {
    stop("`model` must be NULL or of class 't20_a3_hybrid'.", call. = FALSE)
  }

  te <- .a3_derive_regime_cols(te)
  te <- .a3_ensure_post_toss_cols(te)

  # Resolve operating mode
  eff_mode <- mode
  if (identical(eff_mode, "auto")) {
    if (!is.null(model)) {
      eff_mode <- "full_model"
    } else if (!is.null(pre_toss_p1) || ("p_team1_pre" %in% names(te) && any(is.finite(as.numeric(te$p_team1_pre))))) {
      eff_mode <- "post_toss_head"
    } else {
      eff_mode <- "linear_plus_pt"
    }
  }

  # Resolve model components (fitted model vs frozen <= 2024-12-31 params)
  fl_club  <- if (!is.null(model)) model$fl_club  else params$fl_club
  fl_fm    <- if (!is.null(model)) model$fl_fm    else params$fl_fm
  fl_assoc <- if (!is.null(model)) model$fl_assoc else params$fl_assoc
  fx_club  <- if (!is.null(model)) model$fx_club  else NULL
  fx_intl  <- if (!is.null(model)) model$fx_intl  else NULL
  w2_seg   <- if (!is.null(model)) model$w2_seg   else params$w2_seg
  f_pt_a2  <- if (!is.null(model)) model$f_pt_a2  else params$f_pt_a2
  f_pt_a1  <- if (!is.null(model)) model$f_pt_a1  else params$f_pt_a1
  a1_mod   <- if (!is.null(model)) model$a1_model else NULL

  ic  <- which(te$regime3 == "club")
  ifm <- which(te$regime3 == "intl_fm")
  ias <- which(te$regime3 == "intl_assoc")

  eta_pre  <- numeric(n)
  pt_shift <- numeric(n)

  if (identical(eff_mode, "post_toss_head")) {
    p0_vec <- if (!is.null(pre_toss_p1)) {
      rep_len(as.numeric(pre_toss_p1), n)
    } else if ("p_team1_pre" %in% names(te)) {
      as.numeric(te$p_team1_pre)
    } else {
      rep(0.50, n)
    }
    p0_vec[!is.finite(p0_vec)] <- 0.50
    eta_pre <- .a3_lgt(p0_vec)

    use_a2 <- te$regime3 %in% c("club", "intl_fm")
    if (any(use_a2))  pt_shift[use_a2]  <- .a3_pred_anti_ridge(f_pt_a2, te[use_a2])
    if (any(!use_a2)) pt_shift[!use_a2] <- .a3_pred_anti_ridge(f_pt_a1, te[!use_a2])
  } else {
    el <- numeric(n)
    ex <- numeric(n)
    use_xgb_now <- identical(eff_mode, "full_model") && (!is.null(fx_club) || !is.null(fx_intl))

    if (length(ic) > 0L) {
      el[ic] <- .a3_pred_anti_ridge(fl_club, te[ic])
      if (use_xgb_now && !is.null(fx_club)) {
        ex[ic] <- .a3_pred_mir_xgb(fx_club, te[ic])
      }
    }
    if (length(ifm) > 0L) {
      el[ifm] <- .a3_pred_anti_ridge(fl_fm, te[ifm])
      if (use_xgb_now && !is.null(fx_intl)) {
        tmp <- data.table::copy(te[ifm])
        tmp[, is_fm_pair := 1.0]
        ex[ifm] <- .a3_pred_mir_xgb(fx_intl, tmp)
      }
    }
    if (length(ias) > 0L) {
      el[ias] <- .a3_pred_anti_ridge(fl_assoc, te[ias])
      if (use_xgb_now && !is.null(fx_intl)) {
        tmp <- data.table::copy(te[ias])
        tmp[, is_fm_pair := 0.0]
        ex[ias] <- .a3_pred_mir_xgb(fx_intl, tmp)
      }
    }

    if (use_xgb_now) {
      tmp_s <- data.table::data.table(seg5 = te$seg5, e_lin = el, e_xgb = ex)
      eta_a2_pre <- .a3_pred_stack_seg(w2_seg, tmp_s, c("e_lin", "e_xgb"), seg_col = "seg5")
    } else {
      eta_a2_pre <- el
    }

    eta_pre <- eta_a2_pre
    if (length(ias) > 0L && !is.null(a1_mod) && inherits(a1_mod, "cricket_t20_v15")) {
      pr_a1 <- predict_cricket_t20_v15(a1_mod, te[ias])
      eta_pre[ias] <- as.numeric(pr_a1$eta_pre_toss)
    }

    use_a2 <- te$regime3 %in% c("club", "intl_fm")
    if (any(use_a2))  pt_shift[use_a2]  <- .a3_pred_anti_ridge(f_pt_a2, te[use_a2])
    if (any(!use_a2)) pt_shift[!use_a2] <- .a3_pred_anti_ridge(f_pt_a1, te[!use_a2])
  }

  # Zero shift safety check whenever toss is unknown for A2 rows
  # (A1 keeps T-20m xi_turnover_diff & b2b_diff even pre-toss, matching 14_locked_2025_2026_oneshot.R)
  pt_shift[(te$regime3 %in% c("club", "intl_fm")) & !te$has_toss] <- 0.0

  eta_post <- eta_pre + pt_shift
  p_pre    <- .a3_clip_p(stats::plogis(eta_pre))
  p_post   <- .a3_clip_p(stats::plogis(eta_post))

  is_fran <- if (any(c("event_name", "team1", "team2", "team_type", "match_type") %in% names(te))) {
    is_franchise_t20_match(
      event_name = if ("event_name" %in% names(te)) te$event_name else NULL,
      team1      = if ("team1" %in% names(te)) te$team1 else if ("t1_m" %in% names(te)) te$t1_m else NULL,
      team2      = if ("team2" %in% names(te)) te$team2 else if ("t2_m" %in% names(te)) te$t2_m else NULL,
      team_type  = if ("team_type" %in% names(te)) te$team_type else ifelse(te$is_club > 0.5, "club", "international"),
      match_type = if ("match_type" %in% names(te)) te$match_type else rep("T20", n),
      gender     = if ("gender" %in% names(te)) te$gender else ifelse(te$is_female > 0.5, "female", "male")
    )
  } else {
    te$regime3 == "club"
  }

  engine_v <- ifelse(
    te$regime3 %in% c("club", "intl_fm"),
    "a3_hybrid_clean_xi_post_toss",
    "a3_hybrid_a1_assoc_fallback"
  )

  m_ids <- if ("match_id" %in% names(te)) as.character(te$match_id) else as.character(seq_len(n))

  data.table::data.table(
    match_id          = m_ids,
    pred_win          = p_post,
    pred_win_pre_toss = p_pre,
    eta_pre_toss      = as.numeric(eta_pre),
    pt_logit_shift    = as.numeric(pt_shift),
    eta_post_toss     = as.numeric(eta_post),
    fair_odds_1       = 1.0 / p_post,
    fair_odds_2       = 1.0 / (1.0 - p_post),
    regime3           = as.character(te$regime3),
    seg5              = as.character(te$seg5),
    is_franchise_t20  = as.logical(is_fran),
    t20_model_engine  = as.character(engine_v)
  )
}
