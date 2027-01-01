#' Cricket ODI Multi-Pool Zero-Sum Elo (`ZS2`) + `A1_LinPhys_PT` Post-Toss Model
#'
#' Production implementation of EB5 **`A1_LinPhys_PT`** for Cricket ODI / List A
#' `MATCH_ODDS` (trained strictly on `match_date <= 2024-12-31`, verified
#' one-shot on locked `2025-2026` ODI holdout `n = 682` with exact double-precision
#' parity and `< 1e-12` Team 1 <-> Team 2 swap symmetry).
#'
#' Core components:
#' \enumerate{
#'   \item **Strict Pool Classifier ([classify_odi_pool()])**: Separates
#'     Men's Full Member ODIs (`"M_intl_FM"`), Women's International ODIs
#'     (`"F_intl"`), Men's Associate / FM-vs-Associate ODIs (`"M_intl_Assoc"`),
#'     and Domestic List A / Club matches (`"club"`), strictly fencing
#'     `"M_intl_FM"` from Associates and Domestic List A.
#'   \item **Multi-Pool Zero-Sum ODI Elo ([compute_odi_zero_sum_elo()])**:
#'     Strictly causal date-batched (`< match_date`) zero-sum Elo (`ZS2`) across
#'     four isolated pools (`M_intl`, `F_intl`, `M_club`, `F_club`), fixing both
#'     the legacy `3,135` Men's Elo inflation bug and the `F_intl` compression bug.
#'   \item **Frozen `<= 2024-12-31` `A1_LinPhys_PT` Engine
#'     ([get_odi_a1_linphys_params()], [predict_odi_a1_post_toss()])**:
#'     Pool-blended antisymmetric L2 logistic ridge combining `ZS2` Elo,
#'     Ridge Bradley-Terry, Adaptive Kalman, Joint Bat/Bowl Poisson Ridge
#'     (`dr_t`, `dw_t`), Confirmed-XI ball-share `pr2` differentials, XI turnover,
#'     back-to-back fatigue, 21-day form, and 14-day series H2H, plus the
#'     stabilized 4-feature ODI Post-Toss head (`chasing_side`,
#'     `chase_x_venue_eb`, `chase_night`, `chase_x_dew_belt`, clamped to
#'     `|shift| <= 0.45`, exact `0.0` when `has_toss == FALSE`).
#'   \item **Orientation Guard ([verify_odi_team_orientation()])**:
#'     Detects and flips swapped `team1 <-> team2` feature rows against
#'     canonical `cricsheet.matches` (fixing the `21-30%` historical swap bug).
#' }
#'
#' @name odi-a1-post-toss
NULL

utils::globalVariables(c(
  "odi_pool", "elo_pool", "zs2_e1", "zs2_e2", "zs2_ed", "zs2_g1", "zs2_g2",
  "zs2_ed_shr", "zs2_match_q"
))

# Internal: 10 pre-2017 ICC Full Members (lowercase canonical names)
.ODI_FM10 <- c(
  "australia", "england", "india", "new zealand", "pakistan",
  "south africa", "sri lanka", "west indies", "bangladesh", "zimbabwe"
)

# Internal: Domestic List A / club competition regex
.ODI_CLUB_EVENT_REGEX <- paste(c(
  "One-Day Cup", "One Day Cup", "Marsh Cup", "Ford Trophy", "Vijay Hazare",
  "Deodhar Trophy", "Rachael Heyhoe Flint", "Heyhoe Flint", "Super50",
  "Regional Super50", "Pro50", "Momentum One Day", "CSA One-Day",
  "CSA Provincial One-Day", "Metro Bank One Day", "Royal London One-Day",
  "Hallyburton Johnstone", "Women's National Cricket League", "\\bWNCL\\b",
  "Dhaka Premier", "National One-Day", "Pakistan Cup", "President's Cup",
  "List A", "County", "Inter-Provincial Cup", "Logan Cup",
  "Sheffield Shield", "Ranji Trophy", "Duleep Trophy", "Irani Cup"
), collapse = "|")

# Internal: Youth / reserve / A-team / development patterns (never senior Full Member ODI)
.ODI_YOUTH_DEV_REGEX <- paste(c(
  "Under-19", "\\bU19\\b", "\\bU-19\\b", "\\bYouth\\b", "\\bEmerging\\b",
  "\\bAcademy\\b", "\\bDevelopment\\b", "Board President", "Chairman's",
  "Governor's", "\\bLions\\b", "\\bShaheens\\b", "\\bWolves\\b",
  "\\s+A$", "\\s+B$", "\\s+XI$"
), collapse = "|")

# Internal: Associate ODI event patterns (when team names are absent)
.ODI_ASSOC_EVENT_REGEX <- paste(c(
  "Cricket World Cup League 2", "CWC League 2", "World Cup League 2",
  "CWC Challenge", "Challenge League", "World Cricket League",
  "Qualifier Play-off", "Sub Regional", "Regional Final"
), collapse = "|")

.odi_clip_p <- function(p) {
  pmin(1.0 - 1e-6, pmax(1.0e-6, as.numeric(p)))
}

.odi_lgt <- function(p) {
  stats::qlogis(.odi_clip_p(p))
}

.odi_norm_base <- function(x) {
  s <- as.character(x)
  s[is.na(s)] <- ""
  s <- canonicalize_cricket_country(normalize_cricket_team_alias(s))
  s <- tolower(trimws(as.character(s)))
  s <- trimws(gsub("\\s+(women|woman|men|w)$", "", s, ignore.case = TRUE))
  s <- trimws(gsub("\\s*\\((women|w|men|m)\\)$", "", s, ignore.case = TRUE))
  s
}

.odi_is_fm_vec <- function(team_vec, match_date = NULL) {
  n <- length(team_vec)
  if (n == 0L) return(logical(0L))
  raw_s <- trimws(as.character(team_vec))
  raw_s[is.na(raw_s)] <- ""
  is_youth <- nzchar(raw_s) & grepl(.ODI_YOUTH_DEV_REGEX, raw_s, ignore.case = TRUE)
  base <- .odi_norm_base(raw_s)
  if (is.null(match_date)) {
    is_fm <- base %in% c(.ODI_FM10, "ireland", "afghanistan")
  } else {
    md <- rep_len(as.Date(match_date), n)
    is_fm <- (base %in% .ODI_FM10) |
      ((base %in% c("ireland", "afghanistan")) & (is.na(md) | md >= as.Date("2017-06-22")))
  }
  is_fm & !is_youth
}

.odi_pred_anti_ridge <- function(fit, dt_te, max_abs = 20.0) {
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
  eta <- as.numeric(X %*% unname(fit$b_raw[cols]))
  pmin(max_abs, pmax(-max_abs, eta))
}


#' Classify Cricket ODI / List A Matches into One of Four Competition Pools
#'
#' Vectorized classifier mapping ODI / List A matches into the four EB5 ODI
#' regimes used by [compute_odi_zero_sum_elo()] and [predict_odi_a1_post_toss()]:
#' \itemize{
#'   \item **`"M_intl_FM"`**: Men's Full Member vs Full Member ODIs (strictly
#'     fenced from Associates, Women's ODIs, youth/A-team games, and Domestic
#'     List A).
#'   \item **`"F_intl"`**: Women's International ODIs (Full Member & Associate).
#'   \item **`"M_intl_Assoc"`**: Men's Associate ODIs and Full Member vs
#'     Associate ODIs (e.g. CWC League 2, Qualifiers, bilateral Associate ODIs).
#'   \item **`"club"`**: Domestic List A / club 50-over competitions (both Men's
#'     and Women's, e.g. Australian One-Day Cup / Marsh Cup, Ford Trophy,
#'     Vijay Hazare Trophy, Rachael Heyhoe Flint Trophy, Metro Bank One-Day
#'     Cup, Super50, Pro50) and youth/A-team fixtures.
#' }
#'
#' @param event_name Optional character vector of competition/tournament names.
#' @param team1 Optional character vector of Team 1 names.
#' @param team2 Optional character vector of Team 2 names.
#' @param team_type Optional character vector of database `team_type` values
#'   (`"international"`, `"club"`, `"franchise"`, `"domestic"`).
#' @param gender Optional character vector (`"male"`, `"female"`).
#' @param match_date Optional `Date` (or coercible) vector for date-aware ICC
#'   Full Member promotion of Ireland and Afghanistan (`>= 2017-06-22`). When
#'   `NULL` (default), all 12 current ICC Full Members are treated as Full
#'   Members.
#' @return Character vector with elements in
#'   `c("M_intl_FM", "F_intl", "M_intl_Assoc", "club")`.
#' @export
classify_odi_pool <- function(event_name = NULL,
                              team1 = NULL,
                              team2 = NULL,
                              team_type = NULL,
                              gender = NULL,
                              match_date = NULL) {
  lens <- c(
    length(event_name), length(team1), length(team2),
    length(team_type), length(gender), length(match_date)
  )
  n <- max(c(0L, lens))
  if (n == 0L) return(character(0L))

  rec_chr <- function(x) {
    if (is.null(x) || length(x) == 0L) return(rep(NA_character_, n))
    rep_len(as.character(x), n)
  }

  ev <- trimws(rec_chr(event_name)); ev[is.na(ev)] <- ""
  t1 <- trimws(rec_chr(team1));      t1[is.na(t1)] <- ""
  t2 <- trimws(rec_chr(team2));      t2[is.na(t2)] <- ""
  tt <- tolower(trimws(rec_chr(team_type))); tt[is.na(tt)] <- ""
  gn <- tolower(trimws(rec_chr(gender)));    gn[is.na(gn)] <- ""

  # 1. Gender detection (explicit gender takes precedence, else team/event cues)
  blob <- paste(ev, t1, t2)
  inferred_female <- grepl("\\b(women|woman|womens|ladies|wodi|wncl|heyhoe flint|hallyburton johnstone)\\b|\\(w\\)",
                           blob, ignore.case = TRUE)
  is_female <- ifelse(
    nzchar(gn),
    gn %in% c("female", "women", "woman", "f"),
    inferred_female
  )

  # 2. Youth / reserve / A-team detection (strictly excluded from M_intl_FM;
  #    preserve official international composite ODI sides ICC World XI / Asia XI / Africa XI)
  intl_xi_sides <- c("icc world xi", "asia xi", "africa xi")
  is_youth_t1 <- nzchar(t1) & grepl(.ODI_YOUTH_DEV_REGEX, t1, ignore.case = TRUE) & !(tolower(t1) %in% intl_xi_sides)
  is_youth_t2 <- nzchar(t2) & grepl(.ODI_YOUTH_DEV_REGEX, t2, ignore.case = TRUE) & !(tolower(t2) %in% intl_xi_sides)
  is_youth <- (nzchar(ev) & grepl(.ODI_YOUTH_DEV_REGEX, ev, ignore.case = TRUE)) | is_youth_t1 | is_youth_t2

  # 3. International team & Full Member detection
  intl_set <- tolower(canonicalize_cricket_country(.V3_INTERNATIONAL_TEAMS))
  b1 <- .odi_norm_base(t1)
  b2 <- .odi_norm_base(t2)
  t1_intl <- nzchar(b1) & (b1 %in% intl_set) & !is_youth_t1
  t2_intl <- nzchar(b2) & (b2 %in% intl_set) & !is_youth_t2
  both_teams_given <- nzchar(t1) & nzchar(t2)
  both_intl_teams  <- t1_intl & t2_intl

  t1_fm <- .odi_is_fm_vec(t1, match_date = match_date)
  t2_fm <- .odi_is_fm_vec(t2, match_date = match_date)

  # 4. Club / Domestic List A detection
  is_club_tt <- tt %in% c("club", "franchise", "domestic")
  is_intl_tt <- tt == "international"
  is_club_ev <- nzchar(ev) & grepl(.ODI_CLUB_EVENT_REGEX, ev, ignore.case = TRUE)
  is_fran_team <- (nzchar(t1) & grepl(.V3_FRANCHISE_TEAM_REGEX, t1, ignore.case = TRUE)) |
    (nzchar(t2) & grepl(.V3_FRANCHISE_TEAM_REGEX, t2, ignore.case = TRUE))
  non_intl_pair <- both_teams_given & (!t1_intl) & (!t2_intl)

  is_club <- is_club_tt |
    is_youth |
    (!is_intl_tt & (is_club_ev | is_fran_team | (non_intl_pair & !both_intl_teams)))

  # 5. Final 4-way pool assignment (exact match to 04_build_odi_master.R odi_regime)
  # Conservative fence: unknown teams never silently become M_intl_FM
  is_assoc_ev <- nzchar(ev) & grepl(.ODI_ASSOC_EVENT_REGEX, ev, ignore.case = TRUE)
  pool <- ifelse(
    is_club, "club",
    ifelse(
      is_female, "F_intl",
      ifelse(t1_fm & t2_fm & !is_assoc_ev, "M_intl_FM", "M_intl_Assoc")
    )
  )
  as.character(pool)
}


#' Compute Strictly-Causal Multi-Pool Zero-Sum ODI Elo Ratings (`ZS2`)
#'
#' Computes date-batched (`< match_date`) exact zero-sum Elo ratings across four
#' isolated ODI / List A pools (`M_intl`, `F_intl`, `M_club`, `F_club`), using
#' the frozen EB5 hyperparameters validated on `<= 2024-12-31` Tune and locked
#' `2025-2026` holdout:
#' \itemize{
#'   \item **`M_intl`**: `K = 36`, `reg_rate = 0.05`, `fm_start = 1750`,
#'     `assoc_start = 1250`, `home_adv = 40`, `use_mov = TRUE`.
#'   \item **`F_intl`**: `K = 60`, `reg_rate = 0.03`, `fm_start = 1650`,
#'     `assoc_start = 1150`, `home_adv = 30`, `use_mov = FALSE`.
#'   \item **`M_club` / `F_club`**: `K = 24`, `reg_rate = 0.25`,
#'     `start = 1500`, `home_adv = 25` (`M_club`) / `20` (`F_club`),
#'     `use_mov = FALSE`.
#' }
#'
#' Fixes both the legacy `3,135` Men's Elo inflation bug (asymmetric K + global
#' mean re-centering over inactive micro-Associates) and the `F_intl` Elo
#' compression bug. Within each pool, every match update is strictly zero-sum
#' (`delta_team1 + delta_team2 == 0`), same-day matches read identical pre-day
#' ratings (`< match_date`), and ratings regress continuously toward each team's
#' date-aware tier prior during inactivity.
#'
#' @param matches_dt Data frame or `data.table` of ODI / List A matches
#'   containing `match_date` and team columns (`t1_m`/`t2_m` or `team1`/`team2`).
#'   Optional columns: `match_id`, `team1_wins` (or `outcome_winner`),
#'   `is_club` / `team_type`, `is_female` / `gender`, `event_name`,
#'   `home_side` / `team1_is_home`, `actual_margin` (or `outcome_by_runs` /
#'   `outcome_by_wickets`), `t1_can`, `t2_can`, `t1_fm`, `t2_fm`.
#' @param K_m_intl,reg_rate_m_intl,fm_start_m_intl,assoc_start_m_intl,home_adv_m_intl,use_mov_m_intl
#'   Frozen `ZS2` parameters for Men's International ODI (`M_intl`).
#' @param K_f_intl,reg_rate_f_intl,fm_start_f_intl,assoc_start_f_intl,home_adv_f_intl,use_mov_f_intl
#'   Frozen `ZS2` parameters for Women's International ODI (`F_intl`).
#' @param K_club,reg_rate_club,start_club,home_adv_m_club,home_adv_f_club,use_mov_club
#'   Frozen `ZS2` parameters for Domestic List A / Club (`M_club` & `F_club`).
#' @param shrink_games Prior-match shrinkage constant for `zs2_ed_shr`
#'   (`zs2_ed * min(g1, g2) / (min(g1, g2) + shrink_games)`, default `12.0`).
#' @return A list with:
#'   \itemize{
#'     \item `e1`, `e2`, `ed`, `g1`, `g2`, `ed_shr`, `match_q`: Numeric vectors
#'       aligned to input row order.
#'     \item `elo_pool`: Character vector (`"M_intl"`, `"F_intl"`, `"M_club"`,
#'       `"F_club"`).
#'     \item `odi_pool`: Character vector (`"M_intl_FM"`, `"F_intl"`,
#'       `"M_intl_Assoc"`, `"club"`).
#'     \item `matches`: `data.table` combining `match_id`, `zs2_e1`, `zs2_e2`,
#'       `zs2_ed`, `zs2_g1`, `zs2_g2`, `zs2_ed_shr`, `zs2_match_q`, `elo_pool`,
#'       `odi_pool`.
#'     \item `state`: `data.table(elo_pool, team_key, rating, last_date, games)`
#'       post-pass snapshot across all pools.
#'     \item `max_date`: Latest labelled `Date` processed.
#'   }
#' @export
compute_odi_zero_sum_elo <- function(matches_dt,
                                     K_m_intl = 36.0,
                                     reg_rate_m_intl = 0.05,
                                     fm_start_m_intl = 1750.0,
                                     assoc_start_m_intl = 1250.0,
                                     home_adv_m_intl = 40.0,
                                     use_mov_m_intl = TRUE,
                                     K_f_intl = 60.0,
                                     reg_rate_f_intl = 0.03,
                                     fm_start_f_intl = 1650.0,
                                     assoc_start_f_intl = 1150.0,
                                     home_adv_f_intl = 30.0,
                                     use_mov_f_intl = FALSE,
                                     K_club = 24.0,
                                     reg_rate_club = 0.25,
                                     start_club = 1500.0,
                                     home_adv_m_club = 25.0,
                                     home_adv_f_club = 20.0,
                                     use_mov_club = FALSE,
                                     shrink_games = 12.0) {
  dt <- data.table::as.data.table(matches_dt)
  n <- nrow(dt)
  empty_state <- data.table::data.table(
    elo_pool  = character(0L),
    team_key  = character(0L),
    rating    = numeric(0L),
    last_date = as.Date(character(0L)),
    games     = integer(0L)
  )
  empty_matches <- data.table::data.table(
    match_id    = character(0L),
    zs2_e1      = numeric(0L),
    zs2_e2      = numeric(0L),
    zs2_ed      = numeric(0L),
    zs2_g1      = numeric(0L),
    zs2_g2      = numeric(0L),
    zs2_ed_shr  = numeric(0L),
    zs2_match_q = numeric(0L),
    elo_pool    = character(0L),
    odi_pool    = character(0L)
  )
  if (n == 0L) {
    return(list(
      e1 = numeric(0L), e2 = numeric(0L), ed = numeric(0L),
      g1 = numeric(0L), g2 = numeric(0L), ed_shr = numeric(0L),
      match_q = numeric(0L), elo_pool = character(0L), odi_pool = character(0L),
      matches = empty_matches, state = empty_state, max_date = as.Date(NA_character_)
    ))
  }
  if (!("match_date" %in% names(dt))) {
    stop("`matches_dt` must contain a `match_date` column.", call. = FALSE)
  }

  nms <- names(dt)
  t1_col <- if (all(c("t1_m", "t2_m") %in% nms)) "t1_m" else if (all(c("team1", "team2") %in% nms)) "team1" else NULL
  t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL
  if (is.null(t1_col)) {
    stop("`matches_dt` must contain (`team1`, `team2`) or (`t1_m`, `t2_m`).", call. = FALSE)
  }

  dts_date <- as.Date(dt$match_date)
  mids <- if ("match_id" %in% nms) as.character(dt$match_id) else as.character(seq_len(n))

  t1_raw <- as.character(dt[[t1_col]])
  t2_raw <- as.character(dt[[t2_col]])
  t1_can <- if ("t1_can" %in% nms) {
    as.character(dt$t1_can)
  } else {
    canonicalize_cricket_country(normalize_cricket_team_alias(t1_raw))
  }
  t2_can <- if ("t2_can" %in% nms) {
    as.character(dt$t2_can)
  } else {
    canonicalize_cricket_country(normalize_cricket_team_alias(t2_raw))
  }

  is_club_v <- if ("is_club" %in% nms) {
    v <- suppressWarnings(as.numeric(dt$is_club))
    is.finite(v) & v > 0.5
  } else if ("team_type" %in% nms) {
    tolower(trimws(as.character(dt$team_type))) %in% c("club", "franchise", "domestic")
  } else {
    classify_odi_pool(
      event_name = if ("event_name" %in% nms) dt$event_name else NULL,
      team1      = t1_raw,
      team2      = t2_raw,
      gender     = if ("gender" %in% nms) dt$gender else NULL,
      match_date = dts_date
    ) == "club"
  }

  is_female_v <- if ("is_female" %in% nms) {
    v <- suppressWarnings(as.numeric(dt$is_female))
    is.finite(v) & v > 0.5
  } else if ("gender" %in% nms) {
    tolower(trimws(as.character(dt$gender))) %in% c("female", "women", "woman", "f")
  } else {
    grepl("\\b(women|woman|womens|ladies|wodi)\\b|\\(w\\)", paste(t1_raw, t2_raw), ignore.case = TRUE)
  }

  t1_fm_v <- if ("t1_fm" %in% nms) as.logical(dt$t1_fm) else .odi_is_fm_vec(t1_can, match_date = dts_date)
  t2_fm_v <- if ("t2_fm" %in% nms) as.logical(dt$t2_fm) else .odi_is_fm_vec(t2_can, match_date = dts_date)
  t1_fm_v[is.na(t1_fm_v)] <- FALSE
  t2_fm_v[is.na(t2_fm_v)] <- FALSE

  y_all <- if ("team1_wins" %in% nms) {
    suppressWarnings(as.numeric(dt$team1_wins))
  } else if ("outcome_winner" %in% nms) {
    ow <- as.character(dt$outcome_winner)
    ifelse(!is.na(ow) & ow == t1_raw, 1.0, ifelse(!is.na(ow) & ow == t2_raw, 0.0, NA_real_))
  } else {
    rep(NA_real_, n)
  }

  hs_all <- if ("home_side" %in% nms) {
    v <- suppressWarnings(as.numeric(dt$home_side)); ifelse(is.finite(v), v, 0.0)
  } else if ("team1_is_home" %in% nms) {
    v <- suppressWarnings(as.numeric(dt$team1_is_home)); ifelse(is.finite(v), v, 0.0)
  } else {
    rep(0.0, n)
  }

  mg_all <- if ("actual_margin" %in% nms) {
    suppressWarnings(as.numeric(dt$actual_margin))
  } else if (any(c("outcome_by_runs", "outcome_by_wickets") %in% nms)) {
    obr <- if ("outcome_by_runs" %in% nms) suppressWarnings(as.numeric(dt$outcome_by_runs)) else rep(NA_real_, n)
    obw <- if ("outcome_by_wickets" %in% nms) suppressWarnings(as.numeric(dt$outcome_by_wickets)) else rep(NA_real_, n)
    mag <- ifelse(is.finite(obr) & obr > 0, obr, ifelse(is.finite(obw) & obw > 0, obw * 8.0, 25.0))
    ifelse(is.finite(y_all) & y_all == 1, mag, ifelse(is.finite(y_all) & y_all == 0, -mag, NA_real_))
  } else {
    rep(NA_real_, n)
  }

  k1_all <- tolower(trimws(t1_can))
  k2_all <- tolower(trimws(t2_can))
  dts_num <- as.numeric(dts_date)

  run_pool <- function(pool_name, mask, K, fm_start, assoc_start, reg_rate, home_adv, use_mov, use_tiers, fixed_start) {
    e1_o <- rep(NA_real_, n); e2_o <- rep(NA_real_, n)
    ed_o <- rep(NA_real_, n); g1_o <- rep(NA_real_, n); g2_o <- rep(NA_real_, n)
    idx <- which(mask)
    if (length(idx) == 0L) {
      return(list(e1 = e1_o, e2 = e2_o, ed = ed_o, g1 = g1_o, g2 = g2_o,
                  state = empty_state, max_d = NA_real_))
    }

    ord <- order(dts_num[idx], mids[idx])
    r_env <- new.env(hash = TRUE, parent = emptyenv())
    d_env <- new.env(hash = TRUE, parent = emptyenv())
    g_env <- new.env(hash = TRUE, parent = emptyenv())

    get_s <- function(tk, is_fm, dc) {
      pr <- if (use_tiers) { if (isTRUE(is_fm)) fm_start else assoc_start } else fixed_start
      if (is.na(tk) || !nzchar(tk) || !exists(tk, r_env, inherits = FALSE)) return(list(r = pr, g = 0L))
      r <- get(tk, r_env, inherits = FALSE)
      ld <- get(tk, d_env, inherits = FALSE)
      g <- get(tk, g_env, inherits = FALSE)
      if (reg_rate > 0 && is.finite(dc) && is.finite(ld)) {
        r <- pr + (1.0 - reg_rate)^(max(0.0, (dc - ld) / 365.25)) * (r - pr)
      }
      list(r = r, g = g)
    }

    ds_o <- dts_num[idx][ord]
    k1_o <- k1_all[idx][ord]
    k2_o <- k2_all[idx][ord]
    fm1_o <- t1_fm_v[idx][ord]
    fm2_o <- t2_fm_v[idx][ord]
    y_o  <- y_all[idx][ord]
    hs_o <- hs_all[idx][ord]
    mg_o <- mg_all[idx][ord]
    oi_o <- idx[ord]
    nm <- length(ord)
    pos <- 1L
    max_d_num <- NA_real_

    while (pos <= nm) {
      dc <- ds_o[pos]
      end_pos <- pos
      if (is.finite(dc)) {
        while (end_pos < nm && is.finite(ds_o[end_pos + 1L]) && ds_o[end_pos + 1L] == dc) {
          end_pos <- end_pos + 1L
        }
      }
      ml <- end_pos - pos + 1L
      r1_b <- numeric(ml); r2_b <- numeric(ml)
      for (m_i in pos:end_pos) {
        bi <- m_i - pos + 1L
        s1 <- get_s(k1_o[m_i], fm1_o[m_i], dc)
        s2 <- get_s(k2_o[m_i], fm2_o[m_i], dc)
        r1_b[bi] <- s1$r; r2_b[bi] <- s2$r
        oi <- oi_o[m_i]
        e1_o[oi] <- s1$r; e2_o[oi] <- s2$r; ed_o[oi] <- s1$r - s2$r
        g1_o[oi] <- as.numeric(s1$g); g2_o[oi] <- as.numeric(s2$g)
      }
      de <- new.env(hash = TRUE, parent = emptyenv())
      be <- new.env(hash = TRUE, parent = emptyenv())
      ce <- new.env(hash = TRUE, parent = emptyenv())
      touched <- character(0L)
      for (m_i in pos:end_pos) {
        yi <- y_o[m_i]; tk1 <- k1_o[m_i]; tk2 <- k2_o[m_i]
        if (!is.finite(yi) || !(yi %in% c(0, 1)) || is.na(tk1) || is.na(tk2) || !nzchar(tk1) || !nzchar(tk2)) next
        bi <- m_i - pos + 1L
        p_exp <- 1.0 / (1.0 + 10.0^(-(r1_b[bi] - r2_b[bi] + home_adv * hs_o[m_i]) / 400.0))
        mov_m <- if (isTRUE(use_mov) && is.finite(mg_o[m_i])) {
          min(1.8, max(0.6, log1p(abs(mg_o[m_i]) / 25.0) * 0.85))
        } else {
          1.0
        }
        dlt <- K * mov_m * (yi - p_exp)
        if (!exists(tk1, be, inherits = FALSE)) {
          assign(tk1, r1_b[bi], be); assign(tk1, 0.0, de); assign(tk1, 0L, ce); touched <- c(touched, tk1)
        }
        if (!exists(tk2, be, inherits = FALSE)) {
          assign(tk2, r2_b[bi], be); assign(tk2, 0.0, de); assign(tk2, 0L, ce); touched <- c(touched, tk2)
        }
        assign(tk1, get(tk1, de, inherits = FALSE) + dlt, de)
        assign(tk2, get(tk2, de, inherits = FALSE) - dlt, de)
        assign(tk1, get(tk1, ce, inherits = FALSE) + 1L, ce)
        assign(tk2, get(tk2, ce, inherits = FALSE) + 1L, ce)
        if (is.finite(dc) && (!is.finite(max_d_num) || dc > max_d_num)) max_d_num <- dc
      }
      for (tk in touched) {
        gp <- if (exists(tk, g_env, inherits = FALSE)) get(tk, g_env, inherits = FALSE) else 0L
        assign(tk, get(tk, be, inherits = FALSE) + get(tk, de, inherits = FALSE), r_env)
        assign(tk, gp + get(tk, ce, inherits = FALSE), g_env)
        assign(tk, dc, d_env)
      }
      pos <- end_pos + 1L
    }

    keys <- ls(r_env, all.names = TRUE)
    st_dt <- if (length(keys) > 0L) {
      data.table::data.table(
        elo_pool  = rep(pool_name, length(keys)),
        team_key  = keys,
        rating    = vapply(keys, function(k) get(k, r_env, inherits = FALSE), numeric(1L)),
        last_date = as.Date(vapply(keys, function(k) get(k, d_env, inherits = FALSE), numeric(1L)),
                            origin = "1970-01-01"),
        games     = vapply(keys, function(k) get(k, g_env, inherits = FALSE), integer(1L))
      )
    } else {
      empty_state
    }
    list(e1 = e1_o, e2 = e2_o, ed = ed_o, g1 = g1_o, g2 = g2_o, state = st_dt, max_d = max_d_num)
  }

  em <- run_pool("M_intl", !is_club_v & !is_female_v,
                 K = K_m_intl, fm_start = fm_start_m_intl, assoc_start = assoc_start_m_intl,
                 reg_rate = reg_rate_m_intl, home_adv = home_adv_m_intl,
                 use_mov = use_mov_m_intl, use_tiers = TRUE, fixed_start = 1500.0)
  ef <- run_pool("F_intl", !is_club_v & is_female_v,
                 K = K_f_intl, fm_start = fm_start_f_intl, assoc_start = assoc_start_f_intl,
                 reg_rate = reg_rate_f_intl, home_adv = home_adv_f_intl,
                 use_mov = use_mov_f_intl, use_tiers = TRUE, fixed_start = 1500.0)
  ec <- run_pool("M_club", is_club_v & !is_female_v,
                 K = K_club, fm_start = start_club, assoc_start = start_club,
                 reg_rate = reg_rate_club, home_adv = home_adv_m_club,
                 use_mov = use_mov_club, use_tiers = FALSE, fixed_start = start_club)
  ew <- run_pool("F_club", is_club_v & is_female_v,
                 K = K_club, fm_start = start_club, assoc_start = start_club,
                 reg_rate = reg_rate_club, home_adv = home_adv_f_club,
                 use_mov = use_mov_club, use_tiers = FALSE, fixed_start = start_club)

  e1 <- data.table::fcoalesce(em$e1, ef$e1, ec$e1, ew$e1)
  e2 <- data.table::fcoalesce(em$e2, ef$e2, ec$e2, ew$e2)
  ed <- data.table::fcoalesce(em$ed, ef$ed, ec$ed, ew$ed)
  g1 <- data.table::fcoalesce(em$g1, ef$g1, ec$g1, ew$g1)
  g2 <- data.table::fcoalesce(em$g2, ef$g2, ec$g2, ew$g2)
  min_g <- pmin(g1, g2)
  ed_shr <- ed * (min_g / (min_g + as.numeric(shrink_games)))
  match_q <- 0.5 * (e1 + e2) / 1500.0

  elo_pool_v <- ifelse(
    is_club_v & !is_female_v, "M_club",
    ifelse(is_club_v & is_female_v, "F_club", ifelse(!is_female_v, "M_intl", "F_intl"))
  )
  odi_pool_v <- ifelse(
    is_club_v, "club",
    ifelse(is_female_v, "F_intl", ifelse(t1_fm_v & t2_fm_v, "M_intl_FM", "M_intl_Assoc"))
  )

  state_all <- data.table::rbindlist(list(em$state, ef$state, ec$state, ew$state), use.names = TRUE)
  max_ds <- c(em$max_d, ef$max_d, ec$max_d, ew$max_d)
  max_ds <- max_ds[is.finite(max_ds)]
  max_d_out <- if (length(max_ds) > 0L) as.Date(max(max_ds), origin = "1970-01-01") else as.Date(NA_character_)

  matches_out <- data.table::data.table(
    match_id    = mids,
    zs2_e1      = e1,
    zs2_e2      = e2,
    zs2_ed      = ed,
    zs2_g1      = g1,
    zs2_g2      = g2,
    zs2_ed_shr  = ed_shr,
    zs2_match_q = match_q,
    elo_pool    = elo_pool_v,
    odi_pool    = odi_pool_v
  )

  list(
    e1       = e1,
    e2       = e2,
    ed       = ed,
    g1       = g1,
    g2       = g2,
    ed_shr   = ed_shr,
    match_q  = match_q,
    elo_pool = elo_pool_v,
    odi_pool = odi_pool_v,
    matches  = matches_out,
    state    = state_all,
    max_date = max_d_out
  )
}


#' Frozen `<= 2024-12-31` Parameters for ODI `A1_LinPhys_PT` + `ZS2` Post-Toss
#'
#' Returns the exact double-precision parameters fit strictly on
#' `match_date <= 2024-12-31` in `10_locked_2025_2026_oneshot.R` (verified
#' one-shot on locked `2025-2026` ODI holdout `n = 682` with `0.000e+00` parity):
#' \itemize{
#'   \item `fl_xi_pool`, `fl_xi_fm`, `fl_xi_f`, `fl_xi_club`: Confirmed-XI
#'     antisymmetric L2 logistic ridge weights (`0.50 * fl_fm + 0.50 * fl_pool`
#'     for `"M_intl_FM"`, `0.50 * fl_f + 0.50 * fl_pool` for `"F_intl"`,
#'     `fl_pool` for `"M_intl_Assoc"`, `fl_club` for `"club"`).
#'   \item `fl_pre_pool`, `fl_pre_fm`, `fl_pre_f`, `fl_pre_club`: Strictly
#'     pre-toss Rolling-XI ridge weights (for `m45` / pre-XI pricing).
#'   \item `f_pt_odi`: Stabilized 4-feature antisymmetric ODI Post-Toss head
#'     (`chasing_side`, `chase_x_venue_eb`, `chase_night`, `chase_x_dew_belt`,
#'     clamped to `[-0.45, +0.45]`).
#'   \item `elo_zs2`: Multi-pool Zero-Sum ODI Elo hyperparameters.
#'   \item `w_bat8`, `w_bwl6`: Normalized 50-over ODI Confirmed-XI ball-share
#'     weights for top-8 batters and top-6 bowlers.
#' }
#'
#' @return Named list of frozen `<= 2024-12-31` parameters and feature specs.
#' @export
get_odi_a1_linphys_params <- function() {
  w_bat8 <- c(1.00, 1.00, 0.95, 0.90, 0.85, 0.75, 0.55, 0.35)
  w_bat8 <- w_bat8 / sum(w_bat8)
  w_bwl6 <- c(1.00, 1.00, 1.00, 0.95, 0.85, 0.45)
  w_bwl6 <- w_bwl6 / sum(w_bwl6)

  cols_xi_pool <- c(
    "zs2_ed", "zs2_ed_shr", "rt_eta", "kal_eta", "dr_t", "dw_t",
    "c_pr2_wbat8_diff", "c_pr2_wbwl6_diff", "c_pr2_bat11_diff", "c_pr2_bwl11_diff",
    "c_xi_stars_diff", "c_xi_front_bwl_diff", "c_pr2_cov_diff",
    "xi_turnover_diff", "b2b_diff", "form21_diff", "series14_h2h_diff", "team1_is_home"
  )
  cols_xi_fm <- c(
    "zs2_ed", "rt_eta", "kal_eta", "dr_t", "dw_t",
    "c_pr2_wbat8_diff", "c_pr2_wbwl6_diff", "c_pr2_bat11_diff", "c_pr2_bwl11_diff",
    "c_xi_stars_diff", "c_pr2_cov_diff",
    "xi_turnover_diff", "b2b_diff", "form21_diff", "team1_is_home"
  )
  cols_xi_f <- cols_xi_fm
  cols_xi_club <- c(
    "zs2_ed_shr", "kal_fast_eta", "dr_t", "dw_t",
    "c_pr2_wbat8_diff", "c_pr2_wbwl6_diff", "c_pr2_bat11_diff", "c_pr2_bwl11_diff",
    "c_xi_stars_diff", "c_xi_front_bwl_diff", "c_pr2_cov_diff",
    "xi_turnover_diff", "b2b_diff", "form21_diff", "series14_h2h_diff", "team1_is_home"
  )

  cols_pre_pool <- c(
    "zs2_ed", "zs2_ed_shr", "rt_eta", "kal_eta", "dr_t", "dw_t",
    "r_pr2_wbat8_diff", "r_pr2_wbwl6_diff", "r_pr2_bat11_diff", "r_pr2_bwl11_diff",
    "r_xi_stars_diff", "r_xi_front_bwl_diff", "r_pr2_cov_diff",
    "b2b_diff", "form21_diff", "series14_h2h_diff", "team1_is_home"
  )
  cols_pre_fm <- c(
    "zs2_ed", "rt_eta", "kal_eta", "dr_t", "dw_t",
    "r_pr2_wbat8_diff", "r_pr2_wbwl6_diff", "r_pr2_cov_diff",
    "b2b_diff", "form21_diff", "team1_is_home"
  )
  cols_pre_f <- cols_pre_fm
  cols_pre_club <- c(
    "zs2_ed_shr", "kal_fast_eta", "dr_t", "dw_t",
    "r_pr2_wbat8_diff", "r_pr2_wbwl6_diff", "r_pr2_bat11_diff", "r_pr2_bwl11_diff",
    "r_xi_stars_diff", "r_xi_front_bwl_diff", "r_pr2_cov_diff",
    "b2b_diff", "form21_diff", "series14_h2h_diff", "team1_is_home"
  )

  pt_cols <- c("chasing_side", "chase_x_venue_eb", "chase_night", "chase_x_dew_belt")

  b_pt_odi <- c(
    chasing_side     =  0.16961188088509602,
    chase_x_venue_eb =  0.16887734481772279,
    chase_night      = -0.074809005437915077,
    chase_x_dew_belt = -0.26580934380982502
  )

  b_xi_pool <- c(
    zs2_ed              =  0.0022612190641668598,
    zs2_ed_shr          =  0.0018827898077396106,
    rt_eta              = -0.21941539975797347,
    kal_eta             =  0.0043595693487390556,
    dr_t                =  1.5922898001375327,
    dw_t                = -0.42701671560172466,
    c_pr2_wbat8_diff    =  0.097555604895926046,
    c_pr2_wbwl6_diff    =  0.054237254804703747,
    c_pr2_bat11_diff    =  0.0046550767985783946,
    c_pr2_bwl11_diff    =  0.0017741190722922128,
    c_xi_stars_diff     =  0.002877468305146424,
    c_xi_front_bwl_diff =  0.0087861275462165142,
    c_pr2_cov_diff      = -0.21797497853585834,
    xi_turnover_diff    = -0.24869052511048231,
    b2b_diff            =  0.10834540193436394,
    form21_diff         =  0.32236544607293366,
    series14_h2h_diff   =  0.17854633537777209,
    team1_is_home       =  0.47950024405261127
  )

  b_xi_fm <- c(
    zs2_ed           =  0.0024985840809602111,
    rt_eta           = -0.044341272377535969,
    kal_eta          =  0.18061730487092495,
    dr_t             =  1.5307255783335731,
    dw_t             = -0.28822179713622492,
    c_pr2_wbat8_diff =  0.050331026655411726,
    c_pr2_wbwl6_diff =  0.079247708486041984,
    c_pr2_bat11_diff =  0.0035627168734899545,
    c_pr2_bwl11_diff =  0.00056488461815694543,
    c_xi_stars_diff  = -0.001893349906762229,
    c_pr2_cov_diff   = -0.16662373797934857,
    xi_turnover_diff = -0.21424483269991559,
    b2b_diff         = -0.077765093319823841,
    form21_diff      =  0.057534784550054299,
    team1_is_home    =  0.45657685700448636
  )

  b_xi_f <- c(
    zs2_ed           =  0.00082409970614755244,
    rt_eta           =  0.17752418910200404,
    kal_eta          =  0.10156979583354596,
    dr_t             =  0.92260485831825179,
    dw_t             =  0.60716396946407791,
    c_pr2_wbat8_diff =  0.10887717005631885,
    c_pr2_wbwl6_diff =  0.040858529998942933,
    c_pr2_bat11_diff =  0.010241311085807168,
    c_pr2_bwl11_diff =  0.011642084528990985,
    c_xi_stars_diff  =  0.043780899128184378,
    c_pr2_cov_diff   =  1.1177493992687242,
    xi_turnover_diff = -0.1963489180183427,
    b2b_diff         = -0.12040769181741118,
    form21_diff      =  0.67088234205075647,
    team1_is_home    =  0.22831122692622388
  )

  b_xi_club <- c(
    zs2_ed_shr          =  0.0013662927329802902,
    kal_fast_eta        =  0.22687214659467347,
    dr_t                =  1.2584017691490186,
    dw_t                = -0.58758708360776846,
    c_pr2_wbat8_diff    =  0.094498575079724118,
    c_pr2_wbwl6_diff    =  0.029972818622039162,
    c_pr2_bat11_diff    =  0.0048198563734763063,
    c_pr2_bwl11_diff    =  0.00074726414621338827,
    c_xi_stars_diff     =  0.043488781663445886,
    c_xi_front_bwl_diff =  0.044994767186874111,
    c_pr2_cov_diff      =  0.40592774198531822,
    xi_turnover_diff    = -0.046548297833425928,
    b2b_diff            = -0.072118616188517629,
    form21_diff         =  0.45237020078111267,
    series14_h2h_diff   =  2.217001998078358,
    team1_is_home       =  0.15867099012168573
  )

  b_pre_pool <- c(
    zs2_ed              =  0.0022161948262289068,
    zs2_ed_shr          =  0.0017720706131425683,
    rt_eta              = -0.19138234670050064,
    kal_eta             =  0.004537340206476656,
    dr_t                =  1.49553470502816,
    dw_t                = -0.50739810337012681,
    r_pr2_wbat8_diff    =  0.076362822738081523,
    r_pr2_wbwl6_diff    =  0.030184301179542242,
    r_pr2_bat11_diff    =  0.0099905295817754522,
    r_pr2_bwl11_diff    =  0.0055871266764781343,
    r_xi_stars_diff     =  0.015639316934463087,
    r_xi_front_bwl_diff = -0.0097088234462694347,
    r_pr2_cov_diff      = -0.35368493727872397,
    b2b_diff            =  0.11047646439104043,
    form21_diff         =  0.35439610391085979,
    series14_h2h_diff   =  0.17110410963001479,
    team1_is_home       =  0.47570636524412191
  )

  b_pre_fm <- c(
    zs2_ed           =  0.0024035724798990494,
    rt_eta           = -0.031755799844658074,
    kal_eta          =  0.17402276372111408,
    dr_t             =  1.4483694145722359,
    dw_t             = -0.39718023698115512,
    r_pr2_wbat8_diff =  0.099656660201027814,
    r_pr2_wbwl6_diff =  0.080783251882136933,
    r_pr2_cov_diff   = -0.22156145511200495,
    b2b_diff         = -0.079499692470185152,
    form21_diff      =  0.077108813336044912,
    team1_is_home    =  0.45815289201879611
  )

  b_pre_f <- c(
    zs2_ed           =  0.00095247434055668987,
    rt_eta           =  0.2042269580945183,
    kal_eta          =  0.12885096248768896,
    dr_t             =  1.0513742610279531,
    dw_t             =  0.67683499217160392,
    r_pr2_wbat8_diff =  0.16605960744499285,
    r_pr2_wbwl6_diff =  0.089504496292895308,
    r_pr2_cov_diff   =  1.0297572596600322,
    b2b_diff         = -0.053988168774376746,
    form21_diff      =  0.68931925614807732,
    team1_is_home    =  0.16700802826266503
  )

  b_pre_club <- c(
    zs2_ed_shr          =  0.0013602851929904118,
    kal_fast_eta        =  0.23933184229998586,
    dr_t                =  1.4355084981250805,
    dw_t                = -0.35291365367823707,
    r_pr2_wbat8_diff    =  0.040167844021763544,
    r_pr2_wbwl6_diff    = -0.026089148081343213,
    r_pr2_bat11_diff    = -0.0060359608347623711,
    r_pr2_bwl11_diff    =  0.0017379784352575399,
    r_xi_stars_diff     =  0.039144989375155523,
    r_xi_front_bwl_diff =  0.041023276345330602,
    r_pr2_cov_diff      =  0.50718796859685555,
    b2b_diff            = -0.056265609121904772,
    form21_diff         =  0.49248269240812459,
    series14_h2h_diff   =  2.1809163021850431,
    team1_is_home       =  0.17886655242841992
  )

  list(
    version         = "a1_linphys_zs2_post_toss_pre2025",
    engine          = "a1_linphys_zs2_post_toss",
    fit_cutoff_date = as.Date("2024-12-31"),
    pt_max_abs      = 0.45,
    w_bat8          = w_bat8,
    w_bwl6          = w_bwl6,
    elo_zs2         = list(
      M_intl = list(K = 36.0, reg_rate = 0.05, fm_start = 1750.0, assoc_start = 1250.0, home_adv = 40.0, use_mov = TRUE),
      F_intl = list(K = 60.0, reg_rate = 0.03, fm_start = 1650.0, assoc_start = 1150.0, home_adv = 30.0, use_mov = FALSE),
      M_club = list(K = 24.0, reg_rate = 0.25, start = 1500.0, home_adv = 25.0, use_mov = FALSE),
      F_club = list(K = 24.0, reg_rate = 0.25, start = 1500.0, home_adv = 20.0, use_mov = FALSE),
      shrink_games = 12.0
    ),
    cols_xi_pool    = cols_xi_pool,
    cols_xi_fm      = cols_xi_fm,
    cols_xi_f       = cols_xi_f,
    cols_xi_club    = cols_xi_club,
    cols_pre_pool   = cols_pre_pool,
    cols_pre_fm     = cols_pre_fm,
    cols_pre_f      = cols_pre_f,
    cols_pre_club   = cols_pre_club,
    pt_cols         = pt_cols,
    fl_xi_pool      = list(b_raw = b_xi_pool,  cols = cols_xi_pool),
    fl_xi_fm        = list(b_raw = b_xi_fm,    cols = cols_xi_fm),
    fl_xi_f         = list(b_raw = b_xi_f,     cols = cols_xi_f),
    fl_xi_club      = list(b_raw = b_xi_club,  cols = cols_xi_club),
    fl_pre_pool     = list(b_raw = b_pre_pool, cols = cols_pre_pool),
    fl_pre_fm       = list(b_raw = b_pre_fm,   cols = cols_pre_fm),
    fl_pre_f        = list(b_raw = b_pre_f,    cols = cols_pre_f),
    fl_pre_club     = list(b_raw = b_pre_club, cols = cols_pre_club),
    f_pt_odi        = list(b_raw = b_pt_odi,   cols = pt_cols)
  )
}


# Internal: resolve odi_pool column cleanly
.odi_a1_resolve_pool <- function(dt) {
  n <- nrow(dt)
  nms <- names(dt)
  valid_pools <- c("M_intl_FM", "F_intl", "M_intl_Assoc", "club")

  if ("odi_pool" %in% nms && all(as.character(dt$odi_pool) %in% valid_pools)) {
    return(as.character(dt$odi_pool))
  }
  if ("odi_regime" %in% nms && all(as.character(dt$odi_regime) %in% valid_pools)) {
    return(as.character(dt$odi_regime))
  }

  has_flags <- all(c("is_club", "is_female", "t1_fm", "t2_fm") %in% nms)
  if (has_flags) {
    ic <- suppressWarnings(as.numeric(dt$is_club)); ic[!is.finite(ic)] <- 0.0
    isf <- suppressWarnings(as.numeric(dt$is_female)); isf[!is.finite(isf)] <- 0.0
    f1 <- as.logical(dt$t1_fm); f1[is.na(f1)] <- FALSE
    f2 <- as.logical(dt$t2_fm); f2[is.na(f2)] <- FALSE
    return(ifelse(ic > 0.5, "club", ifelse(isf > 0.5, "F_intl", ifelse(f1 & f2, "M_intl_FM", "M_intl_Assoc"))))
  }

  if (any(c("event_name", "team1", "team2", "t1_m", "t2_m", "team_type", "gender") %in% nms)) {
    return(classify_odi_pool(
      event_name = if ("event_name" %in% nms) dt$event_name else NULL,
      team1      = if ("team1" %in% nms) dt$team1 else if ("t1_m" %in% nms) dt$t1_m else NULL,
      team2      = if ("team2" %in% nms) dt$team2 else if ("t2_m" %in% nms) dt$t2_m else NULL,
      team_type  = if ("team_type" %in% nms) dt$team_type else if ("is_club" %in% nms) ifelse(as.numeric(dt$is_club) > 0.5, "club", "international") else NULL,
      gender     = if ("gender" %in% nms) dt$gender else if ("is_female" %in% nms) ifelse(as.numeric(dt$is_female) > 0.5, "female", "male") else NULL,
      match_date = if ("match_date" %in% nms) dt$match_date else NULL
    ))
  }

  rep("M_intl_Assoc", n)
}


# Internal: derive stabilized 4-feature antisymmetric ODI post-toss columns
.odi_a1_ensure_post_toss_cols <- function(dt) {
  n <- nrow(dt)
  nms <- names(dt)

  # 1. chasing_side (+1 if team1 chases, -1 if team2 chases, 0 if toss unknown)
  if ("chasing_side" %in% nms) {
    cs <- suppressWarnings(as.numeric(dt$chasing_side))
    cs[!is.finite(cs)] <- 0.0
  } else if (all(c("toss_winner", "toss_decision") %in% nms)) {
    tw <- tolower(trimws(as.character(dt$toss_winner)))
    td <- tolower(trimws(as.character(dt$toss_decision)))
    ok_t <- !is.na(tw) & tw %in% c("team1", "team2") &
      !is.na(td) & td %in% c("bat", "field", "bowl", "chase")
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

  # 3. is_night_clean & chase_night
  in_v <- if ("is_night_clean" %in% nms) {
    suppressWarnings(as.numeric(dt$is_night_clean))
  } else if ("is_night" %in% nms) {
    suppressWarnings(as.numeric(dt$is_night))
  } else {
    rep(0.0, n)
  }
  in_v[!is.finite(in_v)] <- 0.0

  if ("chase_night" %in% nms) {
    cn <- suppressWarnings(as.numeric(dt$chase_night))
    cn[!is.finite(cn) | !has_toss_v] <- 0.0
  } else {
    cn <- ifelse(has_toss_v, cs * in_v, 0.0)
  }

  # 4. chase_x_dew_belt (= chasing_side * is_night_clean * is_dew_belt)
  if ("chase_x_dew_belt" %in% nms) {
    cxd <- suppressWarnings(as.numeric(dt$chase_x_dew_belt))
    cxd[!is.finite(cxd) | !has_toss_v] <- 0.0
  } else {
    db_v <- if ("is_dew_belt" %in% nms) {
      suppressWarnings(as.numeric(dt$is_dew_belt))
    } else if ("country" %in% nms) {
      as.numeric(is_cricket_dew_belt_country(dt$country))
    } else {
      rep(0.0, n)
    }
    db_v[!is.finite(db_v)] <- 0.0
    cxd <- ifelse(has_toss_v, cs * in_v * db_v, 0.0)
  }

  dt[, `:=`(
    has_toss         = has_toss_v,
    chasing_side     = cs,
    chase_x_venue_eb = cxv,
    chase_night      = cn,
    chase_x_dew_belt = cxd
  )]
  dt
}


#' Predict Cricket ODI Match Odds with `A1_LinPhys_PT` (`ZS2` + Post-Toss)
#'
#' Scores one or more ODI / List A matches using the frozen `<= 2024-12-31`
#' EB5 **`A1_LinPhys_PT`** model (pool-blended antisymmetric linear-physics
#' ridge on `ZS2` Multi-Pool Zero-Sum Elo + Confirmed-XI ball-share `pr2`,
#' plus the stabilized 4-feature ODI Post-Toss shift clamped to `|shift| <= 0.45`).
#'
#' Guarantees:
#' \itemize{
#'   \item Exact Team 1 <-> Team 2 orientation symmetry
#'     (`max(|P(A, B) + P(B, A) - 1|) < 1e-12`).
#'   \item Exact `0.0` `pt_logit_shift` whenever `has_toss == FALSE` (or toss
#'     outcome is `NA`).
#'   \item Strict `|pt_logit_shift| <= 0.45` stabilization cap.
#' }
#'
#' @param newdata Data frame or `data.table` of ODI matches to score. Accepts
#'   pre-computed antisymmetric post-toss columns (`chasing_side`,
#'   `chase_x_venue_eb`, `chase_night`, `chase_x_dew_belt`) or raw live inputs
#'   (`toss_winner`, `toss_decision`, `venue_chase_eb` or `venue_chase_rate` +
#'   `venue_matches`, `is_night` / `is_night_clean`, `is_dew_belt` / `country`).
#' @param pre_toss_p1 Optional numeric vector of pre-toss Team 1 win
#'   probabilities in `(0, 1)` (activates `"post_toss_head"` in `mode = "auto"`).
#' @param mode Operating mode: `"auto"` (default), `"full_model"`, or
#'   `"post_toss_head"`.
#' @param xi_type Which linear-physics feature head to score in `"full_model"`
#'   mode: `"auto"` (default: uses Confirmed-XI `c_pr2_*` when present or
#'   unprefixed `pr2_*` aliases; falls back to Rolling-XI `r_pr2_*` if only
#'   `r_pr2_*` columns are supplied), `"confirmed"`, or `"rolling"`.
#' @return A `data.table` with columns `match_id`, `pred_win`,
#'   `pred_win_pre_toss`, `eta_pre_toss`, `pt_logit_shift`, `eta_post_toss`,
#'   `fair_odds_1`, `fair_odds_2`, `odi_pool`, `is_full_member_odi`, and
#'   `odi_model_engine` (`"a1_linphys_zs2_post_toss"`).
#' @export
predict_odi_a1_post_toss <- function(newdata,
                                     pre_toss_p1 = NULL,
                                     mode = c("auto", "full_model", "post_toss_head"),
                                     xi_type = c("auto", "confirmed", "rolling")) {
  mode <- match.arg(mode)
  xi_type <- match.arg(xi_type)
  te <- data.table::copy(data.table::as.data.table(newdata))
  n <- nrow(te)

  if (n == 0L) {
    return(data.table::data.table(
      match_id           = character(0L),
      pred_win           = numeric(0L),
      pred_win_pre_toss  = numeric(0L),
      eta_pre_toss       = numeric(0L),
      pt_logit_shift     = numeric(0L),
      eta_post_toss      = numeric(0L),
      fair_odds_1        = numeric(0L),
      fair_odds_2        = numeric(0L),
      odi_pool           = character(0L),
      is_full_member_odi = logical(0L),
      odi_model_engine   = character(0L)
    ))
  }

  params <- get_odi_a1_linphys_params()
  pools <- .odi_a1_resolve_pool(te)
  te <- .odi_a1_ensure_post_toss_cols(te)

  eff_mode <- mode
  if (identical(eff_mode, "auto")) {
    if (!is.null(pre_toss_p1) ||
        ("p_team1_pre" %in% names(te) && any(is.finite(as.numeric(te$p_team1_pre))))) {
      eff_mode <- "post_toss_head"
    } else {
      eff_mode <- "full_model"
    }
  }

  # Support unprefixed pr2_* / xi_* aliases cleanly when c_pr2_* is absent
  alias_map <- c(
    pr2_wbat8_diff    = "c_pr2_wbat8_diff",
    pr2_wbwl6_diff    = "c_pr2_wbwl6_diff",
    pr2_bat11_diff    = "c_pr2_bat11_diff",
    pr2_bwl11_diff    = "c_pr2_bwl11_diff",
    xi_stars_diff     = "c_xi_stars_diff",
    xi_front_bwl_diff = "c_xi_front_bwl_diff",
    pr2_cov_diff      = "c_pr2_cov_diff"
  )
  for (src_c in names(alias_map)) {
    dst_c <- unname(alias_map[src_c])
    if ((src_c %in% names(te)) && !(dst_c %in% names(te))) {
      te[, (dst_c) := get(src_c)]
    }
  }

  eta_pre <- numeric(n)
  if (identical(eff_mode, "post_toss_head")) {
    p0_vec <- if (!is.null(pre_toss_p1)) {
      rep_len(as.numeric(pre_toss_p1), n)
    } else if ("p_team1_pre" %in% names(te)) {
      as.numeric(te$p_team1_pre)
    } else {
      rep(0.50, n)
    }
    p0_vec[!is.finite(p0_vec)] <- 0.50
    eta_pre <- .odi_lgt(p0_vec)
  } else {
    has_c <- any(c("c_pr2_wbat8_diff", "c_pr2_wbwl6_diff") %in% names(te))
    has_r <- any(c("r_pr2_wbat8_diff", "r_pr2_wbwl6_diff") %in% names(te))
    use_rolling <- identical(xi_type, "rolling") || (identical(xi_type, "auto") && !has_c && has_r)

    fl_pool <- if (use_rolling) params$fl_pre_pool else params$fl_xi_pool
    fl_fm   <- if (use_rolling) params$fl_pre_fm   else params$fl_xi_fm
    fl_f    <- if (use_rolling) params$fl_pre_f    else params$fl_xi_f
    fl_club <- if (use_rolling) params$fl_pre_club else params$fl_xi_club

    for (rg in c("M_intl_FM", "M_intl_Assoc", "F_intl", "club")) {
      ib <- which(pools == rg)
      if (length(ib) == 0L) next
      if (rg == "M_intl_FM") {
        eta_pre[ib] <- 0.50 * .odi_pred_anti_ridge(fl_fm, te[ib]) +
          0.50 * .odi_pred_anti_ridge(fl_pool, te[ib])
      } else if (rg == "F_intl") {
        eta_pre[ib] <- 0.50 * .odi_pred_anti_ridge(fl_f, te[ib]) +
          0.50 * .odi_pred_anti_ridge(fl_pool, te[ib])
      } else if (rg == "club") {
        eta_pre[ib] <- .odi_pred_anti_ridge(fl_club, te[ib])
      } else {
        eta_pre[ib] <- .odi_pred_anti_ridge(fl_pool, te[ib])
      }
    }
  }

  pt_shift <- ifelse(
    te$has_toss,
    .odi_pred_anti_ridge(params$f_pt_odi, te, max_abs = params$pt_max_abs),
    0.0
  )
  pt_shift[!te$has_toss] <- 0.0

  eta_post <- eta_pre + pt_shift
  p_pre    <- .odi_clip_p(stats::plogis(eta_pre))
  p_post   <- .odi_clip_p(stats::plogis(eta_post))
  m_ids    <- if ("match_id" %in% names(te)) as.character(te$match_id) else as.character(seq_len(n))

  data.table::data.table(
    match_id           = m_ids,
    pred_win           = p_post,
    pred_win_pre_toss  = p_pre,
    eta_pre_toss       = as.numeric(eta_pre),
    pt_logit_shift     = as.numeric(pt_shift),
    eta_post_toss      = as.numeric(eta_post),
    fair_odds_1        = 1.0 / p_post,
    fair_odds_2        = 1.0 / (1.0 - p_post),
    odi_pool           = as.character(pools),
    is_full_member_odi = as.logical(pools == "M_intl_FM"),
    odi_model_engine   = rep(params$engine, n)
  )
}


#' Verify and Repair ODI `team1 <-> team2` Orientation Against Canonical Matches
#'
#' Detects and flips swapped `team1 <-> team2` rows in an ODI feature table
#' against canonical match records (e.g., `cricsheet.matches`), fixing the
#' `21-30%` historical team-order swap bug discovered in EB5.
#'
#' On every detected swapped row:
#' \enumerate{
#'   \item Swaps `feat_t1 <-> feat_t2` and all paired `team1_* <-> team2_*`,
#'     `t1_* <-> t2_*`, and paired Elo/game columns (`*_e1 <-> *_e2`,
#'     `*_g1 <-> *_g2`, `legacy_e1 <-> legacy_e2`, `db_e1 <-> db_e2`).
#'   \item Negates all numeric antisymmetric differentials, ratings, physics
#'     terms, and post-toss features (`*_diff`, `*_eta`, `*_ed`, `*_ed_shr`,
#'     `*_shrunk`, `*_side`, `home_side`, `team1_is_home`, `dr_t`, `dw_t`,
#'     `*_advantage`, `*_margin`, `chase_night`, `chase_night_hum`, `chase_x_*`,
#'     `toss_surprise_bat`).
#'   \item Flips single-side H2H counts/win-rates, `kal_p`, `team1_won_toss`,
#'     `t1_bats_first`, and `team1_wins` (when `flip_target = TRUE`).
#' }
#'
#' @param features_df Data frame or `data.table` of ODI match features.
#' @param matches_df Canonical reference matches data frame (e.g.
#'   `cricsheet.matches`) containing `match_id_col` and team columns.
#' @param match_id_col Name of the match ID join key (default `"match_id"`).
#' @param feat_t1,feat_t2 Team 1 / Team 2 column names in `features_df`. When
#'   `NULL`, auto-detects `("team1", "team2")` or `("t1_m", "t2_m")`.
#' @param ref_t1,ref_t2 Team 1 / Team 2 column names in `matches_df`. When
#'   `NULL`, auto-detects `("team1", "team2")` or `("t1_m", "t2_m")`.
#' @param flip_target Logical. Flip `team1_wins` (`1 - y`) on swapped rows
#'   (default `TRUE`).
#' @param drop_unmatched Logical. Drop rows whose `match_id` is in `matches_df`
#'   but whose team pair could not be aligned in either orientation (default
#'   `FALSE`).
#' @param verify_winner Logical. Check post-alignment `team1_wins` agreement
#'   against `matches_df` (`team1_wins` or `outcome_winner`) when available,
#'   warning if agreement is `< 99.9%` (default `TRUE`).
#' @return A repaired copy of `features_df` preserving input class
#'   (`data.table` or `data.frame`), with diagnostic attribute
#'   `attr(out, "orientation_summary")`.
#' @export
verify_odi_team_orientation <- function(features_df,
                                        matches_df,
                                        match_id_col = "match_id",
                                        feat_t1 = NULL,
                                        feat_t2 = NULL,
                                        ref_t1 = NULL,
                                        ref_t2 = NULL,
                                        flip_target = TRUE,
                                        drop_unmatched = FALSE,
                                        verify_winner = TRUE) {
  is_dt <- data.table::is.data.table(features_df)
  out <- data.table::copy(data.table::as.data.table(features_df))
  ref <- data.table::as.data.table(matches_df)

  if (nrow(out) == 0L || nrow(ref) == 0L) {
    attr(out, "orientation_summary") <- list(
      n_total = nrow(out), n_matched_id = 0L, n_same = 0L, n_swapped = 0L,
      n_unmatched = 0L, swap_rate = 0.0, winner_agreement = NA_real_
    )
    return(if (is_dt) out[] else as.data.frame(out))
  }

  resolve_pair <- function(df_nms, c1, c2, label) {
    if (is.null(c1) || is.null(c2)) {
      if (all(c("team1", "team2") %in% df_nms)) return(c("team1", "team2"))
      if (all(c("t1_m", "t2_m") %in% df_nms)) return(c("t1_m", "t2_m"))
      cli::cli_abort("{label} must contain (`team1`, `team2`) or (`t1_m`, `t2_m`).")
    }
    if (!all(c(c1, c2) %in% df_nms)) {
      cli::cli_abort("{label} is missing column{?s}: {.val {setdiff(c(c1, c2), df_nms)}}.")
    }
    c(c1, c2)
  }

  if (!(match_id_col %in% names(out))) {
    cli::cli_abort("features_df is missing {.val {match_id_col}}.")
  }
  if (!(match_id_col %in% names(ref))) {
    cli::cli_abort("matches_df is missing {.val {match_id_col}}.")
  }

  fp <- resolve_pair(names(out), feat_t1, feat_t2, "features_df")
  rp <- resolve_pair(names(ref), ref_t1, ref_t2, "matches_df")
  ft1 <- fp[1L]; ft2 <- fp[2L]
  rt1 <- rp[1L]; rt2 <- rp[2L]

  ref_w <- if ("team1_wins" %in% names(ref)) {
    suppressWarnings(as.numeric(ref$team1_wins))
  } else if ("outcome_winner" %in% names(ref)) {
    ow <- as.character(ref$outcome_winner)
    ifelse(!is.na(ow) & ow == as.character(ref[[rt1]]), 1.0,
           ifelse(!is.na(ow) & ow == as.character(ref[[rt2]]), 0.0, NA_real_))
  } else {
    rep(NA_real_, nrow(ref))
  }

  ref_u <- unique(
    data.table::data.table(
      .mid = as.character(ref[[match_id_col]]),
      .rt1 = as.character(ref[[rt1]]),
      .rt2 = as.character(ref[[rt2]]),
      .rw  = ref_w
    ),
    by = ".mid"
  )

  m_idx <- data.table::chmatch(as.character(out[[match_id_col]]), ref_u$.mid)
  has_ref <- !is.na(m_idx)

  status <- rep("no_ref", nrow(out))
  if (any(has_ref)) {
    h_i <- which(has_ref)
    nf1 <- .odi_norm_base(out[[ft1]][h_i])
    nf2 <- .odi_norm_base(out[[ft2]][h_i])
    nr1 <- .odi_norm_base(ref_u$.rt1[m_idx[h_i]])
    nr2 <- .odi_norm_base(ref_u$.rt2[m_idx[h_i]])

    exact_same <- nzchar(nf1) & nzchar(nf2) & (nf1 == nr1) & (nf2 == nr2)
    exact_swap <- nzchar(nf1) & nzchar(nf2) & (nf1 == nr2) & (nf2 == nr1)

    rem <- !exact_same & !exact_swap
    one_same <- rem & ((nzchar(nf1) & nf1 == nr1 & nf1 != nr2 & nf2 != nr1) |
                         (nzchar(nf2) & nf2 == nr2 & nf2 != nr1 & nf1 != nr2))
    one_swap <- rem & !one_same & ((nzchar(nf1) & nf1 == nr2 & nf1 != nr1 & nf2 != nr2) |
                                     (nzchar(nf2) & nf2 == nr1 & nf2 != nr2 & nf1 != nr1))

    st_h <- rep("unmatched", length(h_i))
    st_h[exact_same | one_same] <- "same"
    st_h[exact_swap | one_swap] <- "swapped"
    status[h_i] <- st_h
  }

  swap_i <- which(status == "swapped")
  unm_i  <- which(status == "unmatched")

  if (length(swap_i) > 0L) {
    nm <- names(out)

    # 1. Swap primary team columns
    tmp_t1 <- out[[ft1]][swap_i]
    data.table::set(out, swap_i, ft1, out[[ft2]][swap_i])
    data.table::set(out, swap_i, ft2, tmp_t1)

    # 2. Swap all paired team1_*/team2_*, t1_*/t2_*, and *_e1/*_e2, *_g1/*_g2 columns
    swapped_cols <- c(ft1, ft2)
    pair_candidates <- grep("^(team1_|t1_)", nm, value = TRUE)
    for (c1 in pair_candidates) {
      c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
      if ((c2 %in% nm) && !(c1 %in% swapped_cols)) {
        tmp <- out[[c1]][swap_i]
        data.table::set(out, swap_i, c1, out[[c2]][swap_i])
        data.table::set(out, swap_i, c2, tmp)
        swapped_cols <- c(swapped_cols, c1, c2)
      }
    }
    for (c1 in grep("(_e1|_g1)$", nm, value = TRUE)) {
      c2 <- sub("1$", "2", c1)
      if ((c2 %in% nm) && !(c1 %in% swapped_cols)) {
        tmp <- out[[c1]][swap_i]
        data.table::set(out, swap_i, c1, out[[c2]][swap_i])
        data.table::set(out, swap_i, c2, tmp)
        swapped_cols <- c(swapped_cols, c1, c2)
      }
    }

    # 3. Negate all numeric antisymmetric differentials, ratings, physics, and post-toss shifts
    anti_pat <- paste0(
      "(_diff($|_)|_eta$|_ed($|_shr$)|_shrunk$|_side$|^home_side$|^dr_t$|^dw_t$|",
      "_chase$|_x_|^chase_night(_hum)?$|^toss_surprise_bat$|_advantage$|",
      "^bat_advantage_|^(predicted|expected|actual|unified|team1)_margin$)"
    )
    for (dc in grep(anti_pat, nm, value = TRUE)) {
      if (!(dc %in% swapped_cols) && is.numeric(out[[dc]])) {
        data.table::set(out, swap_i, dc, -out[[dc]][swap_i])
      }
    }
    if ("team1_is_home" %in% nm && is.numeric(out[["team1_is_home"]])) {
      data.table::set(out, swap_i, "team1_is_home", -out[["team1_is_home"]][swap_i])
    }

    # 4. Flip H2H counts, single-side probabilities, and toss flags
    if (all(c("team1_h2h_wins", "team1_h2h_total") %in% nm) &&
        is.numeric(out[["team1_h2h_wins"]]) && is.numeric(out[["team1_h2h_total"]])) {
      w_v <- out[["team1_h2h_wins"]][swap_i]
      t_v <- out[["team1_h2h_total"]][swap_i]
      ok_h <- is.finite(w_v) & is.finite(t_v) & (t_v >= 0)
      new_w <- w_v
      new_w[ok_h] <- pmax(0, t_v[ok_h] - w_v[ok_h])
      if (is.integer(out[["team1_h2h_wins"]])) new_w <- as.integer(round(new_w))
      data.table::set(out, swap_i, "team1_h2h_wins", new_w)
    }
    for (pc in c("team1_h2h_win_pct", "kal_p")) {
      if (pc %in% nm && is.numeric(out[[pc]])) {
        data.table::set(out, swap_i, pc, 1.0 - out[[pc]][swap_i])
      }
    }
    if ("t1_bats_first" %in% nm && is.logical(out[["t1_bats_first"]])) {
      data.table::set(out, swap_i, "t1_bats_first", !out[["t1_bats_first"]][swap_i])
    }
    if ("team1_won_toss" %in% nm && is.numeric(out[["team1_won_toss"]])) {
      tw_v <- out[["team1_won_toss"]][swap_i]
      ok_tw <- is.finite(tw_v) & (tw_v %in% c(0, 1))
      new_tw <- tw_v
      new_tw[ok_tw] <- 1 - tw_v[ok_tw]
      if (is.integer(out[["team1_won_toss"]])) new_tw <- as.integer(new_tw)
      data.table::set(out, swap_i, "team1_won_toss", new_tw)
    }

    # 5. Flip binary outcome target when requested
    if (isTRUE(flip_target) && "team1_wins" %in% nm && is.numeric(out[["team1_wins"]])) {
      y_v <- out[["team1_wins"]][swap_i]
      new_y <- 1.0 - y_v
      if (is.integer(out[["team1_wins"]])) new_y <- as.integer(round(new_y))
      data.table::set(out, swap_i, "team1_wins", new_y)
    }
  }

  # 6. Post-alignment winner verification
  winner_agr <- NA_real_
  if (isTRUE(verify_winner) && "team1_wins" %in% names(out) && any(status %in% c("same", "swapped"))) {
    chk_i <- which(status %in% c("same", "swapped"))
    y_feat <- suppressWarnings(as.numeric(out$team1_wins[chk_i]))
    y_ref  <- ref_u$.rw[m_idx[chk_i]]
    ok_w <- is.finite(y_feat) & is.finite(y_ref)
    if (any(ok_w)) {
      winner_agr <- mean(y_feat[ok_w] == y_ref[ok_w])
      if (winner_agr < 0.999) {
        cli::cli_warn(
          "verify_odi_team_orientation(): post-alignment `team1_wins` agreement is {round(100 * winner_agr, 2)}% (< 99.9%)."
        )
      }
    }
  }

  if (length(unm_i) > 0L) {
    cli::cli_warn(paste0(
      "verify_odi_team_orientation(): {length(unm_i)} match{?es} matched by {match_id_col} ",
      "could not align team1/team2 names cleanly",
      if (isTRUE(drop_unmatched)) " (dropping unmatched rows)." else " (left unswapped)."
    ))
    if (isTRUE(drop_unmatched)) {
      out <- out[-unm_i]
    }
  }

  n_matched <- as.integer(sum(has_ref))
  summary_info <- list(
    n_total          = nrow(features_df),
    n_matched_id     = n_matched,
    n_same           = as.integer(sum(status == "same")),
    n_swapped        = as.integer(length(swap_i)),
    n_unmatched      = as.integer(length(unm_i)),
    swap_rate        = if (n_matched > 0L) length(swap_i) / n_matched else 0.0,
    winner_agreement = winner_agr
  )

  res <- if (is_dt) out[] else as.data.frame(out)
  attr(res, "orientation_summary") <- summary_info
  res
}
