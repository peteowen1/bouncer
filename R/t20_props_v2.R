#' Cricket T20 Props v2 Model (Wave 3 Multi-Family Split-Segment GBDT/GLM Stack)
#'
#' Production implementation of the Wave 2 + Wave 3 Cricket T20 Props breakthroughs
#' (`bouncer#121`, `h1`..`h7`, `m1_tweedie_shallow_stack`, `m2_split_seg_cross_target`:
#' locked 2025-2026 OOS composite loss `4.47092 -> 4.13046`, `-0.34045`, `p < 0.0001`):
#' \itemize{
#'   \item **Total Match Sixes (`total_sixes`)**: Per-target CV half-life Poisson GLM,
#'     Depth-3 `count:poisson` XGBoost, Depth-2 `reg:tweedie(1.35)` XGBoost, and
#'     Split-Segment (`M_club`/`M_intl`/`F`) Tweedie XGBoost stacked via exact OOF
#'     NB-NLL, coupled with Level-2 cross-target context and heteroscedastic OOF
#'     MLE Negative Binomial dispersion (`total_sixes_nb_size`).
#'   \item **Powerplay Overs 1-6 Runs (`pp1_runs`)**: 4-learner GLM + Depth-3 MSE +
#'     Depth-2 heavily-regularized MSE + Split-Segment MSE XGBoost stacked via exact
#'     OOF CRPS with cross-target coupling and heteroscedastic OOF CRPS Gaussian SD.
#'   \item **First-Innings Total Runs (`inn1_runs`)**: 4-learner GLM + Depth-3 MSE +
#'     Depth-2 heavily-regularized MSE + Split-Segment MSE XGBoost stacked via exact
#'     OOF CRPS with cross-target coupling and heteroscedastic OOF CRPS Gaussian SD.
#'   \item **Exact Pre-Toss Team-Order Symmetry**: In `pre_toss = "always"` (or
#'     `"auto"` when toss/bat-first is unknown), predictions symmetrize both
#'     batting-order orientations (`team1` bats 1st vs `team2` bats 1st) across
#'     means and mixture SDs/dispersion while setting captain pitch-read neutral,
#'     and activate post-toss pitch-read (`bat1_chose_bat`) once toss is known.
#' }
#'
#' @name t20-props-v2
NULL

utils::globalVariables(c(
  "..w5_feats", "..xcols", ".w_fit", "a_bal", "a_pp", "a_run", "a_six", "air_density_idx",
  "any_assoc", "b1_c", "balls_ag", "balls_for", "bat1_elo", "bat1_is_fm", "bat1_is_home",
  "bat1_pr2_shock", "bat1_pr2_stars", "bat1_pr2_wbat8", "bat1_tid",
  "bat1_tm_inn_avg", "bat1_tm_pp_avg", "bat1_tm_rpo",
  "bat1_tm_six_rate", "bat1_xi_pp_sr", "bat1_xi_six_r", "bat1_xi_sr",
  "bat2_pr2_shock", "bat2_pr2_stars", "bat2_pr2_wbat8",
  "bat2_tm_inn_avg", "bat2_tm_pp_avg", "bat2_tm_rpo", "bat2_tm_six_rate",
  "bat2_xi_six_r", "bat_imp", "bat_r", "bb", "bf", "bnds", "both_fm", "both_xi_six_sum",
  "bwl1_elo", "bwl1_is_fm",
  "bwl1_pr2_shock", "bwl1_pr2_stars", "bwl1_pr2_wbwl6", "bwl1_tid",
  "bwl1_tm_inn_conc", "bwl1_tm_pp_conc", "bwl1_tm_rpo_conc", "bwl1_tm_six_conc",
  "bwl1_xi_pp_rpb", "bwl1_xi_rpb_c", "bwl1_xi_six_c", "bwl1_xi_wkt_r",
  "bwl2_pr2_shock", "bwl2_pr2_stars", "bwl2_pr2_wbwl6",
  "bwl2_tm_inn_conc", "bwl2_tm_pp_conc", "bwl2_tm_rpo_conc", "bwl2_tm_six_conc",
  "bwl2_xi_six_c", "bwl_imp", "bwl_r",
  "chose_bat_c", "chose_bat_x_elo", "chose_bat_x_night",
  "ci_country", "cloud_cover", "country", "cs_country", "d", "diurnal_range", "elevation_km",
  "elevation_m", "elo_abs_gap", "elo_bat1_diff", "elo_before", "elo_match_qual",
  "ev45_inn", "ev45_pp", "ev45_six", "event_name", "exp_inn1_tm", "exp_wbat8", "exp_wbwl6",
  "fm_bat_minus_bwl", "gender", "has_any_pr2", "humidity_mean",
  "inn1_balls", "inn1_bat_team", "inn1_bowl_team",
  "inn1_runs", "inn1_sixes", "inn1_wkts", "inn2_balls", "inn2_runs", "inn2_sixes",
  "is_club", "is_dew_belt", "is_female", "is_full_match", "is_night_clean",
  "is_rated_bat", "is_rated_bwl", "is_star_bat", "is_star_bwl",
  "jbb_inn1_mu", "jbb_inn2_mu", "jbb_pp1_mu", "jbb_pp2_mu",
  "join_date", "last_sq_mid", "latitude", "local_hr", "longitude", "match_date",
  "match_id", "match_month", "match_year", "n_b", "n_m", "n_pp", "n_star_bat", "n_star_bwl", "n_w",
  "outcome_method", "outcome_winner", "p_4b", "p_6b", "p_bnd_r", "p_i1", "p_pp", "p_pp_sr",
  "p_rpo", "p_six", "p_six_r", "p_sr", "p_wkb", "player_id", "pp1_balls",
  "pp1_runs", "pp_bf", "pp_bb", "pp_for", "pp_ag", "pp_rc", "pp_runs",
  "pr2_inn1_matchup", "pr2_inn1_shock_net", "precip_total", "prev_sq_mid",
  "q25_bat_r", "q25_bwl_r", "q65_bat_r", "q65_bwl_r", "rating", "role",
  "runs", "runs_ag", "runs_c", "runs_for",
  "s_bal", "s_bnd", "s_f4", "s_i1", "s_lb", "s_pp", "s_run", "s_six", "s_wkt",
  "seg4", "seg6", "seg6_par_inn", "seg6_par_pp",
  "shock_wbat8", "shock_wbwl6", "side_inn1",
  "six_ag", "six_c", "six_for", "sixes", "snap_date", "start_time", "team", "team1", "team1_e",
  "team1_elo_result", "team2", "team2_elo_result", "team_type", "temp_max",
  "temp_mean", "temp_min", "tm_c", "tm_key", "total_boundaries", "total_fours",
  "total_legal_balls", "total_match_runs", "total_wkts", "total_sixes", "utc_hr",
  "v_four_rate", "v_inn1_runs_pg", "v_n_matches", "v_pp1_runs_pg", "v_rpo",
  "v_six_rate", "v_sixes_pg", "v_wkt_rate",
  "v_xg_inn_180", "v_xg_inn_365", "v_xg_jres_180", "v_xg_n_180", "v_xg_pp_180",
  "v_xg_vs_jbb", "v_xg_vs_par",
  "vcm_country", "venue",
  "venue_boundary_rate", "venue_dot_rate", "venue_run_rate_skill",
  "venue_wicket_rate_skill", "vg_inn_365", "vg_n_365", "vg_pp_365", "vk",
  "w1_c", "w_pp_rpb", "w_rpb", "w_six_c", "w_wkt_r", "wbat8", "wbwl6",
  "wind_max_kmh", "wkt_t", "xi_bnd_r", "xi_pp_rpb", "xi_pp_sr", "xi_rpb_c",
  "xi_six_c", "xi_six_r", "xi_sr", "xi_wkt_r"
))

T20_PROPS_V2_VERSION <- "t20_props_v2_wave5_elite_pr2"
T20_PROPS_V2_LEGACY_VERSION <- "t20_props_v2_gbdt_stack"

.T20_PROPS_SEG6_LEVELS <- c(
  "M_club", "F_club", "M_intl_fm", "F_intl_fm", "M_intl_assoc", "F_intl_assoc"
)

.T20_PROPS_RES45_PRIOR_MAP <- c(
  M_club = 25.0, F_club = 18.0,
  M_intl_fm = 10.0, F_intl_fm = 10.0,
  M_intl_assoc = 25.0, F_intl_assoc = 20.0
)

# Strictly TUNE-calibrated (<= 2024, zero market odds) epistemic line-pricing kappa:
# line_sd = sd / kappa for O/U line pricing P(Y > L) = 1 - pnorm((L - mu) / line_sd).
# Wave 5 sharp-peer calibration sharpens Intl Inn1 kappa (0.331) while leaving
# Club Inn1 (0.584) and PP1 (club = 0.900, intl = 0.657) unchanged.
.T20_PROPS_EPISTEMIC_KAPPA_W4 <- list(
  inn1 = c(club = 0.584, intl = 0.578),
  pp1  = c(club = 0.900, intl = 0.657)
)

.T20_PROPS_EPISTEMIC_KAPPA <- list(
  inn1 = c(club = 0.584, intl = 0.331),
  pp1  = c(club = 0.900, intl = 0.657)
)

.T20_PROPS_COUNTRY_SYNONYMS <- c(
  "united states"    = "united states of america",
  "u.s.a."           = "united states of america",
  "u.a.e."           = "united arab emirates",
  "england and wales" = "england",
  "great britain"    = "england",
  "uk"               = "england",
  "united kingdom"   = "england",
  "hong kong china"  = "hong kong"
)

# Internal: canonicalize team/country name (resolves all ICC abbreviations & strips Women suffix)
.t20_props_canon_team <- function(x) {
  s <- as.character(normalize_cricket_team_alias(x))
  s[is.na(s)] <- ""
  s <- tolower(trimws(s))
  s <- gsub("\\s+women('s)?$", "", s)
  s <- gsub("\\s*\\(women\\)$", "", s)
  s <- gsub("\\s+men('s)?$", "", s)
  s <- gsub("\\s+", " ", trimws(s))
  hit <- s %in% names(.T20_PROPS_COUNTRY_SYNONYMS)
  if (any(hit)) s[hit] <- unname(.T20_PROPS_COUNTRY_SYNONYMS[s[hit]])
  s
}

# Internal: compute bat1_is_fm, bwl1_is_fm, fm_bat_minus_bwl, both_fm, any_assoc, seg4, seg6
.t20_props_attach_fm_seg6 <- function(dt) {
  n <- nrow(dt)
  fm_low <- tolower(.JBB_FULL_MEMBERS)
  isf <- if ("is_female" %in% names(dt)) {
    v <- as.numeric(dt$is_female); ifelse(is.finite(v), v, 0.0)
  } else if ("gender" %in% names(dt)) {
    as.numeric(tolower(trimws(as.character(dt$gender))) == "female")
  } else rep(0.0, n)
  isc <- if ("is_club" %in% names(dt)) {
    v <- as.numeric(dt$is_club); ifelse(is.finite(v), v, 0.0)
  } else if ("team_type" %in% names(dt)) {
    as.numeric(tolower(trimws(as.character(dt$team_type))) == "club")
  } else rep(0.0, n)

  b1_raw <- if ("inn1_bat_team" %in% names(dt)) dt$inn1_bat_team else if ("team1" %in% names(dt)) dt$team1 else rep("", n)
  w1_raw <- if ("inn1_bowl_team" %in% names(dt)) dt$inn1_bowl_team else if ("team2" %in% names(dt)) dt$team2 else rep("", n)

  if ("bat1_is_fm" %in% names(dt) && all(is.finite(as.numeric(dt$bat1_is_fm)))) {
    b1_fm <- as.numeric(dt$bat1_is_fm)
  } else {
    b1_fm <- as.numeric(.t20_props_canon_team(b1_raw) %in% fm_low)
  }
  if ("bwl1_is_fm" %in% names(dt) && all(is.finite(as.numeric(dt$bwl1_is_fm)))) {
    w1_fm <- as.numeric(dt$bwl1_is_fm)
  } else {
    w1_fm <- as.numeric(.t20_props_canon_team(w1_raw) %in% fm_low)
  }
  bfm <- as.numeric(b1_fm >= 0.5 & w1_fm >= 0.5)
  any_a <- as.numeric(isc < 0.5 & (b1_fm < 0.5 | w1_fm < 0.5))
  sg4 <- paste0(ifelse(isf >= 0.5, "F", "M"), "_", ifelse(isc >= 0.5, "club", "intl"))
  sg6 <- ifelse(
    isc >= 0.5,
    ifelse(isf >= 0.5, "F_club", "M_club"),
    ifelse(
      isf >= 0.5,
      ifelse(bfm >= 0.5, "F_intl_fm", "F_intl_assoc"),
      ifelse(bfm >= 0.5, "M_intl_fm", "M_intl_assoc")
    )
  )

  dt[, `:=`(
    bat1_is_fm       = b1_fm,
    bwl1_is_fm       = w1_fm,
    fm_bat_minus_bwl = b1_fm - w1_fm,
    both_fm          = bfm,
    any_assoc        = any_a,
    seg4             = sg4,
    seg6             = sg6
  )]
  dt
}

# Internal: strictly causal (< match_date) zero-NA tier-anchored Elo for T20 props
# (Club = 1500, Intl FM = 1900, Intl Assoc = 1200; adaptive debutant K)
.t20_props_compute_causal_elo <- function(dt,
                                          K_intl = 28.0,
                                          K_club = 20.0,
                                          fm_init = 1900.0,
                                          assoc_init = 1200.0,
                                          club_init = 1500.0) {
  n <- nrow(dt)
  empty_st <- data.table::data.table(team_key = character(0L), rating = numeric(0L), games = integer(0L))
  if (n == 0L) return(list(bat1_elo = numeric(0L), bwl1_elo = numeric(0L), state = empty_st))

  dts <- if ("match_date" %in% names(dt)) as.Date(dt$match_date) else rep(as.Date("2024-01-01"), n)
  mids <- if ("match_id" %in% names(dt)) as.character(dt$match_id) else as.character(seq_len(n))
  isc <- if ("is_club" %in% names(dt)) as.numeric(dt$is_club) >= 0.5 else rep(FALSE, n)
  isf <- if ("is_female" %in% names(dt)) as.numeric(dt$is_female) >= 0.5 else rep(FALSE, n)
  g_v <- ifelse(isf, "female", "male")
  tt_v <- ifelse(isc, "club", "international")
  b1_raw <- if ("inn1_bat_team" %in% names(dt)) dt$inn1_bat_team else if ("team1" %in% names(dt)) dt$team1 else rep("", n)
  w1_raw <- if ("inn1_bowl_team" %in% names(dt)) dt$inn1_bowl_team else if ("team2" %in% names(dt)) dt$team2 else rep("", n)
  b1_c <- .t20_props_canon_team(b1_raw)
  w1_c <- .t20_props_canon_team(w1_raw)
  if (any(isc)) {
    b1_c[isc] <- tolower(canonicalize_cricket_franchise(b1_c[isc]))
    w1_c[isc] <- tolower(canonicalize_cricket_franchise(w1_c[isc]))
  }
  fm_low <- tolower(.JBB_FULL_MEMBERS)
  b1_fm <- b1_c %in% fm_low
  w1_fm <- w1_c %in% fm_low

  win_v <- rep(NA_real_, n)
  if ("outcome_winner" %in% names(dt)) {
    wc <- .t20_props_canon_team(dt$outcome_winner)
    if (any(isc)) wc[isc] <- tolower(canonicalize_cricket_franchise(wc[isc]))
    win_v <- ifelse(nzchar(wc) & wc == b1_c, 1.0, ifelse(nzchar(wc) & wc == w1_c, 0.0, NA_real_))
  } else if ("team1_wins" %in% names(dt)) {
    win_v <- as.numeric(dt$team1_wins)
  }

  k1_all <- paste0(b1_c, "|", g_v, "|", tt_v)
  k2_all <- paste0(w1_c, "|", g_v, "|", tt_v)
  ord <- order(dts, mids)
  ds_ord <- as.numeric(dts[ord])

  e_env <- new.env(hash = TRUE, parent = emptyenv())
  c_env <- new.env(hash = TRUE, parent = emptyenv())
  get_or <- function(env, key, def) if (exists(key, env, inherits = FALSE)) get(key, env, inherits = FALSE) else def

  e1_out <- numeric(n)
  e2_out <- numeric(n)
  pos <- 1L
  while (pos <= n) {
    dc <- ds_ord[pos]
    end_pos <- pos
    if (is.finite(dc)) {
      while (end_pos < n && is.finite(ds_ord[end_pos + 1L]) && ds_ord[end_pos + 1L] == dc) {
        end_pos <- end_pos + 1L
      }
    }
    for (m in pos:end_pos) {
      ii <- ord[m]
      in1 <- if (isc[ii]) club_init else if (b1_fm[ii]) fm_init else assoc_init
      in2 <- if (isc[ii]) club_init else if (w1_fm[ii]) fm_init else assoc_init
      e1_out[ii] <- if (nzchar(b1_c[ii])) get_or(e_env, k1_all[ii], in1) else in1
      e2_out[ii] <- if (nzchar(w1_c[ii])) get_or(e_env, k2_all[ii], in2) else in2
    }
    for (m in pos:end_pos) {
      ii <- ord[m]
      yi <- win_v[ii]
      if (!is.finite(yi) || !(yi %in% c(0, 1)) || !nzchar(b1_c[ii]) || !nzchar(w1_c[ii])) next
      in1 <- if (isc[ii]) club_init else if (b1_fm[ii]) fm_init else assoc_init
      in2 <- if (isc[ii]) club_init else if (w1_fm[ii]) fm_init else assoc_init
      r1 <- get_or(e_env, k1_all[ii], in1); r2 <- get_or(e_env, k2_all[ii], in2)
      c1 <- get_or(c_env, k1_all[ii], 0L);  c2 <- get_or(c_env, k2_all[ii], 0L)
      Kb <- if (isc[ii]) K_club else K_intl
      K1 <- Kb * (1.0 + 1.5 * exp(-c1 / 5.0))
      K2 <- Kb * (1.0 + 1.5 * exp(-c2 / 5.0))
      p1 <- 1.0 / (1.0 + 10.0^(-(r1 - r2) / 400.0))
      assign(k1_all[ii], r1 + K1 * (yi - p1), e_env)
      assign(k2_all[ii], r2 - K2 * (yi - p1), e_env)
      assign(k1_all[ii], c1 + 1L, c_env)
      assign(k2_all[ii], c2 + 1L, c_env)
    }
    pos <- end_pos + 1L
  }

  keys <- ls(e_env, all.names = TRUE)
  st_dt <- if (length(keys) > 0L) {
    data.table::data.table(
      team_key = keys,
      rating   = vapply(keys, function(k) get(k, e_env, inherits = FALSE), numeric(1L)),
      games    = vapply(keys, function(k) get(k, c_env, inherits = FALSE), integer(1L))
    )
  } else empty_st

  list(bat1_elo = e1_out, bwl1_elo = e2_out, state = st_dt)
}

# Internal: strictly causal (< match_date, date-batched) gender-split 365d venue par,
# 180d seg6 par, and Wave 5 cross-gender recency-weighted stadium pitch speed (hl=180d & 365d)
.t20_props_build_vg365_causal <- function(dt,
                                          venue_hl = 365.0,
                                          seg_hl = 180.0,
                                          prior_n = 8.0,
                                          xg_hl_180 = 180.0,
                                          xg_hl_365 = 365.0,
                                          xg_prior_180 = 6.0,
                                          xg_prior_365 = 8.0,
                                          xg_jres_prior = 8.0) {
  n <- nrow(dt)
  empty_sg <- data.table::data.table(
    seg6 = character(0L), last_date = as.Date(character(0L)),
    s_inn = numeric(0L), s_pp = numeric(0L), w = numeric(0L)
  )
  empty_vg <- data.table::data.table(
    vg_key = character(0L), last_date = as.Date(character(0L)),
    s_inn = numeric(0L), s_pp = numeric(0L), w = numeric(0L)
  )
  empty_xg <- data.table::data.table(
    vk = character(0L),
    last_date_180 = as.Date(character(0L)),
    s180_i = numeric(0L), s180_p = numeric(0L), s180_jr = numeric(0L), w180 = numeric(0L),
    last_date_365 = as.Date(character(0L)),
    s365_i = numeric(0L), w365 = numeric(0L)
  )
  if (n == 0L || !all(c("match_date", "pp1_runs", "inn1_runs") %in% names(dt))) {
    return(list(
      seg6_par_inn = rep(150.0, n), seg6_par_pp = rep(42.0, n),
      vg_inn_365 = rep(150.0, n), vg_pp_365 = rep(42.0, n), vg_n_365 = rep(0.0, n),
      v_xg_inn_180 = rep(150.0, n), v_xg_inn_365 = rep(150.0, n),
      v_xg_pp_180 = rep(42.0, n), v_xg_n_180 = rep(0.0, n), v_xg_jres_180 = rep(0.0, n),
      seg6_latest = empty_sg, vg_latest = empty_vg, xg_latest = empty_xg
    ))
  }

  dts <- as.Date(dt$match_date)
  ord <- order(dts, if ("match_id" %in% names(dt)) as.character(dt$match_id) else seq_len(n))
  ds_all <- as.numeric(dts[ord])
  yi_all <- as.numeric(dt$inn1_runs[ord])
  yp_all <- as.numeric(dt$pp1_runs[ord])

  dt_s <- if ("seg6" %in% names(dt)) dt else .t20_props_attach_fm_seg6(data.table::copy(data.table::as.data.table(dt)))
  sg_all <- as.character(dt_s$seg6[ord])
  gn_all <- ifelse(as.numeric(dt_s$is_female[ord]) >= 0.5, "female", "male")
  vk_raw <- if ("vk" %in% names(dt)) as.character(dt$vk[ord]) else if ("venue" %in% names(dt)) normalise_cricket_venue_key(dt$venue[ord]) else rep("unk", n)
  vk_raw[is.na(vk_raw) | !nzchar(vk_raw)] <- "unk"
  vg_all <- paste0(vk_raw, "|", gn_all)

  # Optional JBB / team-expected anchor for JBB-neutralized cross-gender venue residual
  jbb_all <- if ("jbb_inn1_mu" %in% names(dt)) {
    as.numeric(dt$jbb_inn1_mu[ord])
  } else if (all(c("bat1_tm_inn_avg", "bwl1_tm_inn_conc") %in% names(dt))) {
    0.5 * (as.numeric(dt$bat1_tm_inn_avg[ord]) + as.numeric(dt$bwl1_tm_inn_conc[ord]))
  } else {
    rep(NA_real_, n)
  }

  s_par_i <- rep(NA_real_, n)
  s_par_p <- rep(NA_real_, n)
  sg_rows <- list()
  for (sg in unique(sg_all)) {
    ii <- which(sg_all == sg)
    ds <- ds_all[ii]; yi <- yi_all[ii]; yp <- yp_all[ii]
    si <- 0.0; sp <- 0.0; w <- 0.0; ld <- NA_real_; j <- 1L
    for (k in seq_along(ii)) {
      dc <- ds[k]
      if (!is.finite(dc)) next
      while (j < k && is.finite(ds[j]) && ds[j] < dc) {
        if (is.finite(yi[j]) && is.finite(yp[j])) {
          if (w > 0.0) {
            dec <- 0.5^(max(0.0, ds[j] - ld) / seg_hl)
            si <- si * dec; sp <- sp * dec; w <- w * dec
          }
          si <- si + yi[j]; sp <- sp + yp[j]; w <- w + 1.0; ld <- ds[j]
        }
        j <- j + 1L
      }
      if (w > 0.5 && is.finite(ld)) {
        dec <- 0.5^(max(0.0, dc - ld) / seg_hl)
        we <- w * dec
        if (we > 0.5) {
          s_par_i[ii[k]] <- (si * dec) / we
          s_par_p[ii[k]] <- (sp * dec) / we
        }
      }
    }
    while (j <= length(ii)) {
      if (is.finite(ds[j]) && is.finite(yi[j]) && is.finite(yp[j])) {
        if (w > 0.0) {
          dec <- 0.5^(max(0.0, ds[j] - ld) / seg_hl)
          si <- si * dec; sp <- sp * dec; w <- w * dec
        }
        si <- si + yi[j]; sp <- sp + yp[j]; w <- w + 1.0; ld <- ds[j]
      }
      j <- j + 1L
    }
    if (w > 0.0 && is.finite(ld)) {
      sg_rows[[length(sg_rows) + 1L]] <- data.table::data.table(
        seg6 = sg, last_date = as.Date(ld, origin = "1970-01-01"),
        s_inn = si, s_pp = sp, w = w
      )
    }
  }

  vi_365 <- rep(NA_real_, n)
  vp_365 <- rep(NA_real_, n)
  vn_365 <- numeric(n)
  vg_rows <- list()
  for (vk_i in unique(vg_all)) {
    ii <- which(vg_all == vk_i)
    ds <- ds_all[ii]; yi <- yi_all[ii]; yp <- yp_all[ii]
    si <- 0.0; sp <- 0.0; w <- 0.0; ld <- NA_real_; j <- 1L
    for (k in seq_along(ii)) {
      dc <- ds[k]
      if (!is.finite(dc)) next
      while (j < k && is.finite(ds[j]) && ds[j] < dc) {
        if (is.finite(yi[j]) && is.finite(yp[j])) {
          if (w > 0.0) {
            dec <- 0.5^(max(0.0, ds[j] - ld) / venue_hl)
            si <- si * dec; sp <- sp * dec; w <- w * dec
          }
          si <- si + yi[j]; sp <- sp + yp[j]; w <- w + 1.0; ld <- ds[j]
        }
        j <- j + 1L
      }
      pi_def <- if (is.finite(s_par_i[ii[k]])) s_par_i[ii[k]] else 150.0
      pp_def <- if (is.finite(s_par_p[ii[k]])) s_par_p[ii[k]] else 42.0
      if (w > 0.0 && is.finite(ld)) {
        dec <- 0.5^(max(0.0, dc - ld) / venue_hl)
        we <- w * dec
        vn_365[ii[k]] <- we
        vi_365[ii[k]] <- (si * dec + prior_n * pi_def) / (we + prior_n)
        vp_365[ii[k]] <- (sp * dec + prior_n * pp_def) / (we + prior_n)
      } else {
        vi_365[ii[k]] <- pi_def
        vp_365[ii[k]] <- pp_def
      }
    }
    while (j <= length(ii)) {
      if (is.finite(ds[j]) && is.finite(yi[j]) && is.finite(yp[j])) {
        if (w > 0.0) {
          dec <- 0.5^(max(0.0, ds[j] - ld) / venue_hl)
          si <- si * dec; sp <- sp * dec; w <- w * dec
        }
        si <- si + yi[j]; sp <- sp + yp[j]; w <- w + 1.0; ld <- ds[j]
      }
      j <- j + 1L
    }
    if (w > 0.0 && is.finite(ld)) {
      vg_rows[[length(vg_rows) + 1L]] <- data.table::data.table(
        vg_key = vk_i, last_date = as.Date(ld, origin = "1970-01-01"),
        s_inn = si, s_pp = sp, w = w
      )
    }
  }

  # Wave 5: Strictly causal (< match_date, date-batched) Cross-Gender Stadium Pitch Speed
  # Pools normalized scoring ratios inn1_runs / seg6_par_inn across ALL T20s at each stadium
  # (Men's + Women's, Club + Intl), tripling venue depth for Women's Internationals.
  par_i_ord <- ifelse(is.finite(s_par_i), s_par_i, 150.0)
  par_p_ord <- ifelse(is.finite(s_par_p), s_par_p, 42.0)
  xg_i180 <- par_i_ord
  xg_i365 <- par_i_ord
  xg_p180 <- par_p_ord
  xg_n180 <- numeric(n)
  xg_jr180 <- numeric(n)
  xg_rows <- list()

  for (vn in unique(vk_raw)) {
    if (!nzchar(vn) || identical(vn, "unk")) next
    ii <- which(vk_raw == vn)
    ds <- ds_all[ii]; yi <- yi_all[ii]; yp <- yp_all[ii]
    pi_v <- par_i_ord[ii]; pp_v <- par_p_ord[ii]; ji <- jbb_all[ii]
    s180_i <- 0.0; s180_p <- 0.0; s180_jr <- 0.0; w180 <- 0.0; ld180 <- NA_real_
    s365_i <- 0.0; w365 <- 0.0; ld365 <- NA_real_
    j <- 1L
    for (k in seq_along(ii)) {
      dc <- ds[k]
      if (!is.finite(dc)) next
      while (j < k && is.finite(ds[j]) && ds[j] < dc) {
        if (is.finite(yi[j]) && pi_v[j] > 60.0) {
          ri <- min(1.65, max(0.45, yi[j] / pi_v[j]))
          rp <- if (is.finite(yp[j])) min(1.85, max(0.35, yp[j] / max(20.0, pp_v[j]))) else 1.0
          jr <- if (is.finite(ji[j])) min(0.45, max(-0.45, (yi[j] - ji[j]) / pi_v[j])) else 0.0
          if (w180 > 0.0) {
            dec1 <- 0.5^(max(0.0, ds[j] - ld180) / xg_hl_180)
            s180_i <- s180_i * dec1; s180_p <- s180_p * dec1; s180_jr <- s180_jr * dec1; w180 <- w180 * dec1
          }
          s180_i <- s180_i + ri; s180_p <- s180_p + rp; s180_jr <- s180_jr + jr
          w180 <- w180 + 1.0; ld180 <- ds[j]
          if (w365 > 0.0) {
            dec2 <- 0.5^(max(0.0, ds[j] - ld365) / xg_hl_365)
            s365_i <- s365_i * dec2; w365 <- w365 * dec2
          }
          s365_i <- s365_i + ri; w365 <- w365 + 1.0; ld365 <- ds[j]
        }
        j <- j + 1L
      }
      if (w180 > 0.0 && is.finite(ld180)) {
        dec1 <- 0.5^(max(0.0, dc - ld180) / xg_hl_180)
        we1 <- w180 * dec1
        xg_n180[ii[k]] <- we1
        xg_i180[ii[k]] <- pi_v[k] * ((s180_i * dec1 + xg_prior_180 * 1.0) / (we1 + xg_prior_180))
        xg_p180[ii[k]] <- pp_v[k] * ((s180_p * dec1 + xg_prior_180 * 1.0) / (we1 + xg_prior_180))
        xg_jr180[ii[k]] <- pi_v[k] * ((s180_jr * dec1) / (we1 + xg_jres_prior))
      }
      if (w365 > 0.0 && is.finite(ld365)) {
        dec2 <- 0.5^(max(0.0, dc - ld365) / xg_hl_365)
        we2 <- w365 * dec2
        xg_i365[ii[k]] <- pi_v[k] * ((s365_i * dec2 + xg_prior_365 * 1.0) / (we2 + xg_prior_365))
      }
    }
    while (j <= length(ii)) {
      if (is.finite(ds[j]) && is.finite(yi[j]) && pi_v[j] > 60.0) {
        ri <- min(1.65, max(0.45, yi[j] / pi_v[j]))
        rp <- if (is.finite(yp[j])) min(1.85, max(0.35, yp[j] / max(20.0, pp_v[j]))) else 1.0
        jr <- if (is.finite(ji[j])) min(0.45, max(-0.45, (yi[j] - ji[j]) / pi_v[j])) else 0.0
        if (w180 > 0.0) {
          dec1 <- 0.5^(max(0.0, ds[j] - ld180) / xg_hl_180)
          s180_i <- s180_i * dec1; s180_p <- s180_p * dec1; s180_jr <- s180_jr * dec1; w180 <- w180 * dec1
        }
        s180_i <- s180_i + ri; s180_p <- s180_p + rp; s180_jr <- s180_jr + jr
        w180 <- w180 + 1.0; ld180 <- ds[j]
        if (w365 > 0.0) {
          dec2 <- 0.5^(max(0.0, ds[j] - ld365) / xg_hl_365)
          s365_i <- s365_i * dec2; w365 <- w365 * dec2
        }
        s365_i <- s365_i + ri; w365 <- w365 + 1.0; ld365 <- ds[j]
      }
      j <- j + 1L
    }
    if (w180 > 0.0 && is.finite(ld180)) {
      xg_rows[[length(xg_rows) + 1L]] <- data.table::data.table(
        vk            = vn,
        last_date_180 = as.Date(ld180, origin = "1970-01-01"),
        s180_i        = s180_i,
        s180_p        = s180_p,
        s180_jr       = s180_jr,
        w180          = w180,
        last_date_365 = as.Date(ld365, origin = "1970-01-01"),
        s365_i        = s365_i,
        w365          = w365
      )
    }
  }

  out_si <- rep(NA_real_, n); out_sp <- rep(NA_real_, n)
  out_vi <- rep(NA_real_, n); out_vp <- rep(NA_real_, n); out_vn <- numeric(n)
  out_xgi180 <- numeric(n); out_xgi365 <- numeric(n); out_xgp180 <- numeric(n)
  out_xgn180 <- numeric(n); out_xgjr180 <- numeric(n)
  out_si[ord] <- s_par_i; out_sp[ord] <- s_par_p
  out_vi[ord] <- vi_365;  out_vp[ord] <- vp_365; out_vn[ord] <- vn_365
  out_xgi180[ord] <- xg_i180; out_xgi365[ord] <- xg_i365; out_xgp180[ord] <- xg_p180
  out_xgn180[ord] <- xg_n180; out_xgjr180[ord] <- xg_jr180

  list(
    seg6_par_inn  = out_si,
    seg6_par_pp   = out_sp,
    vg_inn_365    = out_vi,
    vg_pp_365     = out_vp,
    vg_n_365      = out_vn,
    v_xg_inn_180  = out_xgi180,
    v_xg_inn_365  = out_xgi365,
    v_xg_pp_180   = out_xgp180,
    v_xg_n_180    = out_xgn180,
    v_xg_jres_180 = out_xgjr180,
    seg6_latest   = if (length(sg_rows) > 0L) data.table::rbindlist(sg_rows) else empty_sg,
    vg_latest     = if (length(vg_rows) > 0L) data.table::rbindlist(vg_rows) else empty_vg,
    xg_latest     = if (length(xg_rows) > 0L) data.table::rbindlist(xg_rows) else empty_xg
  )
}

# Internal: score live upcoming fixtures' gender-split 365d venue par & cross-gender pitch speed from lookups
.t20_props_score_vg365_from_lookups <- function(vk_v,
                                                gender_v,
                                                seg6_v,
                                                match_dates,
                                                lk,
                                                fallback_inn = NULL,
                                                fallback_pp = NULL,
                                                venue_hl = 365.0,
                                                seg_hl = 180.0,
                                                prior_n = 8.0,
                                                xg_hl_180 = 180.0,
                                                xg_hl_365 = 365.0,
                                                xg_prior_180 = 6.0,
                                                xg_prior_365 = 8.0,
                                                xg_jres_prior = 8.0) {
  n <- length(seg6_v)
  def_i <- if (!is.null(fallback_inn)) as.numeric(fallback_inn) else rep(150.0, n)
  def_p <- if (!is.null(fallback_pp))  as.numeric(fallback_pp)  else rep(42.0, n)
  def_i[!is.finite(def_i)] <- 150.0
  def_p[!is.finite(def_p)] <- 42.0

  sp_i <- def_i; sp_p <- def_p
  vi_o <- def_i; vp_o <- def_p; vn_o <- rep(0.0, n)
  xg_i180 <- def_i; xg_i365 <- def_i; xg_p180 <- def_p
  xg_n180 <- rep(0.0, n); xg_jr180 <- rep(0.0, n)
  if (n == 0L || is.null(lk)) {
    return(list(
      seg6_par_inn = sp_i, seg6_par_pp = sp_p,
      vg_inn_365 = vi_o, vg_pp_365 = vp_o, vg_n_365 = vn_o,
      v_xg_inn_180 = xg_i180, v_xg_inn_365 = xg_i365,
      v_xg_pp_180 = xg_p180, v_xg_n_180 = xg_n180, v_xg_jres_180 = xg_jr180
    ))
  }

  md <- as.Date(match_dates)
  if (!is.null(lk$vg365_seg6_latest) && nrow(lk$vg365_seg6_latest) > 0L) {
    sg_t <- lk$vg365_seg6_latest
    is_ <- match(seg6_v, sg_t$seg6)
    ok_s <- !is.na(is_) & !is.na(md)
    if (any(ok_s)) {
      idx <- which(ok_s)
      ds <- pmax(0.0, as.numeric(md[idx] - as.Date(sg_t$last_date[is_[idx]])))
      dec <- 0.5^(ds / seg_hl)
      we <- sg_t$w[is_[idx]] * dec
      v <- is.finite(we) & we > 0.5
      if (any(v)) {
        iv <- idx[v]; ivs <- is_[iv]; dv <- dec[v]; wv <- we[v]
        sp_i[iv] <- (sg_t$s_inn[ivs] * dv) / wv
        sp_p[iv] <- (sg_t$s_pp[ivs]  * dv) / wv
      }
    }
  }
  vi_o <- sp_i; vp_o <- sp_p
  xg_i180 <- sp_i; xg_i365 <- sp_i; xg_p180 <- sp_p
  vk_clean <- ifelse(is.na(vk_v) | !nzchar(vk_v), "unk", as.character(vk_v))

  if (!is.null(lk$vg365_venue_latest) && nrow(lk$vg365_venue_latest) > 0L) {
    vg_t <- lk$vg365_venue_latest
    ivg <- match(paste0(vk_clean, "|", gender_v), vg_t$vg_key)
    ok_v <- !is.na(ivg) & !is.na(md)
    if (any(ok_v)) {
      idx <- which(ok_v)
      dv <- pmax(0.0, as.numeric(md[idx] - as.Date(vg_t$last_date[ivg[idx]])))
      dec <- 0.5^(dv / venue_hl)
      we <- vg_t$w[ivg[idx]] * dec
      v <- is.finite(we) & we > 0.0
      if (any(v)) {
        iv <- idx[v]; ivv <- ivg[iv]; dc_v <- dec[v]; wv <- we[v]
        vn_o[iv] <- wv
        vi_o[iv] <- (vg_t$s_inn[ivv] * dc_v + prior_n * sp_i[iv]) / (wv + prior_n)
        vp_o[iv] <- (vg_t$s_pp[ivv]  * dc_v + prior_n * sp_p[iv]) / (wv + prior_n)
      }
    }
  }

  if (!is.null(lk$vg365_xg_latest) && nrow(lk$vg365_xg_latest) > 0L) {
    xg_t <- lk$vg365_xg_latest
    ixg <- match(vk_clean, xg_t$vk)
    ok_x <- !is.na(ixg) & !is.na(md) & vk_clean != "unk"
    if (any(ok_x)) {
      idx <- which(ok_x)
      d1 <- pmax(0.0, as.numeric(md[idx] - as.Date(xg_t$last_date_180[ixg[idx]])))
      dec1 <- 0.5^(d1 / xg_hl_180)
      we1 <- xg_t$w180[ixg[idx]] * dec1
      v1 <- is.finite(we1) & we1 > 0.0
      if (any(v1)) {
        iv <- idx[v1]; ivx <- ixg[iv]; dc1 <- dec1[v1]; wv1 <- we1[v1]
        xg_n180[iv]  <- wv1
        xg_i180[iv]  <- sp_i[iv] * ((xg_t$s180_i[ivx] * dc1 + xg_prior_180 * 1.0) / (wv1 + xg_prior_180))
        xg_p180[iv]  <- sp_p[iv] * ((xg_t$s180_p[ivx] * dc1 + xg_prior_180 * 1.0) / (wv1 + xg_prior_180))
        xg_jr180[iv] <- sp_i[iv] * ((xg_t$s180_jr[ivx] * dc1) / (wv1 + xg_jres_prior))
      }
      d2 <- pmax(0.0, as.numeric(md[idx] - as.Date(xg_t$last_date_365[ixg[idx]])))
      dec2 <- 0.5^(d2 / xg_hl_365)
      we2 <- xg_t$w365[ixg[idx]] * dec2
      v2 <- is.finite(we2) & we2 > 0.0
      if (any(v2)) {
        iv <- idx[v2]; ivx <- ixg[iv]; dc2 <- dec2[v2]; wv2 <- we2[v2]
        xg_i365[iv] <- sp_i[iv] * ((xg_t$s365_i[ivx] * dc2 + xg_prior_365 * 1.0) / (wv2 + xg_prior_365))
      }
    }
  }

  list(
    seg6_par_inn = sp_i, seg6_par_pp = sp_p,
    vg_inn_365 = vi_o, vg_pp_365 = vp_o, vg_n_365 = vn_o,
    v_xg_inn_180 = xg_i180, v_xg_inn_365 = xg_i365,
    v_xg_pp_180 = xg_p180, v_xg_n_180 = xg_n180, v_xg_jres_180 = xg_jr180
  )
}

# Internal: normalize tournament/series names across Cricsheet and Cricinfo
# (strips year/season tokens such as "2025/26" or "2026" for train/serve parity)
.t20_props_norm_event_key <- function(x) {
  s <- tolower(trimws(as.character(x)))
  s[is.na(s)] <- ""
  s <- gsub("\\b20[0-9]{2}(/|-)?([0-9]{2,4})?\\b", "", s)
  gsub("\\s+", " ", trimws(s))
}

# Internal: strictly causal (< match_date, date-batched) 45-day within-tournament
# Empirical-Bayes scoring-environment deviation vs 180-day segment baseline.
# Returns aligned historical columns AND compact latest state snapshots for live serving.
.t20_props_build_ev45_causal <- function(dt, hl = 45.0, prior_n = 12.0, seg_hl = 180.0) {
  n <- nrow(dt)
  empty_ev <- data.table::data.table(
    ev_key = character(0), last_date = as.Date(character(0)),
    s_six = numeric(0), s_pp = numeric(0), s_inn = numeric(0), w = numeric(0)
  )
  empty_sg <- data.table::data.table(
    seg6 = character(0), seg4 = character(0), last_date = as.Date(character(0)),
    s_six = numeric(0), s_pp = numeric(0), s_inn = numeric(0), w = numeric(0)
  )
  if (n == 0L || !all(c("match_date", "event_name", "total_sixes", "pp1_runs", "inn1_runs") %in% names(dt))) {
    return(list(
      ev45_six = rep(0.0, n), ev45_pp = rep(0.0, n), ev45_inn = rep(0.0, n),
      event_latest = empty_ev, seg_latest = empty_sg
    ))
  }

  dt_s <- if ("seg6" %in% names(dt)) dt else .t20_props_attach_fm_seg6(data.table::copy(data.table::as.data.table(dt)))
  dts <- as.Date(dt$match_date)
  ord <- order(dts, if ("match_id" %in% names(dt)) as.character(dt$match_id) else seq_len(n))
  ds_all <- as.numeric(dts[ord])
  y1_all <- as.numeric(dt$total_sixes[ord])
  y2_all <- as.numeric(dt$pp1_runs[ord])
  y3_all <- as.numeric(dt$inn1_runs[ord])
  sg_all <- as.character(dt_s$seg6[ord])
  ev_all <- .t20_props_norm_event_key(dt$event_name[ord])

  b_six <- rep(NA_real_, n)
  b_pp  <- rep(NA_real_, n)
  b_inn <- rep(NA_real_, n)
  sg_rows <- list()

  for (sg in unique(sg_all)) {
    ii <- which(sg_all == sg)
    ds <- ds_all[ii]; y1 <- y1_all[ii]; y2 <- y2_all[ii]; y3 <- y3_all[ii]
    s1 <- 0.0; s2 <- 0.0; s3 <- 0.0; w <- 0.0; ld <- NA_real_; j <- 1L
    for (k in seq_along(ii)) {
      dc <- ds[k]
      if (!is.finite(dc)) next
      while (j < k && is.finite(ds[j]) && ds[j] < dc) {
        if (is.finite(y1[j]) && is.finite(y2[j]) && is.finite(y3[j])) {
          if (w > 0.0) {
            dec <- 0.5^(max(0.0, ds[j] - ld) / seg_hl)
            s1 <- s1 * dec; s2 <- s2 * dec; s3 <- s3 * dec; w <- w * dec
          }
          s1 <- s1 + y1[j]; s2 <- s2 + y2[j]; s3 <- s3 + y3[j]; w <- w + 1.0
          ld <- ds[j]
        }
        j <- j + 1L
      }
      if (w >= 5.0 && is.finite(ld)) {
        dec <- 0.5^(max(0.0, dc - ld) / seg_hl)
        we <- w * dec
        if (we > 0.1) {
          b_six[ii[k]] <- (s1 * dec) / we
          b_pp[ii[k]]  <- (s2 * dec) / we
          b_inn[ii[k]] <- (s3 * dec) / we
        }
      }
    }
    # Flush remaining completed matches into latest state snapshot for live serving
    while (j <= length(ii)) {
      if (is.finite(ds[j]) && is.finite(y1[j]) && is.finite(y2[j]) && is.finite(y3[j])) {
        if (w > 0.0) {
          dec <- 0.5^(max(0.0, ds[j] - ld) / seg_hl)
          s1 <- s1 * dec; s2 <- s2 * dec; s3 <- s3 * dec; w <- w * dec
        }
        s1 <- s1 + y1[j]; s2 <- s2 + y2[j]; s3 <- s3 + y3[j]; w <- w + 1.0
        ld <- ds[j]
      }
      j <- j + 1L
    }
    if (w > 0.0 && is.finite(ld)) {
      sg_rows[[length(sg_rows) + 1L]] <- data.table::data.table(
        seg6 = sg, seg4 = sg, last_date = as.Date(ld, origin = "1970-01-01"),
        s_six = s1, s_pp = s2, s_inn = s3, w = w
      )
    }
  }

  e_six <- numeric(n)
  e_pp  <- numeric(n)
  e_inn <- numeric(n)
  ev_rows <- list()

  for (ky in unique(ev_all)) {
    if (!nzchar(ky)) next
    ii <- which(ev_all == ky)
    ds <- ds_all[ii]; y1 <- y1_all[ii]; y2 <- y2_all[ii]; y3 <- y3_all[ii]
    s1 <- 0.0; s2 <- 0.0; s3 <- 0.0; w <- 0.0; ld <- NA_real_; j <- 1L
    for (k in seq_along(ii)) {
      dc <- ds[k]
      if (!is.finite(dc)) next
      while (j < k && is.finite(ds[j]) && ds[j] < dc) {
        if (is.finite(y1[j]) && is.finite(y2[j]) && is.finite(y3[j])) {
          if (w > 0.0) {
            dec <- 0.5^(max(0.0, ds[j] - ld) / hl)
            s1 <- s1 * dec; s2 <- s2 * dec; s3 <- s3 * dec; w <- w * dec
          }
          s1 <- s1 + y1[j]; s2 <- s2 + y2[j]; s3 <- s3 + y3[j]; w <- w + 1.0
          ld <- ds[j]
        }
        j <- j + 1L
      }
      if (w > 0.0 && is.finite(ld) && is.finite(b_six[ii[k]])) {
        dec <- 0.5^(max(0.0, dc - ld) / hl)
        we <- w * dec
        if (we > 0.1) {
          sh <- we / (we + prior_n)
          e_six[ii[k]] <- sh * (log(pmax(0.5, (s1 * dec) / we)) - log(pmax(0.5, b_six[ii[k]])))
          e_pp[ii[k]]  <- sh * ((s2 * dec) / we - b_pp[ii[k]])
          e_inn[ii[k]] <- sh * ((s3 * dec) / we - b_inn[ii[k]])
        }
      }
    }
    while (j <= length(ii)) {
      if (is.finite(ds[j]) && is.finite(y1[j]) && is.finite(y2[j]) && is.finite(y3[j])) {
        if (w > 0.0) {
          dec <- 0.5^(max(0.0, ds[j] - ld) / hl)
          s1 <- s1 * dec; s2 <- s2 * dec; s3 <- s3 * dec; w <- w * dec
        }
        s1 <- s1 + y1[j]; s2 <- s2 + y2[j]; s3 <- s3 + y3[j]; w <- w + 1.0
        ld <- ds[j]
      }
      j <- j + 1L
    }
    if (w > 0.0 && is.finite(ld)) {
      ev_rows[[length(ev_rows) + 1L]] <- data.table::data.table(
        ev_key = ky, last_date = as.Date(ld, origin = "1970-01-01"),
        s_six = s1, s_pp = s2, s_inn = s3, w = w
      )
    }
  }

  out_six <- numeric(n); out_pp <- numeric(n); out_inn <- numeric(n)
  out_six[ord] <- e_six
  out_pp[ord]  <- e_pp
  out_inn[ord] <- e_inn

  list(
    ev45_six     = out_six,
    ev45_pp      = out_pp,
    ev45_inn     = out_inn,
    event_latest = if (length(ev_rows) > 0L) data.table::rbindlist(ev_rows) else empty_ev,
    seg_latest   = if (length(sg_rows) > 0L) data.table::rbindlist(sg_rows) else empty_sg
  )
}

# Internal: score live upcoming fixtures' 45-day within-tournament EB deviations
# from compact lookup snapshots (100% train/serve parity; graceful 0.0 fallback)
.t20_props_score_ev45_from_lookups <- function(event_names,
                                               seg4_v = NULL,
                                               match_dates,
                                               lk,
                                               hl = 45.0,
                                               prior_n = 12.0,
                                               seg_hl = 180.0,
                                               seg6_v = NULL) {
  seg_v <- if (!is.null(seg6_v)) as.character(seg6_v) else as.character(seg4_v)
  n <- length(seg_v)
  z0 <- rep(0.0, n)
  if (n == 0L || is.null(lk) || is.null(lk$ev45_event_latest) || is.null(lk$ev45_seg_latest) ||
      nrow(lk$ev45_event_latest) == 0L || nrow(lk$ev45_seg_latest) == 0L) {
    return(list(ev45_six = z0, ev45_pp = z0, ev45_inn = z0))
  }
  ev_k <- .t20_props_norm_event_key(event_names)
  ev_t <- lk$ev45_event_latest
  sg_t <- lk$ev45_seg_latest
  sg_key_tbl <- if ("seg6" %in% names(sg_t)) as.character(sg_t$seg6) else as.character(sg_t$seg4)
  ie <- match(ev_k, ev_t$ev_key)
  is_ <- match(seg_v, sg_key_tbl)
  # Graceful fallback if legacy seg4 query hits seg6 table (e.g. "M_intl" -> "M_intl_assoc")
  miss_s <- is.na(is_) & (seg_v %in% c("M_intl", "F_intl"))
  if (any(miss_s)) {
    is_[miss_s] <- match(paste0(seg_v[miss_s], "_assoc"), sg_key_tbl)
  }
  md <- as.Date(match_dates)

  out_six <- z0; out_pp <- z0; out_inn <- z0
  ok <- !is.na(ie) & !is.na(is_) & !is.na(md)
  if (!any(ok)) return(list(ev45_six = out_six, ev45_pp = out_pp, ev45_inn = out_inn))

  idx <- which(ok)
  de <- pmax(0.0, as.numeric(md[idx] - as.Date(ev_t$last_date[ie[idx]])))
  ds <- pmax(0.0, as.numeric(md[idx] - as.Date(sg_t$last_date[is_[idx]])))
  dec_e <- 0.5^(de / hl)
  dec_s <- 0.5^(ds / seg_hl)
  we <- ev_t$w[ie[idx]] * dec_e
  ws <- sg_t$w[is_[idx]] * dec_s
  valid <- is.finite(we) & is.finite(ws) & we > 0.1 & ws >= 5.0
  if (any(valid)) {
    iv <- idx[valid]
    we_v <- we[valid]; ws_v <- ws[valid]
    de_v <- dec_e[valid]; ds_v <- dec_s[valid]
    ie_v <- ie[iv]; is_v <- is_[iv]
    sh <- we_v / (we_v + prior_n)
    b6 <- (sg_t$s_six[is_v] * ds_v) / ws_v
    bp <- (sg_t$s_pp[is_v]  * ds_v) / ws_v
    bi <- (sg_t$s_inn[is_v] * ds_v) / ws_v
    out_six[iv] <- sh * (log(pmax(0.5, (ev_t$s_six[ie_v] * de_v) / we_v)) - log(pmax(0.5, b6)))
    out_pp[iv]  <- sh * ((ev_t$s_pp[ie_v]  * de_v) / we_v - bp)
    out_inn[iv] <- sh * ((ev_t$s_inn[ie_v] * de_v) / we_v - bi)
  }
  out_six[!is.finite(out_six)] <- 0.0
  out_pp[!is.finite(out_pp)]   <- 0.0
  out_inn[!is.finite(out_inn)] <- 0.0
  list(ev45_six = out_six, ev45_pp = out_pp, ev45_inn = out_inn)
}

# Internal: strictly causal (< match_date, date-batched) seg6 residual EWMA.
# Uses exact Jensen-free ratio log(sum_y / sum_mu) for Sixes and additive residual
# EWMA for PP1/Inn1. Returns calibrated multipliers/offsets and compact seg6 state.
.t20_props_build_res45_causal <- function(dt,
                                          mu_six_raw,
                                          mu_pp_raw,
                                          mu_inn_raw,
                                          hl = 45.0,
                                          prior_n = 30.0,
                                          prior_map = NULL) {
  n <- nrow(dt)
  empty_st <- data.table::data.table(
    seg6 = character(0L), seg4 = character(0L), last_date = as.Date(character(0L)),
    ss_y = numeric(0L), ss_m = numeric(0L),
    sp = numeric(0L), si = numeric(0L), w = numeric(0L)
  )
  if (n == 0L || !all(c("match_date", "total_sixes", "pp1_runs", "inn1_runs") %in% names(dt))) {
    return(list(
      mult_six = rep(1.0, n), add_pp = rep(0.0, n), add_inn = rep(0.0, n),
      seg_latest = empty_st
    ))
  }

  dt_s <- if ("seg6" %in% names(dt)) dt else .t20_props_attach_fm_seg6(data.table::copy(data.table::as.data.table(dt)))
  dts <- as.Date(dt$match_date)
  ord <- order(dts, if ("match_id" %in% names(dt)) as.character(dt$match_id) else seq_len(n))
  ds_all <- as.numeric(dts[ord])
  y1_all <- as.numeric(dt$total_sixes[ord])
  y2_all <- as.numeric(dt$pp1_runs[ord])
  y3_all <- as.numeric(dt$inn1_runs[ord])
  m1_all <- as.numeric(mu_six_raw[ord])
  m2_all <- as.numeric(mu_pp_raw[ord])
  m3_all <- as.numeric(mu_inn_raw[ord])
  sg_all <- as.character(dt_s$seg6[ord])

  mult_s <- rep(1.0, n)
  add_p  <- numeric(n)
  add_i  <- numeric(n)
  st_rows <- list()

  for (sg in unique(sg_all)) {
    pr_sg <- if (!is.null(prior_map) && (sg %in% names(prior_map))) as.numeric(prior_map[[sg]]) else as.numeric(prior_n)
    ii <- which(sg_all == sg)
    ds <- ds_all[ii]
    y1 <- y1_all[ii]; y2 <- y2_all[ii]; y3 <- y3_all[ii]
    m1 <- m1_all[ii]; m2 <- m2_all[ii]; m3 <- m3_all[ii]
    ss_y <- 0.0; ss_m <- 0.0; sp <- 0.0; si <- 0.0; w <- 0.0; ld <- NA_real_; j <- 1L
    for (k in seq_along(ii)) {
      dc <- ds[k]
      if (!is.finite(dc)) next
      while (j < k && is.finite(ds[j]) && ds[j] < dc) {
        if (is.finite(y1[j]) && is.finite(y2[j]) && is.finite(y3[j]) &&
            is.finite(m1[j]) && is.finite(m2[j]) && is.finite(m3[j]) && m1[j] > 0.0) {
          if (w > 0.0) {
            dec <- 0.5^(max(0.0, ds[j] - ld) / hl)
            ss_y <- ss_y * dec; ss_m <- ss_m * dec
            sp <- sp * dec; si <- si * dec; w <- w * dec
          }
          ss_y <- ss_y + y1[j]; ss_m <- ss_m + m1[j]
          sp <- sp + (y2[j] - m2[j])
          si <- si + (y3[j] - m3[j])
          w <- w + 1.0
          ld <- ds[j]
        }
        j <- j + 1L
      }
      if (w > 0.0 && is.finite(ld)) {
        dec <- 0.5^(max(0.0, dc - ld) / hl)
        we <- w * dec
        if (we > 0.1) {
          sh <- we / (we + pr_sg)
          lrat <- log(pmax(0.5, ss_y * dec) / pmax(0.5, ss_m * dec))
          mult_s[ii[k]] <- exp(pmin(0.4, pmax(-0.4, sh * lrat)))
          add_p[ii[k]]  <- sh * (sp * dec) / we
          add_i[ii[k]]  <- sh * (si * dec) / we
        }
      }
    }
    # Flush remaining completed rows into latest state snapshot for live serving
    while (j <= length(ii)) {
      if (is.finite(ds[j]) && is.finite(y1[j]) && is.finite(y2[j]) && is.finite(y3[j]) &&
          is.finite(m1[j]) && is.finite(m2[j]) && is.finite(m3[j]) && m1[j] > 0.0) {
        if (w > 0.0) {
          dec <- 0.5^(max(0.0, ds[j] - ld) / hl)
          ss_y <- ss_y * dec; ss_m <- ss_m * dec
          sp <- sp * dec; si <- si * dec; w <- w * dec
        }
        ss_y <- ss_y + y1[j]; ss_m <- ss_m + m1[j]
        sp <- sp + (y2[j] - m2[j])
        si <- si + (y3[j] - m3[j])
        w <- w + 1.0
        ld <- ds[j]
      }
      j <- j + 1L
    }
    if (w > 0.0 && is.finite(ld)) {
      st_rows[[length(st_rows) + 1L]] <- data.table::data.table(
        seg6 = sg, seg4 = sg, last_date = as.Date(ld, origin = "1970-01-01"),
        ss_y = ss_y, ss_m = ss_m, sp = sp, si = si, w = w
      )
    }
  }

  out_mult <- rep(1.0, n); out_pp <- numeric(n); out_inn <- numeric(n)
  out_mult[ord] <- mult_s
  out_pp[ord]   <- add_p
  out_inn[ord]  <- add_i
  list(
    mult_six   = out_mult,
    add_pp     = out_pp,
    add_inn    = out_inn,
    seg_latest = if (length(st_rows) > 0L) data.table::rbindlist(st_rows) else empty_st
  )
}

# Internal: score live upcoming fixtures' seg6 (or legacy seg4) residual EWMA from snapshot.
# Guards de >= 0 so historical backtest rows prior to last_date never leak future state.
.t20_props_score_res45_from_state <- function(seg4_v = NULL,
                                              match_dates,
                                              res45_seg_latest,
                                              hl = 45.0,
                                              prior_n = 30.0,
                                              seg6_v = NULL,
                                              prior_map = NULL) {
  seg_v <- if (!is.null(seg6_v)) as.character(seg6_v) else as.character(seg4_v)
  n <- length(seg_v)
  m1 <- rep(1.0, n); z0 <- rep(0.0, n)
  if (n == 0L || is.null(res45_seg_latest) || is.null(match_dates) ||
      nrow(res45_seg_latest) == 0L) {
    return(list(mult_six = m1, add_pp = z0, add_inn = z0))
  }
  st <- data.table::as.data.table(res45_seg_latest)
  st_key <- if ("seg6" %in% names(st)) as.character(st$seg6) else as.character(st$seg4)
  is_ <- match(seg_v, st_key)
  # Backward compatibility: map seg6 query onto legacy seg4 snapshot if needed
  miss_s <- is.na(is_) & grepl("_intl_(fm|assoc)$", seg_v)
  if (any(miss_s)) {
    is_[miss_s] <- match(sub("_intl_(fm|assoc)$", "_intl", seg_v[miss_s]), st_key)
  }
  md <- as.Date(match_dates)
  out_m <- m1; out_p <- z0; out_i <- z0
  ok <- !is.na(is_) & !is.na(md)
  if (!any(ok)) return(list(mult_six = out_m, add_pp = out_p, add_inn = out_i))

  idx <- which(ok)
  de <- as.numeric(md[idx] - as.Date(st$last_date[is_[idx]]))
  dec <- 0.5^(pmax(0.0, de) / hl)
  we <- st$w[is_[idx]] * dec
  valid <- is.finite(de) & de >= 0.0 & is.finite(we) & we > 0.1
  if (any(valid)) {
    iv <- idx[valid]
    is_v <- is_[iv]; dec_v <- dec[valid]; we_v <- we[valid]
    pr_v <- if (!is.null(prior_map)) {
      vapply(seg_v[iv], function(sg) {
        if (sg %in% names(prior_map)) as.numeric(prior_map[[sg]]) else as.numeric(prior_n)
      }, numeric(1L))
    } else rep(as.numeric(prior_n), length(iv))
    sh <- we_v / (we_v + pr_v)
    lrat <- log(pmax(0.5, st$ss_y[is_v] * dec_v) / pmax(0.5, st$ss_m[is_v] * dec_v))
    out_m[iv] <- exp(pmin(0.4, pmax(-0.4, sh * lrat)))
    out_p[iv] <- sh * (st$sp[is_v] * dec_v) / we_v
    out_i[iv] <- sh * (st$si[is_v] * dec_v) / we_v
  }
  out_m[!is.finite(out_m)] <- 1.0
  out_p[!is.finite(out_p)] <- 0.0
  out_i[!is.finite(out_i)] <- 0.0
  list(mult_six = out_m, add_pp = out_p, add_inn = out_i)
}

# Core raw numeric features cleaned and imputed via seg6-conditional median (tier-anchored for Elo)
.t20_props_num_cols <- c(
  "is_female", "is_club", "is_night_clean", "is_dew_belt",
  "bat1_is_fm", "bwl1_is_fm", "fm_bat_minus_bwl", "both_fm", "any_assoc",
  "elevation_km", "air_density_idx", "dew_index", "temp_mean",
  "diurnal_range", "precip_total",
  "humidity_mean", "wind_max_kmh", "cloud_cover",
  "v_n_matches", "v_sixes_pg", "v_pp1_runs_pg", "v_inn1_runs_pg",
  "v_six_rate", "v_four_rate", "v_rpo", "v_wkt_rate",
  "vg_inn_365", "vg_pp_365", "vg_n_365", "seg6_par_inn", "seg6_par_pp",
  "venue_run_rate_skill", "venue_wicket_rate_skill",
  "venue_boundary_rate", "venue_dot_rate",
  "bat1_tm_six_rate", "bat1_tm_rpo", "bat1_tm_pp_avg", "bat1_tm_inn_avg",
  "bwl1_tm_six_conc", "bwl1_tm_rpo_conc", "bwl1_tm_pp_conc", "bwl1_tm_inn_conc",
  "bat2_tm_six_rate", "bat2_tm_rpo", "bat2_tm_pp_avg", "bat2_tm_inn_avg",
  "bwl2_tm_six_conc", "bwl2_tm_rpo_conc", "bwl2_tm_pp_conc", "bwl2_tm_inn_conc",
  "bat1_xi_six_r", "bat1_xi_bnd_r", "bat1_xi_sr", "bat1_xi_pp_sr",
  "bwl1_xi_six_c", "bwl1_xi_rpb_c", "bwl1_xi_wkt_r", "bwl1_xi_pp_rpb",
  "bat2_xi_six_r", "bat2_xi_sr", "bwl2_xi_six_c", "bwl2_xi_rpb_c",
  "both_tm_six_sum", "both_xi_six_sum",
  "bat1_elo", "bwl1_elo", "elo_bat1_diff", "elo_abs_gap", "elo_match_qual"
)

# Exact XGBoost feature set (order preserved for booster parity)
.t20_props_xgb_col_order <- c(
  "is_female", "is_club", "is_night_clean", "is_dew_belt", "night_dew", "night_diurnal",
  "bat1_is_fm", "bwl1_is_fm", "fm_bat_minus_bwl", "both_fm", "any_assoc",
  "bat1_chose_bat", "chose_x_night", "chose_x_dew", "chose_x_club",
  "elevation_km", "air_density_idx", "alt_x_male", "dew_index",
  "temp_mean", "diurnal_range", "precip_total", "humidity_mean", "wind_max_kmh", "cloud_cover",
  "v_n_matches", "log_v_n", "v_sixes_pg", "v_pp1_runs_pg", "v_inn1_runs_pg",
  "vg_inn_365", "vg_pp_365", "vg_n_365", "seg6_par_inn", "seg6_par_pp",
  "v_six_rate", "v_four_rate", "v_rpo", "v_wkt_rate",
  "six_per_run_venue", "four_to_six_ratio",
  "venue_run_rate_skill", "venue_wicket_rate_skill", "venue_boundary_rate", "venue_dot_rate",
  "bat1_tm_six_rate", "bat1_tm_rpo", "bat1_tm_pp_avg", "bat1_tm_inn_avg",
  "bwl1_tm_six_conc", "bwl1_tm_rpo_conc", "bwl1_tm_pp_conc", "bwl1_tm_inn_conc",
  "bat2_tm_six_rate", "bat2_tm_rpo", "bat2_tm_pp_avg", "bat2_tm_inn_avg",
  "bwl2_tm_six_conc", "bwl2_tm_rpo_conc", "bwl2_tm_pp_conc", "bwl2_tm_inn_conc",
  "bat1_xi_six_r", "bat1_xi_bnd_r", "bat1_xi_sr", "bat1_xi_pp_sr",
  "bwl1_xi_six_c", "bwl1_xi_rpb_c", "bwl1_xi_wkt_r", "bwl1_xi_pp_rpb",
  "bat2_xi_six_r", "bat2_xi_sr", "bwl2_xi_six_c", "bwl2_xi_rpb_c",
  "both_tm_six_sum", "both_xi_six_sum", "inn1_xi_sr_edge", "pp1_xi_edge",
  "inn1_tm_rpo_sum", "inn2_tm_rpo_sum", "both_tm_rpo_sum",
  "exp_six_inn1", "exp_six_inn2", "exp_six_asymm",
  "exp_six_tm_inn1", "exp_six_tm_inn2",
  "exp_pp1_tm", "exp_inn1_tm", "exp_inn2_tm", "six_phys_idx",
  "bat1_elo", "bwl1_elo", "elo_bat1_diff", "elo_abs_gap", "elo_match_qual",
  "qual_x_gap", "elo_bat1_neg", "elo_bat1_pos", "elo_gap_sq", "qual_x_neg"
)

# Fallback elevation map (meters) when sportweather is unavailable
.t20_props_fallback_elev_m <- list(
  c("wanderers", 1753), c("johannesburg", 1753), c("nairobi", 1661),
  c("windhoek", 1656), c("benoni", 1645), c("willowmoore", 1645),
  c("harare", 1483), c("takashinga", 1483), c("centurion", 1453),
  c("supersport", 1453), c("bloemfontein", 1395), c("mangaung", 1395),
  c("kigali", 1390), c("gahanga", 1390), c("potchefstroom", 1350),
  c("bulawayo", 1347), c("kirtipur", 1320), c("tribhuvan", 1320),
  c("dharamsala", 1317), c("hpca", 1317), c("kimberley", 1184),
  c("chinnaswamy", 920), c("bengaluru", 920), c("bangalore", 920),
  c("ranchi", 651), c("dehradun", 640), c("manuka", 577), c("canberra", 577),
  c("pune", 560), c("holkar", 553), c("indore", 553), c("rawalpindi", 508),
  c("uppal", 505), c("hyderabad", 505), c("pallekele", 470), c("kandy", 470),
  c("jaipur", 431), c("sawai mansingh", 431), c("mohali", 321),
  c("mullanpur", 321), c("nagpur", 310), c("raipur", 298),
  c("gaddafi", 217), c("lahore", 217), c("arun jaitley", 216), c("delhi", 216),
  c("dambulla", 175), c("grand prairie", 158), c("dallas", 158),
  c("boland", 135), c("paarl", 135), c("al amerat", 130), c("multan", 125),
  c("ekana", 123), c("lucknow", 123), c("edgbaston", 115), c("headingley", 72),
  c("narendra modi", 53), c("ahmedabad", 53), c("eden park", 45),
  c("bellerive", 25), c("blundstone", 25), c("hobart", 25),
  c("adelaide", 34), c("sydney", 36), c("scg", 36), c("showground", 20),
  c("engie", 20), c("gabba", 20), c("brisbane", 20), c("mcg", 16),
  c("melbourne", 16), c("docklands", 12), c("marvel", 12),
  c("optus", 18), c("perth", 18), c("waca", 18),
  c("dubai", 15), c("sharjah", 12), c("abu dhabi", 12), c("zayed", 12),
  c("wankhede", 10), c("mumbai", 10), c("eden gardens", 9), c("kolkata", 9),
  c("kingsmead", 8), c("durban", 8), c("newlands", 25), c("cape town", 25),
  c("chepauk", 7), c("chennai", 7), c("mirpur", 12), c("colombo", 8)
)

.t20_props_lookup_elev_m <- function(venues) {
  v_chr <- as.character(venues)
  u_v <- unique(v_chr[!is.na(v_chr) & nzchar(trimws(v_chr))])
  out_map <- stats::setNames(rep(NA_real_, length(u_v)), u_v)

  if (length(u_v) > 0L && requireNamespace("sportweather", quietly = TRUE)) {
    sw_fn <- tryCatch(getExportedValue("sportweather", "sw_lookup_venue"), error = function(e) NULL)
    if (is.function(sw_fn)) {
      for (vn in u_v) {
        hit <- tryCatch(sw_fn(vn, sport = "cricket"), error = function(e) NULL)
        if (!is.null(hit) && nrow(hit) > 0L &&
            "elevation_m" %in% names(hit) && is.finite(hit$elevation_m[1L])) {
          out_map[[vn]] <- as.numeric(hit$elevation_m[1L])
        }
      }
    }
  }

  for (vn in u_v) {
    if (is.finite(out_map[[vn]])) next
    vl <- tolower(vn)
    for (rule in .t20_props_fallback_elev_m) {
      if (grepl(rule[[1L]], vl, fixed = TRUE)) {
        out_map[[vn]] <- as.numeric(rule[[2L]])
        break
      }
    }
  }

  res <- rep(NA_real_, length(v_chr))
  ok <- !is.na(v_chr) & nzchar(trimws(v_chr))
  if (any(ok)) res[ok] <- unname(out_map[v_chr[ok]])
  res
}

# Additional Wave 5 numeric columns imputed via seg6-conditional median (kept separate from
# .t20_props_xgb_col_order so Club/Franchise & PP1/Sixes remain 100% bit-identical to Wave 4)
.t20_props_w5_num_cols <- c(
  "bat1_is_home",
  "v_xg_inn_180", "v_xg_inn_365", "v_xg_pp_180", "v_xg_n_180", "v_xg_jres_180",
  "bat1_pr2_wbat8", "bwl1_pr2_wbwl6",
  "bat1_pr2_stars", "bwl1_pr2_stars",
  "bat1_pr2_shock", "bwl1_pr2_shock"
)

# Lean Wave 5 International 1st-Innings Runs feature set (verified strictly <= 2024 TUNE)
.T20_PROPS_W5_INN1_FEATS <- c(
  "is_female", "is_club", "both_fm", "fm_bat_minus_bwl",
  "bat1_chose_bat", "chose_bat_c", "chose_bat_x_night", "chose_bat_x_elo",
  "is_night_clean", "bat1_is_home",
  "elevation_km", "dew_index", "temp_mean", "humidity_mean",
  "elo_bat1_diff", "elo_match_qual",
  "jbb_inn1_mu", "jbb_wkts1_mu", "jbb_inn1_edge", "jbb_pp1_mu",
  "vg_inn_365", "v_xg_inn_180", "v_xg_inn_365", "v_xg_jres_180", "v_xg_vs_jbb",
  "seg6_par_inn", "ev45_inn",
  "bat1_pr2_wbat8", "bwl1_pr2_wbwl6", "pr2_inn1_matchup", "pr2_inn1_shock_net",
  "bat1_pr2_stars", "bwl1_pr2_stars",
  "bat1_xi_sr", "bwl1_xi_rpb_c", "bwl1_xi_wkt_r",
  "exp_inn1_tm", "inn1_xi_sr_edge", "v_wkt_rate"
)

# Internal: JBB / team-expected anchor for Wave 5 Inn1 JBB-residual head
.t20_props_inn1_anchor <- function(dt) {
  n <- nrow(dt)
  par_i <- if ("seg6_par_inn" %in% names(dt)) as.numeric(dt$seg6_par_inn) else rep(150.0, n)
  par_i[!is.finite(par_i)] <- 150.0
  a <- if ("jbb_inn1_mu" %in% names(dt)) as.numeric(dt$jbb_inn1_mu) else rep(NA_real_, n)
  if (any(!is.finite(a)) && ("exp_inn1_tm" %in% names(dt))) {
    et <- as.numeric(dt$exp_inn1_tm)
    miss <- !is.finite(a) & is.finite(et)
    a[miss] <- et[miss]
  }
  a[!is.finite(a)] <- par_i[!is.finite(a)]
  a
}

# Internal: weighted standardized L2 Ridge regression (exact sklearn StandardScaler + Ridge parity)
.t20_props_fit_w_ridge <- function(X_mat, y_vec, w_vec, alpha = 200.0) {
  X <- as.matrix(X_mat)
  storage.mode(X) <- "double"
  y <- as.numeric(y_vec)
  w <- pmax(0.0, as.numeric(w_vec))
  n <- nrow(X); p <- ncol(X)
  feat_names <- colnames(X)

  if (n == 0L || p == 0L || sum(w) <= 0.0) {
    return(list(
      feats     = feat_names,
      center    = rep(0.0, p),
      scale     = rep(1.0, p),
      intercept = if (length(y) > 0L && any(is.finite(y))) mean(y[is.finite(y)]) else 0.0,
      beta      = rep(0.0, p)
    ))
  }

  ctr <- colMeans(X)
  Xc_unw <- sweep(X, 2L, ctr, "-")
  scl <- sqrt(colMeans(Xc_unw^2))
  scl[!is.finite(scl) | scl < 1e-12] <- 1.0
  Xs <- sweep(Xc_unw, 2L, scl, "/")

  w_sum <- sum(w)
  x_bar <- as.numeric(crossprod(w, Xs)) / w_sum
  y_bar <- sum(w * y) / w_sum
  X_wc <- sweep(Xs, 2L, x_bar, "-")
  y_wc <- y - y_bar

  Xw <- X_wc * sqrt(w)
  A <- crossprod(Xw)
  diag(A) <- diag(A) + as.numeric(alpha)
  rhs <- as.numeric(crossprod(X_wc, w * y_wc))
  beta <- tryCatch(
    as.numeric(solve(A, rhs)),
    error = function(e) {
      diag(A) <- diag(A) + 1e-3
      as.numeric(solve(A, rhs))
    }
  )
  beta[!is.finite(beta)] <- 0.0
  intercept <- y_bar - sum(x_bar * beta)

  list(
    feats     = feat_names,
    center    = ctr,
    scale     = scl,
    intercept = intercept,
    beta      = beta
  )
}

.t20_props_predict_w_ridge <- function(rg, X_mat) {
  if (is.null(rg)) return(rep(NA_real_, nrow(X_mat)))
  X <- as.matrix(X_mat[, rg$feats, drop = FALSE])
  storage.mode(X) <- "double"
  Xs <- sweep(sweep(X, 2L, rg$center, "-"), 2L, rg$scale, "/")
  as.numeric(rg$intercept + Xs %*% rg$beta)
}

# Internal: fit Wave 5 Elite-vs-Associate Decoupled International Inn1 Head
# Blends 50% EliteSplit_JBB_Resid (alpha=200, xgb_w=0.40, depth=2) +
#        50% EliteSplit_Direct_Lean (alpha=180, xgb_w=0.45, depth=3)
# Regime borrowing:
#   - M_intl_fm (w=3.0) borrows from M_club (w=0.40)
#   - F_intl_fm (w=3.0) borrows from F_club (w=0.50)
#   - M_intl_assoc: pure M_intl_assoc
#   - F_intl_assoc: pure F_intl_assoc
.t20_props_fit_w5_inn1_intl <- function(dt_tr,
                                        ref_yr,
                                        seeds = c(42L, 101L),
                                        nthread = 6L,
                                        hl_yr = 2.5,
                                        ridge_alpha_resid = 200.0,
                                        ridge_alpha_direct = 180.0,
                                        xgb_w_resid = 0.40,
                                        xgb_w_direct = 0.45,
                                        blend_w_resid = 0.50) {
  w5_feats <- intersect(.T20_PROPS_W5_INN1_FEATS, names(dt_tr))
  X_all <- as.matrix(dt_tr[, ..w5_feats])
  storage.mode(X_all) <- "double"
  X_all[!is.finite(X_all)] <- 0.0

  y_tr <- as.numeric(dt_tr$inn1_runs)
  anc_tr <- .t20_props_inn1_anchor(dt_tr)
  y_res_tr <- y_tr - anc_tr
  w_tr <- 0.5^(pmax(0.0, as.numeric(ref_yr) - as.numeric(dt_tr$match_year)) / hl_yr)
  sg_tr <- as.character(dt_tr$seg6)

  min_n_ridge <- min(80L, max(12L, floor(nrow(dt_tr) * 0.05)))
  min_n_xgb   <- min(150L, max(20L, floor(nrow(dt_tr) * 0.15)))

  regime_specs <- list(
    M_intl_fm    = list(segs = c("M_intl_fm", "M_club"), w_primary = 3.0, w_borrow = 0.40),
    F_intl_fm    = list(segs = c("F_intl_fm", "F_club"), w_primary = 3.0, w_borrow = 0.50),
    M_intl_assoc = list(segs = c("M_intl_assoc"),        w_primary = 1.0, w_borrow = 1.00),
    F_intl_assoc = list(segs = c("F_intl_assoc"),        w_primary = 1.0, w_borrow = 1.00)
  )

  resid_ridge <- list()
  direct_ridge <- list()
  for (sg in names(regime_specs)) {
    sp <- regime_specs[[sg]]
    idx <- which(sg_tr %in% sp$segs)
    if (length(idx) >= min_n_ridge) {
      ew <- ifelse(sg_tr[idx] == sg, sp$w_primary, sp$w_borrow)
      wt <- w_tr[idx] * ew
      resid_ridge[[sg]]  <- .t20_props_fit_w_ridge(X_all[idx, , drop = FALSE], y_res_tr[idx], wt, alpha = ridge_alpha_resid)
      direct_ridge[[sg]] <- .t20_props_fit_w_ridge(X_all[idx, , drop = FALSE], y_tr[idx],     wt, alpha = ridge_alpha_direct)
    } else {
      resid_ridge[[sg]]  <- NULL
      direct_ridge[[sg]] <- NULL
    }
  }

  # Graceful fallback pooled Ridge for ultra-small synthetic segments
  intl_idx <- which(dt_tr$is_club < 0.5)
  fb_idx <- if (length(intl_idx) >= 12L) intl_idx else seq_len(nrow(dt_tr))
  resid_ridge_fallback  <- .t20_props_fit_w_ridge(X_all[fb_idx, , drop = FALSE], y_res_tr[fb_idx], w_tr[fb_idx], alpha = ridge_alpha_resid)
  direct_ridge_fallback <- .t20_props_fit_w_ridge(X_all[fb_idx, , drop = FALSE], y_tr[fb_idx],     w_tr[fb_idx], alpha = ridge_alpha_direct)

  # Separate Elite (Club + FM) vs Associate XGBoost so Associate rows never drown Elite toss/pr2 splits
  xgb_groups <- list(
    elite = c("M_club", "F_club", "M_intl_fm", "F_intl_fm"),
    assoc = c("M_intl_assoc", "F_intl_assoc")
  )
  resid_xgb <- list(elite = NULL, assoc = NULL)
  direct_xgb <- list(elite = NULL, assoc = NULL)

  for (grp in names(xgb_groups)) {
    idx <- which(sg_tr %in% xgb_groups[[grp]])
    if (length(idx) < min_n_xgb) next
    dtr_res <- xgboost::xgb.DMatrix(X_all[idx, , drop = FALSE], label = y_res_tr[idx], weight = w_tr[idx])
    dtr_dir <- xgboost::xgb.DMatrix(X_all[idx, , drop = FALSE], label = y_tr[idx],     weight = w_tr[idx])
    mcw_r <- min(35, max(5, floor(length(idx) / 8L)))
    mcw_d <- min(30, max(5, floor(length(idx) / 8L)))

    resid_xgb[[grp]] <- lapply(seeds, function(sd) {
      xgboost::xgb.train(
        params = list(
          objective = "reg:squarederror", tree_method = "hist",
          max_depth = 2L, eta = 0.025, subsample = 0.8, colsample_bytree = 0.60,
          min_child_weight = mcw_r, lambda = 40.0, alpha = 2.0,
          seed = as.integer(sd), nthread = as.integer(nthread)
        ),
        data = dtr_res, nrounds = 180L, verbose = 0L
      )
    })
    direct_xgb[[grp]] <- lapply(seeds, function(sd) {
      xgboost::xgb.train(
        params = list(
          objective = "reg:squarederror", tree_method = "hist",
          max_depth = 3L, eta = 0.025, subsample = 0.8, colsample_bytree = 0.60,
          min_child_weight = mcw_d, lambda = 35.0, alpha = 2.0,
          seed = as.integer(sd), nthread = as.integer(nthread)
        ),
        data = dtr_dir, nrounds = 240L, verbose = 0L
      )
    })
  }

  list(
    feats                 = w5_feats,
    hl_yr                 = hl_yr,
    ridge_alpha_resid     = ridge_alpha_resid,
    ridge_alpha_direct    = ridge_alpha_direct,
    xgb_w_resid           = xgb_w_resid,
    xgb_w_direct          = xgb_w_direct,
    blend_w_resid         = blend_w_resid,
    regime_specs          = regime_specs,
    resid_ridge           = resid_ridge,
    direct_ridge          = direct_ridge,
    resid_ridge_fallback  = resid_ridge_fallback,
    direct_ridge_fallback = direct_ridge_fallback,
    resid_xgb             = resid_xgb,
    direct_xgb            = direct_xgb
  )
}

.t20_props_predict_w5_inn1_intl <- function(w5_mod, te_dt) {
  n <- nrow(te_dt)
  if (n == 0L || is.null(w5_mod)) return(numeric(0L))
  w5_feats <- w5_mod$feats
  X_te <- matrix(0.0, nrow = n, ncol = length(w5_feats), dimnames = list(NULL, w5_feats))
  for (cc in w5_feats) {
    if (cc %in% names(te_dt)) {
      v <- as.numeric(te_dt[[cc]])
      v[!is.finite(v)] <- 0.0
      X_te[, cc] <- v
    }
  }

  anc_te <- .t20_props_inn1_anchor(te_dt)
  sg_te <- as.character(te_dt$seg6)

  avg_xgb_w5 <- function(mods, dmat) {
    out <- numeric(nrow(dmat))
    if (length(mods) == 0L) return(out)
    for (m_raw in mods) {
      m <- .t20_props_ensure_booster(m_raw)
      out <- out + as.numeric(stats::predict(m, dmat)) / length(mods)
    }
    out
  }

  p_res_rdg <- numeric(n)
  p_dir_rdg <- numeric(n)
  for (sg in unique(sg_te)) {
    idx <- which(sg_te == sg)
    rg_r <- w5_mod$resid_ridge[[sg]]  %||% w5_mod$resid_ridge_fallback
    rg_d <- w5_mod$direct_ridge[[sg]] %||% w5_mod$direct_ridge_fallback
    p_res_rdg[idx] <- .t20_props_predict_w_ridge(rg_r, X_te[idx, , drop = FALSE])
    p_dir_rdg[idx] <- .t20_props_predict_w_ridge(rg_d, X_te[idx, , drop = FALSE])
  }

  p_res_xgb <- p_res_rdg
  p_dir_xgb <- p_dir_rdg
  grp_te <- ifelse(sg_te %in% c("M_club", "F_club", "M_intl_fm", "F_intl_fm"), "elite", "assoc")
  for (grp in c("elite", "assoc")) {
    idx <- which(grp_te == grp)
    if (length(idx) == 0L) next
    dmat <- xgboost::xgb.DMatrix(X_te[idx, , drop = FALSE])
    if (!is.null(w5_mod$resid_xgb[[grp]])) {
      p_res_xgb[idx] <- avg_xgb_w5(w5_mod$resid_xgb[[grp]], dmat)
    }
    if (!is.null(w5_mod$direct_xgb[[grp]])) {
      p_dir_xgb[idx] <- avg_xgb_w5(w5_mod$direct_xgb[[grp]], dmat)
    }
  }

  wr <- as.numeric(w5_mod$xgb_w_resid %||% 0.40)
  wd <- as.numeric(w5_mod$xgb_w_direct %||% 0.45)
  wb <- as.numeric(w5_mod$blend_w_resid %||% 0.50)

  mu_resid  <- anc_te + (1.0 - wr) * p_res_rdg + wr * p_res_xgb
  mu_direct <- (1.0 - wd) * p_dir_rdg + wd * p_dir_xgb
  pmin(280.0, pmax(40.0, wb * mu_resid + (1.0 - wb) * mu_direct))
}

# Internal: strictly causal (< match_date) Confirmed-XI pr2 bridge for T20 Props v2
# Gracefully returns empty tables / NA defaults when pr2 snapshots are unavailable.
.t20_props_build_pr2_causal <- function(conn, raw_dt, sq_all = NULL) {
  empty_match <- data.table::data.table(
    match_id = character(0L),
    bat1_pr2_wbat8 = numeric(0L), bat1_pr2_stars = numeric(0L), bat1_pr2_shock = numeric(0L),
    bwl1_pr2_wbwl6 = numeric(0L), bwl1_pr2_stars = numeric(0L), bwl1_pr2_shock = numeric(0L),
    bat2_pr2_wbat8 = numeric(0L), bat2_pr2_stars = numeric(0L), bat2_pr2_shock = numeric(0L),
    bwl2_pr2_wbwl6 = numeric(0L), bwl2_pr2_stars = numeric(0L), bwl2_pr2_shock = numeric(0L),
    pr2_inn1_matchup = numeric(0L), pr2_inn1_shock_net = numeric(0L)
  )
  empty_latest <- data.table::data.table(
    tm_c = character(0L), gender = character(0L),
    wbat8 = numeric(0L), wbwl6 = numeric(0L),
    n_star_bat = numeric(0L), n_star_bwl = numeric(0L)
  )

  snaps <- tryCatch(load_t20_pr2_snapshots(conn = conn), error = function(e) NULL)
  if (is.null(snaps) || nrow(snaps) == 0L || nrow(raw_dt) == 0L) {
    return(list(match_pr2 = empty_match, team_pr2_latest = empty_latest))
  }
  snaps <- data.table::copy(data.table::as.data.table(snaps))
  if (!all(c("player_id", "gender", "role", "snap_date", "rating") %in% names(snaps))) {
    return(list(match_pr2 = empty_match, team_pr2_latest = empty_latest))
  }
  snaps[, `:=`(
    player_id = as.character(player_id),
    gender    = tolower(as.character(gender)),
    role      = tolower(as.character(role)),
    snap_date = as.Date(snap_date),
    rating    = as.numeric(rating)
  )]
  snaps[, role := data.table::fifelse(
    role %in% c("batting", "batter", "bat"), "bat_r",
    data.table::fifelse(role %in% c("bowling", "bowler", "bowl"), "bwl_r", role)
  )]
  snaps <- snaps[role %in% c("bat_r", "bwl_r") & is.finite(rating) & !is.na(snap_date)]
  if (nrow(snaps) == 0L) {
    return(list(match_pr2 = empty_match, team_pr2_latest = empty_latest))
  }

  if (is.null(sq_all) || nrow(sq_all) == 0L) {
    return(list(match_pr2 = empty_match, team_pr2_latest = empty_latest))
  }
  bp <- data.table::data.table(
    match_id   = as.character(raw_dt$match_id),
    match_date = as.Date(raw_dt$match_date),
    gender     = tolower(as.character(raw_dt$gender)),
    team_type  = tolower(as.character(raw_dt$team_type)),
    b1_c       = .t20_props_canon_team(raw_dt$inn1_bat_team),
    w1_c       = .t20_props_canon_team(raw_dt$inn1_bowl_team)
  )
  sq <- data.table::data.table(
    match_id  = as.character(sq_all$match_id),
    team      = as.character(sq_all$team),
    player_id = as.character(sq_all$player_id)
  )
  sq <- merge(sq[match_id %in% bp$match_id], bp, by = "match_id")
  if (nrow(sq) == 0L) {
    return(list(match_pr2 = empty_match, team_pr2_latest = empty_latest))
  }
  sq[, `:=`(
    tm_c      = .t20_props_canon_team(team),
    join_date = match_date - 1L
  )]
  sq[, side_inn1 := data.table::fifelse(
    tm_c == b1_c, 1L,
    data.table::fifelse(tm_c == w1_c, 2L, NA_integer_)
  )]
  sq <- sq[!is.na(side_inn1)]
  if (nrow(sq) == 0L) {
    return(list(match_pr2 = empty_match, team_pr2_latest = empty_latest))
  }

  sn_aligned <- tryCatch(
    align_player_id_schemes(snaps$player_id, sq$player_id, conn = conn, context = "t20_props_w5_pr2"),
    error = function(e) snaps$player_id
  )
  if (isTRUE(attr(sn_aligned, "bridged"))) {
    snaps[, player_id := as.character(sn_aligned)]
  }

  sw <- data.table::dcast(snaps, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
  if (!("bat_r" %in% names(sw))) sw[, bat_r := NA_real_]
  if (!("bwl_r" %in% names(sw))) sw[, bwl_r := NA_real_]
  data.table::setkey(sw, player_id, gender, snap_date)
  j_xi <- sw[sq, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
  j_xi[, join_date := match_date - 1L]

  sn_q <- snaps[, .(
    q25 = as.numeric(stats::quantile(rating, 0.25, na.rm = TRUE)),
    q65 = as.numeric(stats::quantile(rating, 0.65, na.rm = TRUE))
  ), by = .(gender, role, snap_date)]
  sn_q_w <- data.table::dcast(sn_q, gender + snap_date ~ role, value.var = c("q25", "q65"))
  for (cc in c("q25_bat_r", "q25_bwl_r", "q65_bat_r", "q65_bwl_r")) {
    if (!(cc %in% names(sn_q_w))) sn_q_w[, (cc) := NA_real_]
  }
  data.table::setkey(sn_q_w, gender, snap_date)
  j_xi <- sn_q_w[j_xi, roll = TRUE, on = .(gender, snap_date = join_date)]

  j_xi[, `:=`(
    bat_imp      = data.table::fifelse(is.finite(bat_r), bat_r, data.table::fifelse(is.finite(q25_bat_r), q25_bat_r, 0.0)),
    bwl_imp      = data.table::fifelse(is.finite(bwl_r), bwl_r, data.table::fifelse(is.finite(q25_bwl_r), q25_bwl_r, 0.0)),
    is_rated_bat = as.numeric(is.finite(bat_r)),
    is_rated_bwl = as.numeric(is.finite(bwl_r)),
    is_star_bat  = as.numeric(is.finite(bat_r) & is.finite(q65_bat_r) & bat_r >= q65_bat_r),
    is_star_bwl  = as.numeric(is.finite(bwl_r) & is.finite(q65_bwl_r) & bwl_r >= q65_bwl_r)
  )]

  W_BAT8 <- c(1.00, 1.00, 0.95, 0.90, 0.85, 0.75, 0.55, 0.35); W_BAT8 <- W_BAT8 / sum(W_BAT8)
  W_BWL6 <- c(1.00, 1.00, 0.95, 0.90, 0.80, 0.40); W_BWL6 <- W_BWL6 / sum(W_BWL6)
  w_topk <- function(x, w) {
    v <- sort(x[is.finite(x)], decreasing = TRUE)
    k <- min(length(v), length(w))
    if (k == 0L) return(NA_real_)
    sum(v[seq_len(k)] * w[seq_len(k)]) / sum(w[seq_len(k)])
  }

  xi_side <- j_xi[, .(
    match_date  = match_date[1L],
    tm_c        = tm_c[1L],
    gender      = gender[1L],
    tm_key      = paste0(tm_c[1L], "|", gender[1L], "|", team_type[1L]),
    wbat8       = w_topk(bat_imp, W_BAT8),
    wbwl6       = w_topk(bwl_imp, W_BWL6),
    n_star_bat  = sum(is_star_bat),
    n_star_bwl  = sum(is_star_bwl),
    has_any_pr2 = any(is_rated_bat > 0 | is_rated_bwl > 0)
  ), by = .(match_id, side_inn1)]

  # Strictly causal (< match_date, date-batched) team expected-XI shock
  data.table::setorder(xi_side, tm_key, match_date, match_id)
  xi_side[, `:=`(exp_wbat8 = NA_real_, exp_wbwl6 = NA_real_)]
  alpha_m <- 1.0 - 0.5^(1.0 / 4.0)
  for (idx in split(seq_len(nrow(xi_side)), xi_side$tm_key)) {
    if (length(idx) < 2L) next
    dts <- as.numeric(xi_side$match_date[idx])
    wb <- xi_side$wbat8[idx]; ww <- xi_side$wbwl6[idx]; hr <- xi_side$has_any_pr2[idx]
    eb <- NA_real_; ew <- NA_real_; j <- 1L
    ob <- rep(NA_real_, length(idx)); ow <- rep(NA_real_, length(idx))
    for (k in seq_along(idx)) {
      dc <- dts[k]
      while (j < k && dts[j] < dc) {
        if (hr[j] && is.finite(wb[j])) eb <- if (is.na(eb)) wb[j] else (1.0 - alpha_m) * eb + alpha_m * wb[j]
        if (hr[j] && is.finite(ww[j])) ew <- if (is.na(ew)) ww[j] else (1.0 - alpha_m) * ew + alpha_m * ww[j]
        j <- j + 1L
      }
      ob[k] <- eb; ow[k] <- ew
    }
    xi_side[idx, `:=`(exp_wbat8 = ob, exp_wbwl6 = ow)]
  }
  xi_side[, `:=`(
    shock_wbat8 = data.table::fifelse(has_any_pr2 & is.finite(wbat8) & is.finite(exp_wbat8), wbat8 - exp_wbat8, 0.0),
    shock_wbwl6 = data.table::fifelse(has_any_pr2 & is.finite(wbwl6) & is.finite(exp_wbwl6), wbwl6 - exp_wbwl6, 0.0)
  )]

  s1 <- xi_side[side_inn1 == 1L, .(
    match_id,
    bat1_pr2_wbat8 = data.table::fifelse(has_any_pr2, wbat8, NA_real_),
    bat1_pr2_stars = as.numeric(n_star_bat),
    bat1_pr2_shock = shock_wbat8,
    bwl2_pr2_wbwl6 = data.table::fifelse(has_any_pr2, wbwl6, NA_real_),
    bwl2_pr2_stars = as.numeric(n_star_bwl),
    bwl2_pr2_shock = shock_wbwl6
  )]
  s2 <- xi_side[side_inn1 == 2L, .(
    match_id,
    bwl1_pr2_wbwl6 = data.table::fifelse(has_any_pr2, wbwl6, NA_real_),
    bwl1_pr2_stars = as.numeric(n_star_bwl),
    bwl1_pr2_shock = shock_wbwl6,
    bat2_pr2_wbat8 = data.table::fifelse(has_any_pr2, wbat8, NA_real_),
    bat2_pr2_stars = as.numeric(n_star_bat),
    bat2_pr2_shock = shock_wbat8
  )]
  out <- merge(s1, s2, by = "match_id", all = TRUE)
  out[, `:=`(
    pr2_inn1_matchup   = bat1_pr2_wbat8 - bwl1_pr2_wbwl6,
    pr2_inn1_shock_net = bat1_pr2_shock - bwl1_pr2_shock
  )]

  # Latest per-(tm_c, gender) pr2 snapshot for live fixture scoring
  xi_rated <- xi_side[has_any_pr2 == TRUE]
  data.table::setorder(xi_rated, tm_c, gender, match_date, match_id)
  team_pr2_latest <- if (nrow(xi_rated) > 0L) {
    xi_rated[, .SD[.N], by = .(tm_c, gender)][, .(
      tm_c, gender, wbat8, wbwl6,
      n_star_bat = as.numeric(n_star_bat),
      n_star_bwl = as.numeric(n_star_bwl)
    )]
  } else empty_latest

  list(match_pr2 = out, team_pr2_latest = team_pr2_latest)
}

# Internal: clean, tier-anchor Elo, seg6-conditional median-impute, and construct derived physics/matchup features
.t20_props_v2_clean_features <- function(df, stats_ref = NULL, seg6_defaults = NULL, neutral_toss = FALSE) {
  dt <- data.table::copy(data.table::as.data.table(df))
  n <- nrow(dt)
  dt <- .t20_props_attach_fm_seg6(dt)

  # Fallback gender-split 365d venue par & cross-gender pitch speed columns if absent on caller-supplied frames
  if (!("vg_inn_365" %in% names(dt))) {
    dt[, vg_inn_365 := if ("v_inn1_runs_pg" %in% names(dt)) as.numeric(v_inn1_runs_pg) else NA_real_]
  }
  if (!("vg_pp_365" %in% names(dt))) {
    dt[, vg_pp_365 := if ("v_pp1_runs_pg" %in% names(dt)) as.numeric(v_pp1_runs_pg) else NA_real_]
  }
  if (!("vg_n_365" %in% names(dt))) {
    dt[, vg_n_365 := if ("v_n_matches" %in% names(dt)) as.numeric(v_n_matches) else 0.0]
  }
  if (!("seg6_par_inn" %in% names(dt))) {
    dt[, seg6_par_inn := if ("v_inn1_runs_pg" %in% names(dt)) as.numeric(v_inn1_runs_pg) else NA_real_]
  }
  if (!("seg6_par_pp" %in% names(dt))) {
    dt[, seg6_par_pp := if ("v_pp1_runs_pg" %in% names(dt)) as.numeric(v_pp1_runs_pg) else NA_real_]
  }
  if (!("v_xg_inn_180" %in% names(dt))) {
    dt[, v_xg_inn_180 := as.numeric(seg6_par_inn)]
  }
  if (!("v_xg_inn_365" %in% names(dt))) {
    dt[, v_xg_inn_365 := as.numeric(v_xg_inn_180)]
  }
  if (!("v_xg_pp_180" %in% names(dt))) {
    dt[, v_xg_pp_180 := as.numeric(seg6_par_pp)]
  }
  if (!("v_xg_n_180" %in% names(dt))) {
    dt[, v_xg_n_180 := 0.0]
  }
  if (!("v_xg_jres_180" %in% names(dt))) {
    dt[, v_xg_jres_180 := 0.0]
  }

  # Host-country bat1_is_home fallback from country column when absent
  if (!("bat1_is_home" %in% names(dt))) {
    if ("country" %in% names(dt)) {
      ctry_c <- .t20_props_canon_team(dt$country)
      b1_raw <- if ("inn1_bat_team" %in% names(dt)) dt$inn1_bat_team else if ("team1" %in% names(dt)) dt$team1 else rep("", n)
      w1_raw <- if ("inn1_bowl_team" %in% names(dt)) dt$inn1_bowl_team else if ("team2" %in% names(dt)) dt$team2 else rep("", n)
      b1_c <- .t20_props_canon_team(b1_raw)
      w1_c <- .t20_props_canon_team(w1_raw)
      dt[, bat1_is_home := ifelse(
        is_club < 0.5 & nzchar(ctry_c) & ctry_c == b1_c & ctry_c != w1_c, 1.0,
        ifelse(is_club < 0.5 & nzchar(ctry_c) & ctry_c == w1_c & ctry_c != b1_c, -1.0, 0.0)
      )]
    } else {
      dt[, bat1_is_home := 0.0]
    }
  }

  # Zero-NA tier-anchored Elo imputation (eliminates global median imputation catastrophe on NA Elos!)
  ic_v <- as.numeric(dt$is_club) >= 0.5
  b1_tier_elo <- ifelse(ic_v, 1500.0, ifelse(dt$bat1_is_fm >= 0.5, 1900.0, 1200.0))
  w1_tier_elo <- ifelse(ic_v, 1500.0, ifelse(dt$bwl1_is_fm >= 0.5, 1900.0, 1200.0))
  b1_e <- if ("bat1_elo" %in% names(dt)) as.numeric(dt$bat1_elo) else rep(NA_real_, n)
  w1_e <- if ("bwl1_elo" %in% names(dt)) as.numeric(dt$bwl1_elo) else rep(NA_real_, n)
  b1_e[!is.finite(b1_e)] <- b1_tier_elo[!is.finite(b1_e)]
  w1_e[!is.finite(w1_e)] <- w1_tier_elo[!is.finite(w1_e)]
  dt[, `:=`(bat1_elo = b1_e, bwl1_elo = w1_e)]

  # Recompute derived Elo differentials wherever missing/NA (preserving finite caller values)
  ed_v <- if ("elo_bat1_diff" %in% names(dt)) as.numeric(dt$elo_bat1_diff) else rep(NA_real_, n)
  eg_v <- if ("elo_abs_gap" %in% names(dt)) as.numeric(dt$elo_abs_gap) else rep(NA_real_, n)
  eq_v <- if ("elo_match_qual" %in% names(dt)) as.numeric(dt$elo_match_qual) else rep(NA_real_, n)
  miss_ed <- !is.finite(ed_v); if (any(miss_ed)) ed_v[miss_ed] <- b1_e[miss_ed] - w1_e[miss_ed]
  miss_eg <- !is.finite(eg_v); if (any(miss_eg)) eg_v[miss_eg] <- abs(ed_v[miss_eg])
  miss_eq <- !is.finite(eq_v); if (any(miss_eq)) eq_v[miss_eq] <- 0.5 * (b1_e[miss_eq] + w1_e[miss_eq]) - 1500.0
  dt[, `:=`(elo_bat1_diff = ed_v, elo_abs_gap = eg_v, elo_match_qual = eq_v)]

  defaults <- list()
  seg6_meds <- list()
  sg6_vec <- as.character(dt$seg6)

  all_imp_cols <- unique(c(.t20_props_num_cols, .t20_props_w5_num_cols))
  for (cc in all_imp_cols) {
    v <- if (cc %in% names(dt)) as.numeric(dt[[cc]]) else rep(NA_real_, n)
    if (is.null(stats_ref)) {
      ok <- is.finite(v)
      med <- if (any(ok)) stats::median(v[ok]) else 0.0
      defaults[[cc]] <- med
      sm_c <- stats::setNames(rep(med, length(.T20_PROPS_SEG6_LEVELS)), .T20_PROPS_SEG6_LEVELS)
      for (sg in .T20_PROPS_SEG6_LEVELS) {
        ok_s <- ok & (sg6_vec == sg)
        if (any(ok_s)) sm_c[[sg]] <- stats::median(v[ok_s])
      }
      seg6_meds[[cc]] <- sm_c
    } else {
      med <- stats_ref[[cc]] %||% 0.0
      sm_c <- if (!is.null(seg6_defaults) && !is.null(seg6_defaults[[cc]])) seg6_defaults[[cc]] else NULL
    }
    miss <- !is.finite(v)
    if (any(miss)) {
      if (!is.null(sm_c)) {
        fill_s <- unname(sm_c[sg6_vec[miss]])
        fill_s[!is.finite(fill_s)] <- med
        v[miss] <- fill_s
      } else {
        v[miss] <- med
      }
    }
    dt[, (cc) := v]
  }

  # Captain pitch-read signal: 1.0 = bat1 chose to bat, 0.0 = sent in, 0.5 = pre-toss neutral
  bat1_chose <- rep(0.5, nrow(dt))
  if (!isTRUE(neutral_toss)) {
    if ("bat1_chose_bat" %in% names(dt)) {
      v_cb <- as.numeric(dt$bat1_chose_bat)
      bat1_chose[is.finite(v_cb)] <- v_cb[is.finite(v_cb)]
    }
    if (all(c("toss_winner", "toss_decision") %in% names(dt))) {
      b1_col <- if ("inn1_bat_team" %in% names(dt)) dt$inn1_bat_team else if ("team1" %in% names(dt)) dt$team1 else NULL
      w1_col <- if ("inn1_bowl_team" %in% names(dt)) dt$inn1_bowl_team else if ("team2" %in% names(dt)) dt$team2 else NULL
      if (!is.null(b1_col) && !is.null(w1_col)) {
        tw <- .t20_props_canon_team(dt$toss_winner)
        td <- tolower(trimws(as.character(dt$toss_decision)))
        b1 <- .t20_props_canon_team(b1_col)
        w1 <- .t20_props_canon_team(w1_col)
        known <- !is.na(tw) & nzchar(tw) & !is.na(td) & nzchar(td)
        bat1_chose[known & tw == b1 & grepl("bat", td, fixed = TRUE)] <- 1.0
        bat1_chose[known & tw == w1 & grepl("field|bowl", td)] <- 0.0
      }
    }
  }

  dt[, `:=`(
    bat1_chose_bat     = bat1_chose,
    chose_c            = bat1_chose - 0.5,
    chose_bat_c        = bat1_chose - 0.5,
    chose_x_night      = (bat1_chose - 0.5) * is_night_clean,
    chose_bat_x_night  = (bat1_chose - 0.5) * is_night_clean,
    chose_bat_x_elo    = (bat1_chose - 0.5) * (elo_bat1_diff / 100.0),
    chose_x_dew        = (bat1_chose - 0.5) * is_dew_belt,
    chose_x_club       = (bat1_chose - 0.5) * is_club,
    night_diurnal      = is_night_clean * diurnal_range,
    log_v_six          = log(pmax(1.0, v_sixes_pg)),
    log_v_six_r        = log(pmax(0.005, v_six_rate)),
    log_v_n            = log1p(pmax(0.0, v_n_matches)),
    night_dew          = is_night_clean * is_dew_belt,
    alt_x_male         = elevation_km * (1.0 - is_female),
    qual_x_gap         = elo_match_qual * elo_abs_gap / 10000.0,
    elo_bat1_neg       = pmax(0.0, -elo_bat1_diff) / 100.0,
    elo_bat1_pos       = pmax(0.0, elo_bat1_diff) / 100.0,
    elo_gap_sq         = (elo_abs_gap / 100.0)^2,
    qual_x_neg         = (elo_match_qual / 100.0) * pmax(0.0, -elo_bat1_diff) / 100.0,
    inn1_xi_sr_edge    = bat1_xi_sr + bwl1_xi_rpb_c,
    pp1_xi_edge        = bat1_xi_pp_sr + bwl1_xi_pp_rpb,
    inn1_tm_rpo_sum    = bat1_tm_rpo + bwl1_tm_rpo_conc,
    inn2_tm_rpo_sum    = bat2_tm_rpo + bwl2_tm_rpo_conc,
    both_tm_rpo_sum    = bat1_tm_rpo + bat2_tm_rpo + bwl1_tm_rpo_conc + bwl2_tm_rpo_conc,
    exp_six_inn1       = bat1_xi_six_r + bwl1_xi_six_c,
    exp_six_inn2       = bat2_xi_six_r + bwl2_xi_six_c,
    exp_six_asymm      = (bat1_xi_six_r + bwl1_xi_six_c) - (bat2_xi_six_r + bwl2_xi_six_c),
    exp_six_tm_inn1    = bat1_tm_six_rate + bwl1_tm_six_conc,
    exp_six_tm_inn2    = bat2_tm_six_rate + bwl2_tm_six_conc,
    exp_pp1_tm         = 0.5 * (bat1_tm_pp_avg + bwl1_tm_pp_conc),
    exp_inn1_tm        = 0.5 * (bat1_tm_inn_avg + bwl1_tm_inn_conc),
    exp_inn2_tm        = 0.5 * (bat2_tm_inn_avg + bwl2_tm_inn_conc),
    six_per_run_venue  = v_six_rate / pmax(0.5, v_rpo / 6.0),
    four_to_six_ratio  = v_four_rate / pmax(0.005, v_six_rate),
    six_phys_idx       = both_xi_six_sum * (1.0 + 0.15 * elevation_km),
    pr2_inn1_matchup   = bat1_pr2_wbat8 - bwl1_pr2_wbwl6,
    pr2_inn1_shock_net = bat1_pr2_shock - bwl1_pr2_shock
  )]

  anc_clean <- .t20_props_inn1_anchor(dt)
  dt[, `:=`(
    v_xg_vs_jbb = v_xg_inn_180 - anc_clean,
    v_xg_vs_par = v_xg_inn_180 - seg6_par_inn
  )]

  list(dt = dt, defaults = defaults, seg6_defaults = seg6_meds)
}

# Internal: build heteroscedastic distributional scale design matrix (seg6 default, seg4 legacy)
.t20_props_build_scale_X <- function(sub_dt, mu_vec, mu_ref, include_wkt = FALSE,
                                     include_night = FALSE, include_vn_ep = FALSE,
                                     seg_mode = c("seg6", "seg4")) {
  seg_mode <- match.arg(seg_mode)
  if (identical(seg_mode, "seg6")) {
    seg_levels <- .T20_PROPS_SEG6_LEVELS
    seg_v <- if ("seg6" %in% names(sub_dt)) as.character(sub_dt$seg6) else {
      .t20_props_attach_fm_seg6(data.table::copy(data.table::as.data.table(sub_dt)))$seg6
    }
    vn_col <- if ("vg_n_365" %in% names(sub_dt)) as.numeric(sub_dt$vg_n_365) else as.numeric(sub_dt$v_n_matches)
    vn_prior <- 3.0
  } else {
    seg_levels <- c("M_intl", "F_intl", "M_club", "F_club")
    seg_v <- paste0(ifelse(sub_dt$is_female >= 0.5, "F", "M"), "_", ifelse(sub_dt$is_club >= 0.5, "club", "intl"))
    vn_col <- as.numeric(sub_dt$v_n_matches)
    vn_prior <- 5.0
  }
  M_seg <- sapply(seg_levels, function(sg) as.numeric(seg_v == sg))
  if (!is.matrix(M_seg)) M_seg <- matrix(M_seg, nrow = nrow(sub_dt))
  mu_floor <- if (mu_ref <= 15.0) 0.5 else 5.0
  cols_extra <- list(
    lmu = log(pmax(mu_floor, mu_vec) / mu_ref),
    gap = pmin(4.0, sub_dt$elo_abs_gap / 100.0),
    neg = pmin(4.0, sub_dt$elo_bat1_neg)
  )
  if (isTRUE(include_wkt)) cols_extra$wkt <- (sub_dt$v_wkt_rate - 0.05) * 20.0
  if (isTRUE(include_night)) cols_extra$ngt <- sub_dt$is_night_clean - 0.5
  if (isTRUE(include_vn_ep)) cols_extra$vn_ep <- 1.0 / sqrt(pmax(0.0, vn_col) + vn_prior)
  cbind(M_seg, do.call(cbind, cols_extra))
}

.t20_props_crps_norm <- function(y, mu, s) {
  s_c <- pmax(1.0, s)
  z <- (y - mu) / s_c
  s_c * (z * (2.0 * stats::pnorm(z) - 1.0) + 2.0 * stats::dnorm(z) - 1.0 / sqrt(pi))
}

# Internal: ensure booster is loaded from raw UBJ bytes if serialized
.t20_props_ensure_booster <- function(m) {
  if (is.null(m)) return(NULL)
  if (is.raw(m)) return(xgboost::xgb.load.raw(m))
  m
}

.t20_props_serialize_xgb_list <- function(models) {
  if (is.null(models)) return(NULL)
  lapply(models, function(m) {
    if (is.null(m)) return(NULL)
    if (is.raw(m)) return(m)
    xgboost::xgb.save.raw(m, raw_format = "ubj")
  })
}

.t20_props_unserialize_xgb_list <- function(models) {
  if (is.null(models)) return(NULL)
  lapply(models, .t20_props_ensure_booster)
}

.t20_props_fit_nb_size <- function(y, mu) {
  ok_n <- is.finite(y) & is.finite(mu) & mu > 0.1
  if (sum(ok_n) < 30L) return(6.0)
  opt <- stats::optimize(function(lsz) {
    -mean(stats::dnbinom(as.integer(round(y[ok_n])), mu = mu[ok_n], size = exp(lsz), log = TRUE))
  }, c(log(0.5), log(200.0)))
  exp(opt$minimum)
}

# Internal: compact GLM/LM without breaking stats::predict()
.t20_props_trim_lm <- function(fit) {
  fit$data <- NULL
  fit$model <- NULL
  fit$y <- NULL
  fit$residuals <- NULL
  fit$fitted.values <- NULL
  fit$effects <- NULL
  fit$weights <- NULL
  fit$prior.weights <- NULL
  fit$linear.predictors <- NULL
  if (!is.null(fit$qr) && is.matrix(fit$qr$qr)) {
    k_keep <- min(nrow(fit$qr$qr), ncol(fit$qr$qr))
    fit$qr$qr <- fit$qr$qr[seq_len(k_keep), , drop = FALSE]
  }
  if (!is.null(fit$terms)) attr(fit$terms, ".Environment") <- baseenv()
  if (!is.null(fit$formula)) environment(fit$formula) <- baseenv()
  fit
}


#' Swap Batting-First / Bowling-First Team Orientation for T20 Props Features
#'
#' Swaps `team1 <-> team2`, `bat1_* <-> bat2_*`, `bwl1_* <-> bwl2_*` for all
#' paired team and Rolling-XI columns, and negates `elo_bat1_diff` while keeping
#' symmetric venue, weather, segment, and combined match features unchanged.
#' Applying `swap_t20_props_orientation()` twice returns the exact input.
#'
#' @param df A `data.frame` or `data.table` of T20 props features.
#' @return A `data.table` (or `data.frame` matching input class) with swapped
#'   batting-first / bowling-first orientation.
#' @export
swap_t20_props_orientation <- function(df) {
  was_dt <- data.table::is.data.table(df)
  dt <- data.table::copy(data.table::as.data.table(df))
  nm <- names(dt)

  pairs <- list(
    c("team1", "team2"),
    c("inn1_bat_team", "inn1_bowl_team"),
    c("bat1_elo", "bwl1_elo"),
    c("bat1_is_fm", "bwl1_is_fm"),
    c("bat1_tm_six_rate", "bat2_tm_six_rate"),
    c("bat1_tm_rpo", "bat2_tm_rpo"),
    c("bat1_tm_pp_avg", "bat2_tm_pp_avg"),
    c("bat1_tm_inn_avg", "bat2_tm_inn_avg"),
    c("bwl1_tm_six_conc", "bwl2_tm_six_conc"),
    c("bwl1_tm_rpo_conc", "bwl2_tm_rpo_conc"),
    c("bwl1_tm_pp_conc", "bwl2_tm_pp_conc"),
    c("bwl1_tm_inn_conc", "bwl2_tm_inn_conc"),
    c("bat1_xi_six_r", "bat2_xi_six_r"),
    c("bat1_xi_bnd_r", "bat2_xi_bnd_r"),
    c("bat1_xi_sr", "bat2_xi_sr"),
    c("bat1_xi_pp_sr", "bat2_xi_pp_sr"),
    c("bwl1_xi_six_c", "bwl2_xi_six_c"),
    c("bwl1_xi_rpb_c", "bwl2_xi_rpb_c"),
    c("bwl1_xi_wkt_r", "bwl2_xi_wkt_r"),
    c("bwl1_xi_pp_rpb", "bwl2_xi_pp_rpb"),
    c("bat1_pr2_wbat8", "bat2_pr2_wbat8"),
    c("bat1_pr2_stars", "bat2_pr2_stars"),
    c("bat1_pr2_shock", "bat2_pr2_shock"),
    c("bwl1_pr2_wbwl6", "bwl2_pr2_wbwl6"),
    c("bwl1_pr2_stars", "bwl2_pr2_stars"),
    c("bwl1_pr2_shock", "bwl2_pr2_shock"),
    c("jbb_inn1_mu", "jbb_inn2_mu"),
    c("jbb_pp1_mu", "jbb_pp2_mu")
  )

  for (pr in pairs) {
    a <- pr[1L]
    b <- pr[2L]
    if (a %in% nm && b %in% nm) {
      tmp <- dt[[a]]
      dt[, (a) := dt[[b]]]
      dt[, (b) := tmp]
    }
  }

  if ("elo_bat1_diff" %in% nm) {
    dt[, elo_bat1_diff := -as.numeric(elo_bat1_diff)]
  }
  if ("fm_bat_minus_bwl" %in% nm) {
    dt[, fm_bat_minus_bwl := -as.numeric(fm_bat_minus_bwl)]
  }
  if ("bat1_is_home" %in% nm) {
    dt[, bat1_is_home := -as.numeric(bat1_is_home)]
  }
  if ("pr2_inn1_matchup" %in% nm && all(c("bat1_pr2_wbat8", "bwl1_pr2_wbwl6") %in% nm)) {
    dt[, pr2_inn1_matchup := as.numeric(bat1_pr2_wbat8) - as.numeric(bwl1_pr2_wbwl6)]
  }
  if ("pr2_inn1_shock_net" %in% nm && all(c("bat1_pr2_shock", "bwl1_pr2_shock") %in% nm)) {
    dt[, pr2_inn1_shock_net := as.numeric(bat1_pr2_shock) - as.numeric(bwl1_pr2_shock)]
  }

  if (was_dt) dt else as.data.frame(dt)
}


#' Serialize Cricket T20 Props v2 Model for Persistent RDS Storage
#'
#' Converts all embedded `xgb.Booster` external pointers to portable UBJ raw
#' byte vectors via `xgboost::xgb.save.raw()` so the model survives `saveRDS()`
#' and `readRDS()` cleanly across R sessions and operating systems.
#'
#' @param object A fitted `"cricket_t20_props_v2"` model from
#'   [fit_cricket_t20_props_v2()].
#' @return A `"cricket_t20_props_v2"` object safe to persist with `saveRDS()`.
#' @export
serialize_cricket_t20_props_v2 <- function(object) {
  if (!inherits(object, "cricket_t20_props_v2")) {
    stop("`object` must be of class 'cricket_t20_props_v2'.", call. = FALSE)
  }
  out <- object
  out$xgb_six  <- .t20_props_serialize_xgb_list(out$xgb_six)
  out$xgb_pp   <- .t20_props_serialize_xgb_list(out$xgb_pp)
  out$xgb_inn  <- .t20_props_serialize_xgb_list(out$xgb_inn)
  out$xgb_six2 <- .t20_props_serialize_xgb_list(out$xgb_six2)
  out$xgb_pp2  <- .t20_props_serialize_xgb_list(out$xgb_pp2)
  out$xgb_inn2 <- .t20_props_serialize_xgb_list(out$xgb_inn2)
  if (!is.null(out$xgb_sp_six)) out$xgb_sp_six <- lapply(out$xgb_sp_six, .t20_props_serialize_xgb_list)
  if (!is.null(out$xgb_sp_pp))  out$xgb_sp_pp  <- lapply(out$xgb_sp_pp,  .t20_props_serialize_xgb_list)
  if (!is.null(out$xgb_sp_inn)) out$xgb_sp_inn <- lapply(out$xgb_sp_inn, .t20_props_serialize_xgb_list)
  if (!is.null(out$w5_inn1_intl)) {
    if (!is.null(out$w5_inn1_intl$resid_xgb)) {
      out$w5_inn1_intl$resid_xgb <- lapply(out$w5_inn1_intl$resid_xgb, .t20_props_serialize_xgb_list)
    }
    if (!is.null(out$w5_inn1_intl$direct_xgb)) {
      out$w5_inn1_intl$direct_xgb <- lapply(out$w5_inn1_intl$direct_xgb, .t20_props_serialize_xgb_list)
    }
  }
  out$serialized <- TRUE
  out
}


#' Save a Fitted Cricket T20 Props v2 Model to Disk
#'
#' Serializes all XGBoost boosters to portable UBJ raw bytes and writes the
#' complete `"cricket_t20_props_v2"` object (including any attached live lookup
#' snapshots) via `saveRDS()`.
#'
#' @param object A fitted `"cricket_t20_props_v2"` model from
#'   [fit_cricket_t20_props_v2()].
#' @param path Destination `.rds` file path.
#' @return Invisibly returns `path`.
#' @export
save_cricket_t20_props_v2 <- function(object, path) {
  ser <- serialize_cricket_t20_props_v2(object)
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  saveRDS(ser, path)
  invisible(path)
}


#' Load a Saved Cricket T20 Props v2 Model from Disk
#'
#' Reads a persisted `"cricket_t20_props_v2"` `.rds` file and restores all
#' embedded `xgb.Booster` pointers via `xgboost::xgb.load.raw()`.
#'
#' @param path Path to a `.rds` file written by [save_cricket_t20_props_v2()].
#' @return A ready-to-predict `"cricket_t20_props_v2"` object.
#' @export
load_cricket_t20_props_v2 <- function(path) {
  if (!file.exists(path)) {
    stop(sprintf("Cricket T20 Props v2 model file not found: %s", path), call. = FALSE)
  }
  obj <- readRDS(path)
  if (!inherits(obj, "cricket_t20_props_v2")) {
    stop("Loaded RDS object is not of class 'cricket_t20_props_v2'.", call. = FALSE)
  }
  obj$xgb_six  <- .t20_props_unserialize_xgb_list(obj$xgb_six)
  obj$xgb_pp   <- .t20_props_unserialize_xgb_list(obj$xgb_pp)
  obj$xgb_inn  <- .t20_props_unserialize_xgb_list(obj$xgb_inn)
  obj$xgb_six2 <- .t20_props_unserialize_xgb_list(obj$xgb_six2)
  obj$xgb_pp2  <- .t20_props_unserialize_xgb_list(obj$xgb_pp2)
  obj$xgb_inn2 <- .t20_props_unserialize_xgb_list(obj$xgb_inn2)
  if (!is.null(obj$xgb_sp_six)) obj$xgb_sp_six <- lapply(obj$xgb_sp_six, .t20_props_unserialize_xgb_list)
  if (!is.null(obj$xgb_sp_pp))  obj$xgb_sp_pp  <- lapply(obj$xgb_sp_pp,  .t20_props_unserialize_xgb_list)
  if (!is.null(obj$xgb_sp_inn)) obj$xgb_sp_inn <- lapply(obj$xgb_sp_inn, .t20_props_unserialize_xgb_list)
  if (!is.null(obj$w5_inn1_intl)) {
    if (!is.null(obj$w5_inn1_intl$resid_xgb)) {
      obj$w5_inn1_intl$resid_xgb <- lapply(obj$w5_inn1_intl$resid_xgb, .t20_props_unserialize_xgb_list)
    }
    if (!is.null(obj$w5_inn1_intl$direct_xgb)) {
      obj$w5_inn1_intl$direct_xgb <- lapply(obj$w5_inn1_intl$direct_xgb, .t20_props_unserialize_xgb_list)
    }
  }
  obj$serialized <- FALSE
  obj
}


#' Fit Cricket T20 Props v2 Model (Venue Physics + Rolling-XI GBDT/GLM Stack)
#'
#' Fits the production Wave 2 Cricket T20 Props model (`h1_venue_altitude_boundary_dew`
#' + `h2_xi_six_rate_team_gbdt_stack`) jointly predicting Total Match Sixes,
#' Powerplay Overs 1-6 Runs, and First-Innings Total Runs with strictly causal
#' expanding-year OOF blend tuning and per-segment (`seg4`) MLE Negative Binomial
#' dispersion and residual SD calibration.
#'
#' @param train_df A `data.frame` or `data.table` of historical clean T20 matches
#'   containing `match_year`, targets (`total_sixes`, `pp1_runs`, `inn1_runs`),
#'   and causal venue, team, Rolling-XI, and Elo features.
#' @param seeds Integer vector of random seeds for multi-seed XGBoost ensembles
#'   (default `c(42L, 101L)`).
#' @param nthread Number of CPU threads for XGBoost (default `6L`).
#' @param half_life_years Exponential recency weight half-life in years
#'   (default `3.5`).
#' @param min_oof_train Minimum prior training rows required for an expanding
#'   OOF year fold (default `400L`).
#' @param trim_glm Logical; strip heavy training frames from stored GLM/LM
#'   objects while preserving exact `predict()` output (default `TRUE`).
#' @return An S3 object of class `"cricket_t20_props_v2"`.
#' @export
fit_cricket_t20_props_v2 <- function(train_df,
                                     seeds = c(42L, 101L),
                                     nthread = 6L,
                                     half_life_years = 3.5,
                                     min_oof_train = 400L,
                                     trim_glm = TRUE) {
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    stop("Package 'xgboost' is required for fit_cricket_t20_props_v2().", call. = FALSE)
  }

  req_targets <- c("total_sixes", "pp1_runs", "inn1_runs")
  missing_t <- setdiff(req_targets, names(train_df))
  if (length(missing_t) > 0L) {
    stop(sprintf("Missing required target column(s): %s", paste(missing_t, collapse = ", ")), call. = FALSE)
  }

  tr_in <- data.table::copy(data.table::as.data.table(train_df))
  # Compute strictly causal gender-split 365d venue par & cross-gender pitch speed if not already attached
  vg_req_cols <- c("vg_inn_365", "vg_pp_365", "vg_n_365", "seg6_par_inn", "seg6_par_pp",
                   "v_xg_inn_180", "v_xg_inn_365", "v_xg_pp_180", "v_xg_n_180", "v_xg_jres_180")
  if (!all(vg_req_cols %in% names(tr_in)) && ("match_date" %in% names(tr_in))) {
    vg_c <- .t20_props_build_vg365_causal(tr_in)
    for (vc in vg_req_cols) {
      if (!(vc %in% names(tr_in))) tr_in[, (vc) := vg_c[[vc]]]
    }
  }

  prep <- .t20_props_v2_clean_features(tr_in, stats_ref = NULL, seg6_defaults = NULL)
  dt <- prep$dt

  if (!"match_year" %in% names(dt)) {
    if ("match_date" %in% names(dt)) {
      dt[, match_year := as.integer(format(as.Date(match_date), "%Y"))]
    } else {
      dt[, match_year := 2024L]
    }
  }
  dt[, match_year := as.integer(match_year)]
  dt[, total_sixes := as.numeric(total_sixes)]
  dt[, pp1_runs := as.numeric(pp1_runs)]
  dt[, inn1_runs := as.numeric(inn1_runs)]

  valid_rows <- is.finite(dt$total_sixes) & dt$total_sixes >= 0 &
    is.finite(dt$pp1_runs) & is.finite(dt$inn1_runs)
  dt <- dt[valid_rows]
  if (nrow(dt) < 30L) {
    stop("fit_cricket_t20_props_v2() requires at least 30 valid training matches.", call. = FALSE)
  }

  max_yr <- max(dt$match_year, na.rm = TRUE)
  xcols <- intersect(.t20_props_xgb_col_order, names(dt))

  f_six_form <- total_sixes ~ is_female * is_club + bat1_is_fm + bwl1_is_fm + fm_bat_minus_bwl +
    log_v_six + log_v_six_r +
    v_rpo + v_wkt_rate + v_four_rate + six_per_run_venue +
    venue_run_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + alt_x_male +
    dew_index + night_dew + night_diurnal + diurnal_range + precip_total +
    temp_mean + humidity_mean + wind_max_kmh +
    chose_c + chose_x_night + chose_x_dew + chose_x_club +
    both_tm_six_sum + both_xi_six_sum + both_tm_rpo_sum +
    exp_six_inn1 + exp_six_inn2 + exp_six_tm_inn1 + exp_six_tm_inn2 +
    bat1_xi_six_r + bat2_xi_six_r + bwl1_xi_six_c + bwl2_xi_six_c +
    elo_match_qual + elo_abs_gap + elo_gap_sq + elo_bat1_neg + elo_bat1_pos +
    qual_x_gap + qual_x_neg + is_female:elo_match_qual + is_club:elo_match_qual

  f_pp_form <- pp1_runs ~ is_female * is_club + bat1_is_fm + bwl1_is_fm + fm_bat_minus_bwl +
    v_pp1_runs_pg + v_inn1_runs_pg + vg_pp_365 + seg6_par_pp +
    v_rpo + v_wkt_rate + v_four_rate + v_six_rate +
    venue_run_rate_skill + venue_wicket_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + dew_index + night_dew + diurnal_range + precip_total +
    temp_mean + humidity_mean +
    chose_c + chose_x_night + chose_x_dew + chose_x_club +
    bat1_tm_pp_avg + bwl1_tm_pp_conc + bat1_tm_rpo + bwl1_tm_rpo_conc +
    bat1_xi_pp_sr + bwl1_xi_pp_rpb + bat1_xi_bnd_r + bwl1_xi_wkt_r +
    elo_bat1_neg + elo_bat1_pos + elo_match_qual + elo_gap_sq + qual_x_neg +
    is_female:elo_bat1_neg + is_club:elo_match_qual

  f_inn_form <- inn1_runs ~ is_female * is_club + bat1_is_fm + bwl1_is_fm + fm_bat_minus_bwl +
    v_inn1_runs_pg + v_pp1_runs_pg + vg_inn_365 + seg6_par_inn +
    v_rpo + v_wkt_rate + v_four_rate + v_six_rate +
    venue_run_rate_skill + venue_wicket_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + dew_index + night_dew + diurnal_range + precip_total +
    temp_mean + humidity_mean +
    chose_c + chose_x_night + chose_x_dew + chose_x_club +
    bat1_tm_inn_avg + bwl1_tm_inn_conc + inn1_tm_rpo_sum +
    bat1_xi_sr + bwl1_xi_rpb_c + bat1_xi_six_r + bwl1_xi_wkt_r +
    elo_bat1_neg + elo_bat1_pos + elo_match_qual + elo_gap_sq + qual_x_neg +
    is_female:elo_bat1_neg + is_club:elo_match_qual

  fit_xgb_one <- function(sub_dt, y_vec, w_vec, obj, nrounds = 180L,
                          depth = 3L, mcw = 25, lam = 15.0, eta = 0.03,
                          colsub = 0.65, extra_params = list(), seed = 42L) {
    dm <- xgboost::xgb.DMatrix(as.matrix(sub_dt[, ..xcols]), label = y_vec, weight = w_vec)
    params <- c(list(
      objective = obj,
      tree_method = "hist",
      max_depth = depth,
      eta = eta,
      subsample = 0.8,
      colsample_bytree = colsub,
      min_child_weight = mcw,
      lambda = lam,
      alpha = 1.0,
      nthread = as.integer(nthread),
      seed = as.integer(seed)
    ), extra_params)
    xgboost::xgb.train(params = params, data = dm, nrounds = as.integer(nrounds), verbose = 0L)
  }

  # Stage 1: Expanding-year OOF (last 3 training years) for per-target half-life selection
  oof_yrs <- sort(unique(dt$match_year[dt$match_year >= (max_yr - 2L) & dt$match_year <= max_yr]))
  hl_grid <- if (nrow(dt) >= 1000L && length(oof_yrs) >= 2L) c(1.5, 2.2, 3.5, 5.5) else unique(c(half_life_years))

  run_fold_stage1 <- function(tr_i, va_i, ref_yr, hl) {
    w_k <- 0.5^(pmax(0, ref_yr - dt$match_year[tr_i]) / hl)
    sub_tr <- dt[tr_i]
    sub_tr[, .w_fit := w_k]
    gs <- suppressWarnings(stats::glm(f_six_form, family = stats::poisson(link = "log"), weights = .w_fit, data = sub_tr))
    gp <- suppressWarnings(stats::lm(f_pp_form, weights = .w_fit, data = sub_tr))
    gi <- suppressWarnings(stats::lm(f_inn_form, weights = .w_fit, data = sub_tr))

    mcw_s <- min(25, max(5, floor(length(tr_i) / 10L)))
    mcw_r <- min(30, max(5, floor(length(tr_i) / 10L)))
    xs <- fit_xgb_one(dt[tr_i], dt$total_sixes[tr_i], w_k, "count:poisson",
                      nrounds = 180L, depth = 3L, mcw = mcw_s, lam = 15.0, seed = 42L)
    xp <- fit_xgb_one(dt[tr_i], dt$pp1_runs[tr_i], w_k, "reg:squarederror",
                      nrounds = 160L, depth = 3L, mcw = mcw_r, lam = 20.0, seed = 42L)
    xi <- fit_xgb_one(dt[tr_i], dt$inn1_runs[tr_i], w_k, "reg:squarederror",
                      nrounds = 180L, depth = 3L, mcw = mcw_r, lam = 20.0, seed = 42L)

    dva <- xgboost::xgb.DMatrix(as.matrix(dt[va_i, ..xcols]))
    list(
      s_g = pmax(0.5, as.numeric(suppressWarnings(stats::predict(gs, newdata = dt[va_i], type = "response")))),
      s_x = pmax(0.5, as.numeric(stats::predict(xs, dva))),
      p_g = as.numeric(suppressWarnings(stats::predict(gp, newdata = dt[va_i]))),
      p_x = as.numeric(stats::predict(xp, dva)),
      i_g = as.numeric(suppressWarnings(stats::predict(gi, newdata = dt[va_i]))),
      i_x = as.numeric(stats::predict(xi, dva))
    )
  }

  eval_hl_oof <- function(hl) {
    s_g <- rep(NA_real_, nrow(dt)); s_x <- rep(NA_real_, nrow(dt))
    p_g <- rep(NA_real_, nrow(dt)); p_x <- rep(NA_real_, nrow(dt))
    i_g <- rep(NA_real_, nrow(dt)); i_x <- rep(NA_real_, nrow(dt))
    folds_used <- list()
    for (yr in oof_yrs) {
      tr_i <- which(dt$match_year < yr)
      va_i <- which(dt$match_year == yr)
      if (length(tr_i) < as.integer(min_oof_train) || length(va_i) < 30L) next
      res_k <- run_fold_stage1(tr_i, va_i, ref_yr = yr - 1L, hl = hl)
      s_g[va_i] <- res_k$s_g; s_x[va_i] <- res_k$s_x
      p_g[va_i] <- res_k$p_g; p_x[va_i] <- res_k$p_x
      i_g[va_i] <- res_k$i_g; i_x[va_i] <- res_k$i_x
      folds_used[[length(folds_used) + 1L]] <- list(tr_i = tr_i, va_i = va_i, ref_yr = yr - 1L)
    }
    ok_k <- is.finite(s_g) & is.finite(s_x) & is.finite(p_g) & is.finite(p_x) & is.finite(i_g) & is.finite(i_x)
    if (sum(ok_k) < 20L) {
      n_tot <- nrow(dt)
      cut_i <- max(20L, floor(0.75 * n_tot))
      if (cut_i < n_tot - 5L) {
        tr_i <- seq_len(cut_i)
        va_i <- seq.int(cut_i + 1L, n_tot)
        ref_y <- max(dt$match_year[tr_i])
        res_k <- run_fold_stage1(tr_i, va_i, ref_yr = ref_y, hl = hl)
        s_g[va_i] <- res_k$s_g; s_x[va_i] <- res_k$s_x
        p_g[va_i] <- res_k$p_g; p_x[va_i] <- res_k$p_x
        i_g[va_i] <- res_k$i_g; i_x[va_i] <- res_k$i_x
        folds_used <- list(list(tr_i = tr_i, va_i = va_i, ref_yr = ref_y))
        ok_k <- is.finite(s_g) & is.finite(s_x) & is.finite(p_g) & is.finite(p_x) & is.finite(i_g) & is.finite(i_x)
      }
    }
    mu_s <- exp(0.5 * log(pmax(0.5, s_g)) + 0.5 * log(pmax(0.5, s_x)))
    mu_p <- 0.5 * p_g + 0.5 * p_x
    mu_i <- 0.5 * i_g + 0.5 * i_x
    list(
      hl = hl, ok = ok_k, folds = folds_used,
      s_g = s_g, s_x = s_x, p_g = p_g, p_x = p_x, i_g = i_g, i_x = i_x,
      loss_s = if (sum(ok_k) >= 10L) -mean(stats::dnbinom(as.integer(round(dt$total_sixes[ok_k])), mu = pmax(0.5, mu_s[ok_k]), size = 10.0, log = TRUE)) else Inf,
      loss_p = if (sum(ok_k) >= 10L) mean((dt$pp1_runs[ok_k] - mu_p[ok_k])^2) else Inf,
      loss_i = if (sum(ok_k) >= 10L) mean((dt$inn1_runs[ok_k] - mu_i[ok_k])^2) else Inf
    )
  }

  hl_res <- lapply(hl_grid, eval_hl_oof)
  best_s <- hl_res[[which.min(vapply(hl_res, `[[`, numeric(1L), "loss_s"))]]
  best_p <- hl_res[[which.min(vapply(hl_res, `[[`, numeric(1L), "loss_p"))]]
  best_i <- hl_res[[which.min(vapply(hl_res, `[[`, numeric(1L), "loss_i"))]]

  hl_six <- best_s$hl; hl_pp <- best_p$hl; hl_inn <- best_i$hl
  folds_oof <- best_s$folds

  # Stage 2: Depth-2 Tweedie(1.35) / Heavy-Reg MSE + Split Segment Specialist XGB OOF
  seg3_fn <- function(d_in) ifelse(d_in$is_female >= 0.5, "F", ifelse(d_in$is_club >= 0.5, "M_club", "M_intl"))
  seg3_all <- seg3_fn(dt)

  s_x2 <- rep(NA_real_, nrow(dt)); s_sp <- rep(NA_real_, nrow(dt))
  p_x2 <- rep(NA_real_, nrow(dt)); p_sp <- rep(NA_real_, nrow(dt))
  i_x2 <- rep(NA_real_, nrow(dt)); i_sp <- rep(NA_real_, nrow(dt))

  for (fl in folds_oof) {
    tr_i <- fl$tr_i; va_i <- fl$va_i; ref_y <- fl$ref_yr
    w_ks <- 0.5^(pmax(0, ref_y - dt$match_year[tr_i]) / hl_six)
    w_kp <- 0.5^(pmax(0, ref_y - dt$match_year[tr_i]) / hl_pp)
    w_ki <- 0.5^(pmax(0, ref_y - dt$match_year[tr_i]) / hl_inn)

    mcw2_s <- min(35, max(5, floor(length(tr_i) / 10L)))
    mcw2_r <- min(45, max(5, floor(length(tr_i) / 10L)))
    xs2 <- fit_xgb_one(dt[tr_i], dt$total_sixes[tr_i], w_ks, "reg:tweedie",
                       nrounds = 260L, depth = 2L, mcw = mcw2_s, lam = 25.0, eta = 0.025, colsub = 0.55,
                       extra_params = list(tweedie_variance_power = 1.35), seed = 77L)
    xp2 <- fit_xgb_one(dt[tr_i], dt$pp1_runs[tr_i], w_kp, "reg:squarederror",
                       nrounds = 280L, depth = 2L, mcw = mcw2_r, lam = 40.0, eta = 0.025, colsub = 0.50, seed = 77L)
    xi2 <- fit_xgb_one(dt[tr_i], dt$inn1_runs[tr_i], w_ki, "reg:squarederror",
                       nrounds = 300L, depth = 2L, mcw = mcw2_r, lam = 40.0, eta = 0.025, colsub = 0.50, seed = 77L)

    dva <- xgboost::xgb.DMatrix(as.matrix(dt[va_i, ..xcols]))
    s_x2[va_i] <- pmax(0.5, as.numeric(stats::predict(xs2, dva)))
    p_x2[va_i] <- as.numeric(stats::predict(xp2, dva))
    i_x2[va_i] <- as.numeric(stats::predict(xi2, dva))

    for (sg3 in c("M_club", "M_intl", "F")) {
      tr_g <- tr_i[seg3_all[tr_i] == sg3]
      va_g <- va_i[seg3_all[va_i] == sg3]
      if (length(va_g) == 0L) next
      if (length(tr_g) < 200L) {
        s_sp[va_g] <- s_x2[va_g]; p_sp[va_g] <- p_x2[va_g]; i_sp[va_g] <- i_x2[va_g]
        next
      }
      w_gs <- 0.5^(pmax(0, ref_y - dt$match_year[tr_g]) / hl_six)
      w_gp <- 0.5^(pmax(0, ref_y - dt$match_year[tr_g]) / hl_pp)
      w_gi <- 0.5^(pmax(0, ref_y - dt$match_year[tr_g]) / hl_inn)
      ms_g <- fit_xgb_one(dt[tr_g], dt$total_sixes[tr_g], w_gs, "reg:tweedie",
                          nrounds = 180L, depth = 2L, mcw = 25, lam = 25.0, eta = 0.025, colsub = 0.60,
                          extra_params = list(tweedie_variance_power = 1.35), seed = 91L)
      mp_g <- fit_xgb_one(dt[tr_g], dt$pp1_runs[tr_g], w_gp, "reg:squarederror",
                          nrounds = 160L, depth = 2L, mcw = 30, lam = 30.0, eta = 0.025, colsub = 0.60, seed = 91L)
      mi_g <- fit_xgb_one(dt[tr_g], dt$inn1_runs[tr_g], w_gi, "reg:squarederror",
                          nrounds = 180L, depth = 2L, mcw = 30, lam = 30.0, eta = 0.025, colsub = 0.60, seed = 91L)
      dva_g <- xgboost::xgb.DMatrix(as.matrix(dt[va_g, ..xcols]))
      s_sp[va_g] <- pmax(0.5, as.numeric(stats::predict(ms_g, dva_g)))
      p_sp[va_g] <- as.numeric(stats::predict(mp_g, dva_g))
      i_sp[va_g] <- as.numeric(stats::predict(mi_g, dva_g))
    }
  }

  ok <- best_s$ok & best_p$ok & best_i$ok &
    is.finite(s_x2) & is.finite(p_x2) & is.finite(i_x2) &
    is.finite(s_sp) & is.finite(p_sp) & is.finite(i_sp)

  softmax4 <- function(z) {
    u <- c(0.0, z[1], z[2], z[3])
    u <- u - max(u)
    e <- exp(u)
    e / sum(e)
  }

  if (sum(ok) >= 20L) {
    ls_mat <- cbind(log(pmax(0.5, best_s$s_g[ok])), log(pmax(0.5, best_s$s_x[ok])),
                    log(pmax(0.5, s_x2[ok])), log(pmax(0.5, s_sp[ok])))
    y_six_ok <- as.integer(round(dt$total_sixes[ok]))
    opt_ws <- stats::optim(c(0.0, 0.0, 0.0, log(10.0)), function(par) {
      w <- softmax4(par[1:3])
      mu <- exp(as.numeric(ls_mat %*% w))
      sz <- exp(pmin(log(200.0), pmax(log(0.5), par[4])))
      -mean(stats::dnbinom(y_six_ok, mu = mu, size = sz, log = TRUE))
    }, method = "BFGS")
    w_six4 <- softmax4(opt_ws$par[1:3])

    pp_mat <- cbind(best_p$p_g[ok], best_p$p_x[ok], p_x2[ok], p_sp[ok])
    y_pp_ok <- dt$pp1_runs[ok]
    opt_wp <- stats::optim(c(0.0, 0.0, 0.0, log(13.0)), function(par) {
      w <- softmax4(par[1:3])
      mu <- as.numeric(pp_mat %*% w)
      s <- exp(pmin(log(40.0), pmax(log(4.0), par[4])))
      mean(.t20_props_crps_norm(y_pp_ok, mu, s))
    }, method = "BFGS")
    w_pp4 <- softmax4(opt_wp$par[1:3])

    in_mat <- cbind(best_i$i_g[ok], best_i$i_x[ok], i_x2[ok], i_sp[ok])
    y_in_ok <- dt$inn1_runs[ok]
    opt_wi <- stats::optim(c(0.0, 0.0, 0.0, log(34.0)), function(par) {
      w <- softmax4(par[1:3])
      mu <- as.numeric(in_mat %*% w)
      s <- exp(pmin(log(90.0), pmax(log(12.0), par[4])))
      mean(.t20_props_crps_norm(y_in_ok, mu, s))
    }, method = "BFGS")
    w_inn4 <- softmax4(opt_wi$par[1:3])
  } else {
    w_six4 <- c(0.25, 0.25, 0.25, 0.25)
    w_pp4  <- c(0.25, 0.25, 0.25, 0.25)
    w_inn4 <- c(0.25, 0.25, 0.25, 0.25)
  }

  mu_s_s1 <- exp(w_six4[1] * log(pmax(0.5, best_s$s_g)) + w_six4[2] * log(pmax(0.5, best_s$s_x)) +
                 w_six4[3] * log(pmax(0.5, s_x2)) + w_six4[4] * log(pmax(0.5, s_sp)))
  mu_p_s1 <- w_pp4[1]  * best_p$p_g + w_pp4[2]  * best_p$p_x + w_pp4[3]  * p_x2 + w_pp4[4]  * p_sp
  mu_i_s1 <- w_inn4[1] * best_i$i_g + w_inn4[2] * best_i$i_x + w_inn4[3] * i_x2 + w_inn4[4] * i_sp

  # Level-2 Cross-Target Regularized Meta-Coupling strictly on OOF
  if (sum(ok) >= 40L) {
    ct_ref <- list(
      lsix_m = mean(log(pmax(0.5, mu_s_s1[ok]))),
      pp_m   = mean(mu_p_s1[ok]),
      inn_m  = mean(mu_i_s1[ok])
    )
    ls_c <- log(pmax(0.5, mu_s_s1[ok])) - ct_ref$lsix_m
    pp_c <- (mu_p_s1[ok] - ct_ref$pp_m) / 10.0
    in_c <- (mu_i_s1[ok] - ct_ref$inn_m) / 25.0

    opt_cs <- stats::optim(c(0.0, 0.0, 0.0, log(10.0)), function(par) {
      mu <- exp(log(pmax(0.5, mu_s_s1[ok])) + par[1] + par[2] * pp_c + par[3] * in_c)
      sz <- exp(pmin(log(200.0), pmax(log(0.5), par[4])))
      -mean(stats::dnbinom(as.integer(round(dt$total_sixes[ok])), mu = mu, size = sz, log = TRUE)) + 0.01 * sum(par[1:3]^2)
    }, method = "BFGS")
    ct_six <- opt_cs$par[1:3]

    opt_cp <- stats::optim(c(0.0, 0.0, 0.0, log(13.0)), function(par) {
      mu <- mu_p_s1[ok] + par[1] + par[2] * ls_c + par[3] * in_c
      s <- exp(pmin(log(40.0), pmax(log(4.0), par[4])))
      mean(.t20_props_crps_norm(dt$pp1_runs[ok], mu, s)) + 0.05 * sum(par[1:3]^2)
    }, method = "BFGS")
    ct_pp <- opt_cp$par[1:3]

    opt_ci <- stats::optim(c(0.0, 0.0, 0.0, log(34.0)), function(par) {
      mu <- mu_i_s1[ok] + par[1] + par[2] * ls_c + par[3] * pp_c
      s <- exp(pmin(log(90.0), pmax(log(12.0), par[4])))
      mean(.t20_props_crps_norm(dt$inn1_runs[ok], mu, s)) + 0.05 * sum(par[1:3]^2)
    }, method = "BFGS")
    ct_inn <- opt_ci$par[1:3]
  } else {
    ct_ref <- list(lsix_m = log(10.0), pp_m = 45.0, inn_m = 155.0)
    ct_six <- c(0.0, 0.0, 0.0)
    ct_pp  <- c(0.0, 0.0, 0.0)
    ct_inn <- c(0.0, 0.0, 0.0)
  }

  mu_s_raw <- mu_s_s1 * exp(ct_six[1] + ct_six[2] * ((mu_p_s1 - ct_ref$pp_m) / 10.0) + ct_six[3] * ((mu_i_s1 - ct_ref$inn_m) / 25.0))
  mu_p_raw <- mu_p_s1 + ct_pp[1] + ct_pp[2] * (log(pmax(0.5, mu_s_s1)) - ct_ref$lsix_m) + ct_pp[3] * ((mu_i_s1 - ct_ref$inn_m) / 25.0)
  mu_i_raw <- mu_i_s1 + ct_inn[1] + ct_inn[2] * (log(pmax(0.5, mu_s_s1)) - ct_ref$lsix_m) + ct_inn[3] * ((mu_p_s1 - ct_ref$pp_m) / 10.0)

  # Shrunk per-seg6 recent-era drift calibration (strictly on last 2 OOF years)
  seg6_v <- as.character(dt$seg6)
  cal_six <- list(); cal_pp <- list(); cal_inn <- list()
  rec_ok <- ok & dt$match_year >= (max_yr - 1L)
  for (sg in .T20_PROPS_SEG6_LEVELS) {
    idx <- which(seg6_v == sg & rec_ok)
    if (length(idx) >= 40L) {
      sh <- length(idx) / (length(idx) + 150.0)
      cal_six[[sg]] <- sh * log(pmax(0.5, mean(dt$total_sixes[idx])) / pmax(0.5, mean(mu_s_raw[idx])))
      cal_pp[[sg]]  <- sh * mean(dt$pp1_runs[idx] - mu_p_raw[idx])
      cal_inn[[sg]] <- sh * mean(dt$inn1_runs[idx] - mu_i_raw[idx])
    } else {
      cal_six[[sg]] <- 0.0; cal_pp[[sg]] <- 0.0; cal_inn[[sg]] <- 0.0
    }
  }

  oof_six_mu <- mu_s_raw * exp(vapply(seg6_v, function(sg) cal_six[[sg]] %||% 0.0, numeric(1L)))
  oof_pp_mu  <- mu_p_raw + vapply(seg6_v, function(sg) cal_pp[[sg]]  %||% 0.0, numeric(1L))
  oof_inn_mu <- mu_i_raw + vapply(seg6_v, function(sg) cal_inn[[sg]] %||% 0.0, numeric(1L))

  # Strictly causal 45-day within-tournament EB scoring-environment offset (seg6 baseline)
  ev45_hl <- 45.0; ev45_prior_n <- 12.0; ev45_seg_hl <- 180.0
  if (all(c("ev45_six", "ev45_pp", "ev45_inn") %in% names(dt))) {
    ev45_six_v <- as.numeric(dt$ev45_six); ev45_six_v[!is.finite(ev45_six_v)] <- 0.0
    ev45_pp_v  <- as.numeric(dt$ev45_pp);  ev45_pp_v[!is.finite(ev45_pp_v)]   <- 0.0
    ev45_inn_v <- as.numeric(dt$ev45_inn); ev45_inn_v[!is.finite(ev45_inn_v)] <- 0.0
  } else {
    ev45_c <- .t20_props_build_ev45_causal(dt, hl = ev45_hl, prior_n = ev45_prior_n, seg_hl = ev45_seg_hl)
    ev45_six_v <- ev45_c$ev45_six
    ev45_pp_v  <- ev45_c$ev45_pp
    ev45_inn_v <- ev45_c$ev45_inn
  }

  ev45_b_six <- 0.0; ev45_b_pp <- 0.0; ev45_b_inn <- 0.0
  if (sum(ok) >= 40L) {
    if (is.finite(stats::sd(ev45_six_v[ok])) && stats::sd(ev45_six_v[ok]) > 1e-4) {
      sz_tmp <- .t20_props_fit_nb_size(dt$total_sixes[ok], oof_six_mu[ok])
      ev45_b_six <- stats::optimize(function(b) {
        mu <- pmax(0.5, oof_six_mu[ok] * exp(pmin(0.4, pmax(-0.4, b * ev45_six_v[ok]))))
        -mean(stats::dnbinom(as.integer(round(dt$total_sixes[ok])), mu = mu, size = sz_tmp, log = TRUE)) + 0.01 * b^2
      }, c(0.0, 1.0))$minimum
    }
    if (is.finite(stats::sd(ev45_pp_v[ok])) && stats::sd(ev45_pp_v[ok]) > 1e-4) {
      sd_p_tmp <- max(5.0, stats::sd(dt$pp1_runs[ok] - oof_pp_mu[ok]))
      ev45_b_pp <- stats::optimize(function(b) {
        mean(.t20_props_crps_norm(dt$pp1_runs[ok], oof_pp_mu[ok] + b * ev45_pp_v[ok], sd_p_tmp)) + 0.05 * b^2
      }, c(0.0, 1.0))$minimum
    }
    if (is.finite(stats::sd(ev45_inn_v[ok])) && stats::sd(ev45_inn_v[ok]) > 1e-4) {
      sd_i_tmp <- max(15.0, stats::sd(dt$inn1_runs[ok] - oof_inn_mu[ok]))
      ev45_b_inn <- stats::optimize(function(b) {
        mean(.t20_props_crps_norm(dt$inn1_runs[ok], oof_inn_mu[ok] + b * ev45_inn_v[ok], sd_i_tmp)) + 0.05 * b^2
      }, c(0.0, 1.0))$minimum
    }
  }

  oof_six_mu <- pmin(45.0, pmax(0.5, oof_six_mu * exp(pmin(0.4, pmax(-0.4, ev45_b_six * ev45_six_v)))))
  oof_pp_mu  <- pmin(95.0, pmax(10.0, oof_pp_mu  + ev45_b_pp  * ev45_pp_v))
  oof_inn_mu <- pmin(280.0, pmax(40.0, oof_inn_mu + ev45_b_inn * ev45_inn_v))

  # Wave 5: Strictly causal OOF Elite-vs-Associate Decoupled International Inn1 Head
  # Replaces ONLY International (is_club < 0.5) OOF inn1_runs before res45 & seg6 power-law SD fit;
  # Club/Franchise (M_club, F_club) inn1_runs and all pp1_runs/total_sixes remain 100% unchanged!
  dt[, ev45_inn := ev45_inn_v]
  oof_w5_inn <- rep(NA_real_, nrow(dt))
  for (fl in folds_oof) {
    tr_i <- fl$tr_i; va_i <- fl$va_i; ref_y <- fl$ref_yr
    va_intl <- va_i[dt$is_club[va_i] < 0.5]
    if (length(va_intl) == 0L) next
    w5_fold <- .t20_props_fit_w5_inn1_intl(
      dt_tr   = dt[tr_i],
      ref_yr  = ref_y,
      seeds   = seeds[1L],
      nthread = nthread
    )
    oof_w5_inn[va_intl] <- .t20_props_predict_w5_inn1_intl(w5_fold, dt[va_intl])
  }
  rep_intl <- ok & (dt$is_club < 0.5) & is.finite(oof_w5_inn)
  if (any(rep_intl)) {
    oof_inn_mu[rep_intl] <- oof_w5_inn[rep_intl]
  }

  # Wave 4/5: Strictly causal seg6 fast residual EWMA (hl = 35d, prior_n = 10 for FM!)
  res45_hl <- 35.0; res45_prior_n <- 25.0
  res45_prior_map <- .T20_PROPS_RES45_PRIOR_MAP
  res45_seg_latest <- NULL
  if (sum(ok) >= 40L && ("match_date" %in% names(dt))) {
    ok_idx <- which(ok)
    res45_c <- .t20_props_build_res45_causal(
      dt[ok_idx],
      mu_six_raw = oof_six_mu[ok_idx],
      mu_pp_raw  = oof_pp_mu[ok_idx],
      mu_inn_raw = oof_inn_mu[ok_idx],
      hl         = res45_hl,
      prior_n    = res45_prior_n,
      prior_map  = res45_prior_map
    )
    oof_six_mu[ok_idx] <- pmin(45.0, pmax(0.5, oof_six_mu[ok_idx] * res45_c$mult_six))
    oof_pp_mu[ok_idx]  <- pmin(95.0, pmax(10.0, oof_pp_mu[ok_idx] + res45_c$add_pp))
    oof_inn_mu[ok_idx] <- pmin(280.0, pmax(40.0, oof_inn_mu[ok_idx] + res45_c$add_inn))
    res45_seg_latest <- res45_c$seg_latest
  }

  oof_pp_r   <- dt$pp1_runs - oof_pp_mu
  oof_inn_r  <- dt$inn1_runs - oof_inn_mu

  pool_sz <- if (sum(ok) >= 10L) .t20_props_fit_nb_size(dt$total_sixes[ok], oof_six_mu[ok]) else 6.0
  pool_sd_pp <- if (sum(ok) >= 10L && is.finite(stats::sd(oof_pp_r[ok]))) max(5.0, stats::sd(oof_pp_r[ok])) else 13.0
  pool_sd_inn <- if (sum(ok) >= 10L && is.finite(stats::sd(oof_inn_r[ok]))) max(15.0, stats::sd(oof_inn_r[ok])) else 36.0

  nb_sizes <- list(); sd_pp_map <- list(); sd_inn_map <- list()
  for (sg in .T20_PROPS_SEG6_LEVELS) {
    idx <- which(seg6_v == sg & ok)
    nb_sizes[[sg]]   <- if (length(idx) >= 40L) .t20_props_fit_nb_size(dt$total_sixes[idx], oof_six_mu[idx]) else pool_sz
    sd_pp_map[[sg]]  <- if (length(idx) >= 40L) max(5.0, stats::sd(oof_pp_r[idx])) else pool_sd_pp
    sd_inn_map[[sg]] <- if (length(idx) >= 40L) max(15.0, stats::sd(oof_inn_r[idx])) else pool_sd_inn
  }

  # Wave 4 B3: seg6 heteroscedastic distributional scale heads with unpenalized log(mu/ref) power-law SD scaling!
  if (sum(ok) >= 80L) {
    X_sz_tr <- .t20_props_build_scale_X(dt[ok], oof_six_mu[ok], mu_ref = 10.0, include_night = TRUE, seg_mode = "seg6")
    y_sz_tr <- as.integer(round(dt$total_sixes[ok]))
    mu_sz_tr <- pmax(0.5, oof_six_mu[ok])
    p_sz_init <- c(log(vapply(.T20_PROPS_SEG6_LEVELS, function(sg) nb_sizes[[sg]], numeric(1L))),
                   rep(0.0, ncol(X_sz_tr) - 6L))
    opt_sz <- stats::optim(
      par = p_sz_init,
      fn = function(par) {
        eta <- pmin(log(200.0), pmax(log(0.5), as.numeric(X_sz_tr %*% par)))
        -mean(stats::dnbinom(y_sz_tr, mu = mu_sz_tr, size = exp(eta), log = TRUE)) + 0.002 * sum(par[-(1:6)]^2)
      },
      method = "BFGS"
    )
    beta_sz <- opt_sz$par

    # Exact Gaussian NLL with unpenalized seg6 intercepts (1:6) AND unpenalized lmu power-law slope (7)
    X_pp_tr <- .t20_props_build_scale_X(dt[ok], oof_pp_mu[ok], mu_ref = 45.0, include_vn_ep = TRUE, seg_mode = "seg6")
    r_pp_tr <- dt$pp1_runs[ok] - oof_pp_mu[ok]
    p_pp_init <- c(log(vapply(.T20_PROPS_SEG6_LEVELS, function(sg) sd_pp_map[[sg]], numeric(1L))),
                   0.65, rep(0.0, ncol(X_pp_tr) - 7L))
    opt_pp <- stats::optim(
      par = p_pp_init,
      fn = function(par) {
        ls <- pmin(log(30.0), pmax(log(5.0), as.numeric(X_pp_tr %*% par)))
        s <- exp(ls)
        mean(ls + 0.5 * (r_pp_tr / s)^2) + 0.01 * sum(par[-(1:7)]^2)
      },
      method = "BFGS"
    )
    beta_sd_pp <- opt_pp$par

    X_inn_tr <- .t20_props_build_scale_X(dt[ok], oof_inn_mu[ok], mu_ref = 155.0, include_wkt = TRUE,
                                         include_vn_ep = TRUE, seg_mode = "seg6")
    r_inn_tr <- dt$inn1_runs[ok] - oof_inn_mu[ok]
    p_inn_init <- c(log(vapply(.T20_PROPS_SEG6_LEVELS, function(sg) sd_inn_map[[sg]], numeric(1L))),
                    0.65, rep(0.0, ncol(X_inn_tr) - 7L))
    opt_inn <- stats::optim(
      par = p_inn_init,
      fn = function(par) {
        ls <- pmin(log(75.0), pmax(log(14.0), as.numeric(X_inn_tr %*% par)))
        s <- exp(ls)
        mean(ls + 0.5 * (r_inn_tr / s)^2) + 0.01 * sum(par[-(1:7)]^2)
      },
      method = "BFGS"
    )
    beta_sd_inn <- opt_inn$par
  } else {
    beta_sz     <- c(log(vapply(.T20_PROPS_SEG6_LEVELS, function(sg) nb_sizes[[sg]], numeric(1L))), rep(0.0, 4L))
    beta_sd_pp  <- c(log(vapply(.T20_PROPS_SEG6_LEVELS, function(sg) sd_pp_map[[sg]], numeric(1L))), 0.65, rep(0.0, 3L))
    beta_sd_inn <- c(log(vapply(.T20_PROPS_SEG6_LEVELS, function(sg) sd_inn_map[[sg]], numeric(1L))), 0.65, rep(0.0, 4L))
  }

  # Fit full training GLM + multi-seed Depth-3, Depth-2, & Split Segment XGBoost ensembles
  w_tr_six <- 0.5^(pmax(0, max_yr - dt$match_year) / hl_six)
  w_tr_pp  <- 0.5^(pmax(0, max_yr - dt$match_year) / hl_pp)
  w_tr_inn <- 0.5^(pmax(0, max_yr - dt$match_year) / hl_inn)

  dt_s <- data.table::copy(dt); dt_s[, .w_fit := w_tr_six]
  dt_p <- data.table::copy(dt); dt_p[, .w_fit := w_tr_pp]
  dt_i <- data.table::copy(dt); dt_i[, .w_fit := w_tr_inn]
  f_six <- suppressWarnings(stats::glm(f_six_form, family = stats::poisson(link = "log"), weights = .w_fit, data = dt_s))
  f_pp  <- suppressWarnings(stats::lm(f_pp_form, weights = .w_fit, data = dt_p))
  f_inn <- suppressWarnings(stats::lm(f_inn_form, weights = .w_fit, data = dt_i))

  if (isTRUE(trim_glm)) {
    f_six <- .t20_props_trim_lm(f_six)
    f_pp  <- .t20_props_trim_lm(f_pp)
    f_inn <- .t20_props_trim_lm(f_inn)
  }

  mcw_full_s <- min(25, max(5, floor(nrow(dt) / 10L)))
  mcw_full_r <- min(30, max(5, floor(nrow(dt) / 10L)))
  mcw2_full_s <- min(35, max(5, floor(nrow(dt) / 10L)))
  mcw2_full_r <- min(45, max(5, floor(nrow(dt) / 10L)))

  xgb_six  <- lapply(seeds, function(s) fit_xgb_one(dt, dt$total_sixes, w_tr_six, "count:poisson", 180L, 3L, mcw_full_s, 15.0, 0.03, 0.65, list(), s))
  xgb_pp   <- lapply(seeds, function(s) fit_xgb_one(dt, dt$pp1_runs, w_tr_pp, "reg:squarederror", 160L, 3L, mcw_full_r, 20.0, 0.03, 0.65, list(), s))
  xgb_inn  <- lapply(seeds, function(s) fit_xgb_one(dt, dt$inn1_runs, w_tr_inn, "reg:squarederror", 180L, 3L, mcw_full_r, 20.0, 0.03, 0.65, list(), s))

  xgb_six2 <- lapply(seeds, function(s) fit_xgb_one(dt, dt$total_sixes, w_tr_six, "reg:tweedie", 260L, 2L, mcw2_full_s, 25.0, 0.025, 0.55, list(tweedie_variance_power = 1.35), s + 35L))
  xgb_pp2  <- lapply(seeds, function(s) fit_xgb_one(dt, dt$pp1_runs, w_tr_pp, "reg:squarederror", 280L, 2L, mcw2_full_r, 40.0, 0.025, 0.50, list(), s + 35L))
  xgb_inn2 <- lapply(seeds, function(s) fit_xgb_one(dt, dt$inn1_runs, w_tr_inn, "reg:squarederror", 300L, 2L, mcw2_full_r, 40.0, 0.025, 0.50, list(), s + 35L))

  xgb_sp_six <- list(); xgb_sp_pp <- list(); xgb_sp_inn <- list()
  for (sg3 in c("M_club", "M_intl", "F")) {
    idx_g <- which(seg3_all == sg3)
    if (length(idx_g) >= 200L) {
      xgb_sp_six[[sg3]] <- lapply(seeds, function(s) fit_xgb_one(dt[idx_g], dt$total_sixes[idx_g], w_tr_six[idx_g], "reg:tweedie", 180L, 2L, 25, 25.0, 0.025, 0.60, list(tweedie_variance_power = 1.35), s + 49L))
      xgb_sp_pp[[sg3]]  <- lapply(seeds, function(s) fit_xgb_one(dt[idx_g], dt$pp1_runs[idx_g], w_tr_pp[idx_g], "reg:squarederror", 160L, 2L, 30, 30.0, 0.025, 0.60, list(), s + 49L))
      xgb_sp_inn[[sg3]] <- lapply(seeds, function(s) fit_xgb_one(dt[idx_g], dt$inn1_runs[idx_g], w_tr_inn[idx_g], "reg:squarederror", 180L, 2L, 30, 30.0, 0.025, 0.60, list(), s + 49L))
    } else {
      xgb_sp_six[[sg3]] <- NULL
      xgb_sp_pp[[sg3]]  <- NULL
      xgb_sp_inn[[sg3]] <- NULL
    }
  }

  # Wave 5: Fit full-data Elite-vs-Associate Decoupled International Inn1 Head
  w5_inn1_intl <- .t20_props_fit_w5_inn1_intl(
    dt_tr   = dt,
    ref_yr  = max_yr,
    seeds   = seeds,
    nthread = nthread
  )

  structure(
    list(
      model_version   = if (!is.null(w5_inn1_intl)) T20_PROPS_V2_VERSION else T20_PROPS_V2_LEGACY_VERSION,
      wave            = "wave5_elite_split_pr2",
      seg_scheme      = "seg6",
      defaults        = prep$defaults,
      seg6_defaults   = prep$seg6_defaults,
      xcols           = xcols,
      f_six           = f_six,
      f_pp            = f_pp,
      f_inn           = f_inn,
      xgb_six         = xgb_six,
      xgb_pp          = xgb_pp,
      xgb_inn         = xgb_inn,
      xgb_six2        = xgb_six2,
      xgb_pp2         = xgb_pp2,
      xgb_inn2        = xgb_inn2,
      xgb_sp_six      = xgb_sp_six,
      xgb_sp_pp       = xgb_sp_pp,
      xgb_sp_inn      = xgb_sp_inn,
      w5_inn1_intl    = w5_inn1_intl,
      w_six           = sum(w_six4[2:4]),
      w_pp            = sum(w_pp4[2:4]),
      w_inn           = sum(w_inn4[2:4]),
      w_six4          = w_six4,
      w_pp4           = w_pp4,
      w_inn4          = w_inn4,
      hl_six          = hl_six,
      hl_pp           = hl_pp,
      hl_inn          = hl_inn,
      ct_ref          = ct_ref,
      ct_six          = ct_six,
      ct_pp           = ct_pp,
      ct_inn          = ct_inn,
      cal_six         = cal_six,
      cal_pp          = cal_pp,
      cal_inn         = cal_inn,
      ev45_b_six      = ev45_b_six,
      ev45_b_pp       = ev45_b_pp,
      ev45_b_inn      = ev45_b_inn,
      ev45_hl         = ev45_hl,
      ev45_prior_n    = ev45_prior_n,
      ev45_seg_hl     = ev45_seg_hl,
      res45_seg_latest = res45_seg_latest,
      res45_hl        = res45_hl,
      res45_prior_n   = res45_prior_n,
      res45_prior_map = res45_prior_map,
      beta_sz         = beta_sz,
      beta_sd_pp      = beta_sd_pp,
      beta_sd_inn     = beta_sd_inn,
      epistemic_kappa = .T20_PROPS_EPISTEMIC_KAPPA,
      epistemic_kappa_inn1_intl = .T20_PROPS_EPISTEMIC_KAPPA$inn1[["intl"]],
      nb_sizes        = nb_sizes,
      sd_pp_map       = sd_pp_map,
      sd_inn_map      = sd_inn_map,
      pool_nb_size    = pool_sz,
      pool_sd_pp      = pool_sd_pp,
      pool_sd_inn     = pool_sd_inn,
      n_train         = nrow(dt),
      max_train_yr    = max_yr,
      oof_n           = sum(ok),
      lookups         = NULL,
      serialized      = FALSE
    ),
    class = "cricket_t20_props_v2"
  )
}


# Internal: single-orientation prediction helper (Wave 4 B3 seg6 + legacy Wave 2/5 RDS parity)
.predict_t20_props_v2_single <- function(object, newdata, neutral_toss = FALSE) {
  prep <- .t20_props_v2_clean_features(
    newdata,
    stats_ref     = object$defaults,
    seg6_defaults = object$seg6_defaults,
    neutral_toss  = neutral_toss
  )
  te <- prep$dt
  xcols <- object$xcols
  dte <- xgboost::xgb.DMatrix(as.matrix(te[, ..xcols]))

  avg_xgb <- function(mods, dmat) {
    out <- numeric(nrow(dmat))
    if (length(mods) == 0L) return(out)
    for (m_raw in mods) {
      m <- .t20_props_ensure_booster(m_raw)
      out <- out + as.numeric(stats::predict(m, dmat)) / length(mods)
    }
    out
  }

  seg4 <- as.character(te$seg4)
  seg6 <- as.character(te$seg6)
  use_seg6_cal <- identical(object$seg_scheme, "seg6") ||
    all(c("M_intl_fm", "M_intl_assoc") %in% names(object$cal_pp))
  seg_cal <- if (use_seg6_cal) seg6 else seg4

  if (!is.null(object$w_six4)) {
    seg3 <- ifelse(te$is_female >= 0.5, "F", ifelse(te$is_club >= 0.5, "M_club", "M_intl"))
    c_six <- vapply(seg_cal, function(sg) object$cal_six[[sg]] %||% 0.0, numeric(1L))
    c_pp  <- vapply(seg_cal, function(sg) object$cal_pp[[sg]]  %||% 0.0, numeric(1L))
    c_inn <- vapply(seg_cal, function(sg) object$cal_inn[[sg]] %||% 0.0, numeric(1L))

    mu_six_g  <- pmax(0.5, as.numeric(suppressWarnings(stats::predict(object$f_six, newdata = te, type = "response"))))
    mu_six_x1 <- pmax(0.5, avg_xgb(object$xgb_six, dte))
    mu_six_x2 <- pmax(0.5, avg_xgb(object$xgb_six2, dte))

    mu_pp_g  <- as.numeric(suppressWarnings(stats::predict(object$f_pp, newdata = te)))
    mu_pp_x1 <- avg_xgb(object$xgb_pp, dte)
    mu_pp_x2 <- avg_xgb(object$xgb_pp2, dte)

    mu_inn_g  <- as.numeric(suppressWarnings(stats::predict(object$f_inn, newdata = te)))
    mu_inn_x1 <- avg_xgb(object$xgb_inn, dte)
    mu_inn_x2 <- avg_xgb(object$xgb_inn2, dte)

    mu_six_sp <- mu_six_x2
    mu_pp_sp  <- mu_pp_x2
    mu_inn_sp <- mu_inn_x2
    for (sg3 in c("M_club", "M_intl", "F")) {
      idx <- which(seg3 == sg3)
      if (length(idx) == 0L) next
      dg <- xgboost::xgb.DMatrix(as.matrix(te[idx, ..xcols]))
      if (!is.null(object$xgb_sp_six[[sg3]])) mu_six_sp[idx] <- pmax(0.5, avg_xgb(object$xgb_sp_six[[sg3]], dg))
      if (!is.null(object$xgb_sp_pp[[sg3]]))  mu_pp_sp[idx]  <- avg_xgb(object$xgb_sp_pp[[sg3]], dg)
      if (!is.null(object$xgb_sp_inn[[sg3]])) mu_inn_sp[idx] <- avg_xgb(object$xgb_sp_inn[[sg3]], dg)
    }

    mu_s_s1 <- exp(object$w_six4[1] * log(mu_six_g) + object$w_six4[2] * log(mu_six_x1) +
                   object$w_six4[3] * log(mu_six_x2) + object$w_six4[4] * log(mu_six_sp))
    mu_p_s1 <- object$w_pp4[1]  * mu_pp_g  + object$w_pp4[2]  * mu_pp_x1  + object$w_pp4[3]  * mu_pp_x2  + object$w_pp4[4]  * mu_pp_sp
    mu_i_s1 <- object$w_inn4[1] * mu_inn_g + object$w_inn4[2] * mu_inn_x1 + object$w_inn4[3] * mu_inn_x2 + object$w_inn4[4] * mu_inn_sp

    ev6 <- if ("ev45_six" %in% names(te)) as.numeric(te$ev45_six) else rep(0.0, nrow(te))
    evp <- if ("ev45_pp"  %in% names(te)) as.numeric(te$ev45_pp)  else rep(0.0, nrow(te))
    evi <- if ("ev45_inn" %in% names(te)) as.numeric(te$ev45_inn) else rep(0.0, nrow(te))
    ev6[!is.finite(ev6)] <- 0.0; evp[!is.finite(evp)] <- 0.0; evi[!is.finite(evi)] <- 0.0
    b6_ev <- as.numeric(object$ev45_b_six %||% 0.0)
    bp_ev <- as.numeric(object$ev45_b_pp  %||% 0.0)
    bi_ev <- as.numeric(object$ev45_b_inn %||% 0.0)

    mu_six <- pmin(45.0, pmax(0.5, mu_s_s1 * exp(
      object$ct_six[1] + object$ct_six[2] * ((mu_p_s1 - object$ct_ref$pp_m) / 10.0) +
      object$ct_six[3] * ((mu_i_s1 - object$ct_ref$inn_m) / 25.0) + c_six +
      pmin(0.4, pmax(-0.4, b6_ev * ev6))
    )))
    mu_pp <- pmin(95.0, pmax(10.0, mu_p_s1 +
      object$ct_pp[1] + object$ct_pp[2] * (log(pmax(0.5, mu_s_s1)) - object$ct_ref$lsix_m) +
      object$ct_pp[3] * ((mu_i_s1 - object$ct_ref$inn_m) / 25.0) + c_pp +
      bp_ev * evp
    ))
    mu_inn <- pmin(280.0, pmax(40.0, mu_i_s1 +
      object$ct_inn[1] + object$ct_inn[2] * (log(pmax(0.5, mu_s_s1)) - object$ct_ref$lsix_m) +
      object$ct_inn[3] * ((mu_p_s1 - object$ct_ref$pp_m) / 10.0) + c_inn +
      bi_ev * evi
    ))

    # Wave 5: Route International inn1_runs through Elite-vs-Associate Decoupled PR2 + Cross-Gender
    # Venue + Toss head while leaving Club/Franchise (is_club >= 0.5) & PP1 100% unchanged!
    if (!is.null(object$w5_inn1_intl)) {
      idx_intl <- which(te$is_club < 0.5)
      if (length(idx_intl) > 0L) {
        te[, ev45_inn := evi]
        mu_inn[idx_intl] <- .t20_props_predict_w5_inn1_intl(object$w5_inn1_intl, te[idx_intl])
      }
    }

    if (!is.null(object$res45_seg_latest) && ("match_date" %in% names(te))) {
      r45 <- .t20_props_score_res45_from_state(
        seg6_v           = seg_cal,
        match_dates      = te$match_date,
        res45_seg_latest = object$res45_seg_latest,
        hl               = as.numeric(object$res45_hl %||% 45.0),
        prior_n          = as.numeric(object$res45_prior_n %||% 30.0),
        prior_map        = object$res45_prior_map
      )
      mu_six <- pmin(45.0, pmax(0.5, mu_six * r45$mult_six))
      mu_pp  <- pmin(95.0, pmax(10.0, mu_pp + r45$add_pp))
      mu_inn <- pmin(280.0, pmax(40.0, mu_inn + r45$add_inn))
    }

    # Auto-detect seg6 vs legacy seg4 scale parameter vector lengths for seamless RDS compatibility
    is_seg6_sz  <- length(object$beta_sz) >= 10L
    is_seg6_pp  <- length(object$beta_sd_pp) >= 9L
    is_seg6_inn <- length(object$beta_sd_inn) >= 10L

    has_vn_sz  <- if (is_seg6_sz)  length(object$beta_sz) == 11L     else length(object$beta_sz) == 9L
    has_vn_pp  <- if (is_seg6_pp)  length(object$beta_sd_pp) == 10L  else length(object$beta_sd_pp) == 8L
    has_vn_inn <- if (is_seg6_inn) length(object$beta_sd_inn) == 11L else length(object$beta_sd_inn) == 9L

    X_sz  <- .t20_props_build_scale_X(te, mu_six, mu_ref = 10.0, include_night = TRUE,
                                      include_vn_ep = has_vn_sz, seg_mode = if (is_seg6_sz) "seg6" else "seg4")
    X_pp  <- .t20_props_build_scale_X(te, mu_pp,  mu_ref = 45.0, include_vn_ep = has_vn_pp,
                                      seg_mode = if (is_seg6_pp) "seg6" else "seg4")
    X_inn <- .t20_props_build_scale_X(te, mu_inn, mu_ref = if (is_seg6_inn) 155.0 else 150.0,
                                      include_wkt = TRUE, include_vn_ep = has_vn_inn,
                                      seg_mode = if (is_seg6_inn) "seg6" else "seg4")

    sz_six <- exp(pmin(log(200.0), pmax(log(0.5), as.numeric(X_sz  %*% object$beta_sz))))
    sd_pp  <- exp(pmin(log(if (is_seg6_pp) 30.0 else 40.0), pmax(log(if (is_seg6_pp) 5.0 else 4.0), as.numeric(X_pp  %*% object$beta_sd_pp))))
    sd_inn <- exp(pmin(log(if (is_seg6_inn) 75.0 else 90.0), pmax(log(if (is_seg6_inn) 14.0 else 12.0), as.numeric(X_inn %*% object$beta_sd_inn))))
  } else {
    # Legacy Wave 2 RDS compatibility
    mu_six_g <- pmax(0.5, as.numeric(suppressWarnings(stats::predict(object$f_six, newdata = te, type = "response"))))
    mu_six_x <- pmax(0.5, avg_xgb(object$xgb_six, dte))
    mu_six   <- pmin(45.0, pmax(0.5, exp((1.0 - object$w_six) * log(mu_six_g) + object$w_six * log(mu_six_x))))

    mu_pp_g  <- as.numeric(suppressWarnings(stats::predict(object$f_pp, newdata = te)))
    mu_pp_x  <- avg_xgb(object$xgb_pp, dte)
    mu_pp    <- pmin(95.0, pmax(10.0, (1.0 - object$w_pp) * mu_pp_g + object$w_pp * mu_pp_x))

    mu_inn_g <- as.numeric(suppressWarnings(stats::predict(object$f_inn, newdata = te)))
    mu_inn_x <- avg_xgb(object$xgb_inn, dte)
    mu_inn   <- pmin(280.0, pmax(40.0, (1.0 - object$w_inn) * mu_inn_g + object$w_inn * mu_inn_x))

    sz_six <- vapply(seg_cal, function(sg) object$nb_sizes[[sg]] %||% object$pool_nb_size %||% 6.0, numeric(1L))
    sd_pp  <- vapply(seg_cal, function(sg) object$sd_pp_map[[sg]] %||% object$pool_sd_pp %||% 13.0, numeric(1L))
    sd_inn <- vapply(seg_cal, function(sg) object$sd_inn_map[[sg]] %||% object$pool_sd_inn %||% 36.0, numeric(1L))
  }

  list(
    mu_six = mu_six,
    sz_six = sz_six,
    mu_pp  = mu_pp,
    sd_pp  = sd_pp,
    mu_inn = mu_inn,
    sd_inn = sd_inn,
    seg4   = seg4,
    seg6   = seg6,
    is_club = as.numeric(te$is_club)
  )
}

# Internal: determine whether bat-first team is team1 (1L), team2 (2L), or unknown (0L)
.resolve_t20_bat_first_side <- function(df) {
  n <- nrow(df)
  out <- rep(0L, n)
  nm <- names(df)
  if (!all(c("team1", "team2") %in% nm)) return(out)

  t1 <- tolower(trimws(as.character(df$team1)))
  t2 <- tolower(trimws(as.character(df$team2)))

  if ("bat_first_team" %in% nm) {
    bf <- tolower(trimws(as.character(df$bat_first_team)))
    out[!is.na(bf) & nzchar(bf) & bf == t1] <- 1L
    out[!is.na(bf) & nzchar(bf) & bf == t2] <- 2L
  }

  if (all(c("toss_winner", "toss_decision") %in% nm)) {
    tw <- tolower(trimws(as.character(df$toss_winner)))
    td <- tolower(trimws(as.character(df$toss_decision)))
    unresolved <- out == 0L & !is.na(tw) & nzchar(tw) & !is.na(td) & nzchar(td)
    if (any(unresolved)) {
      is_bat <- grepl("bat", td, fixed = TRUE)
      is_fld <- grepl("field|bowl", td)
      t1_tw <- tw == t1
      t2_tw <- tw == t2
      out[unresolved & ((t1_tw & is_bat) | (t2_tw & is_fld))] <- 1L
      out[unresolved & ((t2_tw & is_bat) | (t1_tw & is_fld))] <- 2L
    }
  }
  out
}


#' Predict Cricket T20 Props v2 Distributions
#'
#' Generates calibrated Negative Binomial (`total_sixes_mu`,
#' `total_sixes_nb_size`) and Gaussian (`pp1_runs_mu`, `pp1_runs_sd`,
#' `inn1_runs_mu`, `inn1_runs_sd`) predictions from a fitted
#' `"cricket_t20_props_v2"` model.
#'
#' @param object A fitted `"cricket_t20_props_v2"` model from
#'   [fit_cricket_t20_props_v2()] or [load_cricket_t20_props_v2()].
#' @param newdata A `data.frame` or `data.table` of matches to score.
#' @param pre_toss Controls team-order symmetrization:
#'   - `FALSE` or `"never"` (default): evaluates `newdata` in its given
#'     `bat1`/`bwl1` orientation (exact locked-OOS parity mode).
#'   - `TRUE` or `"always"`: averages `team1`-bats-first and `team2`-bats-first
#'     orientations so `total_sixes_mu`, `pp1_runs_mu`, and `inn1_runs_mu` are
#'     strictly invariant under swapping `team1 <-> team2`.
#'   - `"auto"`: uses the known bat-first orientation on rows where
#'     `bat_first_team` or (`toss_winner`, `toss_decision`) identifies the
#'     batting-first side, and exact 50/50 pre-toss symmetry on all other rows.
#' @return A `data.table` with `match_id`, `seg4`, `total_sixes_mu`,
#'   `total_sixes_nb_size`, `pp1_runs_mu`, `pp1_runs_sd`, `inn1_runs_mu`,
#'   `inn1_runs_sd`, `pp1_runs_mu_t1_bat`, `pp1_runs_mu_t2_bat`,
#'   `inn1_runs_mu_t1_bat`, `inn1_runs_mu_t2_bat`, `bat_first_known`, and
#'   `model_version`.
#' @export
predict_cricket_t20_props_v2 <- function(object, newdata, pre_toss = "never") {
  if (!inherits(object, "cricket_t20_props_v2")) {
    stop("`object` must be of class 'cricket_t20_props_v2'.", call. = FALSE)
  }

  mode <- if (is.logical(pre_toss)) {
    if (isTRUE(pre_toss)) "always" else "never"
  } else {
    match.arg(as.character(pre_toss), c("never", "always", "auto"))
  }

  dt <- data.table::as.data.table(newdata)
  n <- nrow(dt)
  mid <- if ("match_id" %in% names(dt)) as.character(dt$match_id) else as.character(seq_len(n))

  if (n == 0L) {
    return(data.table::data.table(
      match_id            = character(0),
      seg4                = character(0),
      seg6                = character(0),
      total_sixes_mu      = numeric(0),
      total_sixes_nb_size = numeric(0),
      pp1_runs_mu         = numeric(0),
      pp1_runs_sd         = numeric(0),
      pp1_runs_line_sd    = numeric(0),
      inn1_runs_mu        = numeric(0),
      inn1_runs_sd        = numeric(0),
      inn1_runs_line_sd   = numeric(0),
      pp1_runs_mu_t1_bat  = numeric(0),
      pp1_runs_mu_t2_bat  = numeric(0),
      inn1_runs_mu_t1_bat = numeric(0),
      inn1_runs_mu_t2_bat = numeric(0),
      bat_first_known     = logical(0),
      model_version       = character(0)
    ))
  }

  kappa_cfg <- object$epistemic_kappa %||%
    if (!is.null(object$w5_inn1_intl)) .T20_PROPS_EPISTEMIC_KAPPA else .T20_PROPS_EPISTEMIC_KAPPA_W4
  k_inn_intl <- if (!is.null(object$epistemic_kappa_inn1_intl) &&
                    is.finite(as.numeric(object$epistemic_kappa_inn1_intl)) &&
                    as.numeric(object$epistemic_kappa_inn1_intl) > 0.0) {
    as.numeric(object$epistemic_kappa_inn1_intl)
  } else {
    kappa_cfg$inn1[["intl"]]
  }
  neutral_flag <- identical(mode, "always")
  mv <- object$model_version %||% if (!is.null(object$w5_inn1_intl)) T20_PROPS_V2_VERSION else T20_PROPS_V2_LEGACY_VERSION
  p1 <- .predict_t20_props_v2_single(object, dt, neutral_toss = neutral_flag)
  k_pp  <- ifelse(p1$is_club >= 0.5, kappa_cfg$pp1[["club"]],  kappa_cfg$pp1[["intl"]])
  k_inn <- ifelse(p1$is_club >= 0.5, kappa_cfg$inn1[["club"]], k_inn_intl)

  if (identical(mode, "never")) {
    return(data.table::data.table(
      match_id            = mid,
      seg4                = p1$seg4,
      seg6                = p1$seg6,
      total_sixes_mu      = p1$mu_six,
      total_sixes_nb_size = p1$sz_six,
      pp1_runs_mu         = p1$mu_pp,
      pp1_runs_sd         = p1$sd_pp,
      pp1_runs_line_sd    = p1$sd_pp / k_pp,
      inn1_runs_mu        = p1$mu_inn,
      inn1_runs_sd        = p1$sd_inn,
      inn1_runs_line_sd   = p1$sd_inn / k_inn,
      pp1_runs_mu_t1_bat  = p1$mu_pp,
      pp1_runs_mu_t2_bat  = rep(NA_real_, n),
      inn1_runs_mu_t1_bat = p1$mu_inn,
      inn1_runs_mu_t2_bat = rep(NA_real_, n),
      bat_first_known     = rep(TRUE, n),
      model_version       = rep(mv, n)
    ))
  }

  p2 <- .predict_t20_props_v2_single(object, swap_t20_props_orientation(dt), neutral_toss = neutral_flag)

  mu_six <- 0.5 * (p1$mu_six + p2$mu_six)
  sz_six <- sqrt(pmax(0.25, p1$sz_six * p2$sz_six))
  mu_pp  <- 0.5 * (p1$mu_pp  + p2$mu_pp)
  sd_pp  <- sqrt(0.5 * (p1$sd_pp^2 + p2$sd_pp^2) + 0.25 * (p1$mu_pp - p2$mu_pp)^2)
  mu_inn <- 0.5 * (p1$mu_inn + p2$mu_inn)
  sd_inn <- sqrt(0.5 * (p1$sd_inn^2 + p2$sd_inn^2) + 0.25 * (p1$mu_inn - p2$mu_inn)^2)
  bf_known <- rep(FALSE, n)

  if (identical(mode, "auto")) {
    bf_side <- .resolve_t20_bat_first_side(dt)
    idx1 <- which(bf_side == 1L)
    idx2 <- which(bf_side == 2L)
    if (length(idx1) > 0L) {
      mu_six[idx1]   <- p1$mu_six[idx1]
      sz_six[idx1]   <- p1$sz_six[idx1]
      mu_pp[idx1]    <- p1$mu_pp[idx1]
      sd_pp[idx1]    <- p1$sd_pp[idx1]
      mu_inn[idx1]   <- p1$mu_inn[idx1]
      sd_inn[idx1]   <- p1$sd_inn[idx1]
      bf_known[idx1] <- TRUE
    }
    if (length(idx2) > 0L) {
      mu_six[idx2]   <- p2$mu_six[idx2]
      sz_six[idx2]   <- p2$sz_six[idx2]
      mu_pp[idx2]    <- p2$mu_pp[idx2]
      sd_pp[idx2]    <- p2$sd_pp[idx2]
      mu_inn[idx2]   <- p2$mu_inn[idx2]
      sd_inn[idx2]   <- p2$sd_inn[idx2]
      bf_known[idx2] <- TRUE
    }
  }

  data.table::data.table(
    match_id            = mid,
    seg4                = p1$seg4,
    seg6                = p1$seg6,
    total_sixes_mu      = mu_six,
    total_sixes_nb_size = sz_six,
    pp1_runs_mu         = mu_pp,
    pp1_runs_sd         = sd_pp,
    pp1_runs_line_sd    = sd_pp / k_pp,
    inn1_runs_mu        = mu_inn,
    inn1_runs_sd        = sd_inn,
    inn1_runs_line_sd   = sd_inn / k_inn,
    pp1_runs_mu_t1_bat  = p1$mu_pp,
    pp1_runs_mu_t2_bat  = p2$mu_pp,
    inn1_runs_mu_t1_bat = p1$mu_inn,
    inn1_runs_mu_t2_bat = p2$mu_inn,
    bat_first_known     = bf_known,
    model_version       = rep(mv, n)
  )
}


#' Build Historical Training Frame and Live Lookups for Cricket T20 Props v2
#'
#' Extracts strictly-causal venue scoring/six profiles, team batting/bowling
#' profiles, Rolling-XI player six-rate/strike-rate/economy profiles, venue
#' altitude/air-density/dew physics, and team Elo from `bouncer.duckdb`,
#' returning both the historical training `data.table` and compact latest
#' lookup tables for production fixture scoring without DuckDB.
#'
#' @param conn Open read-only `DBI` connection to `bouncer.duckdb`.
#' @param max_date Maximum match date to include (default `Sys.Date()`).
#' @param min_train_year Earliest match year to keep in the training frame
#'   after warm-up (default `2015L`; `2014` serves purely as causal warm-up).
#' @param t20_features_path Optional path to `t20_prediction_features.rds` to
#'   attach exact historical Elo and venue skill features on training matches.
#' @return A list with `train_df` (`data.table` of clean historical matches) and
#'   `lookups` (compact latest venue, team, XI, Elo, and weather snapshots).
#' @export
build_t20_props_v2_data <- function(conn,
                                    max_date = Sys.Date(),
                                    min_train_year = 2015L,
                                    t20_features_path = NULL) {
  max_date_chr <- as.character(as.Date(max_date))

  raw <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    WITH del_agg AS (
      SELECT d.match_id,
             SUM(CASE WHEN d.innings IN (1, 2) AND d.is_six THEN 1 ELSE 0 END) AS total_sixes,
             SUM(CASE WHEN d.innings IN (1, 2) AND d.is_four THEN 1 ELSE 0 END) AS total_fours,
             SUM(CASE WHEN d.innings IN (1, 2) AND d.is_boundary THEN 1 ELSE 0 END) AS total_boundaries,
             SUM(CASE WHEN d.innings IN (1, 2) AND d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS total_legal_balls,
             SUM(CASE WHEN d.innings IN (1, 2) THEN d.runs_total ELSE 0 END) AS total_match_runs,
             SUM(CASE WHEN d.innings IN (1, 2) AND d.is_wicket THEN 1 ELSE 0 END) AS total_wkts,
             SUM(CASE WHEN d.innings = 1 AND d.over <= 5 THEN d.runs_total ELSE 0 END) AS pp1_runs,
             SUM(CASE WHEN d.innings = 1 AND d.over <= 5 AND d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS pp1_balls,
             SUM(CASE WHEN d.innings = 1 AND d.is_six THEN 1 ELSE 0 END) AS inn1_sixes,
             SUM(CASE WHEN d.innings = 1 THEN d.runs_total ELSE 0 END) AS inn1_runs,
             SUM(CASE WHEN d.innings = 1 AND d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS inn1_balls,
             SUM(CASE WHEN d.innings = 1 AND d.is_wicket THEN 1 ELSE 0 END) AS inn1_wkts,
             SUM(CASE WHEN d.innings = 2 AND d.is_six THEN 1 ELSE 0 END) AS inn2_sixes,
             SUM(CASE WHEN d.innings = 2 THEN d.runs_total ELSE 0 END) AS inn2_runs,
             SUM(CASE WHEN d.innings = 2 AND d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS inn2_balls,
             MAX(CASE WHEN d.innings = 1 THEN d.batting_team ELSE NULL END) AS inn1_bat_team,
             MAX(CASE WHEN d.innings = 1 THEN d.bowling_team ELSE NULL END) AS inn1_bowl_team
      FROM cricsheet.deliveries d
      INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
      WHERE LOWER(m.match_type) IN ('t20', 'it20')
        AND CAST(m.match_date AS DATE) >= DATE '2014-01-01'
        AND CAST(m.match_date AS DATE) <= DATE '%s'
      GROUP BY 1
    )
    SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date,
           LOWER(m.match_type) AS match_type, LOWER(m.gender) AS gender,
           LOWER(m.team_type) AS team_type, m.event_name, m.venue,
           m.team1, m.team2, m.toss_winner, LOWER(m.toss_decision) AS toss_decision,
           m.outcome_winner, m.outcome_type, m.outcome_method,
           COALESCE(f.start_time, cm.start_time) AS start_time,
           COALESCE(f.country, cm.country_name) AS ci_country,
           m.country AS cs_country,
           vc.latitude, vc.longitude,
           a.total_sixes, a.total_fours, a.total_boundaries, a.total_legal_balls,
           a.total_match_runs, a.total_wkts,
           a.pp1_runs, a.pp1_balls, a.inn1_sixes, a.inn1_runs, a.inn1_balls, a.inn1_wkts,
           a.inn2_sixes, a.inn2_runs, a.inn2_balls,
           a.inn1_bat_team, a.inn1_bowl_team
    FROM cricsheet.matches m
    INNER JOIN del_agg a ON m.match_id = a.match_id
    LEFT JOIN cricinfo.fixtures f ON CAST(m.match_id AS VARCHAR) = CAST(f.match_id AS VARCHAR)
    LEFT JOIN cricinfo.matches cm ON CAST(m.match_id AS VARCHAR) = CAST(cm.match_id AS VARCHAR)
    LEFT JOIN main.venue_coordinates vc ON m.venue = vc.venue
    WHERE LOWER(m.match_type) IN ('t20', 'it20')
      AND m.match_date IS NOT NULL
      AND CAST(m.match_date AS DATE) >= DATE '2014-01-01'
      AND CAST(m.match_date AS DATE) <= DATE '%s'
  ", max_date_chr, max_date_chr)))

  raw[, `:=`(
    match_date = as.Date(match_date),
    match_year = as.integer(format(as.Date(match_date), "%Y")),
    vk = normalise_cricket_venue_key(venue),
    is_club = as.numeric(team_type == "club"),
    is_female = as.numeric(gender == "female"),
    is_full_match = (is.na(outcome_method) | outcome_method == "" | !grepl("D/L|DLS|VJD", outcome_method, ignore.case = TRUE)) &
      pp1_balls >= 34L & (inn1_balls >= 114L | inn1_wkts >= 10L) & inn2_balls >= 30L &
      !is.na(inn1_bat_team) & !is.na(inn1_bowl_team)
  )]
  data.table::setorder(raw, match_date, match_id)

  # Weather daily lookup + venue-month climatology for upcoming fixtures
  vw <- data.table::as.data.table(DBI::dbGetQuery(conn, "
    SELECT venue, CAST(date AS DATE) AS d, temp_mean, temp_max, temp_min,
           humidity_mean, wind_max_kmh, cloud_cover, precip_total
    FROM main.venue_weather_daily
  "))
  vw[, vk := normalise_cricket_venue_key(venue)]
  vw_u <- vw[, .(
    temp_mean     = mean(temp_mean, na.rm = TRUE),
    temp_max      = mean(temp_max, na.rm = TRUE),
    temp_min      = mean(temp_min, na.rm = TRUE),
    humidity_mean = mean(humidity_mean, na.rm = TRUE),
    wind_max_kmh  = mean(wind_max_kmh, na.rm = TRUE),
    cloud_cover   = mean(cloud_cover, na.rm = TRUE),
    precip_total  = mean(precip_total, na.rm = TRUE)
  ), by = .(vk, d)]
  raw <- merge(raw, vw_u, by.x = c("vk", "match_date"), by.y = c("vk", "d"), all.x = TRUE)

  vw_u[, `:=`(
    match_month   = as.integer(format(as.Date(d), "%m")),
    diurnal_range = data.table::fifelse(is.finite(temp_max) & is.finite(temp_min), temp_max - temp_min, NA_real_)
  )]
  venue_weather_clim <- vw_u[!is.na(vk) & nzchar(vk), .(
    temp_mean     = stats::median(temp_mean, na.rm = TRUE),
    diurnal_range = stats::median(diurnal_range, na.rm = TRUE),
    precip_total  = stats::median(precip_total, na.rm = TRUE),
    humidity_mean = stats::median(humidity_mean, na.rm = TRUE),
    wind_max_kmh  = stats::median(wind_max_kmh, na.rm = TRUE),
    cloud_cover   = stats::median(cloud_cover, na.rm = TRUE)
  ), by = .(vk, match_month)]
  venue_weather_all <- vw_u[!is.na(vk) & nzchar(vk), .(
    temp_mean     = stats::median(temp_mean, na.rm = TRUE),
    diurnal_range = stats::median(diurnal_range, na.rm = TRUE),
    precip_total  = stats::median(precip_total, na.rm = TRUE),
    humidity_mean = stats::median(humidity_mean, na.rm = TRUE),
    wind_max_kmh  = stats::median(wind_max_kmh, na.rm = TRUE),
    cloud_cover   = stats::median(cloud_cover, na.rm = TRUE)
  ), by = vk]

  # Venue elevation & coordinates
  raw[, elevation_m := .t20_props_lookup_elev_m(venue)]
  if (requireNamespace("sportweather", quietly = TRUE)) {
    sw_fn <- tryCatch(getExportedValue("sportweather", "sw_lookup_venue"), error = function(e) NULL)
    if (is.function(sw_fn)) {
      miss_geo <- unique(raw$venue[(!is.finite(raw$latitude) | !is.finite(raw$longitude)) &
                                     !is.na(raw$venue) & nzchar(raw$venue)])
      if (length(miss_geo) > 0L) {
        lat_sw <- stats::setNames(rep(NA_real_, length(miss_geo)), miss_geo)
        lon_sw <- stats::setNames(rep(NA_real_, length(miss_geo)), miss_geo)
        for (vn in miss_geo) {
          hit <- tryCatch(sw_fn(vn, sport = "cricket"), error = function(e) NULL)
          if (!is.null(hit) && nrow(hit) > 0L) {
            if ("lat" %in% names(hit) && is.finite(hit$lat[1L])) lat_sw[[vn]] <- as.numeric(hit$lat[1L])
            if ("lon" %in% names(hit) && is.finite(hit$lon[1L])) lon_sw[[vn]] <- as.numeric(hit$lon[1L])
          }
        }
        raw[, `:=`(
          latitude  = data.table::fifelse(is.finite(latitude), latitude, unname(lat_sw[as.character(venue)])),
          longitude = data.table::fifelse(is.finite(longitude), longitude, unname(lon_sw[as.character(venue)]))
        )]
      }
    }
  }

  vcm <- get_venue_country_map()
  vcm_u <- data.table::data.table(vk = normalise_cricket_venue_key(names(vcm)), vcm_country = unlist(vcm, use.names = FALSE))
  vcm_u <- vcm_u[!is.na(vk) & nzchar(vk) & !is.na(vcm_country), .(vcm_country = vcm_country[1L]), by = vk]
  raw <- merge(raw, vcm_u, by = "vk", all.x = TRUE)
  raw[, country := tolower(trimws(data.table::fifelse(
    !is.na(ci_country) & nzchar(ci_country), ci_country,
    data.table::fifelse(!is.na(cs_country) & nzchar(cs_country), cs_country, vcm_country)
  )))]
  ctry_c_raw <- .t20_props_canon_team(raw$country)
  b1_c_raw   <- .t20_props_canon_team(raw$inn1_bat_team)
  w1_c_raw   <- .t20_props_canon_team(raw$inn1_bowl_team)
  raw[, bat1_is_home := data.table::fifelse(
    is_club < 0.5 & nzchar(ctry_c_raw) & ctry_c_raw == b1_c_raw & ctry_c_raw != w1_c_raw, 1.0,
    data.table::fifelse(is_club < 0.5 & nzchar(ctry_c_raw) & ctry_c_raw == w1_c_raw & ctry_c_raw != b1_c_raw, -1.0, 0.0)
  )]
  dew_countries <- c("india", "united arab emirates", "uae", "sri lanka", "bangladesh", "pakistan", "australia")
  raw[, `:=`(
    is_dew_belt = as.numeric(country %in% dew_countries),
    utc_hr = data.table::fifelse(
      !is.na(start_time) & nchar(start_time) >= 16L,
      suppressWarnings(as.numeric(substr(start_time, 12, 13)) + as.numeric(substr(start_time, 15, 16)) / 60.0),
      NA_real_
    )
  )]
  raw[, local_hr := data.table::fifelse(is.finite(utc_hr) & is.finite(longitude), (utc_hr + longitude / 15.0) %% 24.0, NA_real_)]
  raw[, `:=`(
    is_night_clean  = data.table::fifelse(is.finite(local_hr), as.numeric(local_hr >= 16.5 | local_hr < 4.0), 0.0),
    diurnal_range   = data.table::fifelse(is.finite(temp_max) & is.finite(temp_min), temp_max - temp_min, NA_real_),
    air_density_idx = exp(-data.table::fifelse(is.finite(elevation_m), pmax(0.0, elevation_m), 100.0) / 8500.0) *
      (288.15 / (273.15 + data.table::fifelse(is.finite(temp_mean), temp_mean, 24.0))),
    elevation_km    = data.table::fifelse(is.finite(elevation_m), pmax(0.0, elevation_m) / 1000.0, 0.1),
    dew_index       = data.table::fifelse(is.finite(humidity_mean), humidity_mean / 100.0, 0.65) *
      data.table::fifelse(is.finite(local_hr), as.numeric(local_hr >= 16.5 | local_hr < 4.0), 0.0)
  )]

  # Venue coordinates / geo snapshot for live fixtures
  vc_all <- data.table::as.data.table(DBI::dbGetQuery(conn, "
    SELECT venue, latitude, longitude FROM main.venue_coordinates
  "))
  vc_all[, vk := normalise_cricket_venue_key(venue)]
  vc_geo <- vc_all[!is.na(vk) & nzchar(vk), .(
    latitude  = mean(latitude, na.rm = TRUE),
    longitude = mean(longitude, na.rm = TRUE)
  ), by = vk]
  raw_geo <- raw[!is.na(vk) & nzchar(vk), .(
    elevation_m = stats::median(elevation_m, na.rm = TRUE),
    country     = stats::na.omit(country)[1L],
    night_rate  = mean(is_night_clean, na.rm = TRUE)
  ), by = vk]
  venue_geo <- merge(vc_geo, raw_geo, by = "vk", all = TRUE)

  # Gender priors on clean matches
  tr_prior <- raw[is_full_match == TRUE]
  g_priors <- tr_prior[, .(
    p_six = mean(total_sixes, na.rm = TRUE),
    p_pp  = mean(pp1_runs, na.rm = TRUE),
    p_i1  = mean(inn1_runs, na.rm = TRUE),
    p_6b  = sum(total_sixes, na.rm = TRUE) / pmax(1.0, sum(total_legal_balls, na.rm = TRUE)),
    p_4b  = sum(total_fours, na.rm = TRUE) / pmax(1.0, sum(total_legal_balls, na.rm = TRUE)),
    p_rpo = 6.0 * sum(total_match_runs, na.rm = TRUE) / pmax(1.0, sum(total_legal_balls, na.rm = TRUE)),
    p_wkb = sum(total_wkts, na.rm = TRUE) / pmax(1.0, sum(total_legal_balls, na.rm = TRUE))
  ), by = gender]

  # Strictly-causal (< match_date) Venue Scoring & Six Profiles
  v_src <- raw[is_full_match == TRUE, .(
    n_m   = .N,
    s_six = sum(total_sixes, na.rm = TRUE),
    s_pp  = sum(pp1_runs, na.rm = TRUE),
    s_i1  = sum(inn1_runs, na.rm = TRUE),
    s_f4  = sum(total_fours, na.rm = TRUE),
    s_bnd = sum(total_boundaries, na.rm = TRUE),
    s_lb  = sum(total_legal_balls, na.rm = TRUE),
    s_run = sum(total_match_runs, na.rm = TRUE),
    s_wkt = sum(total_wkts, na.rm = TRUE)
  ), by = .(vk, gender, match_date)]
  data.table::setorder(v_src, vk, gender, match_date)
  v_cols <- c("n_m", "s_six", "s_pp", "s_i1", "s_f4", "s_bnd", "s_lb", "s_run", "s_wkt")
  for (cc in v_cols) v_src[, (cc) := cumsum(as.numeric(get(cc))), by = .(vk, gender)]
  data.table::setkey(v_src, vk, gender, match_date)

  raw[, join_date := match_date - 1L]
  jv <- v_src[raw[, .(match_id, vk, gender, join_date)], roll = TRUE, on = .(vk, gender, match_date = join_date)]
  for (cc in v_cols) jv[is.na(get(cc)), (cc) := 0.0]
  jv <- merge(jv, g_priors, by = "gender", all.x = TRUE)
  jv[, `:=`(
    v_n_matches    = n_m,
    v_sixes_pg     = (s_six + 8.0 * p_six) / (n_m + 8.0),
    v_pp1_runs_pg  = (s_pp  + 8.0 * p_pp)  / (n_m + 8.0),
    v_inn1_runs_pg = (s_i1  + 8.0 * p_i1)  / (n_m + 8.0),
    v_six_rate     = (s_six + 1200.0 * p_6b) / (s_lb + 1200.0),
    v_four_rate    = (s_f4  + 1200.0 * p_4b) / (s_lb + 1200.0),
    v_rpo          = (6.0 * s_run + 1200.0 * p_rpo) / (s_lb + 1200.0),
    v_wkt_rate     = (s_wkt + 1200.0 * p_wkb) / (s_lb + 1200.0)
  )]
  raw <- merge(raw, jv[, .(match_id, v_n_matches, v_sixes_pg, v_pp1_runs_pg, v_inn1_runs_pg,
                           v_six_rate, v_four_rate, v_rpo, v_wkt_rate)], by = "match_id", all.x = TRUE)

  # Latest venue profiles snapshot (as of max_date)
  v_latest <- v_src[, .SD[.N], by = .(vk, gender)]
  v_latest <- merge(v_latest, g_priors, by = "gender", all.x = TRUE)
  v_latest[, `:=`(
    v_n_matches    = n_m,
    v_sixes_pg     = (s_six + 8.0 * p_six) / (n_m + 8.0),
    v_pp1_runs_pg  = (s_pp  + 8.0 * p_pp)  / (n_m + 8.0),
    v_inn1_runs_pg = (s_i1  + 8.0 * p_i1)  / (n_m + 8.0),
    v_six_rate     = (s_six + 1200.0 * p_6b) / (s_lb + 1200.0),
    v_four_rate    = (s_f4  + 1200.0 * p_4b) / (s_lb + 1200.0),
    v_rpo          = (6.0 * s_run + 1200.0 * p_rpo) / (s_lb + 1200.0),
    v_wkt_rate     = (s_wkt + 1200.0 * p_wkb) / (s_lb + 1200.0)
  )]
  venue_profiles_latest <- v_latest[, .(
    vk, gender, v_n_matches, v_sixes_pg, v_pp1_runs_pg, v_inn1_runs_pg,
    v_six_rate, v_four_rate, v_rpo, v_wkt_rate
  )]

  # Strictly-causal Team Batting & Bowling Profiles
  tm_bat <- rbind(
    raw[is_full_match == TRUE, .(team = inn1_bat_team, gender, match_date,
                                 six_for = as.numeric(inn1_sixes), runs_for = as.numeric(inn1_runs),
                                 balls_for = as.numeric(inn1_balls), pp_for = as.numeric(pp1_runs), n_pp = 1.0)],
    raw[is_full_match == TRUE, .(team = inn1_bowl_team, gender, match_date,
                                 six_for = as.numeric(inn2_sixes), runs_for = as.numeric(inn2_runs),
                                 balls_for = as.numeric(inn2_balls), pp_for = 0.0, n_pp = 0.0)]
  )
  tm_bat_d <- tm_bat[, .(
    n_b = .N, s_six = sum(six_for), s_run = sum(runs_for), s_bal = sum(balls_for),
    s_pp = sum(pp_for), n_pp = sum(n_pp)
  ), by = .(team, gender, match_date)]
  data.table::setorder(tm_bat_d, team, gender, match_date)
  for (cc in c("n_b", "s_six", "s_run", "s_bal", "s_pp", "n_pp")) {
    tm_bat_d[, (cc) := cumsum(as.numeric(get(cc))), by = .(team, gender)]
  }
  data.table::setkey(tm_bat_d, team, gender, match_date)

  tm_bwl <- rbind(
    raw[is_full_match == TRUE, .(team = inn1_bowl_team, gender, match_date,
                                 six_ag = as.numeric(inn1_sixes), runs_ag = as.numeric(inn1_runs),
                                 balls_ag = as.numeric(inn1_balls), pp_ag = as.numeric(pp1_runs), n_pp = 1.0)],
    raw[is_full_match == TRUE, .(team = inn1_bat_team, gender, match_date,
                                 six_ag = as.numeric(inn2_sixes), runs_ag = as.numeric(inn2_runs),
                                 balls_ag = as.numeric(inn2_balls), pp_ag = 0.0, n_pp = 0.0)]
  )
  tm_bwl_d <- tm_bwl[, .(
    n_w = .N, a_six = sum(six_ag), a_run = sum(runs_ag), a_bal = sum(balls_ag),
    a_pp = sum(pp_ag), n_pp = sum(n_pp)
  ), by = .(team, gender, match_date)]
  data.table::setorder(tm_bwl_d, team, gender, match_date)
  for (cc in c("n_w", "a_six", "a_run", "a_bal", "a_pp", "n_pp")) {
    tm_bwl_d[, (cc) := cumsum(as.numeric(get(cc))), by = .(team, gender)]
  }
  data.table::setkey(tm_bwl_d, team, gender, match_date)

  join_tm_bat <- function(col_team, pfx) {
    q <- raw[, .(match_id, team = get(col_team), gender, join_date)]
    j <- tm_bat_d[q, roll = TRUE, on = .(team, gender, match_date = join_date)]
    for (cc in c("n_b", "s_six", "s_run", "s_bal", "s_pp", "n_pp")) j[is.na(get(cc)), (cc) := 0.0]
    j <- merge(j, g_priors, by = "gender", all.x = TRUE)
    out <- j[, .(
      match_id,
      six_rate = (s_six + 800.0 * p_6b) / (s_bal + 800.0),
      rpo      = (6.0 * s_run + 800.0 * p_rpo) / (s_bal + 800.0),
      pp_avg   = (s_pp + 6.0 * p_pp) / (n_pp + 6.0),
      inn_avg  = (s_run / pmax(1.0, n_b) * n_b + 6.0 * p_i1) / (n_b + 6.0)
    )]
    data.table::setnames(out, c("six_rate", "rpo", "pp_avg", "inn_avg"),
                         paste0(pfx, c("_six_rate", "_rpo", "_pp_avg", "_inn_avg")))
    out
  }
  join_tm_bwl <- function(col_team, pfx) {
    q <- raw[, .(match_id, team = get(col_team), gender, join_date)]
    j <- tm_bwl_d[q, roll = TRUE, on = .(team, gender, match_date = join_date)]
    for (cc in c("n_w", "a_six", "a_run", "a_bal", "a_pp", "n_pp")) j[is.na(get(cc)), (cc) := 0.0]
    j <- merge(j, g_priors, by = "gender", all.x = TRUE)
    out <- j[, .(
      match_id,
      six_conc = (a_six + 800.0 * p_6b) / (a_bal + 800.0),
      rpo_conc = (6.0 * a_run + 800.0 * p_rpo) / (a_bal + 800.0),
      pp_conc  = (a_pp + 6.0 * p_pp) / (n_pp + 6.0),
      inn_conc = (a_run / pmax(1.0, n_w) * n_w + 6.0 * p_i1) / (n_w + 6.0)
    )]
    data.table::setnames(out, c("six_conc", "rpo_conc", "pp_conc", "inn_conc"),
                         paste0(pfx, c("_six_conc", "_rpo_conc", "_pp_conc", "_inn_conc")))
    out
  }

  raw <- merge(raw, join_tm_bat("inn1_bat_team", "bat1_tm"), by = "match_id", all.x = TRUE)
  raw <- merge(raw, join_tm_bwl("inn1_bowl_team", "bwl1_tm"), by = "match_id", all.x = TRUE)
  raw <- merge(raw, join_tm_bat("inn1_bowl_team", "bat2_tm"), by = "match_id", all.x = TRUE)
  raw <- merge(raw, join_tm_bwl("inn1_bat_team", "bwl2_tm"), by = "match_id", all.x = TRUE)

  # Latest team profiles snapshot (as of max_date)
  tb_latest <- tm_bat_d[, .SD[.N], by = .(team, gender)]
  tb_latest <- merge(tb_latest, g_priors, by = "gender", all.x = TRUE)
  team_bat_latest <- tb_latest[, .(
    team, gender,
    tm_six_rate = (s_six + 800.0 * p_6b) / (s_bal + 800.0),
    tm_rpo      = (6.0 * s_run + 800.0 * p_rpo) / (s_bal + 800.0),
    tm_pp_avg   = (s_pp + 6.0 * p_pp) / (n_pp + 6.0),
    tm_inn_avg  = (s_run / pmax(1.0, n_b) * n_b + 6.0 * p_i1) / (n_b + 6.0)
  )]

  tw_latest <- tm_bwl_d[, .SD[.N], by = .(team, gender)]
  tw_latest <- merge(tw_latest, g_priors, by = "gender", all.x = TRUE)
  team_bwl_latest <- tw_latest[, .(
    team, gender,
    tm_six_conc = (a_six + 800.0 * p_6b) / (a_bal + 800.0),
    tm_rpo_conc = (6.0 * a_run + 800.0 * p_rpo) / (a_bal + 800.0),
    tm_pp_conc  = (a_pp + 6.0 * p_pp) / (n_pp + 6.0),
    tm_inn_conc = (a_run / pmax(1.0, n_w) * n_w + 6.0 * p_i1) / (n_w + 6.0)
  )]

  # Strictly-Causal Rolling-XI Player Profiles
  sq_all <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT s.match_id, s.team, s.player_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
    FROM main.match_squads s INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
    WHERE LOWER(m.match_type) IN ('t20', 'it20')
      AND CAST(m.match_date AS DATE) >= DATE '2014-01-01'
      AND CAST(m.match_date AS DATE) <= DATE '%s'
  ", max_date_chr)))
  sq_all[, `:=`(match_date = as.Date(match_date), tm_key = paste(team, gender, sep = "__"))]
  sq_day <- unique(sq_all[, .(tm_key, match_date, match_id)])
  data.table::setorder(sq_day, tm_key, match_date, match_id)
  sq_day_last <- sq_day[, .(last_sq_mid = match_id[.N]), by = .(tm_key, match_date)]
  data.table::setkey(sq_day_last, tm_key, match_date)

  sched <- rbind(
    raw[is_full_match == TRUE, .(match_id, join_date, team = inn1_bat_team, gender, tm_key = paste(inn1_bat_team, gender, sep = "__"))],
    raw[is_full_match == TRUE, .(match_id, join_date, team = inn1_bowl_team, gender, tm_key = paste(inn1_bowl_team, gender, sep = "__"))]
  )
  j_sq <- sq_day_last[sched[, .(match_id, tm_key, join_date)], roll = TRUE, on = .(tm_key, match_date = join_date)]
  sched[, prev_sq_mid := j_sq$last_sq_mid]
  sq_by_mid <- unique(sq_all[, .(prev_sq_mid = match_id, tm_key, player_id)])
  sq_roll <- merge(sched[!is.na(prev_sq_mid)], sq_by_mid, by = c("prev_sq_mid", "tm_key"), allow.cartesian = TRUE)

  p_bat <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT d.batter_id AS player_id, CAST(m.match_date AS DATE) AS match_date,
           SUM(CASE WHEN d.wides = 0 THEN 1 ELSE 0 END) AS bf,
           SUM(d.runs_batter) AS runs,
           SUM(CASE WHEN d.is_six THEN 1 ELSE 0 END) AS sixes,
           SUM(CASE WHEN d.is_boundary THEN 1 ELSE 0 END) AS bnds,
           SUM(CASE WHEN d.over <= 5 AND d.wides = 0 THEN 1 ELSE 0 END) AS pp_bf,
           SUM(CASE WHEN d.over <= 5 THEN d.runs_batter ELSE 0 END) AS pp_runs
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(m.match_type) IN ('t20', 'it20') AND d.batter_id IS NOT NULL
      AND CAST(m.match_date AS DATE) <= DATE '%s'
    GROUP BY 1, 2
  ", max_date_chr)))
  p_bat[, match_date := as.Date(match_date)]
  data.table::setorder(p_bat, player_id, match_date)
  for (cc in c("bf", "runs", "sixes", "bnds", "pp_bf", "pp_runs")) {
    p_bat[, (cc) := cumsum(as.numeric(get(cc))), by = player_id]
  }
  p_bat[, `:=`(
    p_six_r = (sixes + 3.0) / (bf + 80.0),
    p_bnd_r = (bnds + 11.0) / (bf + 80.0),
    p_sr    = (runs + 96.0) / (bf + 80.0),
    p_pp_sr = (pp_runs + 60.0) / (pp_bf + 50.0)
  )]
  data.table::setkey(p_bat, player_id, match_date)

  p_bwl <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT d.bowler_id AS player_id, CAST(m.match_date AS DATE) AS match_date,
           SUM(CASE WHEN d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS bb,
           SUM(d.runs_total) AS runs_c,
           SUM(CASE WHEN d.is_six THEN 1 ELSE 0 END) AS six_c,
           SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wkt_t,
           SUM(CASE WHEN d.over <= 5 AND d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS pp_bb,
           SUM(CASE WHEN d.over <= 5 THEN d.runs_total ELSE 0 END) AS pp_rc
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(m.match_type) IN ('t20', 'it20') AND d.bowler_id IS NOT NULL
      AND CAST(m.match_date AS DATE) <= DATE '%s'
    GROUP BY 1, 2
  ", max_date_chr)))
  p_bwl[, match_date := as.Date(match_date)]
  data.table::setorder(p_bwl, player_id, match_date)
  for (cc in c("bb", "runs_c", "six_c", "wkt_t", "pp_bb", "pp_rc")) {
    p_bwl[, (cc) := cumsum(as.numeric(get(cc))), by = player_id]
  }
  p_bwl[, `:=`(
    w_six_c  = (six_c + 3.0) / (bb + 80.0),
    w_rpb    = (runs_c + 100.0) / (bb + 80.0),
    w_wkt_r  = (wkt_t + 3.5) / (bb + 80.0),
    w_pp_rpb = (pp_rc + 62.0) / (pp_bb + 50.0)
  )]
  data.table::setkey(p_bwl, player_id, match_date)

  jb <- p_bat[sq_roll[, .(match_id, team, player_id, join_date)], roll = TRUE, on = .(player_id, match_date = join_date)]
  jb_tm <- jb[, .(
    xi_six_r = if (any(is.finite(p_six_r))) mean(utils::head(sort(p_six_r[is.finite(p_six_r)], decreasing = TRUE), 6L)) else NA_real_,
    xi_bnd_r = if (any(is.finite(p_bnd_r))) mean(utils::head(sort(p_bnd_r[is.finite(p_bnd_r)], decreasing = TRUE), 6L)) else NA_real_,
    xi_sr    = if (any(is.finite(p_sr)))    mean(utils::head(sort(p_sr[is.finite(p_sr)], decreasing = TRUE), 6L)) else NA_real_,
    xi_pp_sr = if (any(is.finite(p_pp_sr))) mean(utils::head(sort(p_pp_sr[is.finite(p_pp_sr)], decreasing = TRUE), 4L)) else NA_real_
  ), by = .(match_id, team)]

  jw <- p_bwl[sq_roll[, .(match_id, team, player_id, join_date)], roll = TRUE, on = .(player_id, match_date = join_date)]
  jw_tm <- jw[, .(
    xi_six_c  = if (any(is.finite(w_six_c)))  mean(utils::head(sort(w_six_c[is.finite(w_six_c)], decreasing = FALSE), 5L)) else NA_real_,
    xi_rpb_c  = if (any(is.finite(w_rpb)))    mean(utils::head(sort(w_rpb[is.finite(w_rpb)], decreasing = FALSE), 5L)) else NA_real_,
    xi_wkt_r  = if (any(is.finite(w_wkt_r)))  mean(utils::head(sort(w_wkt_r[is.finite(w_wkt_r)], decreasing = TRUE), 5L)) else NA_real_,
    xi_pp_rpb = if (any(is.finite(w_pp_rpb))) mean(utils::head(sort(w_pp_rpb[is.finite(w_pp_rpb)], decreasing = FALSE), 4L)) else NA_real_
  ), by = .(match_id, team)]

  raw <- merge(raw, jb_tm, by.x = c("match_id", "inn1_bat_team"), by.y = c("match_id", "team"), all.x = TRUE)
  data.table::setnames(raw, c("xi_six_r", "xi_bnd_r", "xi_sr", "xi_pp_sr"), paste0("bat1_", c("xi_six_r", "xi_bnd_r", "xi_sr", "xi_pp_sr")))
  raw <- merge(raw, jw_tm, by.x = c("match_id", "inn1_bowl_team"), by.y = c("match_id", "team"), all.x = TRUE)
  data.table::setnames(raw, c("xi_six_c", "xi_rpb_c", "xi_wkt_r", "xi_pp_rpb"), paste0("bwl1_", c("xi_six_c", "xi_rpb_c", "xi_wkt_r", "xi_pp_rpb")))
  raw <- merge(raw, jb_tm[, .(match_id, team, bat2_xi_six_r = xi_six_r, bat2_xi_bnd_r = xi_bnd_r, bat2_xi_sr = xi_sr, bat2_xi_pp_sr = xi_pp_sr)],
               by.x = c("match_id", "inn1_bowl_team"), by.y = c("match_id", "team"), all.x = TRUE)
  raw <- merge(raw, jw_tm[, .(match_id, team, bwl2_xi_six_c = xi_six_c, bwl2_xi_rpb_c = xi_rpb_c, bwl2_xi_wkt_r = xi_wkt_r, bwl2_xi_pp_rpb = xi_pp_rpb)],
               by.x = c("match_id", "inn1_bat_team"), by.y = c("match_id", "team"), all.x = TRUE)

  # Latest Rolling-XI per (team, gender) snapshot for upcoming fixtures
  sq_latest_mid <- sq_day_last[, .SD[.N], by = tm_key]
  sq_latest_players <- merge(
    sq_latest_mid[, .(prev_sq_mid = last_sq_mid, tm_key)],
    sq_by_mid,
    by = c("prev_sq_mid", "tm_key"),
    allow.cartesian = TRUE
  )
  sq_meta <- unique(sq_all[, .(tm_key, team, gender)])
  sq_latest_players <- merge(sq_latest_players, sq_meta, by = "tm_key", all.x = TRUE)
  p_bat_last <- p_bat[, .SD[.N], by = player_id][, .(player_id, p_six_r, p_bnd_r, p_sr, p_pp_sr)]
  p_bwl_last <- p_bwl[, .SD[.N], by = player_id][, .(player_id, w_six_c, w_rpb, w_wkt_r, w_pp_rpb)]

  jb_l <- merge(sq_latest_players, p_bat_last, by = "player_id", all.x = TRUE)
  team_xi_bat_latest <- jb_l[, .(
    xi_six_r = if (any(is.finite(p_six_r))) mean(utils::head(sort(p_six_r[is.finite(p_six_r)], decreasing = TRUE), 6L)) else NA_real_,
    xi_bnd_r = if (any(is.finite(p_bnd_r))) mean(utils::head(sort(p_bnd_r[is.finite(p_bnd_r)], decreasing = TRUE), 6L)) else NA_real_,
    xi_sr    = if (any(is.finite(p_sr)))    mean(utils::head(sort(p_sr[is.finite(p_sr)], decreasing = TRUE), 6L)) else NA_real_,
    xi_pp_sr = if (any(is.finite(p_pp_sr))) mean(utils::head(sort(p_pp_sr[is.finite(p_pp_sr)], decreasing = TRUE), 4L)) else NA_real_
  ), by = .(team, gender)]

  jw_l <- merge(sq_latest_players, p_bwl_last, by = "player_id", all.x = TRUE)
  team_xi_bwl_latest <- jw_l[, .(
    xi_six_c  = if (any(is.finite(w_six_c)))  mean(utils::head(sort(w_six_c[is.finite(w_six_c)], decreasing = FALSE), 5L)) else NA_real_,
    xi_rpb_c  = if (any(is.finite(w_rpb)))    mean(utils::head(sort(w_rpb[is.finite(w_rpb)], decreasing = FALSE), 5L)) else NA_real_,
    xi_wkt_r  = if (any(is.finite(w_wkt_r)))  mean(utils::head(sort(w_wkt_r[is.finite(w_wkt_r)], decreasing = TRUE), 5L)) else NA_real_,
    xi_pp_rpb = if (any(is.finite(w_pp_rpb))) mean(utils::head(sort(w_pp_rpb[is.finite(w_pp_rpb)], decreasing = FALSE), 4L)) else NA_real_
  ), by = .(team, gender)]

  # Venue skill latest from main.t20_venue_skill
  vs_latest <- tryCatch({
    vs <- data.table::as.data.table(DBI::dbGetQuery(conn, "
      SELECT venue, venue_run_rate AS venue_run_rate_skill,
             venue_wicket_rate AS venue_wicket_rate_skill,
             venue_boundary_rate, venue_dot_rate, match_date
      FROM main.t20_venue_skill
      QUALIFY ROW_NUMBER() OVER (PARTITION BY venue ORDER BY match_date DESC, delivery_id DESC) = 1
    "))
    vs[, vk := normalise_cricket_venue_key(venue)]
    vs[!is.na(vk) & nzchar(vk), .(
      venue_run_rate_skill    = mean(venue_run_rate_skill, na.rm = TRUE),
      venue_wicket_rate_skill = mean(venue_wicket_rate_skill, na.rm = TRUE),
      venue_boundary_rate     = mean(venue_boundary_rate, na.rm = TRUE),
      venue_dot_rate          = mean(venue_dot_rate, na.rm = TRUE)
    ), by = vk]
  }, error = function(e) data.table::data.table(vk = character(0)))

  # Team Elo latest from main.team_elo
  elo_latest <- tryCatch({
    el <- data.table::as.data.table(DBI::dbGetQuery(conn, "
      SELECT team_id, LOWER(gender) AS gender, LOWER(team_type) AS team_type, elo_after
      FROM main.team_elo
      WHERE LOWER(format) = 't20'
      QUALIFY ROW_NUMBER() OVER (PARTITION BY team_id ORDER BY match_date DESC, match_id DESC) = 1
    "))
    el
  }, error = function(e) data.table::data.table(team_id = character(0)))

  # Attach historical Elo & venue skill onto training frame
  if (!is.null(t20_features_path) && file.exists(t20_features_path)) {
    t20_rds <- readRDS(t20_features_path)
    e_dt <- unique(data.table::rbindlist(
      list(data.table::as.data.table(t20_rds$train), data.table::as.data.table(t20_rds$test)),
      use.names = TRUE, fill = TRUE
    ), by = "match_id")
    e_dt <- e_dt[, .(match_id = as.character(match_id), team1_e = team1, team1_elo_result, team2_elo_result,
                     venue_run_rate_skill, venue_wicket_rate_skill, venue_boundary_rate, venue_dot_rate)]
    raw[, match_id := as.character(match_id)]
    raw <- merge(raw, e_dt, by = "match_id", all.x = TRUE)
    raw[, `:=`(
      bat1_elo = data.table::fifelse(inn1_bat_team == team1_e, team1_elo_result, team2_elo_result),
      bwl1_elo = data.table::fifelse(inn1_bat_team == team1_e, team2_elo_result, team1_elo_result)
    )]
  } else {
    # Fallback directly from DuckDB team_elo + venue skill when RDS is absent
    el_m <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT CAST(match_id AS VARCHAR) AS match_id, team_id, elo_before
      FROM main.team_elo
      WHERE LOWER(format) = 't20'
        AND CAST(match_date AS DATE) >= DATE '2014-01-01'
        AND CAST(match_date AS DATE) <= DATE '%s'
    ", max_date_chr)))
    raw[, match_id := as.character(match_id)]
    raw[, bat1_tid := make_team_id_vec(inn1_bat_team, gender, "t20", team_type)]
    raw[, bwl1_tid := make_team_id_vec(inn1_bowl_team, gender, "t20", team_type)]
    el_u <- unique(el_m, by = c("match_id", "team_id"))
    raw <- merge(raw, el_u[, .(match_id, bat1_tid = team_id, bat1_elo = elo_before)], by = c("match_id", "bat1_tid"), all.x = TRUE)
    raw <- merge(raw, el_u[, .(match_id, bwl1_tid = team_id, bwl1_elo = elo_before)], by = c("match_id", "bwl1_tid"), all.x = TRUE)
    raw <- merge(raw, vs_latest, by = "vk", all.x = TRUE)
  }

  # Wave 4 B3: Zero-NA causal tier-anchored Elo (replaces NA DB Elo rows!)
  raw <- .t20_props_attach_fm_seg6(raw)
  clean_elo_res <- .t20_props_compute_causal_elo(raw)
  raw[, `:=`(
    bat1_elo = ifelse(is.finite(bat1_elo), bat1_elo, clean_elo_res$bat1_elo),
    bwl1_elo = ifelse(is.finite(bwl1_elo), bwl1_elo, clean_elo_res$bwl1_elo)
  )]

  raw[, `:=`(
    elo_bat1_diff   = bat1_elo - bwl1_elo,
    elo_abs_gap     = abs(bat1_elo - bwl1_elo),
    elo_match_qual  = 0.5 * (bat1_elo + bwl1_elo) - 1500.0,
    both_tm_six_sum = bat1_tm_six_rate + bat2_tm_six_rate + bwl1_tm_six_conc + bwl2_tm_six_conc,
    both_xi_six_sum = bat1_xi_six_r + bat2_xi_six_r + bwl1_xi_six_c + bwl2_xi_six_c
  )]

  # Wave 5: Strictly causal (< match_date) Confirmed-XI pr2 bridge (graceful NA/0 fallback)
  pr2_res <- .t20_props_build_pr2_causal(conn = conn, raw_dt = raw, sq_all = sq_all)
  if (nrow(pr2_res$match_pr2) > 0L) {
    raw[, match_id := as.character(match_id)]
    raw <- merge(raw, pr2_res$match_pr2, by = "match_id", all.x = TRUE)
  }

  # Strictly causal (< match_date) gender-split 365d venue par, 180d seg6 par & cross-gender pitch speed
  vg365_raw <- .t20_props_build_vg365_causal(raw[is_full_match == TRUE])
  full_idx <- which(raw$is_full_match == TRUE)
  raw[, `:=`(
    seg6_par_inn = NA_real_, seg6_par_pp = NA_real_,
    vg_inn_365 = NA_real_, vg_pp_365 = NA_real_, vg_n_365 = 0.0,
    v_xg_inn_180 = NA_real_, v_xg_inn_365 = NA_real_, v_xg_pp_180 = NA_real_,
    v_xg_n_180 = 0.0, v_xg_jres_180 = 0.0
  )]
  raw[full_idx, `:=`(
    seg6_par_inn  = vg365_raw$seg6_par_inn,
    seg6_par_pp   = vg365_raw$seg6_par_pp,
    vg_inn_365    = vg365_raw$vg_inn_365,
    vg_pp_365     = vg365_raw$vg_pp_365,
    vg_n_365      = vg365_raw$vg_n_365,
    v_xg_inn_180  = vg365_raw$v_xg_inn_180,
    v_xg_inn_365  = vg365_raw$v_xg_inn_365,
    v_xg_pp_180   = vg365_raw$v_xg_pp_180,
    v_xg_n_180    = vg365_raw$v_xg_n_180,
    v_xg_jres_180 = vg365_raw$v_xg_jres_180
  )]

  # Strictly causal (< match_date) 45-day within-tournament EB par (using full warm-up history)
  ev45_raw <- .t20_props_build_ev45_causal(raw[is_full_match == TRUE], hl = 45.0, prior_n = 12.0, seg_hl = 180.0)
  raw[, `:=`(ev45_six = 0.0, ev45_pp = 0.0, ev45_inn = 0.0)]
  raw[full_idx, `:=`(
    ev45_six = ev45_raw$ev45_six,
    ev45_pp  = ev45_raw$ev45_pp,
    ev45_inn = ev45_raw$ev45_inn
  )]

  train_df <- raw[is_full_match == TRUE & match_year >= as.integer(min_train_year)]
  drop_aux <- c(
    "total_fours", "total_boundaries", "total_legal_balls", "total_match_runs", "total_wkts",
    "pp1_balls", "inn1_sixes", "inn1_balls", "inn1_wkts", "inn2_sixes", "inn2_runs", "inn2_balls",
    "is_full_match", "join_date", "team1_e", "team1_elo_result", "team2_elo_result",
    "bat1_tid", "bwl1_tid", "ci_country", "cs_country", "vcm_country", "utc_hr", "local_hr",
    "start_time", "outcome_winner", "outcome_type", "outcome_method"
  )
  train_df[, (intersect(drop_aux, names(train_df))) := NULL]
  data.table::setorder(train_df, match_date, match_id)

  # Known team -> team_type lookup for live fixture classification
  tm_types <- unique(rbind(
    raw[!is.na(team1) & !is.na(team_type), .(team = team1, gender, team_type)],
    raw[!is.na(team2) & !is.na(team_type), .(team = team2, gender, team_type)]
  ))
  tm_types <- tm_types[, .(team_type = names(sort(table(team_type), decreasing = TRUE))[1L]), by = .(team, gender)]

  lookups <- list(
    as_of_date            = max_date_chr,
    g_priors              = g_priors,
    venue_profiles_latest = venue_profiles_latest,
    venue_skills_latest   = vs_latest,
    venue_geo             = venue_geo,
    venue_weather_clim    = venue_weather_clim,
    venue_weather_all     = venue_weather_all,
    team_bat_latest       = team_bat_latest,
    team_bwl_latest       = team_bwl_latest,
    team_xi_bat_latest    = team_xi_bat_latest,
    team_xi_bwl_latest    = team_xi_bwl_latest,
    team_pr2_latest       = pr2_res$team_pr2_latest,
    team_elo_latest       = elo_latest,
    clean_elo_latest      = clean_elo_res$state,
    team_types            = tm_types,
    ev45_event_latest     = ev45_raw$event_latest,
    ev45_seg_latest       = ev45_raw$seg_latest,
    vg365_venue_latest    = vg365_raw$vg_latest,
    vg365_seg6_latest     = vg365_raw$seg6_latest,
    vg365_xg_latest       = vg365_raw$xg_latest
  )

  list(train_df = train_df, lookups = lookups)
}


#' Score Upcoming T20 Fixtures with Cricket T20 Props v2
#'
#' Builds pre-match venue physics, team scoring/conceding profiles, Rolling-XI
#' six-rate/strike-rate/economy profiles, and Elo features for upcoming T20
#' fixtures using embedded model lookups (plus optional `feats` from
#' [build_fixture_features()]), and produces calibrated Total Match Sixes,
#' Powerplay O1-6 Runs, and First-Innings Total Runs predictions.
#'
#' @param fixtures A `data.frame` or `data.table` of upcoming T20 fixtures with
#'   `match_id`, `match_date` (or `start_date`), `team1`, `team2`, `gender`,
#'   `venue`, and `event_name` (or `series_name`). Optional columns: `team_type`,
#'   `start_time`, `country`, `toss_winner`, `toss_decision`, `bat_first_team`.
#' @param model A fitted `"cricket_t20_props_v2"` object from
#'   [fit_cricket_t20_props_v2()] or [load_cricket_t20_props_v2()].
#' @param lookups Optional lookup bundle from [build_t20_props_v2_data()]; if
#'   `NULL`, uses `model$lookups`.
#' @param feats Optional pre-match features `data.frame` from
#'   [build_fixture_features()] (provides live `team1_elo_result`,
#'   `team2_elo_result`, `venue_*_skill`, and `team_type_resolved`).
#' @param pre_toss Passed to [predict_cricket_t20_props_v2()] (default `"auto"`).
#' @return A `data.table` matching the production `cricket/t20_props_predictions.parquet`
#'   schema.
#' @export
score_t20_props_v2_fixtures <- function(fixtures,
                                        model,
                                        lookups = NULL,
                                        feats = NULL,
                                        pre_toss = "auto") {
  if (!inherits(model, "cricket_t20_props_v2")) {
    stop("`model` must be of class 'cricket_t20_props_v2'.", call. = FALSE)
  }
  lk <- lookups %||% model$lookups
  fx <- data.table::copy(data.table::as.data.table(fixtures))
  n <- nrow(fx)

  if (n == 0L) {
    return(data.table::data.table(
      match_id            = character(0),
      match_date          = as.Date(character(0)),
      team1               = character(0),
      team2               = character(0),
      venue               = character(0),
      event_name          = character(0),
      seg4                = character(0),
      seg6                = character(0),
      total_sixes_mu      = numeric(0),
      total_sixes_nb_size = numeric(0),
      pp1_runs_mu         = numeric(0),
      pp1_runs_sd         = numeric(0),
      pp1_runs_line_sd    = numeric(0),
      inn1_runs_mu        = numeric(0),
      inn1_runs_sd        = numeric(0),
      inn1_runs_line_sd   = numeric(0),
      pp1_runs_mu_t1_bat  = numeric(0),
      pp1_runs_mu_t2_bat  = numeric(0),
      inn1_runs_mu_t1_bat = numeric(0),
      inn1_runs_mu_t2_bat = numeric(0),
      bat_first_known     = logical(0),
      model_version       = character(0),
      generated_utc       = character(0)
    ))
  }

  col_chr <- function(nm, def = NA_character_) {
    if (nm %in% names(fx)) as.character(fx[[nm]]) else rep(def, n)
  }

  match_id_v <- col_chr("match_id", as.character(seq_len(n)))
  raw_date <- if ("match_date" %in% names(fx)) fx$match_date else if ("start_date" %in% names(fx)) fx$start_date else rep(as.character(Sys.Date()), n)
  match_date_v <- as.Date(substr(as.character(raw_date), 1L, 10L))
  team1_disp <- col_chr("team1", "")
  team2_disp <- col_chr("team2", "")
  venue_v <- col_chr("venue", NA_character_)
  event_v <- if ("event_name" %in% names(fx)) as.character(fx$event_name) else col_chr("series_name", NA_character_)
  gender_v <- tolower(trimws(col_chr("gender", "male")))
  gender_v[!gender_v %in% c("male", "female")] <- ifelse(
    grepl("\\bwomen\\b|\\bwbbi\\b|\\bwbbl\\b|\\bwpl\\b", paste(team1_disp, team2_disp, event_v), ignore.case = TRUE),
    "female", "male"
  )

  # Cricsheet strips trailing " Women" for female team history lookups
  t1_lk <- ifelse(gender_v == "female", sub("\\s+Women$", "", team1_disp, ignore.case = TRUE), team1_disp)
  t2_lk <- ifelse(gender_v == "female", sub("\\s+Women$", "", team2_disp, ignore.case = TRUE), team2_disp)

  # Resolve club vs international cleanly
  tt_v <- tolower(trimws(col_chr("team_type", NA_character_)))
  if (!is.null(feats) && nrow(feats) == n && "team_type_resolved" %in% names(feats)) {
    f_tt <- tolower(trimws(as.character(feats$team_type_resolved)))
    tt_v[is.na(tt_v) | !nzchar(tt_v)] <- f_tt[is.na(tt_v) | !nzchar(tt_v)]
  }
  if (!is.null(lk) && !is.null(lk$team_types) && nrow(lk$team_types) > 0L) {
    tt_map <- stats::setNames(lk$team_types$team_type, paste(lk$team_types$team, lk$team_types$gender, sep = "__"))
    k1_tt <- unname(tt_map[paste(t1_lk, gender_v, sep = "__")])
    k2_tt <- unname(tt_map[paste(t2_lk, gender_v, sep = "__")])
    inferred <- ifelse(!is.na(k1_tt), k1_tt, k2_tt)
    miss_tt <- is.na(tt_v) | !nzchar(tt_v)
    tt_v[miss_tt] <- inferred[miss_tt]
  }
  miss_tt <- is.na(tt_v) | !nzchar(tt_v)
  if (any(miss_tt)) {
    club_pat <- "big bash|bbl|wbbl|ilt20|international league t20|ipl|wpl|psl|cpl|sa20|bpl|lpl|blast|super smash|hundred|mlc|premier league|t20 league"
    tt_v[miss_tt] <- ifelse(grepl(club_pat, paste(event_v[miss_tt], team1_disp[miss_tt], team2_disp[miss_tt]), ignore.case = TRUE),
                            "club", "international")
  }

  vk_v <- normalise_cricket_venue_key(venue_v)
  m_mo <- as.integer(format(match_date_v, "%m"))
  start_time_v <- col_chr("start_time", NA_character_)
  country_v <- tolower(trimws(col_chr("country", NA_character_)))

  # Build feature table
  fdt <- data.table::data.table(
    .row_id    = seq_len(n),
    match_id   = match_id_v,
    match_date = match_date_v,
    team1      = t1_lk,
    team2     = t2_lk,
    gender    = gender_v,
    vk        = vk_v,
    match_month = m_mo,
    is_female = as.numeric(gender_v == "female"),
    is_club   = as.numeric(tt_v == "club"),
    toss_winner   = ifelse(gender_v == "female", sub("\\s+Women$", "", col_chr("toss_winner", NA_character_), ignore.case = TRUE), col_chr("toss_winner", NA_character_)),
    toss_decision = col_chr("toss_decision", NA_character_),
    bat_first_team = ifelse(gender_v == "female", sub("\\s+Women$", "", col_chr("bat_first_team", NA_character_), ignore.case = TRUE), col_chr("bat_first_team", NA_character_))
  )

  # Venue physics: elevation, geo, country, dew, climatology
  elev_m <- .t20_props_lookup_elev_m(venue_v)
  lat_v <- rep(NA_real_, n)
  lon_v <- rep(NA_real_, n)
  night_rate_v <- rep(NA_real_, n)

  if (!is.null(lk) && !is.null(lk$venue_geo) && nrow(lk$venue_geo) > 0L) {
    vg <- lk$venue_geo
    idx_g <- match(vk_v, vg$vk)
    hit_g <- !is.na(idx_g)
    if (any(hit_g)) {
      elev_m[hit_g & !is.finite(elev_m)] <- vg$elevation_m[idx_g[hit_g & !is.finite(elev_m)]]
      lat_v[hit_g] <- vg$latitude[idx_g[hit_g]]
      lon_v[hit_g] <- vg$longitude[idx_g[hit_g]]
      night_rate_v[hit_g] <- vg$night_rate[idx_g[hit_g]]
      miss_c <- hit_g & (is.na(country_v) | !nzchar(country_v))
      country_v[miss_c] <- vg$country[idx_g[miss_c]]
    }
  }

  # Venue-country fallback from bouncer's map
  miss_c <- is.na(country_v) | !nzchar(country_v)
  if (any(miss_c)) {
    vcm <- get_venue_country_map()
    vcm_k <- normalise_cricket_venue_key(names(vcm))
    vcm_val <- tolower(trimws(unlist(vcm, use.names = FALSE)))
    idx_c <- match(vk_v[miss_c], vcm_k)
    country_v[miss_c][!is.na(idx_c)] <- vcm_val[idx_c[!is.na(idx_c)]]
  }

  # Weather climatology fallback
  temp_v <- rep(NA_real_, n)
  diur_v <- rep(NA_real_, n)
  prec_v <- rep(NA_real_, n)
  hum_v  <- rep(NA_real_, n)
  wind_v <- rep(NA_real_, n)
  cld_v  <- rep(NA_real_, n)
  if (!is.null(lk) && !is.null(lk$venue_weather_clim) && nrow(lk$venue_weather_clim) > 0L) {
    wc <- lk$venue_weather_clim
    k_fx <- paste(vk_v, m_mo, sep = "__")
    k_wc <- paste(wc$vk, wc$match_month, sep = "__")
    iw <- match(k_fx, k_wc)
    hw <- !is.na(iw)
    if (any(hw)) {
      temp_v[hw] <- wc$temp_mean[iw[hw]]
      if ("diurnal_range" %in% names(wc)) diur_v[hw] <- wc$diurnal_range[iw[hw]]
      if ("precip_total" %in% names(wc))  prec_v[hw] <- wc$precip_total[iw[hw]]
      hum_v[hw]  <- wc$humidity_mean[iw[hw]]
      wind_v[hw] <- wc$wind_max_kmh[iw[hw]]
      cld_v[hw]  <- wc$cloud_cover[iw[hw]]
    }
  }
  if (!is.null(lk) && !is.null(lk$venue_weather_all) && nrow(lk$venue_weather_all) > 0L) {
    wa <- lk$venue_weather_all
    ia <- match(vk_v, wa$vk)
    ha <- !is.na(ia)
    if (any(ha)) {
      temp_v[ha & !is.finite(temp_v)] <- wa$temp_mean[ia[ha & !is.finite(temp_v)]]
      if ("diurnal_range" %in% names(wa)) diur_v[ha & !is.finite(diur_v)] <- wa$diurnal_range[ia[ha & !is.finite(diur_v)]]
      if ("precip_total" %in% names(wa))  prec_v[ha & !is.finite(prec_v)] <- wa$precip_total[ia[ha & !is.finite(prec_v)]]
      hum_v[ha & !is.finite(hum_v)]   <- wa$humidity_mean[ia[ha & !is.finite(hum_v)]]
      wind_v[ha & !is.finite(wind_v)] <- wa$wind_max_kmh[ia[ha & !is.finite(wind_v)]]
      cld_v[ha & !is.finite(cld_v)]   <- wa$cloud_cover[ia[ha & !is.finite(cld_v)]]
    }
  }

  dew_countries <- c("india", "united arab emirates", "uae", "sri lanka", "bangladesh", "pakistan", "australia")
  utc_hr <- ifelse(
    !is.na(start_time_v) & nchar(start_time_v) >= 16L,
    suppressWarnings(as.numeric(substr(start_time_v, 12L, 13L)) + as.numeric(substr(start_time_v, 15L, 16L)) / 60.0),
    NA_real_
  )
  local_hr <- ifelse(is.finite(utc_hr) & is.finite(lon_v), (utc_hr + lon_v / 15.0) %% 24.0, NA_real_)
  is_night <- ifelse(
    is.finite(local_hr),
    as.numeric(local_hr >= 16.5 | local_hr < 4.0),
    ifelse(is.finite(night_rate_v), as.numeric(night_rate_v >= 0.5), 0.0)
  )

  ctry_fx <- .t20_props_canon_team(country_v)
  t1_c_fx <- .t20_props_canon_team(t1_lk)
  t2_c_fx <- .t20_props_canon_team(t2_lk)
  fdt[, `:=`(
    is_dew_belt     = as.numeric(country_v %in% dew_countries),
    bat1_is_home    = ifelse(
      tt_v != "club" & nzchar(ctry_fx) & ctry_fx == t1_c_fx & ctry_fx != t2_c_fx, 1.0,
      ifelse(tt_v != "club" & nzchar(ctry_fx) & ctry_fx == t2_c_fx & ctry_fx != t1_c_fx, -1.0, 0.0)
    ),
    is_night_clean  = is_night,
    temp_mean       = temp_v,
    diurnal_range   = diur_v,
    precip_total    = prec_v,
    humidity_mean   = hum_v,
    wind_max_kmh    = wind_v,
    cloud_cover     = cld_v,
    elevation_km    = ifelse(is.finite(elev_m), pmax(0.0, elev_m) / 1000.0, 0.1),
    air_density_idx = exp(-ifelse(is.finite(elev_m), pmax(0.0, elev_m), 100.0) / 8500.0) *
      (288.15 / (273.15 + ifelse(is.finite(temp_v), temp_v, 24.0))),
    dew_index       = ifelse(is.finite(hum_v), hum_v / 100.0, 0.65) * is_night
  )]

  # Attach gender priors for unseen venues/teams
  gp <- if (!is.null(lk) && !is.null(lk$g_priors)) lk$g_priors else NULL
  gp_val <- function(col_name, fallback) {
    if (is.null(gp) || !col_name %in% names(gp)) return(rep(fallback, n))
    idx <- match(gender_v, gp$gender)
    v <- gp[[col_name]][idx]
    ifelse(is.finite(v), v, fallback)
  }

  # Venue scoring/six profiles
  if (!is.null(lk) && !is.null(lk$venue_profiles_latest) && nrow(lk$venue_profiles_latest) > 0L) {
    vp <- lk$venue_profiles_latest
    iv <- match(paste(vk_v, gender_v, sep = "__"), paste(vp$vk, vp$gender, sep = "__"))
    fdt[, `:=`(
      v_n_matches    = ifelse(!is.na(iv), vp$v_n_matches[iv], 0.0),
      v_sixes_pg     = ifelse(!is.na(iv), vp$v_sixes_pg[iv], gp_val("p_six", 10.5)),
      v_pp1_runs_pg  = ifelse(!is.na(iv), vp$v_pp1_runs_pg[iv], gp_val("p_pp", 45.0)),
      v_inn1_runs_pg = ifelse(!is.na(iv), vp$v_inn1_runs_pg[iv], gp_val("p_i1", 156.0)),
      v_six_rate     = ifelse(!is.na(iv), vp$v_six_rate[iv], gp_val("p_6b", 0.044)),
      v_four_rate    = ifelse(!is.na(iv), vp$v_four_rate[iv], gp_val("p_4b", 0.105)),
      v_rpo          = ifelse(!is.na(iv), vp$v_rpo[iv], gp_val("p_rpo", 7.6)),
      v_wkt_rate     = ifelse(!is.na(iv), vp$v_wkt_rate[iv], gp_val("p_wkb", 0.055))
    )]
  }

  # Venue per-delivery skills (prefer live `feats` if supplied, else lookups)
  vs_cols <- c("venue_run_rate_skill", "venue_wicket_rate_skill", "venue_boundary_rate", "venue_dot_rate")
  for (cc in vs_cols) fdt[, (cc) := NA_real_]
  if (!is.null(feats) && nrow(feats) == n) {
    for (cc in vs_cols) {
      if (cc %in% names(feats)) fdt[, (cc) := as.numeric(feats[[cc]])]
    }
  }
  if (!is.null(lk) && !is.null(lk$venue_skills_latest) && nrow(lk$venue_skills_latest) > 0L) {
    vs <- lk$venue_skills_latest
    ivs <- match(vk_v, vs$vk)
    for (cc in vs_cols) {
      if (cc %in% names(vs)) {
        cur <- fdt[[cc]]
        fill_v <- ifelse(!is.na(ivs), as.numeric(vs[[cc]][ivs]), NA_real_)
        fdt[, (cc) := ifelse(is.finite(cur), cur, fill_v)]
      }
    }
  }

  # Team batting & bowling profiles (BOTH orientations populated for exact symmetry!)
  if (!is.null(lk) && !is.null(lk$team_bat_latest) && nrow(lk$team_bat_latest) > 0L) {
    tb <- lk$team_bat_latest
    k_tb <- paste(tb$team, tb$gender, sep = "__")
    i1 <- match(paste(t1_lk, gender_v, sep = "__"), k_tb)
    i2 <- match(paste(t2_lk, gender_v, sep = "__"), k_tb)
    fdt[, `:=`(
      bat1_tm_six_rate = ifelse(!is.na(i1), tb$tm_six_rate[i1], gp_val("p_6b", 0.044)),
      bat1_tm_rpo      = ifelse(!is.na(i1), tb$tm_rpo[i1], gp_val("p_rpo", 7.6)),
      bat1_tm_pp_avg   = ifelse(!is.na(i1), tb$tm_pp_avg[i1], gp_val("p_pp", 45.0)),
      bat1_tm_inn_avg  = ifelse(!is.na(i1), tb$tm_inn_avg[i1], gp_val("p_i1", 156.0)),
      bat2_tm_six_rate = ifelse(!is.na(i2), tb$tm_six_rate[i2], gp_val("p_6b", 0.044)),
      bat2_tm_rpo      = ifelse(!is.na(i2), tb$tm_rpo[i2], gp_val("p_rpo", 7.6)),
      bat2_tm_pp_avg   = ifelse(!is.na(i2), tb$tm_pp_avg[i2], gp_val("p_pp", 45.0)),
      bat2_tm_inn_avg  = ifelse(!is.na(i2), tb$tm_inn_avg[i2], gp_val("p_i1", 156.0))
    )]
  }
  if (!is.null(lk) && !is.null(lk$team_bwl_latest) && nrow(lk$team_bwl_latest) > 0L) {
    tw <- lk$team_bwl_latest
    k_tw <- paste(tw$team, tw$gender, sep = "__")
    # Orientation 1: team1 bats 1st -> team2 bowls 1st (bwl1 = team2, bwl2 = team1)
    i_bwl1 <- match(paste(t2_lk, gender_v, sep = "__"), k_tw)
    i_bwl2 <- match(paste(t1_lk, gender_v, sep = "__"), k_tw)
    fdt[, `:=`(
      bwl1_tm_six_conc = ifelse(!is.na(i_bwl1), tw$tm_six_conc[i_bwl1], gp_val("p_6b", 0.044)),
      bwl1_tm_rpo_conc = ifelse(!is.na(i_bwl1), tw$tm_rpo_conc[i_bwl1], gp_val("p_rpo", 7.6)),
      bwl1_tm_pp_conc  = ifelse(!is.na(i_bwl1), tw$tm_pp_conc[i_bwl1], gp_val("p_pp", 45.0)),
      bwl1_tm_inn_conc = ifelse(!is.na(i_bwl1), tw$tm_inn_conc[i_bwl1], gp_val("p_i1", 156.0)),
      bwl2_tm_six_conc = ifelse(!is.na(i_bwl2), tw$tm_six_conc[i_bwl2], gp_val("p_6b", 0.044)),
      bwl2_tm_rpo_conc = ifelse(!is.na(i_bwl2), tw$tm_rpo_conc[i_bwl2], gp_val("p_rpo", 7.6)),
      bwl2_tm_pp_conc  = ifelse(!is.na(i_bwl2), tw$tm_pp_conc[i_bwl2], gp_val("p_pp", 45.0)),
      bwl2_tm_inn_conc = ifelse(!is.na(i_bwl2), tw$tm_inn_conc[i_bwl2], gp_val("p_i1", 156.0))
    )]
  }

  # Symmetric defaults for missing XI values so swapping team1 <-> team2 stays exact even for unseen teams
  def_sym <- function(a, b, fallback = 0.0) {
    va <- model$defaults[[a]]
    vb <- model$defaults[[b]]
    if (is.null(va) && is.null(vb)) return(fallback)
    if (is.null(va)) return(vb)
    if (is.null(vb)) return(va)
    0.5 * (va + vb)
  }
  d_xi_six_r  <- def_sym("bat1_xi_six_r", "bat2_xi_six_r", 0.044)
  d_xi_bnd_r  <- model$defaults[["bat1_xi_bnd_r"]] %||% 0.145
  d_xi_sr     <- def_sym("bat1_xi_sr", "bat2_xi_sr", 1.24)
  d_xi_pp_sr  <- model$defaults[["bat1_xi_pp_sr"]] %||% 1.20
  d_xi_six_c  <- def_sym("bwl1_xi_six_c", "bwl2_xi_six_c", 0.044)
  d_xi_rpb_c  <- def_sym("bwl1_xi_rpb_c", "bwl2_xi_rpb_c", 1.24)
  d_xi_wkt_r  <- model$defaults[["bwl1_xi_wkt_r"]] %||% 0.055
  d_xi_pp_rpb <- model$defaults[["bwl1_xi_pp_rpb"]] %||% 1.22

  # Rolling-XI player profiles (BOTH orientations populated for exact symmetry!)
  if (!is.null(lk) && !is.null(lk$team_xi_bat_latest) && nrow(lk$team_xi_bat_latest) > 0L) {
    xb <- lk$team_xi_bat_latest
    k_xb <- paste(xb$team, xb$gender, sep = "__")
    i1 <- match(paste(t1_lk, gender_v, sep = "__"), k_xb)
    i2 <- match(paste(t2_lk, gender_v, sep = "__"), k_xb)
    fdt[, `:=`(
      bat1_xi_six_r = ifelse(!is.na(i1) & is.finite(xb$xi_six_r[i1]), xb$xi_six_r[i1], d_xi_six_r),
      bat1_xi_bnd_r = ifelse(!is.na(i1) & is.finite(xb$xi_bnd_r[i1]), xb$xi_bnd_r[i1], d_xi_bnd_r),
      bat1_xi_sr    = ifelse(!is.na(i1) & is.finite(xb$xi_sr[i1]),    xb$xi_sr[i1],    d_xi_sr),
      bat1_xi_pp_sr = ifelse(!is.na(i1) & is.finite(xb$xi_pp_sr[i1]), xb$xi_pp_sr[i1], d_xi_pp_sr),
      bat2_xi_six_r = ifelse(!is.na(i2) & is.finite(xb$xi_six_r[i2]), xb$xi_six_r[i2], d_xi_six_r),
      bat2_xi_bnd_r = ifelse(!is.na(i2) & is.finite(xb$xi_bnd_r[i2]), xb$xi_bnd_r[i2], d_xi_bnd_r),
      bat2_xi_sr    = ifelse(!is.na(i2) & is.finite(xb$xi_sr[i2]),    xb$xi_sr[i2],    d_xi_sr),
      bat2_xi_pp_sr = ifelse(!is.na(i2) & is.finite(xb$xi_pp_sr[i2]), xb$xi_pp_sr[i2], d_xi_pp_sr)
    )]
  } else {
    fdt[, `:=`(
      bat1_xi_six_r = d_xi_six_r, bat1_xi_bnd_r = d_xi_bnd_r, bat1_xi_sr = d_xi_sr, bat1_xi_pp_sr = d_xi_pp_sr,
      bat2_xi_six_r = d_xi_six_r, bat2_xi_bnd_r = d_xi_bnd_r, bat2_xi_sr = d_xi_sr, bat2_xi_pp_sr = d_xi_pp_sr
    )]
  }
  if (!is.null(lk) && !is.null(lk$team_xi_bwl_latest) && nrow(lk$team_xi_bwl_latest) > 0L) {
    xw <- lk$team_xi_bwl_latest
    k_xw <- paste(xw$team, xw$gender, sep = "__")
    i_bwl1 <- match(paste(t2_lk, gender_v, sep = "__"), k_xw)
    i_bwl2 <- match(paste(t1_lk, gender_v, sep = "__"), k_xw)
    fdt[, `:=`(
      bwl1_xi_six_c  = ifelse(!is.na(i_bwl1) & is.finite(xw$xi_six_c[i_bwl1]),  xw$xi_six_c[i_bwl1],  d_xi_six_c),
      bwl1_xi_rpb_c  = ifelse(!is.na(i_bwl1) & is.finite(xw$xi_rpb_c[i_bwl1]),  xw$xi_rpb_c[i_bwl1],  d_xi_rpb_c),
      bwl1_xi_wkt_r  = ifelse(!is.na(i_bwl1) & is.finite(xw$xi_wkt_r[i_bwl1]),  xw$xi_wkt_r[i_bwl1],  d_xi_wkt_r),
      bwl1_xi_pp_rpb = ifelse(!is.na(i_bwl1) & is.finite(xw$xi_pp_rpb[i_bwl1]), xw$xi_pp_rpb[i_bwl1], d_xi_pp_rpb),
      bwl2_xi_six_c  = ifelse(!is.na(i_bwl2) & is.finite(xw$xi_six_c[i_bwl2]),  xw$xi_six_c[i_bwl2],  d_xi_six_c),
      bwl2_xi_rpb_c  = ifelse(!is.na(i_bwl2) & is.finite(xw$xi_rpb_c[i_bwl2]),  xw$xi_rpb_c[i_bwl2],  d_xi_rpb_c),
      bwl2_xi_wkt_r  = ifelse(!is.na(i_bwl2) & is.finite(xw$xi_wkt_r[i_bwl2]),  xw$xi_wkt_r[i_bwl2],  d_xi_wkt_r),
      bwl2_xi_pp_rpb = ifelse(!is.na(i_bwl2) & is.finite(xw$xi_pp_rpb[i_bwl2]), xw$xi_pp_rpb[i_bwl2], d_xi_pp_rpb)
    )]
  } else {
    fdt[, `:=`(
      bwl1_xi_six_c = d_xi_six_c, bwl1_xi_rpb_c = d_xi_rpb_c, bwl1_xi_wkt_r = d_xi_wkt_r, bwl1_xi_pp_rpb = d_xi_pp_rpb,
      bwl2_xi_six_c = d_xi_six_c, bwl2_xi_rpb_c = d_xi_rpb_c, bwl2_xi_wkt_r = d_xi_wkt_r, bwl2_xi_pp_rpb = d_xi_pp_rpb
    )]
  }

  # Confirmed-XI pr2 snapshots (BOTH orientations populated symmetrically for pre-toss invariance!)
  d_pr2_bat8   <- model$defaults[["bat1_pr2_wbat8"]] %||% 0.0
  d_pr2_bwl6   <- model$defaults[["bwl1_pr2_wbwl6"]] %||% 0.0
  d_pr2_sbat   <- model$defaults[["bat1_pr2_stars"]] %||% 0.0
  d_pr2_sbwl   <- model$defaults[["bwl1_pr2_stars"]] %||% 0.0
  if (!is.null(lk) && !is.null(lk$team_pr2_latest) && nrow(lk$team_pr2_latest) > 0L) {
    tp <- lk$team_pr2_latest
    k_tp <- paste0(tp$tm_c, "|", tp$gender)
    ip1 <- match(paste0(t1_c_fx, "|", gender_v), k_tp)
    ip2 <- match(paste0(t2_c_fx, "|", gender_v), k_tp)
    fdt[, `:=`(
      bat1_pr2_wbat8 = ifelse(!is.na(ip1) & is.finite(tp$wbat8[ip1]),      tp$wbat8[ip1],      d_pr2_bat8),
      bat1_pr2_stars = ifelse(!is.na(ip1) & is.finite(tp$n_star_bat[ip1]), tp$n_star_bat[ip1], d_pr2_sbat),
      bat1_pr2_shock = 0.0,
      bwl1_pr2_wbwl6 = ifelse(!is.na(ip2) & is.finite(tp$wbwl6[ip2]),      tp$wbwl6[ip2],      d_pr2_bwl6),
      bwl1_pr2_stars = ifelse(!is.na(ip2) & is.finite(tp$n_star_bwl[ip2]), tp$n_star_bwl[ip2], d_pr2_sbwl),
      bwl1_pr2_shock = 0.0,
      bat2_pr2_wbat8 = ifelse(!is.na(ip2) & is.finite(tp$wbat8[ip2]),      tp$wbat8[ip2],      d_pr2_bat8),
      bat2_pr2_stars = ifelse(!is.na(ip2) & is.finite(tp$n_star_bat[ip2]), tp$n_star_bat[ip2], d_pr2_sbat),
      bat2_pr2_shock = 0.0,
      bwl2_pr2_wbwl6 = ifelse(!is.na(ip1) & is.finite(tp$wbwl6[ip1]),      tp$wbwl6[ip1],      d_pr2_bwl6),
      bwl2_pr2_stars = ifelse(!is.na(ip1) & is.finite(tp$n_star_bwl[ip1]), tp$n_star_bwl[ip1], d_pr2_sbwl),
      bwl2_pr2_shock = 0.0
    )]
  } else {
    fdt[, `:=`(
      bat1_pr2_wbat8 = d_pr2_bat8, bat1_pr2_stars = d_pr2_sbat, bat1_pr2_shock = 0.0,
      bwl1_pr2_wbwl6 = d_pr2_bwl6, bwl1_pr2_stars = d_pr2_sbwl, bwl1_pr2_shock = 0.0,
      bat2_pr2_wbat8 = d_pr2_bat8, bat2_pr2_stars = d_pr2_sbat, bat2_pr2_shock = 0.0,
      bwl2_pr2_wbwl6 = d_pr2_bwl6, bwl2_pr2_stars = d_pr2_sbwl, bwl2_pr2_shock = 0.0
    )]
  }
  fdt[, `:=`(
    pr2_inn1_matchup   = bat1_pr2_wbat8 - bwl1_pr2_wbwl6,
    pr2_inn1_shock_net = bat1_pr2_shock - bwl1_pr2_shock
  )]

  # Team Elos (prefer live `feats`, then clean_elo_latest, then team_elo_latest, then tier-anchored prior!)
  fdt <- .t20_props_attach_fm_seg6(fdt)
  elo1 <- rep(NA_real_, n)
  elo2 <- rep(NA_real_, n)
  if (!is.null(feats) && nrow(feats) == n) {
    if ("team1_elo_result" %in% names(feats)) elo1 <- as.numeric(feats$team1_elo_result)
    if ("team2_elo_result" %in% names(feats)) elo2 <- as.numeric(feats$team2_elo_result)
  }
  if (!is.null(lk) && !is.null(lk$clean_elo_latest) && nrow(lk$clean_elo_latest) > 0L) {
    cel <- lk$clean_elo_latest
    c1_k <- paste0(.t20_props_canon_team(t1_lk), "|", gender_v, "|", tt_v)
    c2_k <- paste0(.t20_props_canon_team(t2_lk), "|", gender_v, "|", tt_v)
    ic1 <- match(c1_k, cel$team_key)
    ic2 <- match(c2_k, cel$team_key)
    elo1[!is.finite(elo1) & !is.na(ic1)] <- as.numeric(cel$rating[ic1[!is.finite(elo1) & !is.na(ic1)]])
    elo2[!is.finite(elo2) & !is.na(ic2)] <- as.numeric(cel$rating[ic2[!is.finite(elo2) & !is.na(ic2)]])
  }
  if (!is.null(lk) && !is.null(lk$team_elo_latest) && nrow(lk$team_elo_latest) > 0L) {
    el <- lk$team_elo_latest
    tid1 <- make_team_id_vec(t1_lk, gender_v, "t20", tt_v)
    tid2 <- make_team_id_vec(t2_lk, gender_v, "t20", tt_v)
    ie1 <- match(tid1, el$team_id)
    ie2 <- match(tid2, el$team_id)
    elo1[!is.finite(elo1) & !is.na(ie1)] <- as.numeric(el$elo_after[ie1[!is.finite(elo1) & !is.na(ie1)]])
    elo2[!is.finite(elo2) & !is.na(ie2)] <- as.numeric(el$elo_after[ie2[!is.finite(elo2) & !is.na(ie2)]])
  }
  tier_e1 <- ifelse(tt_v == "club", 1500.0, ifelse(fdt$bat1_is_fm >= 0.5, 1900.0, 1200.0))
  tier_e2 <- ifelse(tt_v == "club", 1500.0, ifelse(fdt$bwl1_is_fm >= 0.5, 1900.0, 1200.0))
  elo1[!is.finite(elo1)] <- tier_e1[!is.finite(elo1)]
  elo2[!is.finite(elo2)] <- tier_e2[!is.finite(elo2)]

  # Combined symmetric totals (imputing missing XI values with model defaults first)
  imp_d <- function(col_name) {
    v <- if (col_name %in% names(fdt)) as.numeric(fdt[[col_name]]) else rep(NA_real_, n)
    def <- model$defaults[[col_name]] %||% 0.0
    ifelse(is.finite(v), v, def)
  }
  fdt[, `:=`(
    bat1_elo        = elo1,
    bwl1_elo        = elo2,
    elo_bat1_diff   = elo1 - elo2,
    elo_abs_gap     = abs(elo1 - elo2),
    elo_match_qual  = 0.5 * (elo1 + elo2) - 1500.0,
    both_tm_six_sum = imp_d("bat1_tm_six_rate") + imp_d("bat2_tm_six_rate") +
                      imp_d("bwl1_tm_six_conc") + imp_d("bwl2_tm_six_conc"),
    both_xi_six_sum = imp_d("bat1_xi_six_r") + imp_d("bat2_xi_six_r") +
                      imp_d("bwl1_xi_six_c") + imp_d("bwl2_xi_six_c")
  )]

  seg6_fx <- as.character(fdt$seg6)
  vg_fx <- .t20_props_score_vg365_from_lookups(
    vk_v         = vk_v,
    gender_v     = gender_v,
    seg6_v       = seg6_fx,
    match_dates  = match_date_v,
    lk           = lk,
    fallback_inn = if ("v_inn1_runs_pg" %in% names(fdt)) fdt$v_inn1_runs_pg else NULL,
    fallback_pp  = if ("v_pp1_runs_pg" %in% names(fdt)) fdt$v_pp1_runs_pg else NULL
  )
  fdt[, `:=`(
    seg6_par_inn  = vg_fx$seg6_par_inn,
    seg6_par_pp   = vg_fx$seg6_par_pp,
    vg_inn_365    = vg_fx$vg_inn_365,
    vg_pp_365     = vg_fx$vg_pp_365,
    vg_n_365      = vg_fx$vg_n_365,
    v_xg_inn_180  = vg_fx$v_xg_inn_180,
    v_xg_inn_365  = vg_fx$v_xg_inn_365,
    v_xg_pp_180   = vg_fx$v_xg_pp_180,
    v_xg_n_180    = vg_fx$v_xg_n_180,
    v_xg_jres_180 = vg_fx$v_xg_jres_180
  )]

  ev45_fx <- .t20_props_score_ev45_from_lookups(
    event_names = event_v,
    seg6_v      = seg6_fx,
    match_dates = match_date_v,
    lk          = lk,
    hl          = as.numeric(model$ev45_hl %||% 45.0),
    prior_n     = as.numeric(model$ev45_prior_n %||% 12.0),
    seg_hl      = as.numeric(model$ev45_seg_hl %||% 180.0)
  )
  fdt[, `:=`(
    ev45_six = ev45_fx$ev45_six,
    ev45_pp  = ev45_fx$ev45_pp,
    ev45_inn = ev45_fx$ev45_inn
  )]

  preds <- predict_cricket_t20_props_v2(model, fdt, pre_toss = pre_toss)
  gen_utc <- format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")

  data.table::data.table(
    match_id            = match_id_v,
    match_date          = match_date_v,
    team1               = team1_disp,
    team2               = team2_disp,
    venue               = venue_v,
    event_name          = event_v,
    seg4                = preds$seg4,
    seg6                = preds$seg6,
    total_sixes_mu      = round(preds$total_sixes_mu, 4L),
    total_sixes_nb_size = round(preds$total_sixes_nb_size, 4L),
    pp1_runs_mu         = round(preds$pp1_runs_mu, 4L),
    pp1_runs_sd         = round(preds$pp1_runs_sd, 4L),
    pp1_runs_line_sd    = round(preds$pp1_runs_line_sd, 4L),
    inn1_runs_mu        = round(preds$inn1_runs_mu, 4L),
    inn1_runs_sd        = round(preds$inn1_runs_sd, 4L),
    inn1_runs_line_sd   = round(preds$inn1_runs_line_sd, 4L),
    pp1_runs_mu_t1_bat  = round(preds$pp1_runs_mu_t1_bat, 4L),
    pp1_runs_mu_t2_bat  = round(preds$pp1_runs_mu_t2_bat, 4L),
    inn1_runs_mu_t1_bat = round(preds$inn1_runs_mu_t1_bat, 4L),
    inn1_runs_mu_t2_bat = round(preds$inn1_runs_mu_t2_bat, 4L),
    bat_first_known     = preds$bat_first_known,
    model_version       = preds$model_version,
    generated_utc       = rep(gen_utc, n)
  )
}
