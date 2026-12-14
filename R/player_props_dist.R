#' Distributional Cricket Player Props Engine (NegBin / ZINB)
#'
#' OOS-validated distributional player prop pricing helpers for limited-overs
#' cricket (**T20** and **ODI**, **Men** and **Women**). Uses strictly
#' time-forward (`<= 2023` fit, verified on untouched `2024-2026` holdout across
#' 110,024 batter innings and 80,486 bowler spells) Negative Binomial and
#' mean-preserving Zero-Inflated Negative Binomial (ZINB) dispersion parameters
#' and `v4.1` component rating coefficients.
#'
#' Covers the core soft-bookmaker cricket player prop markets:
#' \itemize{
#'   \item **Batter Runs O/U & Milestones** (`15+`, `20+`, `25+`, `30+`, `50+`):
#'     [predict_batter_runs_dist()]
#'   \item **Batter Boundaries (`4s`, `6s`, `Total Boundaries`)**:
#'     [predict_batter_boundaries_dist()]
#'   \item **Bowler Wickets O/U** (`0.5`, `1.5`, `2.5` i.e. `1+`, `2+`, `3+`):
#'     [predict_bowler_wickets_dist()]
#'   \item **Confirmed-XI End-to-End Scorer** combining batting order, expected
#'     overs, BOUNCER `v4.1` ratings, and venue/opposition context:
#'     [score_cricket_player_props()]
#' }
#'
#' @name player-props-dist
NULL


# ============================================================================
# INTERNAL HELPERS
# ============================================================================

# Map integer batting position (1..11) to 4-level prop slot:
# TOP3 (1-3), MID45 (4-5), LOW67 (6-7), TAIL8P (8+)
.bat_pos_to_prop_slot <- function(pos) {
  p <- as.integer(pos)
  out <- rep("MID45", length(p))
  ok <- !is.na(p)
  out[ok & p <= 3L] <- "TOP3"
  out[ok & p >= 4L & p <= 5L] <- "MID45"
  out[ok & p >= 6L & p <= 7L] <- "LOW67"
  out[ok & p >= 8L] <- "TAIL8P"
  out
}

# Parse integer or half-line thresholds into exact integer target k = P(X >= k)
# Integer k (e.g. 20) -> P(X >= 20), label suffix "ge_20"
# Fractional x.5 (e.g. 19.5) -> P(X > 19.5) = P(X >= 20), label suffix "over_19.5"
.parse_prop_thresholds <- function(thresholds) {
  thr_num <- as.numeric(thresholds)
  if (length(thr_num) == 0L || any(!is.finite(thr_num))) {
    stop("`thresholds` must be a non-empty finite numeric vector.", call. = FALSE)
  }
  is_int <- abs(thr_num - round(thr_num)) < 1e-9
  k_int <- ifelse(is_int, as.integer(round(thr_num)), as.integer(floor(thr_num) + 1L))
  k_int <- pmax(k_int, 0L)
  labels <- ifelse(
    is_int,
    paste0("ge_", as.integer(round(thr_num))),
    paste0("over_", format(thr_num, trim = TRUE, scientific = FALSE))
  )
  list(raw = thr_num, k = k_int, labels = labels)
}

# Exact P(X == 0) under mean-preserving NegBin / ZINB (or Poisson when size = Inf)
.calc_zero_prob <- function(mu, size, zero_prob = 0.0) {
  mu_c <- pmax(as.numeric(mu), 0.0)
  mu_c[!is.finite(mu_c)] <- 0.0
  n <- length(mu_c)
  p0 <- rep_len(pmin(pmax(as.numeric(zero_prob), 0.0), 0.95), n)
  p0[!is.finite(p0)] <- 0.0
  sz <- rep_len(as.numeric(size), n)

  mu_nb <- mu_c / pmax(1.0 - p0, 1e-6)
  is_pois <- !is.finite(sz) | sz >= 1e5
  p_zero_comp <- ifelse(
    mu_nb <= 1e-12,
    1.0,
    ifelse(
      is_pois,
      stats::dpois(0L, lambda = mu_nb),
      stats::dnbinom(0L, size = pmax(sz, 1e-3), mu = mu_nb)
    )
  )
  pmin(pmax(p0 + (1.0 - p0) * p_zero_comp, 0.0), 1.0)
}

# Exact survival P(X >= k) supporting Poisson (size = Inf) and NegBin/ZINB
.calc_survival_matrix <- function(mu, size, zero_prob, k_vec) {
  mu_c <- pmax(as.numeric(mu), 0.0)
  mu_c[!is.finite(mu_c)] <- 0.0
  n <- length(mu_c)
  sz <- rep_len(as.numeric(size), n)
  p0 <- rep_len(pmin(pmax(as.numeric(zero_prob), 0.0), 0.95), n)
  p0[!is.finite(p0)] <- 0.0

  is_pois <- !is.finite(sz) | sz >= 1e5
  if (all(is_pois) && all(p0 == 0.0)) {
    out <- matrix(0.0, nrow = n, ncol = length(k_vec))
    for (j in seq_along(k_vec)) {
      m <- k_vec[j]
      if (m <= 0L) {
        out[, j] <- 1.0
      } else {
        out[, j] <- ifelse(
          mu_c <= 1e-12,
          0.0,
          stats::ppois(m - 1L, lambda = mu_c, lower.tail = FALSE)
        )
      }
    }
  } else {
    sz_use <- ifelse(is_pois, 1e5, pmax(sz, 1e-3))
    out <- calc_prop_probabilities(mu = mu_c, size = sz_use, thresholds = k_vec, pi0 = p0)
    if (!is.matrix(out)) {
      out <- matrix(out, nrow = n, ncol = 1L)
    }
  }

  # Enforce [0, 1] bounds and exact monotonicity in ascending k_vec
  out[!is.finite(out)] <- 0.0
  out <- pmin(pmax(out, 0.0), 1.0)
  if (ncol(out) > 1L) {
    ord <- order(k_vec)
    for (idx in seq.int(2L, length(ord))) {
      c_prev <- ord[idx - 1L]
      c_curr <- ord[idx]
      out[, c_curr] <- pmin(out[, c_curr], out[, c_prev])
    }
  }
  out
}

# Fair decimal odds = 1 / prob (NA when prob <= 0)
.prob_to_fair_odds <- function(p) {
  p_num <- as.numeric(p)
  ifelse(is.finite(p_num) & p_num > 1e-9, 1.0 / p_num, NA_real_)
}

# Resolve slot-stratified dispersion (size, zero_prob) for a vector of batting positions
.resolve_slot_disp <- function(disp_spec, batting_position, n, use_zi = TRUE) {
  if (is.null(batting_position)) {
    sz <- rep(if (use_zi) disp_spec$global$zinb_size else disp_spec$global$nb_size, n)
    p0 <- rep(if (use_zi) disp_spec$global$zinb_pi0 else 0.0, n)
    return(list(size = sz, zero_prob = p0))
  }
  slots <- .bat_pos_to_prop_slot(rep_len(batting_position, n))
  sz <- rep(if (use_zi) disp_spec$global$zinb_size else disp_spec$global$nb_size, n)
  p0 <- rep(if (use_zi) disp_spec$global$zinb_pi0 else 0.0, n)
  for (sl in names(disp_spec$by_slot)) {
    idx <- which(slots == sl)
    if (length(idx) > 0L) {
      s_entry <- disp_spec$by_slot[[sl]]
      sz[idx] <- if (use_zi) s_entry$zinb_size else s_entry$nb_size
      p0[idx] <- if (use_zi) s_entry$zinb_pi0 else 0.0
    }
  }
  list(size = sz, zero_prob = p0)
}

# Causal cross-format Empirical-Bayes batting log-rate prior for low-sample (< 20 inns) batters
# Strictly zero for well-observed batters (bat_innings >= max_inns or omitted/NA).
.calc_xfmt_bat_eb_prior <- function(df, xfmt_spec, n) {
  zeros <- rep(0.0, n)
  if (is.null(xfmt_spec) || n == 0L) {
    return(list(gate = zeros, delta_runs = zeros, delta_4s = zeros, delta_6s = zeros))
  }

  inns_col <- intersect(c("bat_innings", "target_innings", "n_inns_tgt"), names(df))
  if (length(inns_col) == 0L) {
    return(list(gate = zeros, delta_runs = zeros, delta_4s = zeros, delta_6s = zeros))
  }
  n_tgt <- suppressWarnings(as.numeric(df[[inns_col[1L]]]))
  max_inns <- as.numeric(xfmt_spec$max_inns)
  k_xfer <- as.numeric(xfmt_spec$k_xfer)
  clamp_lim <- as.numeric(xfmt_spec$clamp)

  low_mask <- is.finite(n_tgt) & n_tgt >= 0.0 & n_tgt < max_inns
  gate <- zeros
  if (any(low_mask)) {
    nt <- n_tgt[low_mask]
    gate[low_mask] <- (k_xfer / (nt + k_xfer)) * ((max_inns - nt) / max_inns)
  }

  calc_delta <- function(coef_list) {
    if (is.null(coef_list) || length(coef_list) == 0L || !any(low_mask)) {
      return(zeros)
    }
    raw <- zeros
    for (col_nm in names(coef_list)) {
      cf_val <- as.numeric(coef_list[[col_nm]])
      if (!is.finite(cf_val) || cf_val == 0.0 || !col_nm %in% names(df)) next
      v <- suppressWarnings(as.numeric(df[[col_nm]]))
      v[!is.finite(v)] <- 0.0
      raw <- raw + cf_val * v
    }
    pmin(pmax(gate * raw, -clamp_lim), clamp_lim)
  }

  list(
    gate = gate,
    delta_runs = calc_delta(xfmt_spec$coefs$runs),
    delta_4s = calc_delta(xfmt_spec$coefs$fours),
    delta_6s = calc_delta(xfmt_spec$coefs$sixes)
  )
}


# ============================================================================
# OOS-PROVEN DISTRIBUTIONAL PARAMETERS & v4.1 COEFFICIENTS (<= 2023 FIT)
# ============================================================================

#' Default OOS-Proven Cricket Player Props Distributional Parameters
#'
#' Returns the strictly time-forward (`<= 2023` fit, verified on untouched
#' `2024-2026` holdout) Negative Binomial / ZINB dispersion parameters and
#' BOUNCER `v4.1` log-linear scoring coefficients for a format-gender bucket
#' (`"t20"` / `"odi"` x `"male"` / `"female"`).
#'
#' Key empirical findings embedded from the untouched 2024--2026 OOS study:
#' \itemize{
#'   \item **Batter Runs**: heavily overdispersed (`size ~ 0.77-0.97`) with a
#'     calibrated duck zero-inflation component (`zero_prob ~ 0.03-0.05` in
#'     top/middle order), where ZINB beats both Poisson and pure NegBin OOS in
#'     all four buckets.
#'   \item **Batter Fours & Total Boundaries**: overdispersed (`size ~ 0.91-1.35`)
#'     with mild excess-zero mass (`zero_prob ~ 0.05-0.09`).
#'   \item **Batter Sixes**: strongly overdispersed (`size ~ 0.23-0.68`) where
#'     pure NegBin (`zero_prob = 0`) captures the zero mass and heavy upper tail
#'     optimally OOS.
#'   \item **Bowler Wickets**: moderately overdispersed (`size ~ 6.0-12.8`)
#'     where NegBin improves NLL, CRPS, and `2+` / `3+` tail calibration over
#'     Poisson in all four buckets.
#' }
#'
#' @param format Character. Match format: `"t20"` (default) or `"odi"`.
#' @param gender Character. Competition gender: `"male"` (default) or `"female"`.
#'
#' @return A named list with `format`, `gender`, `max_bowler_overs`,
#'   `default_thresholds`, `dispersion` (slot-stratified & global NegBin/ZINB
#'   parameters for runs, fours, sixes, boundaries, wickets), `v41_coefs`
#'   (log-linear `v4.1` mean model coefficients), and `cross_format_eb_prior`
#'   (strictly `<= 2023` OOS-validated cross-format Empirical-Bayes batting
#'   rate prior parameters for low-sample `< 20` innings batters).
#' @export
default_cricket_props_dist_params <- function(format = c("t20", "odi"),
                                              gender = c("male", "female")) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  key <- paste0(format, "-", gender)

  if (key == "t20-male") {
    return(list(
      format = "t20",
      gender = "male",
      max_bowler_overs = 4.0,
      default_overs = 3.15,
      default_thresholds = list(
        runs = c(15L, 20L, 25L, 30L, 50L),
        fours = c(2L, 3L),
        sixes = c(1L, 2L, 3L),
        boundaries = c(2L, 3L, 4L),
        wickets = c(1L, 2L, 3L)
      ),
      dispersion = list(
        runs = list(
          recommended = "zinb",
          global = list(nb_size = 0.8789, zinb_size = 1.0026, zinb_pi0 = 0.0321),
          by_slot = list(
            TOP3   = list(nb_size = 0.8535, zinb_size = 1.0726, zinb_pi0 = 0.0502),
            MID45  = list(nb_size = 0.9711, zinb_size = 1.0958, zinb_pi0 = 0.0269),
            LOW67  = list(nb_size = 0.9262, zinb_size = 0.9601, zinb_pi0 = 0.0096),
            TAIL8P = list(nb_size = 0.7133, zinb_size = 0.7133, zinb_pi0 = 0.0000)
          )
        ),
        fours = list(
          recommended = "zinb",
          global = list(nb_size = 1.2386, zinb_size = 1.6038, zinb_pi0 = 0.0775),
          by_slot = list(
            TOP3   = list(nb_size = 1.3530, zinb_size = 1.9600, zinb_pi0 = 0.0965),
            MID45  = list(nb_size = 1.1280, zinb_size = 1.4467, zinb_pi0 = 0.0830),
            LOW67  = list(nb_size = 1.0728, zinb_size = 1.3133, zinb_pi0 = 0.0759),
            TAIL8P = list(nb_size = 0.7730, zinb_size = 0.7730, zinb_pi0 = 0.0000)
          )
        ),
        sixes = list(
          recommended = "negbin",
          global = list(nb_size = 0.6484, zinb_size = 0.6484, zinb_pi0 = 0.0000),
          by_slot = list(
            TOP3   = list(nb_size = 0.6473, zinb_size = 0.6473, zinb_pi0 = 0.0000),
            MID45  = list(nb_size = 0.6835, zinb_size = 0.6835, zinb_pi0 = 0.0000),
            LOW67  = list(nb_size = 0.6468, zinb_size = 0.6468, zinb_pi0 = 0.0000),
            TAIL8P = list(nb_size = 0.4109, zinb_size = 0.4109, zinb_pi0 = 0.0000)
          )
        ),
        boundaries = list(
          recommended = "zinb",
          global = list(nb_size = 1.0887, zinb_size = 1.2762, zinb_pi0 = 0.0512),
          by_slot = list(
            TOP3   = list(nb_size = 1.1618, zinb_size = 1.5412, zinb_pi0 = 0.0789),
            MID45  = list(nb_size = 1.0338, zinb_size = 1.3480, zinb_pi0 = 0.0857),
            LOW67  = list(nb_size = 0.9675, zinb_size = 1.1379, zinb_pi0 = 0.0614),
            TAIL8P = list(nb_size = 0.6637, zinb_size = 0.6637, zinb_pi0 = 0.0000)
          )
        ),
        wickets = list(
          recommended = "negbin",
          global = list(nb_size = 11.7586, zinb_size = 12.8200, zinb_pi0 = 0.0670)
        )
      ),
      # Neutral-venue calibrated log-linear v4.1 coefficients (scale-aligned to player-ratings-v3.parquet)
      v41_coefs = list(
        runs = list(
          intercept = 3.1585, slot_MID45 = -0.1591, slot_LOW67 = -0.5646, slot_TAIL8P = -1.2992,
          is_opener = 0.0665, is_chase = -0.0547,
          bat_run_rating = 0.0428, bat_wkt_rating = 0.1181,
          opp_bowl_strength = -0.045
        ),
        fours = list(
          intercept = 0.7281, slot_MID45 = -0.3365, slot_LOW67 = -0.8277, slot_TAIL8P = -1.5704,
          is_opener = 0.2198, is_chase = -0.0228,
          bat_run_rating = 0.0328, bat_wkt_rating = 0.0982,
          opp_bowl_strength = -0.048
        ),
        sixes = list(
          intercept = -0.2171, slot_MID45 = -0.0501, slot_LOW67 = -0.3504, slot_TAIL8P = -1.1942,
          is_opener = 0.0302, is_chase = -0.0767,
          bat_run_rating = 0.2090, bat_wkt_rating = 0.0437,
          opp_bowl_strength = -0.055
        ),
        wickets = list(
          intercept = -1.1505, is_spin = -0.0902, is_defending = 0.0070,
          bowl_wkt_rating = 0.0880, bowl_econ_rating = 0.0128,
          opp_bat_strength = -0.040
        )
      ),
      # OOS-validated (<=2023 fit, 2024-2026 holdout p<0.0001 NLL) cross-format EB batting prior (<20 inns)
      cross_format_eb_prior = list(
        gate = "smooth20",
        k_xfer = 20.0,
        max_inns = 20L,
        clamp = 0.75,
        source_formats = c("odi", "test"),
        coefs = list(
          runs = list(
            odi_bat_run_rating = 0.01766, odi_bat_wkt_rating = 0.00677,
            test_bat_run_rating = 0.00830, test_bat_wkt_rating = 0.00481
          ),
          fours = list(
            odi_bat_run_rating = 0.01887, odi_bat_wkt_rating = 0.00832,
            test_bat_run_rating = 0.00751, test_bat_wkt_rating = 0.00353
          ),
          sixes = list(
            odi_bat_run_rating = 0.04855, odi_bat_wkt_rating = 0.00402,
            test_bat_run_rating = 0.02081, test_bat_wkt_rating = 0.00100
          )
        )
      )
    ))
  }

  if (key == "t20-female") {
    return(list(
      format = "t20",
      gender = "female",
      max_bowler_overs = 4.0,
      default_overs = 3.05,
      default_thresholds = list(
        runs = c(15L, 20L, 25L, 30L, 50L),
        fours = c(2L, 3L),
        sixes = c(1L, 2L, 3L),
        boundaries = c(2L, 3L, 4L),
        wickets = c(1L, 2L, 3L)
      ),
      dispersion = list(
        runs = list(
          recommended = "zinb",
          global = list(nb_size = 0.8461, zinb_size = 0.9540, zinb_pi0 = 0.0322),
          by_slot = list(
            TOP3   = list(nb_size = 0.8461, zinb_size = 1.0297, zinb_pi0 = 0.0466),
            MID45  = list(nb_size = 0.8954, zinb_size = 1.0456, zinb_pi0 = 0.0386),
            LOW67  = list(nb_size = 0.8583, zinb_size = 0.8583, zinb_pi0 = 0.0000),
            TAIL8P = list(nb_size = 0.7505, zinb_size = 0.7505, zinb_pi0 = 0.0000)
          )
        ),
        fours = list(
          recommended = "zinb",
          global = list(nb_size = 0.9808, zinb_size = 1.1898, zinb_pi0 = 0.0685),
          by_slot = list(
            TOP3   = list(nb_size = 1.0477, zinb_size = 1.3257, zinb_pi0 = 0.0761),
            MID45  = list(nb_size = 0.9617, zinb_size = 1.1958, zinb_pi0 = 0.0805),
            LOW67  = list(nb_size = 0.8277, zinb_size = 0.8277, zinb_pi0 = 0.0000),
            TAIL8P = list(nb_size = 0.5776, zinb_size = 0.5776, zinb_pi0 = 0.0000)
          )
        ),
        sixes = list(
          recommended = "negbin",
          global = list(nb_size = 0.3209, zinb_size = 0.3209, zinb_pi0 = 0.0000),
          by_slot = list(
            TOP3   = list(nb_size = 0.3314, zinb_size = 0.3314, zinb_pi0 = 0.0000),
            MID45  = list(nb_size = 0.3534, zinb_size = 0.3534, zinb_pi0 = 0.0000),
            LOW67  = list(nb_size = 0.2586, zinb_size = 0.2586, zinb_pi0 = 0.0000),
            TAIL8P = list(nb_size = 0.2000, zinb_size = 0.2000, zinb_pi0 = 0.0000)
          )
        ),
        boundaries = list(
          recommended = "zinb",
          global = list(nb_size = 0.9256, zinb_size = 1.0601, zinb_pi0 = 0.0502),
          by_slot = list(
            TOP3   = list(nb_size = 0.9939, zinb_size = 1.2009, zinb_pi0 = 0.0631),
            MID45  = list(nb_size = 0.9083, zinb_size = 1.1003, zinb_pi0 = 0.0723),
            LOW67  = list(nb_size = 0.7866, zinb_size = 0.7866, zinb_pi0 = 0.0000),
            TAIL8P = list(nb_size = 0.5043, zinb_size = 0.5043, zinb_pi0 = 0.0000)
          )
        ),
        wickets = list(
          recommended = "negbin",
          global = list(nb_size = 6.6121, zinb_size = 17.9725, zinb_pi0 = 0.0772)
        )
      ),
      v41_coefs = list(
        runs = list(
          intercept = 2.8791, slot_MID45 = -0.2066, slot_LOW67 = -0.6822, slot_TAIL8P = -1.3880,
          is_opener = 0.0876, is_chase = -0.1004,
          bat_run_rating = 0.0718, bat_wkt_rating = 0.0848,
          opp_bowl_strength = -0.050
        ),
        fours = list(
          intercept = 0.5551, slot_MID45 = -0.3178, slot_LOW67 = -0.9040, slot_TAIL8P = -1.7396,
          is_opener = 0.1963, is_chase = -0.0651,
          bat_run_rating = 0.0978, bat_wkt_rating = 0.0781,
          opp_bowl_strength = -0.055
        ),
        sixes = list(
          intercept = -1.8219, slot_MID45 = 0.0078, slot_LOW67 = -0.4571, slot_TAIL8P = -1.3633,
          is_opener = 0.1281, is_chase = -0.1513,
          bat_run_rating = 0.3055, bat_wkt_rating = 0.0081,
          opp_bowl_strength = -0.060
        ),
        wickets = list(
          intercept = -1.2665, is_spin = 0.0671, is_defending = 0.0136,
          bowl_wkt_rating = 0.0750, bowl_econ_rating = 0.0140,
          opp_bat_strength = -0.045
        )
      ),
      cross_format_eb_prior = list(
        gate = "smooth20",
        k_xfer = 20.0,
        max_inns = 20L,
        clamp = 0.75,
        source_formats = c("odi"),
        coefs = list(
          runs = list(odi_bat_run_rating = 0.02364, odi_bat_wkt_rating = 0.00666),
          fours = list(odi_bat_run_rating = 0.04818, odi_bat_wkt_rating = 0.00288),
          sixes = list(odi_bat_run_rating = 0.12055, odi_bat_wkt_rating = 0.00000)
        )
      )
    ))
  }

  if (key == "odi-male") {
    return(list(
      format = "odi",
      gender = "male",
      max_bowler_overs = 10.0,
      default_overs = 7.40,
      default_thresholds = list(
        runs = c(25L, 35L, 50L, 75L),
        fours = c(3L, 4L),
        sixes = c(1L, 2L),
        boundaries = c(3L, 4L, 5L),
        wickets = c(1L, 2L, 3L)
      ),
      dispersion = list(
        runs = list(
          recommended = "zinb",
          global = list(nb_size = 0.7736, zinb_size = 0.8841, zinb_pi0 = 0.0336),
          by_slot = list(
            TOP3   = list(nb_size = 0.7561, zinb_size = 0.9428, zinb_pi0 = 0.0501),
            MID45  = list(nb_size = 0.8640, zinb_size = 1.0231, zinb_pi0 = 0.0365),
            LOW67  = list(nb_size = 0.8937, zinb_size = 1.0063, zinb_pi0 = 0.0278),
            TAIL8P = list(nb_size = 0.6746, zinb_size = 0.6746, zinb_pi0 = 0.0000)
          )
        ),
        fours = list(
          recommended = "zinb",
          global = list(nb_size = 0.9971, zinb_size = 1.2918, zinb_pi0 = 0.0836),
          by_slot = list(
            TOP3   = list(nb_size = 1.1084, zinb_size = 1.5258, zinb_pi0 = 0.0892),
            MID45  = list(nb_size = 1.0500, zinb_size = 1.3823, zinb_pi0 = 0.0860),
            LOW67  = list(nb_size = 0.9903, zinb_size = 1.2239, zinb_pi0 = 0.0753),
            TAIL8P = list(nb_size = 0.6781, zinb_size = 0.6781, zinb_pi0 = 0.0000)
          )
        ),
        sixes = list(
          recommended = "negbin",
          global = list(nb_size = 0.3776, zinb_size = 0.3776, zinb_pi0 = 0.0000),
          by_slot = list(
            TOP3   = list(nb_size = 0.3549, zinb_size = 0.3549, zinb_pi0 = 0.0000),
            MID45  = list(nb_size = 0.4202, zinb_size = 0.4202, zinb_pi0 = 0.0000),
            LOW67  = list(nb_size = 0.4735, zinb_size = 0.4735, zinb_pi0 = 0.0000),
            TAIL8P = list(nb_size = 0.3181, zinb_size = 0.3181, zinb_pi0 = 0.0000)
          )
        ),
        boundaries = list(
          recommended = "zinb",
          global = list(nb_size = 0.9077, zinb_size = 1.1132, zinb_pi0 = 0.0694),
          by_slot = list(
            TOP3   = list(nb_size = 1.0186, zinb_size = 1.3266, zinb_pi0 = 0.0773),
            MID45  = list(nb_size = 0.9815, zinb_size = 1.2324, zinb_pi0 = 0.0730),
            LOW67  = list(nb_size = 0.9333, zinb_size = 1.0948, zinb_pi0 = 0.0577),
            TAIL8P = list(nb_size = 0.6233, zinb_size = 0.6233, zinb_pi0 = 0.0000)
          )
        ),
        wickets = list(
          recommended = "negbin",
          global = list(nb_size = 6.2124, zinb_size = 15.2002, zinb_pi0 = 0.0745)
        )
      ),
      v41_coefs = list(
        runs = list(
          intercept = 3.5304, slot_MID45 = -0.1098, slot_LOW67 = -0.4263, slot_TAIL8P = -1.1956,
          is_opener = -0.0228, is_chase = -0.0761,
          bat_run_rating = 0.0284, bat_wkt_rating = 0.0319,
          opp_bowl_strength = -0.030
        ),
        fours = list(
          intercept = 1.1484, slot_MID45 = -0.2319, slot_LOW67 = -0.6009, slot_TAIL8P = -1.3819,
          is_opener = 0.1226, is_chase = -0.0005,
          bat_run_rating = 0.0453, bat_wkt_rating = 0.0251,
          opp_bowl_strength = -0.032
        ),
        sixes = list(
          intercept = -0.7313, slot_MID45 = 0.1192, slot_LOW67 = 0.0270, slot_TAIL8P = -0.5672,
          is_opener = 0.0236, is_chase = -0.1380,
          bat_run_rating = 0.1443, bat_wkt_rating = -0.0079,
          opp_bowl_strength = -0.040
        ),
        wickets = list(
          intercept = -1.8134, is_spin = -0.1330, is_defending = 0.0003,
          bowl_wkt_rating = 0.0401, bowl_econ_rating = 0.0045,
          opp_bat_strength = -0.025
        )
      ),
      cross_format_eb_prior = list(
        gate = "smooth20",
        k_xfer = 20.0,
        max_inns = 20L,
        clamp = 0.75,
        source_formats = c("t20", "test"),
        coefs = list(
          runs = list(
            t20_bat_run_rating = 0.00414, t20_bat_wkt_rating = 0.03558,
            test_bat_run_rating = 0.01135, test_bat_wkt_rating = 0.00721
          ),
          fours = list(
            t20_bat_run_rating = 0.00213, t20_bat_wkt_rating = 0.02962,
            test_bat_run_rating = 0.01286, test_bat_wkt_rating = 0.00592
          ),
          sixes = list(
            t20_bat_run_rating = 0.11148, t20_bat_wkt_rating = 0.00000,
            test_bat_run_rating = 0.03019, test_bat_wkt_rating = 0.00306
          )
        )
      )
    ))
  }

  # odi-female
  list(
    format = "odi",
    gender = "female",
    max_bowler_overs = 10.0,
    default_overs = 7.00,
    default_thresholds = list(
      runs = c(25L, 35L, 50L, 75L),
      fours = c(3L, 4L),
      sixes = c(1L, 2L),
      boundaries = c(3L, 4L, 5L),
      wickets = c(1L, 2L, 3L)
    ),
    dispersion = list(
      runs = list(
        recommended = "zinb",
        global = list(nb_size = 0.7777, zinb_size = 0.9088, zinb_pi0 = 0.0402),
        by_slot = list(
          TOP3   = list(nb_size = 0.7762, zinb_size = 0.9432, zinb_pi0 = 0.0450),
          MID45  = list(nb_size = 0.8158, zinb_size = 1.0032, zinb_pi0 = 0.0479),
          LOW67  = list(nb_size = 0.8617, zinb_size = 1.0480, zinb_pi0 = 0.0473),
          TAIL8P = list(nb_size = 0.6878, zinb_size = 0.6878, zinb_pi0 = 0.0000)
        )
      ),
      fours = list(
        recommended = "zinb",
        global = list(nb_size = 0.9942, zinb_size = 1.2986, zinb_pi0 = 0.0861),
        by_slot = list(
          TOP3   = list(nb_size = 1.0848, zinb_size = 1.5709, zinb_pi0 = 0.1027),
          MID45  = list(nb_size = 1.0017, zinb_size = 1.2650, zinb_pi0 = 0.0770),
          LOW67  = list(nb_size = 0.9829, zinb_size = 0.9829, zinb_pi0 = 0.0000),
          TAIL8P = list(nb_size = 0.6224, zinb_size = 0.6224, zinb_pi0 = 0.0000)
        )
      ),
      sixes = list(
        recommended = "negbin",
        global = list(nb_size = 0.2298, zinb_size = 0.2298, zinb_pi0 = 0.0000),
        by_slot = list(
          TOP3   = list(nb_size = 0.2617, zinb_size = 0.2617, zinb_pi0 = 0.0000),
          MID45  = list(nb_size = 0.2131, zinb_size = 0.2131, zinb_pi0 = 0.0000),
          LOW67  = list(nb_size = 0.2460, zinb_size = 0.2460, zinb_pi0 = 0.0000),
          TAIL8P = list(nb_size = 0.2000, zinb_size = 0.2000, zinb_pi0 = 0.0000)
        )
      ),
      boundaries = list(
        recommended = "zinb",
        global = list(nb_size = 0.9561, zinb_size = 1.1872, zinb_pi0 = 0.0725),
        by_slot = list(
          TOP3   = list(nb_size = 1.0476, zinb_size = 1.4785, zinb_pi0 = 0.0978),
          MID45  = list(nb_size = 0.9739, zinb_size = 0.9739, zinb_pi0 = 0.0000),
          LOW67  = list(nb_size = 0.9297, zinb_size = 0.9297, zinb_pi0 = 0.0000),
          TAIL8P = list(nb_size = 0.6065, zinb_size = 0.6065, zinb_pi0 = 0.0000)
        )
      ),
      wickets = list(
        recommended = "negbin",
        global = list(nb_size = 6.0441, zinb_size = 17.2523, zinb_pi0 = 0.0839)
      )
    ),
    v41_coefs = list(
      runs = list(
        intercept = 3.3382, slot_MID45 = -0.1614, slot_LOW67 = -0.4838, slot_TAIL8P = -1.2701,
        is_opener = 0.0600, is_chase = -0.0835,
        bat_run_rating = 0.0479, bat_wkt_rating = 0.0301,
        opp_bowl_strength = -0.035
      ),
      fours = list(
        intercept = 1.0640, slot_MID45 = -0.2420, slot_LOW67 = -0.6055, slot_TAIL8P = -1.4919,
        is_opener = 0.1544, is_chase = -0.0433,
        bat_run_rating = 0.0645, bat_wkt_rating = 0.0252,
        opp_bowl_strength = -0.038
      ),
      sixes = list(
        intercept = -2.1506, slot_MID45 = 0.2571, slot_LOW67 = 0.2441, slot_TAIL8P = -0.7760,
        is_opener = 0.1319, is_chase = -0.2032,
        bat_run_rating = 0.2204, bat_wkt_rating = -0.0081,
        opp_bowl_strength = -0.045
      ),
      wickets = list(
        intercept = -1.8683, is_spin = 0.0397, is_defending = -0.0416,
        bowl_wkt_rating = 0.0320, bowl_econ_rating = 0.0135,
        opp_bat_strength = -0.030
      )
    ),
    cross_format_eb_prior = list(
      gate = "smooth20",
      k_xfer = 20.0,
      max_inns = 20L,
      clamp = 0.75,
      source_formats = c("t20"),
      coefs = list(
        runs = list(t20_bat_run_rating = 0.05893, t20_bat_wkt_rating = 0.05061),
        fours = list(t20_bat_run_rating = 0.07174, t20_bat_wkt_rating = 0.04012),
        sixes = list(t20_bat_run_rating = 0.26618, t20_bat_wkt_rating = 0.00000)
      )
    )
  )
}


# ============================================================================
# DISTRIBUTIONAL PROP PREDICTORS: RUNS, BOUNDARIES (4s/6s/TOTAL), WICKETS
# ============================================================================

#' Distributional Batter Runs Prop Probabilities & Fair Odds (NegBin / ZINB)
#'
#' Computes exact upper-tail probabilities `P(Runs >= k)` (or `P(Runs > x.5)`
#' for half-line inputs) and fair decimal odds under a mean-preserving Negative
#' Binomial (`zero_prob = 0`) or Zero-Inflated Negative Binomial (ZINB,
#' `zero_prob > 0`) distribution.
#'
#' When `size` or `zero_prob` are omitted (`NULL`), uses the strictly OOS-proven
#' (`<= 2023` fit, `2024-2026` holdout validated) ZINB dispersion parameters
#' from [default_cricket_props_dist_params()], automatically stratified by
#' batting-order slot (`1-3`, `4-5`, `6-7`, `8+`) if `batting_position` is
#' provided.
#'
#' @param mu Numeric vector of expected batter runs (`mu >= 0`).
#' @param size Positive numeric scalar or vector of Negative Binomial dispersion
#'   parameter `theta` (`Inf` yields exact Poisson). If `NULL`, uses OOS defaults.
#' @param zero_prob Numeric scalar or vector of excess-zero inflation probability
#'   in `[0, 0.95)`. If `NULL`, uses OOS ZINB defaults (`0.0` if `size = Inf`).
#' @param thresholds Numeric vector of run thresholds. Integer values `k` compute
#'   `P(Runs >= k)` (columns `p_ge_<k>` / `fair_odds_ge_<k>`); half-lines `x.5`
#'   compute `P(Runs > x.5) = P(Runs >= floor(x) + 1)` (columns `p_over_<x.5>` /
#'   `fair_odds_over_<x.5>`). Defaults to `c(15, 20, 25, 30, 50)` for T20 and
#'   `c(25, 35, 50, 75)` for ODI.
#' @param format Character. `"t20"` (default) or `"odi"`.
#' @param gender Character. `"male"` (default) or `"female"`.
#' @param batting_position Optional integer vector of batting positions (`1..11`)
#'   for slot-stratified dispersion lookup when `size` or `zero_prob` is `NULL`.
#'
#' @return A `data.frame` with one row per element of `mu`, containing `mu`,
#'   `size`, `zero_prob`, `p_duck` (`P(Runs == 0)`), and for each threshold `t`,
#'   probability and fair decimal odds columns.
#' @export
predict_batter_runs_dist <- function(mu,
                                     size = NULL,
                                     zero_prob = NULL,
                                     thresholds = NULL,
                                     format = c("t20", "odi"),
                                     gender = c("male", "female"),
                                     batting_position = NULL) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  mu_vec <- pmax(as.numeric(mu), 0.0)
  mu_vec[!is.finite(mu_vec)] <- 0.0
  n <- length(mu_vec)
  if (n == 0L) {
    stop("`mu` must have length >= 1.", call. = FALSE)
  }

  defaults <- default_cricket_props_dist_params(format = format, gender = gender)
  if (is.null(thresholds)) {
    thresholds <- defaults$default_thresholds$runs
  }
  parsed <- .parse_prop_thresholds(thresholds)

  slot_disp <- .resolve_slot_disp(defaults$dispersion$runs, batting_position, n, use_zi = TRUE)
  sz_vec <- if (is.null(size)) slot_disp$size else rep_len(as.numeric(size), n)
  p0_vec <- if (is.null(zero_prob)) {
    ifelse(!is.finite(sz_vec) | sz_vec >= 1e5, 0.0, slot_disp$zero_prob)
  } else {
    rep_len(pmin(pmax(as.numeric(zero_prob), 0.0), 0.95), n)
  }

  surv <- .calc_survival_matrix(mu_vec, sz_vec, p0_vec, parsed$k)
  p_duck <- .calc_zero_prob(mu_vec, sz_vec, p0_vec)

  out <- data.frame(
    mu = mu_vec,
    size = sz_vec,
    zero_prob = p0_vec,
    p_duck = p_duck,
    stringsAsFactors = FALSE
  )
  for (j in seq_along(parsed$k)) {
    lbl <- parsed$labels[j]
    pj <- surv[, j]
    out[[paste0("p_", lbl)]] <- pj
    out[[paste0("fair_odds_", lbl)]] <- .prob_to_fair_odds(pj)
  }
  out
}


#' Distributional Batter Boundaries (`4s`, `6s`, `Total Boundaries`) Prop Engine
#'
#' Computes exact calibrated NegBin / ZINB upper-tail probabilities and fair
#' decimal odds for **Batter Fours (`4s`)**, **Batter Sixes (`6s`)**, and
#' **Total Boundaries (`4s + 6s`)** simultaneously.
#'
#' Defaults use strictly OOS-proven dispersion parameters: ZINB for fours and
#' total boundaries, and heavily overdispersed pure NegBin for sixes
#' (`size ~ 0.65` in T20 Men, `0.38` in ODI Men).
#'
#' @param mu_4s Numeric vector of expected fours (`>= 0`).
#' @param mu_6s Numeric vector of expected sixes (`>= 0`).
#' @param size_4s Optional dispersion `size` for fours (`NULL` uses OOS default).
#' @param zero_prob_4s Optional excess-zero probability for fours (`NULL` uses OOS default).
#' @param size_6s Optional dispersion `size` for sixes (`NULL` uses OOS default).
#' @param zero_prob_6s Optional excess-zero probability for sixes (`NULL` uses OOS default, `0`).
#' @param size_total Optional dispersion `size` for total boundaries (`NULL` uses OOS default).
#' @param zero_prob_total Optional excess-zero probability for total boundaries (`NULL` uses OOS default).
#' @param fours_thresholds Numeric vector of fours thresholds (default `c(2, 3)` T20, `c(3, 4)` ODI).
#' @param sixes_thresholds Numeric vector of sixes thresholds (default `c(1, 2, 3)` T20, `c(1, 2)` ODI).
#' @param total_thresholds Numeric vector of total-boundary thresholds (default `c(2, 3, 4)` T20, `c(3, 4, 5)` ODI).
#' @param format Character. `"t20"` (default) or `"odi"`.
#' @param gender Character. `"male"` (default) or `"female"`.
#' @param batting_position Optional integer vector of batting positions (`1..11`)
#'   for slot-stratified dispersion lookup.
#'
#' @return A `data.frame` containing `mu_4s`, `mu_6s`, `mu_total`, dispersion
#'   parameters, and `p_fours_*` / `fair_odds_fours_*`, `p_sixes_*` /
#'   `fair_odds_sixes_*`, `p_boundaries_*` / `fair_odds_boundaries_*` columns.
#' @export
predict_batter_boundaries_dist <- function(mu_4s,
                                           mu_6s,
                                           size_4s = NULL,
                                           zero_prob_4s = NULL,
                                           size_6s = NULL,
                                           zero_prob_6s = NULL,
                                           size_total = NULL,
                                           zero_prob_total = NULL,
                                           fours_thresholds = NULL,
                                           sixes_thresholds = NULL,
                                           total_thresholds = NULL,
                                           format = c("t20", "odi"),
                                           gender = c("male", "female"),
                                           batting_position = NULL) {
  format <- match.arg(format)
  gender <- match.arg(gender)

  m4 <- pmax(as.numeric(mu_4s), 0.0)
  m6 <- pmax(as.numeric(mu_6s), 0.0)
  m4[!is.finite(m4)] <- 0.0
  m6[!is.finite(m6)] <- 0.0
  n <- max(length(m4), length(m6))
  if (n == 0L) {
    stop("`mu_4s` and `mu_6s` must have length >= 1.", call. = FALSE)
  }
  m4 <- rep_len(m4, n)
  m6 <- rep_len(m6, n)
  mt <- m4 + m6

  defaults <- default_cricket_props_dist_params(format = format, gender = gender)
  if (is.null(fours_thresholds)) fours_thresholds <- defaults$default_thresholds$fours
  if (is.null(sixes_thresholds)) sixes_thresholds <- defaults$default_thresholds$sixes
  if (is.null(total_thresholds)) total_thresholds <- defaults$default_thresholds$boundaries

  p4_spec <- .parse_prop_thresholds(fours_thresholds)
  p6_spec <- .parse_prop_thresholds(sixes_thresholds)
  pt_spec <- .parse_prop_thresholds(total_thresholds)

  d4 <- .resolve_slot_disp(defaults$dispersion$fours, batting_position, n, use_zi = TRUE)
  d6 <- .resolve_slot_disp(defaults$dispersion$sixes, batting_position, n, use_zi = FALSE)
  dt <- .resolve_slot_disp(defaults$dispersion$boundaries, batting_position, n, use_zi = TRUE)

  sz4 <- if (is.null(size_4s)) d4$size else rep_len(as.numeric(size_4s), n)
  z04 <- if (is.null(zero_prob_4s)) {
    ifelse(!is.finite(sz4) | sz4 >= 1e5, 0.0, d4$zero_prob)
  } else {
    rep_len(pmin(pmax(as.numeric(zero_prob_4s), 0.0), 0.95), n)
  }

  sz6 <- if (is.null(size_6s)) d6$size else rep_len(as.numeric(size_6s), n)
  z06 <- if (is.null(zero_prob_6s)) {
    ifelse(!is.finite(sz6) | sz6 >= 1e5, 0.0, d6$zero_prob)
  } else {
    rep_len(pmin(pmax(as.numeric(zero_prob_6s), 0.0), 0.95), n)
  }

  szt <- if (is.null(size_total)) dt$size else rep_len(as.numeric(size_total), n)
  z0t <- if (is.null(zero_prob_total)) {
    ifelse(!is.finite(szt) | szt >= 1e5, 0.0, dt$zero_prob)
  } else {
    rep_len(pmin(pmax(as.numeric(zero_prob_total), 0.0), 0.95), n)
  }

  s4 <- .calc_survival_matrix(m4, sz4, z04, p4_spec$k)
  s6 <- .calc_survival_matrix(m6, sz6, z06, p6_spec$k)
  st <- .calc_survival_matrix(mt, szt, z0t, pt_spec$k)

  out <- data.frame(
    mu_4s = m4,
    mu_6s = m6,
    mu_total = mt,
    size_4s = sz4,
    zero_prob_4s = z04,
    size_6s = sz6,
    zero_prob_6s = z06,
    size_total = szt,
    zero_prob_total = z0t,
    stringsAsFactors = FALSE
  )

  for (j in seq_along(p4_spec$k)) {
    lbl <- p4_spec$labels[j]
    pj <- s4[, j]
    out[[paste0("p_fours_", lbl)]] <- pj
    out[[paste0("fair_odds_fours_", lbl)]] <- .prob_to_fair_odds(pj)
  }
  for (j in seq_along(p6_spec$k)) {
    lbl <- p6_spec$labels[j]
    pj <- s6[, j]
    out[[paste0("p_sixes_", lbl)]] <- pj
    out[[paste0("fair_odds_sixes_", lbl)]] <- .prob_to_fair_odds(pj)
  }
  for (j in seq_along(pt_spec$k)) {
    lbl <- pt_spec$labels[j]
    pj <- st[, j]
    out[[paste0("p_boundaries_", lbl)]] <- pj
    out[[paste0("fair_odds_boundaries_", lbl)]] <- .prob_to_fair_odds(pj)
  }
  out
}


#' Distributional Bowler Wickets Prop Probabilities & Fair Odds (NegBin / ZINB)
#'
#' Computes exact calibrated upper-tail probabilities `P(Wickets >= k)` (default
#' `1+`, `2+`, `3+`, corresponding to sportsbook lines `0.5`, `1.5`, `2.5`) and
#' fair decimal odds under an OOS-proven Negative Binomial (or optional ZINB)
#' distribution.
#'
#' @param mu_wkts Numeric vector of expected bowler wickets (`>= 0`).
#' @param size Positive numeric scalar or vector of Negative Binomial dispersion
#'   parameter `theta` (`Inf` yields exact Poisson). If `NULL`, uses the
#'   strictly OOS-validated NegBin dispersion from
#'   [default_cricket_props_dist_params()].
#' @param thresholds Numeric vector of wicket thresholds (default `c(1L, 2L, 3L)`
#'   for `Over 0.5 / 1.5 / 2.5`; also accepts fractional `.5` lines such as
#'   `c(0.5, 1.5, 2.5)`).
#' @param zero_prob Numeric scalar or vector of excess-zero inflation probability
#'   in `[0, 0.95)` (default `0.0`, pure NegBin).
#' @param format Character. `"t20"` (default) or `"odi"`.
#' @param gender Character. `"male"` (default) or `"female"`.
#'
#' @return A `data.frame` with `mu_wkts`, `size`, `zero_prob`, `p_wicketless`
#'   (`P(Wickets == 0)`), and `p_<label>` / `fair_odds_<label>` columns for each
#'   threshold.
#' @export
predict_bowler_wickets_dist <- function(mu_wkts,
                                        size = NULL,
                                        thresholds = c(1L, 2L, 3L),
                                        zero_prob = 0.0,
                                        format = c("t20", "odi"),
                                        gender = c("male", "female")) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  mw <- pmax(as.numeric(mu_wkts), 0.0)
  mw[!is.finite(mw)] <- 0.0
  n <- length(mw)
  if (n == 0L) {
    stop("`mu_wkts` must have length >= 1.", call. = FALSE)
  }

  defaults <- default_cricket_props_dist_params(format = format, gender = gender)
  parsed <- .parse_prop_thresholds(thresholds)

  sz_vec <- if (is.null(size)) {
    rep(defaults$dispersion$wickets$global$nb_size, n)
  } else {
    rep_len(as.numeric(size), n)
  }
  p0_vec <- rep_len(pmin(pmax(as.numeric(zero_prob), 0.0), 0.95), n)
  p0_vec[!is.finite(p0_vec)] <- 0.0

  surv <- .calc_survival_matrix(mw, sz_vec, p0_vec, parsed$k)
  p_wktless <- .calc_zero_prob(mw, sz_vec, p0_vec)

  out <- data.frame(
    mu_wkts = mw,
    size = sz_vec,
    zero_prob = p0_vec,
    p_wicketless = p_wktless,
    stringsAsFactors = FALSE
  )
  for (j in seq_along(parsed$k)) {
    lbl <- parsed$labels[j]
    pj <- surv[, j]
    out[[paste0("p_", lbl)]] <- pj
    out[[paste0("fair_odds_", lbl)]] <- .prob_to_fair_odds(pj)
  }
  out
}


# ============================================================================
# HIGH-LEVEL CONFIRMED-XI PLAYER PROPS SCORER (BOUNCER v4.1)
# ============================================================================

#' Score Calibrated Cricket Player Props for a Confirmed XI (BOUNCER v4.1)
#'
#' End-to-end distributional player prop scorer that combines a confirmed
#' playing XI's batting order, expected overs bowled, BOUNCER `v4.1` component
#' ratings (`bat_run_rating`, `bat_wkt_rating`, `bowl_wkt_rating`,
#' `bowl_econ_rating`), and venue/opposition context to emit calibrated
#' NegBin / ZINB prop probabilities and fair decimal odds for:
#' \itemize{
#'   \item Batter Runs (`15+`, `20+`, `25+`, `30+`, `50+` in T20; `25+`, `35+`,
#'     `50+`, `75+` in ODI)
#'   \item Batter Fours (`4s`), Sixes (`6s`), and Total Boundaries (`4s + 6s`)
#'   \item Bowler Wickets (`1+`, `2+`, `3+` corresponding to `0.5 / 1.5 / 2.5`)
#' }
#'
#' Mean projections use strictly `<= 2023` OOS-fitted log-linear coefficients
#' aligned to `player-ratings-v3.parquet` (`v4.1_hybrid`) units, and tail
#' probabilities use slot-stratified NegBin/ZINB dispersion parameters proven on
#' the untouched `2024-2026` holdout.
#'
#' @param xi A `data.frame` or `data.table` describing the players to score.
#'   Recognised columns (all optional except at least one row):
#'   \describe{
#'     \item{`player_id` / `player_name` / `player`}{Player identifier/name.}
#'     \item{`batting_position`}{Integer batting slot `1..11` (defaults to row
#'       index `1..min(N, 11)` if omitted).}
#'     \item{`expected_overs`}{Numeric expected overs bowled (`0` or `NA` for
#'       non-bowlers; clamped to `[0, max_bowler_overs]`).}
#'     \item{`bat_run_rating`}{BOUNCER `v4.1` batting run-scoring rating (default `0`).}
#'     \item{`bat_wkt_rating`}{BOUNCER `v4.1` batting wicket-preservation rating (default `0`).}
#'     \item{`bat_innings`}{Optional integer count of prior batting innings in the
#'       target format (aliases: `target_innings`, `n_inns_tgt`). When `< 20` and
#'       `use_cross_format_prior = TRUE`, activates the OOS-validated smooth
#'       Empirical-Bayes cross-format batting prior; exact `0` shift for `>= 20`
#'       or omitted/`NA`.}
#'     \item{`odi_bat_run_rating` / `odi_bat_wkt_rating` / `t20_bat_run_rating` / `t20_bat_wkt_rating` / `test_bat_run_rating` / `test_bat_wkt_rating`}{Optional
#'       cross-format BOUNCER `v4.1` batting ratings used by the low-sample
#'       (`< 20` innings) cross-format EB prior (`T20 <-> ODI <-> Test` for men;
#'       `T20 <-> ODI` for women).}
#'     \item{`bowl_wkt_rating`}{BOUNCER `v4.1` bowling wicket-taking rating (default `0`).}
#'     \item{`bowl_econ_rating`}{BOUNCER `v4.1` bowling economy rating (default `0`).}
#'     \item{`is_spin`}{Optional `0`/`1` or logical flag indicating spin bowler.}
#'     \item{`is_defending`}{Optional `0`/`1` or logical flag for 2nd-innings bowling.}
#'     \item{`mu_runs` / `mu_4s` / `mu_6s` / `mu_wkts`}{Optional direct mean
#'       overrides (e.g., from [predict_player_stat_forecasts()]); when finite
#'       and non-negative, overrides the `v4.1` log-linear mean for that row.}
#'   }
#' @param format Character. `"t20"` (default) or `"odi"`.
#' @param gender Character. `"male"` (default) or `"female"`.
#' @param venue_run_mult Positive multiplicative venue run-scoring factor
#'   (default `1.0`, e.g., `1.12` for a high-scoring flat pitch).
#' @param venue_wicket_mult Positive multiplicative venue wicket-rate factor
#'   (default `1.0`, e.g., `1.15` for a bowler-friendly surface; increases
#'   bowler expected wickets and modestly reduces batter survival/runs).
#' @param venue_boundary_mult Positive multiplicative venue boundary factor
#'   (default `1.0`; scales expected `4s` and `6s`).
#' @param opp_bowl_strength Numeric opponent XI bowling strength on BOUNCER
#'   `v4.1` mean `bowl_rating` units (default `0.0`; positive = stronger bowling
#'   attack -> lower batter runs & boundaries).
#' @param opp_bat_strength Numeric opponent XI batting strength on BOUNCER
#'   `v4.1` mean `bat_rating` units (default `0.0`; positive = stronger batting
#'   lineup -> fewer bowler wickets).
#' @param is_chase Logical. Whether the batting side is chasing (2nd innings,
#'   default `FALSE`).
#' @param runs_thresholds Optional numeric vector of batter runs thresholds.
#' @param fours_thresholds Optional numeric vector of batter fours thresholds.
#' @param sixes_thresholds Optional numeric vector of batter sixes thresholds.
#' @param total_boundaries_thresholds Optional numeric vector of total boundaries thresholds.
#' @param wickets_thresholds Numeric vector of bowler wickets thresholds
#'   (default `c(1L, 2L, 3L)`).
#' @param dist Distributional family override: `"auto"` (default, uses OOS-best
#'   per target: ZINB for runs/4s/total boundaries, NegBin for 6s and wickets),
#'   `"zinb"`, `"negbin"`, or `"poisson"`.
#' @param use_cross_format_prior Logical. If `TRUE` (default), applies the
#'   strictly `<= 2023` OOS-validated causal cross-format Empirical-Bayes
#'   batting prior for low-sample batters (`bat_innings < 20`) whenever
#'   cross-format `v4.1` rating columns are present in `xi`. Strictly zero
#'   effect for batters with `bat_innings >= 20` or when `bat_innings` is omitted.
#'
#' @return A named list with:
#'   \describe{
#'     \item{`batting`}{`data.frame` of batter projections and calibrated runs,
#'       fours, sixes, and total boundaries probabilities + fair decimal odds.}
#'     \item{`bowling`}{`data.frame` of bowler projections and calibrated
#'       wickets probabilities + fair decimal odds (for all players in `xi`,
#'       with zero probabilities for `expected_overs <= 0`).}
#'     \item{`meta`}{List of format, gender, distribution mode, and context multipliers.}
#'   }
#' @export
score_cricket_player_props <- function(xi,
                                       format = c("t20", "odi"),
                                       gender = c("male", "female"),
                                       venue_run_mult = 1.0,
                                       venue_wicket_mult = 1.0,
                                       venue_boundary_mult = 1.0,
                                       opp_bowl_strength = 0.0,
                                       opp_bat_strength = 0.0,
                                       is_chase = FALSE,
                                       runs_thresholds = NULL,
                                       fours_thresholds = NULL,
                                       sixes_thresholds = NULL,
                                       total_boundaries_thresholds = NULL,
                                       wickets_thresholds = c(1L, 2L, 3L),
                                       dist = c("auto", "zinb", "negbin", "poisson"),
                                       use_cross_format_prior = TRUE) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  dist <- match.arg(dist)

  df <- as.data.frame(xi, stringsAsFactors = FALSE)
  n <- nrow(df)
  if (n == 0L) {
    stop("`xi` must contain at least 1 player row.", call. = FALSE)
  }

  v_run <- max(as.numeric(venue_run_mult)[1L], 0.25)
  v_wkt <- max(as.numeric(venue_wicket_mult)[1L], 0.25)
  v_bnd <- max(as.numeric(venue_boundary_mult)[1L], 0.25)
  opp_bwl <- if (is.finite(as.numeric(opp_bowl_strength)[1L])) as.numeric(opp_bowl_strength)[1L] else 0.0
  opp_bat <- if (is.finite(as.numeric(opp_bat_strength)[1L])) as.numeric(opp_bat_strength)[1L] else 0.0
  chase_num <- as.numeric(isTRUE(is_chase))

  params <- default_cricket_props_dist_params(format = format, gender = gender)
  cf <- params$v41_coefs

  # Helper to extract optional numeric column safely
  get_num <- function(col, default = 0.0) {
    if (!col %in% names(df)) return(rep(as.numeric(default), n))
    v <- suppressWarnings(as.numeric(df[[col]]))
    v[!is.finite(v)] <- as.numeric(default)
    v
  }

  player_id <- if ("player_id" %in% names(df)) {
    as.character(df$player_id)
  } else if ("player" %in% names(df)) {
    as.character(df$player)
  } else {
    paste0("P", seq_len(n))
  }
  player_name <- if ("player_name" %in% names(df)) {
    as.character(df$player_name)
  } else if ("player" %in% names(df)) {
    as.character(df$player)
  } else {
    player_id
  }

  bat_pos <- if ("batting_position" %in% names(df)) {
    p <- suppressWarnings(as.integer(df$batting_position))
    p[is.na(p) | p < 1L] <- seq_len(n)[is.na(p) | p < 1L]
    pmin(p, 11L)
  } else {
    pmin(seq_len(n), 11L)
  }
  bat_slot <- .bat_pos_to_prop_slot(bat_pos)
  is_opener <- as.numeric(bat_pos <= 2L)
  s_mid45 <- as.numeric(bat_slot == "MID45")
  s_low67 <- as.numeric(bat_slot == "LOW67")
  s_tail8p <- as.numeric(bat_slot == "TAIL8P")

  bat_run_r <- get_num("bat_run_rating", 0.0)
  bat_wkt_r <- get_num("bat_wkt_rating", 0.0)
  bowl_wkt_r <- get_num("bowl_wkt_rating", 0.0)
  bowl_econ_r <- get_num("bowl_econ_rating", 0.0)
  is_spin <- as.numeric(get_num("is_spin", 0.0) > 0)
  is_defending <- as.numeric(get_num("is_defending", 0.0) > 0)

  exp_overs <- if ("expected_overs" %in% names(df)) {
    ov <- suppressWarnings(as.numeric(df$expected_overs))
    ov[!is.finite(ov) | ov < 0.0] <- 0.0
    pmin(ov, params$max_bowler_overs)
  } else {
    rep(0.0, n)
  }

  # ------------------------------------------------------------------
  # 1. Expected Batter Runs, Fours, Sixes (log-linear v4.1 + xfmt EB + venue/opp)
  # ------------------------------------------------------------------
  xfmt_eb <- if (isTRUE(use_cross_format_prior)) {
    .calc_xfmt_bat_eb_prior(df, params$cross_format_eb_prior, n)
  } else {
    list(gate = rep(0.0, n), delta_runs = rep(0.0, n), delta_4s = rep(0.0, n), delta_6s = rep(0.0, n))
  }

  # Bowler-friendly pitch (v_wkt > 1) reduces batter survival modestly (v_wkt^-0.35)
  wkt_bat_drag <- v_wkt^(-0.35)
  eta_runs <- cf$runs$intercept +
    cf$runs$slot_MID45 * s_mid45 +
    cf$runs$slot_LOW67 * s_low67 +
    cf$runs$slot_TAIL8P * s_tail8p +
    cf$runs$is_opener * is_opener +
    cf$runs$is_chase * chase_num +
    cf$runs$bat_run_rating * bat_run_r +
    cf$runs$bat_wkt_rating * bat_wkt_r +
    cf$runs$opp_bowl_strength * opp_bwl +
    xfmt_eb$delta_runs
  mu_runs <- exp(pmin(pmax(eta_runs, -6.0), 6.0)) * v_run * wkt_bat_drag

  eta_4s <- cf$fours$intercept +
    cf$fours$slot_MID45 * s_mid45 +
    cf$fours$slot_LOW67 * s_low67 +
    cf$fours$slot_TAIL8P * s_tail8p +
    cf$fours$is_opener * is_opener +
    cf$fours$is_chase * chase_num +
    cf$fours$bat_run_rating * bat_run_r +
    cf$fours$bat_wkt_rating * bat_wkt_r +
    cf$fours$opp_bowl_strength * opp_bwl +
    xfmt_eb$delta_4s
  mu_4s <- exp(pmin(pmax(eta_4s, -6.0), 4.5)) * v_bnd * (v_run^0.35) * (wkt_bat_drag^0.7)

  eta_6s <- cf$sixes$intercept +
    cf$sixes$slot_MID45 * s_mid45 +
    cf$sixes$slot_LOW67 * s_low67 +
    cf$sixes$slot_TAIL8P * s_tail8p +
    cf$sixes$is_opener * is_opener +
    cf$sixes$is_chase * chase_num +
    cf$sixes$bat_run_rating * bat_run_r +
    cf$sixes$bat_wkt_rating * bat_wkt_r +
    cf$sixes$opp_bowl_strength * opp_bwl +
    xfmt_eb$delta_6s
  mu_6s <- exp(pmin(pmax(eta_6s, -6.0), 4.0)) * v_bnd * (v_run^0.45) * (wkt_bat_drag^0.5)

  # Apply optional direct mean overrides if provided in xi
  if ("mu_runs" %in% names(df)) {
    ov_r <- suppressWarnings(as.numeric(df$mu_runs))
    use <- is.finite(ov_r) & ov_r >= 0.0
    mu_runs[use] <- ov_r[use]
  }
  if ("mu_4s" %in% names(df)) {
    ov_4 <- suppressWarnings(as.numeric(df$mu_4s))
    use <- is.finite(ov_4) & ov_4 >= 0.0
    mu_4s[use] <- ov_4[use]
  }
  if ("mu_6s" %in% names(df)) {
    ov_6 <- suppressWarnings(as.numeric(df$mu_6s))
    use <- is.finite(ov_6) & ov_6 >= 0.0
    mu_6s[use] <- ov_6[use]
  }

  # ------------------------------------------------------------------
  # 2. Expected Bowler Wickets (overs offset + log-linear v4.1 + venue/opp)
  # ------------------------------------------------------------------
  eta_wkts <- cf$wickets$intercept +
    cf$wickets$is_spin * is_spin +
    cf$wickets$is_defending * is_defending +
    cf$wickets$bowl_wkt_rating * bowl_wkt_r +
    cf$wickets$bowl_econ_rating * bowl_econ_r +
    cf$wickets$opp_bat_strength * opp_bat
  mu_wkts <- ifelse(
    exp_overs > 0.0,
    exp_overs * exp(pmin(pmax(eta_wkts, -6.0), 3.0)) * v_wkt,
    0.0
  )
  if ("mu_wkts" %in% names(df)) {
    ov_w <- suppressWarnings(as.numeric(df$mu_wkts))
    use <- is.finite(ov_w) & ov_w >= 0.0
    mu_wkts[use] <- ov_w[use]
  }

  # ------------------------------------------------------------------
  # 3. Resolve Distributional Parameters According to `dist` Mode
  # ------------------------------------------------------------------
  pick_disp <- function(spec, slot_mode = TRUE) {
    if (dist == "poisson") {
      return(list(size = rep(Inf, n), zero_prob = rep(0.0, n)))
    }
    use_zi <- if (dist == "auto") identical(spec$recommended, "zinb") else identical(dist, "zinb")
    if (slot_mode && !is.null(spec$by_slot)) {
      .resolve_slot_disp(spec, bat_pos, n, use_zi = use_zi)
    } else {
      list(
        size = rep(if (use_zi) spec$global$zinb_size else spec$global$nb_size, n),
        zero_prob = rep(if (use_zi) spec$global$zinb_pi0 else 0.0, n)
      )
    }
  }

  d_runs <- pick_disp(params$dispersion$runs, slot_mode = TRUE)
  d_4s <- pick_disp(params$dispersion$fours, slot_mode = TRUE)
  d_6s <- pick_disp(params$dispersion$sixes, slot_mode = TRUE)
  d_bnd <- pick_disp(params$dispersion$boundaries, slot_mode = TRUE)
  d_wkts <- pick_disp(params$dispersion$wickets, slot_mode = FALSE)

  runs_dist <- predict_batter_runs_dist(
    mu = mu_runs,
    size = d_runs$size,
    zero_prob = d_runs$zero_prob,
    thresholds = runs_thresholds,
    format = format,
    gender = gender
  )
  # Prefix runs probability/odds columns cleanly for combined batting table
  r_prob_cols <- grep("^(p_|fair_odds_)", names(runs_dist), value = TRUE)
  r_prob_cols <- setdiff(r_prob_cols, "p_duck")
  runs_renamed <- runs_dist[, r_prob_cols, drop = FALSE]
  names(runs_renamed) <- sub("^p_", "p_runs_", sub("^fair_odds_", "fair_odds_runs_", names(runs_renamed)))

  bnd_dist <- predict_batter_boundaries_dist(
    mu_4s = mu_4s,
    mu_6s = mu_6s,
    size_4s = d_4s$size,
    zero_prob_4s = d_4s$zero_prob,
    size_6s = d_6s$size,
    zero_prob_6s = d_6s$zero_prob,
    size_total = d_bnd$size,
    zero_prob_total = d_bnd$zero_prob,
    fours_thresholds = fours_thresholds,
    sixes_thresholds = sixes_thresholds,
    total_thresholds = total_boundaries_thresholds,
    format = format,
    gender = gender
  )
  b_prob_cols <- grep("^(p_|fair_odds_)", names(bnd_dist), value = TRUE)

  batting_df <- cbind(
    data.frame(
      player_id = player_id,
      player_name = player_name,
      batting_position = bat_pos,
      bat_slot = bat_slot,
      bat_run_rating = bat_run_r,
      bat_wkt_rating = bat_wkt_r,
      xfmt_prior_weight = xfmt_eb$gate,
      mu_runs = runs_dist$mu,
      size_runs = runs_dist$size,
      zero_prob_runs = runs_dist$zero_prob,
      p_duck = runs_dist$p_duck,
      mu_4s = bnd_dist$mu_4s,
      mu_6s = bnd_dist$mu_6s,
      mu_boundaries = bnd_dist$mu_total,
      stringsAsFactors = FALSE
    ),
    runs_renamed,
    bnd_dist[, b_prob_cols, drop = FALSE]
  )

  wkts_dist <- predict_bowler_wickets_dist(
    mu_wkts = mu_wkts,
    size = d_wkts$size,
    thresholds = wickets_thresholds,
    zero_prob = d_wkts$zero_prob,
    format = format,
    gender = gender
  )
  w_prob_cols <- grep("^(p_|fair_odds_)", names(wkts_dist), value = TRUE)
  w_prob_cols <- setdiff(w_prob_cols, "p_wicketless")
  wkts_renamed <- wkts_dist[, w_prob_cols, drop = FALSE]
  names(wkts_renamed) <- sub("^p_", "p_wickets_", sub("^fair_odds_", "fair_odds_wickets_", names(wkts_renamed)))

  bowling_df <- cbind(
    data.frame(
      player_id = player_id,
      player_name = player_name,
      expected_overs = exp_overs,
      bowl_wkt_rating = bowl_wkt_r,
      bowl_econ_rating = bowl_econ_r,
      mu_wkts = wkts_dist$mu_wkts,
      size_wkts = wkts_dist$size,
      zero_prob_wkts = wkts_dist$zero_prob,
      p_wicketless = wkts_dist$p_wicketless,
      stringsAsFactors = FALSE
    ),
    wkts_renamed
  )

  list(
    batting = batting_df,
    bowling = bowling_df,
    meta = list(
      format = format,
      gender = gender,
      dist = dist,
      venue_run_mult = v_run,
      venue_wicket_mult = v_wkt,
      venue_boundary_mult = v_bnd,
      opp_bowl_strength = opp_bwl,
      opp_bat_strength = opp_bat,
      is_chase = isTRUE(is_chase),
      use_cross_format_prior = isTRUE(use_cross_format_prior)
    )
  )
}
