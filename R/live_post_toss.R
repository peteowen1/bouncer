#' Live T-15m Post-Toss & Confirmed-XI Ingestion and Re-Pricing Pipeline
#'
#' Parses live pre-match toss outcomes and confirmed Playing XIs from
#' ESPNcricinfo (`__NEXT_DATA__` SSR payload) or Fox Sports (`details.json` +
#' `players.json`), aligns team orientation with pre-match predictions, and
#' re-prices win probabilities via [reprice_cricket_post_toss()] (including
#' empirical-Bayes venue chase bias, weather dew/swing, confirmed-XI strength
#' delta, OOS-validated T20 XI age bias, and back-to-back fatigue).
#'
#' @name live-post-toss
NULL

# Internal normalizer for cricket team name matching across feeds
.norm_cricket_team <- function(x) {
  s <- tolower(trimws(as.character(x %||% "")))
  s <- gsub("\\b(men|women|xi|1st xi|cricket team)\\b", "", s)
  s <- gsub("[^a-z0-9]+", " ", s)
  trimws(gsub("\\s+", " ", s))
}

.parse_cricinfo_choice <- function(choice) {
  if (is.null(choice) || length(choice) == 0L || is.na(choice)) return(NA_character_)
  ch <- tolower(trimws(as.character(choice)))
  if (ch %in% c("1", "bat", "batting", "elected to bat")) return("bat")
  if (ch %in% c("2", "field", "bowl", "fielding", "bowling", "chase", "elected to field", "elected to bowl")) return("field")
  NA_character_
}

.extract_cricinfo_dob <- function(player_obj) {
  dob <- player_obj$dateOfBirth
  if (is.null(dob)) return(NA_character_)
  if (is.character(dob) && nzchar(dob)) return(substr(dob, 1, 10))
  if (is.list(dob) && !is.null(dob$year) && !is.null(dob$month) && !is.null(dob$date)) {
    return(sprintf("%04d-%02d-%02d", as.integer(dob$year), as.integer(dob$month), as.integer(dob$date)))
  }
  NA_character_
}

#' Fetch and Parse Live Toss & Confirmed Playing XI from ESPNcricinfo
#'
#' Downloads a live match page (`espncricinfo.com` / `cricinfo.com`) via
#' `httr2` (or reads a local saved HTML/JSON file when `url_or_path` points to
#' an existing file) and extracts toss + confirmed Playing XI via
#' [parse_cricinfo_live_toss()].
#'
#' @param url_or_path Full ESPNcricinfo match URL or local `.html`/`.json` path.
#' @param match_id Optional fallback match ID string.
#' @param timeout_sec HTTP request timeout in seconds (default `15`).
#' @return Standardized live post-toss list from [parse_cricinfo_live_toss()],
#'   or `NULL` (with warning) if unreachable/blocked.
#' @export
fetch_cricinfo_live_toss <- function(url_or_path, match_id = NA_character_, timeout_sec = 15) {
  if (is.character(url_or_path) && length(url_or_path) == 1L && file.exists(url_or_path)) {
    raw_txt <- paste(readLines(url_or_path, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
    return(parse_cricinfo_live_toss(raw_txt, match_id = match_id))
  }
  tryCatch({
    resp <- httr2::request(url_or_path) |>
      httr2::req_headers(
        `User-Agent` = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        `Accept` = "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8"
      ) |>
      httr2::req_timeout(timeout_sec) |>
      httr2::req_retry(max_tries = 2L, backoff = ~ 1.5) |>
      httr2::req_perform()
    parse_cricinfo_live_toss(httr2::resp_body_string(resp), match_id = match_id)
  }, error = function(e) {
    cli::cli_warn(
      "Live Cricinfo fetch failed for {.val {url_or_path}} (match_id={.val {match_id}}): {conditionMessage(e)}; returning NULL."
    )
    NULL
  })
}

#' Parse Live Toss & Confirmed Playing XI from ESPNcricinfo `__NEXT_DATA__`
#'
#' Accepts either a raw HTML page string containing `<script id="__NEXT_DATA__">`,
#' a JSON string, or an already-parsed nested list (`simplifyVector = FALSE`).
#'
#' @param next_data HTML string, JSON string, or parsed list from ESPNcricinfo.
#' @param match_id Optional fallback match ID string.
#' @return Standardized named list with `source`, `match_id`, `team1_id`,
#'   `team1_name`, `team2_id`, `team2_name`, `venue_name`, `toss_winner`
#'   (`"team1"`, `"team2"`, or `NA_character_`), `toss_decision` (`"bat"`,
#'   `"field"`, or `NA_character_`), `xi_team1`, `xi_team2`, `xi_team1_names`,
#'   `xi_team2_names`, `xi_team1_dob`, `xi_team2_dob`, `xi_confirmed`.
#' @export
parse_cricinfo_live_toss <- function(next_data, match_id = NA_character_) {
  nd <- next_data
  if (is.character(nd) && length(nd) == 1L) {
    txt <- nd
    m <- regmatches(txt, regexec('<script[^>]*id="__NEXT_DATA__"[^>]*>([\\s\\S]*?)</script>', txt, perl = TRUE))[[1]]
    if (length(m) >= 2L) txt <- m[2]
    nd <- jsonlite::fromJSON(txt, simplifyVector = FALSE)
  }
  if (!is.list(nd)) {
    cli::cli_abort("{.arg next_data} must be an HTML/JSON string or parsed list.")
  }

  data_node <- nd$props$appPageProps$data %||% nd$data %||% nd
  match_obj <- data_node$match %||% list()
  content_obj <- data_node$content %||% list()
  teams <- match_obj$teams %||% list()

  t1_obj <- if (length(teams) >= 1L) (teams[[1]]$team %||% teams[[1]]) else list()
  t2_obj <- if (length(teams) >= 2L) (teams[[2]]$team %||% teams[[2]]) else list()

  t1_id <- as.character(t1_obj$objectId %||% t1_obj$id %||% NA_character_)
  t2_id <- as.character(t2_obj$objectId %||% t2_obj$id %||% NA_character_)
  t1_name <- as.character(t1_obj$longName %||% t1_obj$name %||% NA_character_)
  t2_name <- as.character(t2_obj$longName %||% t2_obj$name %||% NA_character_)

  tw_id <- as.character(match_obj$tossWinnerTeamId %||% NA_character_)
  toss_winner <- if (!is.na(tw_id) && !is.na(t1_id) && identical(tw_id, t1_id)) {
    "team1"
  } else if (!is.na(tw_id) && !is.na(t2_id) && identical(tw_id, t2_id)) {
    "team2"
  } else {
    NA_character_
  }
  toss_decision <- .parse_cricinfo_choice(match_obj$tossWinnerChoice)

  # Extract confirmed Playing XIs from content.matchPlayers.teamPlayers
  tp_list <- content_obj$matchPlayers$teamPlayers %||% list()
  extract_xi <- function(target_id, target_name) {
    for (tp in tp_list) {
      tid <- as.character(tp$team$objectId %||% tp$team$id %||% NA_character_)
      tnm <- as.character(tp$team$longName %||% tp$team$name %||% NA_character_)
      matched <- (!is.na(target_id) && !is.na(tid) && identical(tid, target_id)) ||
        (!is.na(target_name) && !is.na(tnm) && .norm_cricket_team(tnm) == .norm_cricket_team(target_name))
      if (!matched) next
      players <- tp$players %||% list()
      ids <- character(); nms <- character(); dobs <- character()
      for (entry in players) {
        role_type <- tolower(as.character(entry$playerRoleType %||% ""))
        # Skip non-playing bench/substitutes if explicitly flagged
        if (nzchar(role_type) && grepl("absent|bench|reserve|concussion_out|substitute", role_type)) next
        p <- entry$player %||% entry
        pid <- as.character(p$objectId %||% p$id %||% NA_character_)
        pnm <- as.character(p$longName %||% p$name %||% NA_character_)
        if (!is.na(pid) || !is.na(pnm)) {
          ids <- c(ids, if (!is.na(pid)) pid else pnm)
          nms <- c(nms, if (!is.na(pnm)) pnm else pid)
          dobs <- c(dobs, .extract_cricinfo_dob(p))
        }
      }
      return(list(ids = ids, names = nms, dobs = dobs))
    }
    list(ids = character(), names = character(), dobs = character())
  }

  xi1 <- extract_xi(t1_id, t1_name)
  xi2 <- extract_xi(t2_id, t2_name)
  mid_out <- as.character(match_obj$objectId %||% match_obj$id %||% match_id)

  list(
    source = "cricinfo",
    match_id = mid_out,
    team1_id = t1_id,
    team1_name = t1_name,
    team2_id = t2_id,
    team2_name = t2_name,
    venue_name = as.character(match_obj$ground$longName %||% match_obj$ground$name %||% NA_character_),
    toss_winner = toss_winner,
    toss_decision = toss_decision,
    xi_team1 = xi1$ids,
    xi_team2 = xi2$ids,
    xi_team1_names = xi1$names,
    xi_team2_names = xi2$names,
    xi_team1_dob = xi1$dobs,
    xi_team2_dob = xi2$dobs,
    xi_confirmed = (length(xi1$ids) >= 11L && length(xi2$ids) >= 11L)
  )
}

#' Parse Live Toss & Confirmed Playing XI from Fox Sports Match Payloads
#'
#' Converts Fox Sports `details.json` and `players.json` (either raw parsed JSON
#' lists or data frames from [parse_fox_details()] / [parse_fox_players()]) into
#' the standard live post-toss structure consumed by [update_predictions_post_toss()].
#'
#' @param details_data Parsed JSON list from Fox `details.json`, or single-row
#'   data frame from `parse_fox_details()`.
#' @param players_data Optional parsed JSON list from Fox `players.json`, or
#'   data frame from `parse_fox_players()`.
#' @param match_id Match ID string.
#' @return Standardized named list matching [parse_cricinfo_live_toss()].
#' @export
parse_fox_live_toss <- function(details_data, players_data = NULL, match_id = NA_character_) {
  det_df <- if (is.data.frame(details_data)) details_data else parse_fox_details(details_data, match_id)
  if (is.null(det_df) || nrow(det_df) == 0L) {
    cli::cli_abort("Could not parse Fox Sports details payload for match_id = {match_id}.")
  }

  t1_id <- as.character(det_df$team_a_id[1] %||% NA_character_)
  t2_id <- as.character(det_df$team_b_id[1] %||% NA_character_)
  t1_name <- as.character(det_df$team_a_name[1] %||% NA_character_)
  t2_name <- as.character(det_df$team_b_name[1] %||% NA_character_)

  tw_id <- as.character(det_df$toss_winner_id[1] %||% NA_character_)
  toss_winner <- if (!is.na(tw_id) && !is.na(t1_id) && identical(tw_id, t1_id)) {
    "team1"
  } else if (!is.na(tw_id) && !is.na(t2_id) && identical(tw_id, t2_id)) {
    "team2"
  } else {
    NA_character_
  }

  eb <- det_df$toss_elected_bat[1]
  toss_decision <- if (is.na(toss_winner) || is.null(eb) || is.na(eb)) {
    NA_character_
  } else if (isTRUE(eb)) {
    "bat"
  } else {
    "field"
  }

  xi1_ids <- character(); xi2_ids <- character()
  xi1_nms <- character(); xi2_nms <- character()
  if (!is.null(players_data)) {
    pl_df <- if (is.data.frame(players_data)) players_data else parse_fox_players(players_data, match_id)
    if (!is.null(pl_df) && nrow(pl_df) > 0L) {
      starters <- if ("is_interchange" %in% names(pl_df)) pl_df[!isTRUE(pl_df$is_interchange) & !is.na(pl_df$is_interchange) & !pl_df$is_interchange, , drop = FALSE] else pl_df
      if (nrow(starters) == 0L) starters <- pl_df
      p_tid <- as.character(starters$team_id)
      m1 <- !is.na(t1_id) & p_tid == t1_id
      m2 <- !is.na(t2_id) & p_tid == t2_id
      xi1_ids <- as.character(starters$player_id[m1])
      xi2_ids <- as.character(starters$player_id[m2])
      xi1_nms <- as.character(starters$full_name[m1])
      xi2_nms <- as.character(starters$full_name[m2])
    }
  }

  list(
    source = "fox",
    match_id = as.character(det_df$match_id[1] %||% match_id),
    team1_id = t1_id,
    team1_name = t1_name,
    team2_id = t2_id,
    team2_name = t2_name,
    venue_name = as.character(det_df$venue_name[1] %||% NA_character_),
    toss_winner = toss_winner,
    toss_decision = toss_decision,
    xi_team1 = xi1_ids,
    xi_team2 = xi2_ids,
    xi_team1_names = xi1_nms,
    xi_team2_names = xi2_nms,
    xi_team1_dob = rep(NA_character_, length(xi1_ids)),
    xi_team2_dob = rep(NA_character_, length(xi2_ids)),
    xi_confirmed = (length(xi1_ids) >= 11L && length(xi2_ids) >= 11L)
  )
}

#' Update Pre-Match Cricket Predictions with Live Post-Toss & Confirmed-XI Info
#'
#' Re-prices one or more pre-match predictions using live toss/XI structures from
#' [parse_cricinfo_live_toss()] or [parse_fox_live_toss()], automatically
#' handling reversed team ordering between feeds.
#'
#' @param pre_preds Data frame with `match_id`, `team1`, `team2`, `prob_team1`
#'   (or `win_prob_team1`), and optional `format` (default `"t20"`), `venue`,
#'   `match_date`, `team1_rest_days`, `team2_rest_days`, `base_innings_runs`.
#' @param live_info Either a single live-toss list or a list of live-toss lists
#'   (matched by `match_id`, or by team-pair name if `match_id` is absent).
#' @param player_ratings Optional data frame with `id_col`, `bat_col`, `bowl_col`
#'   for [compute_confirmed_xi_delta()].
#' @param expected_xis Optional named list mapping `team_name` (or `match_id::team_name`)
#'   to character vector of expected player IDs.
#' @param venue_stats Optional data frame with `venue`, `venue_chase_rate`,
#'   `venue_matches`.
#' @param player_dob Optional data frame with `player_id` and `dob` (`Date` or
#'   `YYYY-MM-DD` character) for computing T20 XI mean age differential.
#' @param weather_df Optional data frame with `match_id` (or `venue`), `dew_index`,
#'   `swing_index`.
#' @param id_col,bat_col,bowl_col Column names passed to [compute_confirmed_xi_delta()].
#' @return Copy of `pre_preds` with post-toss columns appended:
#'   `prob_team1_post_toss`, `prob_team2_post_toss`, `fair_odds_team1_post_toss`,
#'   `fair_odds_team2_post_toss`, `post_toss_shift_pp`, `toss_logit_shift`,
#'   `xi_logit_shift`, `context_logit_shift`, `toss_applied`, `xi_confirmed`,
#'   `team1_bats_first`.
#' @export
update_predictions_post_toss <- function(pre_preds,
                                         live_info,
                                         player_ratings = NULL,
                                         expected_xis = NULL,
                                         venue_stats = NULL,
                                         player_dob = NULL,
                                         weather_df = NULL,
                                         id_col = "player_id",
                                         bat_col = "bat_raa",
                                         bowl_col = "bowl_raa") {
  df <- as.data.frame(pre_preds, stringsAsFactors = FALSE)
  if (nrow(df) == 0L) return(df)

  prob_col <- if ("prob_team1" %in% names(df)) "prob_team1" else if ("win_prob_team1" %in% names(df)) "win_prob_team1" else {
    cli::cli_abort("{.arg pre_preds} must include a {.val prob_team1} or {.val win_prob_team1} column.")
  }

  # Normalize live_info into a list of records
  live_list <- if (is.null(live_info)) {
    list()
  } else if (is.list(live_info) && !is.null(live_info$source)) {
    list(live_info)
  } else {
    live_info
  }

  # Optional DOB lookup map (player_id -> Date)
  dob_map <- NULL
  if (!is.null(player_dob) && nrow(player_dob) > 0L && all(c("player_id", "dob") %in% names(player_dob))) {
    dob_map <- stats::setNames(as.Date(player_dob$dob), as.character(player_dob$player_id))
  }

  mean_xi_age <- function(ids, dobs, ref_date) {
    if (is.null(ref_date) || length(ref_date) == 0L || is.na(ref_date)) return(NA_real_)
    d_vec <- as.Date(dobs)
    if (!is.null(dob_map) && length(ids) > 0L) {
      fill_idx <- is.na(d_vec)
      if (any(fill_idx)) {
        d_vec[fill_idx] <- unname(dob_map[as.character(ids[fill_idx])])
      }
    }
    valid <- d_vec[!is.na(d_vec)]
    if (length(valid) < 5L) return(NA_real_)
    mean(as.numeric(ref_date - valid) / 365.25)
  }

  find_live_match <- function(mid, t1, t2) {
    n1 <- .norm_cricket_team(t1); n2 <- .norm_cricket_team(t2)
    for (rec in live_list) {
      if (is.null(rec)) next
      if (!is.na(mid) && !is.na(rec$match_id) && identical(as.character(mid), as.character(rec$match_id))) {
        return(rec)
      }
      rn1 <- .norm_cricket_team(rec$team1_name); rn2 <- .norm_cricket_team(rec$team2_name)
      if (nzchar(n1) && nzchar(n2) && ((rn1 == n1 && rn2 == n2) || (rn1 == n2 && rn2 == n1))) {
        return(rec)
      }
    }
    NULL
  }

  n <- nrow(df)
  out_p1 <- numeric(n); out_p2 <- numeric(n)
  out_fo1 <- numeric(n); out_fo2 <- numeric(n)
  out_shift_pp <- numeric(n)
  out_toss_sh <- numeric(n); out_xi_sh <- numeric(n); out_ctx_sh <- numeric(n)
  out_toss_ok <- logical(n); out_xi_ok <- logical(n); out_t1_bat <- rep(NA, n)
  out_b2b_diff <- rep(NA_real_, n)

  for (i in seq_len(n)) {
    p0 <- as.numeric(df[[prob_col]][i])
    mid <- if ("match_id" %in% names(df)) df$match_id[i] else NA_character_
    t1 <- as.character(df$team1[i])
    t2 <- as.character(df$team2[i])
    fmt_raw <- tolower(as.character(if ("format" %in% names(df)) df$format[i] else "t20"))
    fmt <- if (grepl("odi", fmt_raw)) "odi" else "t20"
    if ("match_date" %in% names(df) && !is.na(df$match_date[i])) {
      m_date <- as.Date(df$match_date[i])
    } else {
      m_date <- as.Date(NA)
      cli::cli_warn(
        "Missing or NA `match_date` for match_id={.val {mid}} ({t1} vs {t2}); leaving `m_date` as NA (skipping XI age adjustment rather than fabricating Sys.Date())."
      )
    }

    rec <- find_live_match(mid, t1, t2)

    # Align orientation if live feed lists team2 first
    swapped <- FALSE
    tw <- NA_character_; td <- NA_character_
    xi1 <- character(); xi2 <- character()
    dob1 <- character(); dob2 <- character()
    xi_conf <- FALSE
    venue_nm <- if ("venue" %in% names(df)) as.character(df$venue[i]) else NA_character_

    if (!is.null(rec)) {
      if (is.na(venue_nm) || !nzchar(venue_nm)) venue_nm <- rec$venue_name
      if (.norm_cricket_team(rec$team1_name) == .norm_cricket_team(t2) &&
          .norm_cricket_team(rec$team2_name) == .norm_cricket_team(t1)) {
        swapped <- TRUE
      }
      if (!swapped) {
        tw <- rec$toss_winner
        td <- rec$toss_decision
        xi1 <- rec$xi_team1; xi2 <- rec$xi_team2
        dob1 <- rec$xi_team1_dob; dob2 <- rec$xi_team2_dob
      } else {
        tw <- if (identical(rec$toss_winner, "team1")) "team2" else if (identical(rec$toss_winner, "team2")) "team1" else NA_character_
        td <- rec$toss_decision
        xi1 <- rec$xi_team2; xi2 <- rec$xi_team1
        dob1 <- rec$xi_team2_dob; dob2 <- rec$xi_team1_dob
      }
      xi_conf <- isTRUE(rec$xi_confirmed)
    }

    # Venue chase prior
    v_rate <- 0.50; v_n <- 0L
    if (!is.null(venue_stats) && nrow(venue_stats) > 0L && !is.na(venue_nm) && nzchar(venue_nm)) {
      v_hit <- which(tolower(trimws(as.character(venue_stats$venue))) == tolower(trimws(venue_nm)))
      if (length(v_hit) > 0L) {
        v_rate <- as.numeric(venue_stats$venue_chase_rate[v_hit[1]])
        v_n <- as.integer(venue_stats$venue_matches[v_hit[1]])
      }
    }

    # Weather dew / swing
    dew_v <- 0.0; swg_v <- 0.0
    if (!is.null(weather_df) && nrow(weather_df) > 0L) {
      w_hit <- integer()
      if ("match_id" %in% names(weather_df) && !is.na(mid)) {
        w_hit <- which(as.character(weather_df$match_id) == as.character(mid))
      }
      if (length(w_hit) == 0L && "venue" %in% names(weather_df) && !is.na(venue_nm)) {
        w_hit <- which(tolower(trimws(as.character(weather_df$venue))) == tolower(trimws(venue_nm)))
      }
      if (length(w_hit) > 0L) {
        if ("dew_index" %in% names(weather_df)) dew_v <- as.numeric(weather_df$dew_index[w_hit[1]] %||% 0.0)
        if ("swing_index" %in% names(weather_df)) swg_v <- as.numeric(weather_df$swing_index[w_hit[1]] %||% 0.0)
      }
    }

    # Confirmed XI vs expected XI delta
    d1_bat <- 0.0; d1_bwl <- 0.0; d2_bat <- 0.0; d2_bwl <- 0.0
    if (xi_conf && !is.null(player_ratings) && !is.null(expected_xis)) {
      exp1 <- expected_xis[[paste0(mid, "::", t1)]] %||% expected_xis[[t1]]
      exp2 <- expected_xis[[paste0(mid, "::", t2)]] %||% expected_xis[[t2]]
      if (!is.null(exp1) && length(exp1) > 0L) {
        dx1 <- compute_confirmed_xi_delta(xi1, exp1, player_ratings, id_col = id_col, bat_col = bat_col, bowl_col = bowl_col)
        d1_bat <- dx1$delta_bat; d1_bwl <- dx1$delta_bowl
      }
      if (!is.null(exp2) && length(exp2) > 0L) {
        dx2 <- compute_confirmed_xi_delta(xi2, exp2, player_ratings, id_col = id_col, bat_col = bat_col, bowl_col = bowl_col)
        d2_bat <- dx2$delta_bat; d2_bwl <- dx2$delta_bowl
      }
    }

    # T20 XI age differential (auto-gated to T20 inside reprice_cricket_post_toss)
    age_diff <- NA_real_
    if (xi_conf && !is.na(m_date)) {
      a1 <- mean_xi_age(xi1, dob1, m_date)
      a2 <- mean_xi_age(xi2, dob2, m_date)
      if (is.finite(a1) && is.finite(a2)) age_diff <- a1 - a2
    }

    # Back-to-back fatigue differential (preserve NA when rest days are missing; never silently fabricate 0)
    b2b_d <- NA_real_
    if (all(c("team1_rest_days", "team2_rest_days") %in% names(df))) {
      r1 <- suppressWarnings(as.numeric(df$team1_rest_days[i]))
      r2 <- suppressWarnings(as.numeric(df$team2_rest_days[i]))
      if (is.finite(r1) && is.finite(r2)) {
        b2b_d <- as.numeric(r1 <= 2) - as.numeric(r2 <= 2)
      } else {
        cli::cli_warn(
          "Missing or non-finite rest days for match_id={.val {mid}} ({t1} vs {t2}); keeping `b2b_diff` as NA (no back-to-back adjustment applied)."
        )
      }
    } else {
      cli::cli_warn(
        "Rest-day columns (`team1_rest_days`, `team2_rest_days`) absent for match_id={.val {mid}} ({t1} vs {t2}); keeping `b2b_diff` as NA (no back-to-back adjustment applied)."
      )
    }
    out_b2b_diff[i] <- b2b_d

    rp <- reprice_cricket_post_toss(
      p_team1_pre = p0,
      toss_winner = tw,
      toss_decision = td,
      venue_chase_rate = v_rate,
      venue_matches = v_n,
      dew_index = dew_v,
      swing_index = swg_v,
      xi_delta_team1_bat = d1_bat,
      xi_delta_team1_bowl = d1_bwl,
      xi_delta_team2_bat = d2_bat,
      xi_delta_team2_bowl = d2_bwl,
      xi_age_diff = age_diff,
      b2b_diff = b2b_d,
      format = fmt
    )

    out_p1[i] <- rp$p_team1
    out_p2[i] <- rp$p_team2
    out_fo1[i] <- rp$fair_odds_1
    out_fo2[i] <- rp$fair_odds_2
    out_shift_pp[i] <- 100.0 * (rp$p_team1 - p0)
    out_toss_sh[i] <- rp$toss_logit_shift
    out_xi_sh[i] <- rp$xi_logit_shift
    out_ctx_sh[i] <- rp$context_logit_shift
    out_toss_ok[i] <- !is.na(rp$team1_bats_first)
    out_xi_ok[i] <- xi_conf
    out_t1_bat[i] <- rp$team1_bats_first
  }

  df$prob_team1_post_toss <- out_p1
  df$prob_team2_post_toss <- out_p2
  df$fair_odds_team1_post_toss <- out_fo1
  df$fair_odds_team2_post_toss <- out_fo2
  df$post_toss_shift_pp <- out_shift_pp
  df$toss_logit_shift <- out_toss_sh
  df$xi_logit_shift <- out_xi_sh
  df$context_logit_shift <- out_ctx_sh
  df$toss_applied <- out_toss_ok
  df$xi_confirmed <- out_xi_ok
  df$team1_bats_first <- out_t1_bat
  df$b2b_diff <- out_b2b_diff
  df
}
