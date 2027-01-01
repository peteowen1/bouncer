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

.infer_espn_format <- function(class_obj = NULL, league_name = "", matchdays_text = "") {
  pieces <- c(
    as.character(class_obj$eventType %||% ""),
    as.character(class_obj$generalClassCard %||% ""),
    as.character(class_obj$name %||% ""),
    as.character(league_name %||% ""),
    as.character(matchdays_text %||% "")
  )
  blob <- tolower(paste(pieces, collapse = " "))
  if (grepl("20-over|twenty20|\\bt20i?\\b|big bash|bbl|wbbl|ipl|wpl|psl|cpl|sa20|ilt20|super smash|vitality blast|the hundred", blob)) {
    return("t20")
  }
  if (grepl("50-over|\\bodi\\b|one[ -]?day|list a|pro50|ford trophy|marsh cup|super50|world cup league|qualifier play-off", blob)) {
    return("odi")
  }
  if (grepl("\\btest\\b|first-class|first class|3-day|4-day|5-day|sheffield shield|county championship|plunket shield|ranji", blob)) {
    return("test")
  }
  "t20"
}

.parse_espn_toss_note <- function(toss_text, status_summary = "", t1_names = character(), t2_names = character()) {
  txt <- trimws(as.character(toss_text %||% ""))
  if (!nzchar(txt)) {
    ss <- trimws(as.character(status_summary %||% ""))
    if (grepl("won toss|elected to|chose to", ss, ignore.case = TRUE)) {
      txt <- ss
    }
  }
  if (!nzchar(txt)) {
    return(list(toss_winner = NA_character_, toss_decision = NA_character_, toss_text = NA_character_))
  }

  tl <- tolower(txt)
  decision <- if (grepl("elected to bat|chose to bat|decided to bat|won toss.*bat|batted first|bat first", tl)) {
    "bat"
  } else if (grepl("elected to field|elected to bowl|chose to field|chose to bowl|decided to field|decided to bowl|won toss.*(field|bowl)|field first|bowl first", tl)) {
    "field"
  } else {
    NA_character_
  }

  # Team portion sits before comma / "elected" / "chose" / "won toss"
  team_part <- sub("(,|\\s+elected\\b|\\s+chose\\b|\\s+decided\\b|\\s+won\\s+toss\\b).*$", "", txt, ignore.case = TRUE)
  tn <- .norm_cricket_team(team_part)

  match_side <- function(cand_vec) {
    cands <- unique(.norm_cricket_team(cand_vec))
    cands <- cands[nzchar(cands)]
    if (!nzchar(tn) || length(cands) == 0L) return(FALSE)
    if (tn %in% cands) return(TRUE)
    # Token / suffix fallback (e.g. "Renegades" vs "Melbourne Renegades")
    any(vapply(cands, function(cv) {
      grepl(paste0("(^| )", tn, "( |$)"), cv) || grepl(paste0("(^| )", cv, "( |$)"), tn)
    }, logical(1L)))
  }

  m1 <- match_side(t1_names)
  m2 <- match_side(t2_names)
  winner <- if (m1 && !m2) {
    "team1"
  } else if (m2 && !m1) {
    "team2"
  } else {
    NA_character_
  }

  list(toss_winner = winner, toss_decision = decision, toss_text = txt)
}

.extract_cricinfo_match_id <- function(url_or_id) {
  s <- trimws(as.character(url_or_id %||% ""))
  if (!nzchar(s)) return(NA_character_)
  if (grepl("^[0-9]{5,9}$", s)) return(s)
  # Match ESPN summary ?event=1545498
  m_ev <- regmatches(s, regexec("[?&]event=([0-9]{5,9})", s))[[1]]
  if (length(m_ev) >= 2L) return(m_ev[2])
  # Match Cricinfo URL .../<slug>-1545498/live-cricket-score or ...-1545498.html
  m_url <- regmatches(s, regexec("-([0-9]{5,9})(?:/(?:live-cricket-score|full-scorecard|match-preview|ball-by-ball-commentary)|\\.html|$|\\?)", s, perl = TRUE))[[1]]
  if (length(m_url) >= 2L) return(m_url[2])
  NA_character_
}

.read_cache_text <- function(cache_file, ttl_sec) {
  if (is.null(cache_file) || !nzchar(cache_file) || !file.exists(cache_file)) return(NULL)
  age_s <- as.numeric(difftime(Sys.time(), file.info(cache_file)$mtime, units = "secs"))
  if (is.finite(age_s) && age_s <= as.numeric(ttl_sec)) {
    return(paste(readLines(cache_file, warn = FALSE, encoding = "UTF-8"), collapse = "\n"))
  }
  NULL
}

.write_cache_text <- function(cache_file, txt) {
  if (is.null(cache_file) || !nzchar(cache_file) || !is.character(txt) || !nzchar(txt)) return(invisible(NULL))
  dir.create(dirname(cache_file), recursive = TRUE, showWarnings = FALSE)
  tmp <- paste0(cache_file, ".tmp")
  writeLines(txt, tmp, useBytes = TRUE)
  file.rename(tmp, cache_file)
  invisible(NULL)
}

#' Discover Live & Upcoming Cricket Matches from ESPN's Public Scoreboard API
#'
#' Queries ESPN's unauthenticated public cricket scoreboard header
#' (`site.web.api.espn.com/apis/v2/scoreboard/header?sport=cricket`), which is
#' immune to ESPNcricinfo's Akamai HTML blocks and exposes exact Cricinfo match
#' IDs (`event_id`), `league_id`, UTC start timestamps, match state (`pre`,
#' `in`, `post`), and direct summary API URLs.
#'
#' @param timeout_sec HTTP timeout in seconds (default `15`).
#' @param cache_dir Optional directory to cache the scoreboard JSON response.
#' @param cache_ttl_sec Cache TTL in seconds (default `120`).
#' @param now_utc Optional reference `POSIXct` UTC timestamp for computing
#'   `mins_to_start` (default `Sys.time()`).
#' @return A `data.frame` with columns `match_id`, `league_id`, `league_name`,
#'   `event_name`, `team1_name`, `team2_name`, `format`, `state`, `status_summary`,
#'   `start_time_utc`, `mins_to_start`, and `summary_url`. Returns an empty
#'   0-row `data.frame` (with a warning) if the API is unreachable.
#' @export
discover_espn_live_cricket <- function(timeout_sec = 15,
                                       cache_dir = NULL,
                                       cache_ttl_sec = 120,
                                       now_utc = Sys.time()) {
  empty_df <- data.frame(
    match_id = character(), league_id = character(), league_name = character(),
    event_name = character(), team1_name = character(), team2_name = character(),
    format = character(), state = character(), status_summary = character(),
    start_time_utc = character(), mins_to_start = numeric(), summary_url = character(),
    stringsAsFactors = FALSE
  )

  url <- "https://site.web.api.espn.com/apis/v2/scoreboard/header?sport=cricket&lang=en&region=us"
  cache_file <- if (!is.null(cache_dir) && nzchar(cache_dir)) file.path(cache_dir, "espn_cricket_header.json") else NULL
  raw_txt <- .read_cache_text(cache_file, cache_ttl_sec)

  if (is.null(raw_txt)) {
    raw_txt <- tryCatch({
      resp <- httr2::request(url) |>
        httr2::req_headers(
          `User-Agent` = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
          `Accept` = "application/json"
        ) |>
        httr2::req_timeout(timeout_sec) |>
        httr2::req_retry(max_tries = 2L, backoff = ~ 1.5) |>
        httr2::req_perform()
      txt <- httr2::resp_body_string(resp)
      .write_cache_text(cache_file, txt)
      txt
    }, error = function(e) {
      cli::cli_warn("ESPN live cricket discovery failed: {conditionMessage(e)}; returning empty table.")
      NULL
    })
  }
  if (is.null(raw_txt) || !nzchar(raw_txt)) return(empty_df)

  parsed <- tryCatch(jsonlite::fromJSON(raw_txt, simplifyVector = FALSE), error = function(e) {
    cli::cli_warn("ESPN live cricket discovery JSON parse failed: {conditionMessage(e)}.")
    NULL
  })
  if (!is.list(parsed)) return(empty_df)

  sports <- parsed$sports %||% list()
  leagues <- if (length(sports) >= 1L) (sports[[1]]$leagues %||% list()) else list()
  now_num <- as.numeric(as.POSIXct(now_utc, tz = "UTC"))

  rows <- list()
  for (lg in leagues) {
    lid <- as.character(lg$id %||% "")
    lname <- as.character(lg$name %||% "")
    for (ev in (lg$events %||% list())) {
      eid <- as.character(ev$id %||% "")
      if (!nzchar(eid) || !nzchar(lid)) next
      ename <- as.character(ev$name %||% "")
      comps <- ev$competitors %||% list()
      t1 <- if (length(comps) >= 1L) as.character(comps[[1]]$displayName %||% comps[[1]]$name %||% "") else ""
      t2 <- if (length(comps) >= 2L) as.character(comps[[2]]$displayName %||% comps[[2]]$name %||% "") else ""
      if (!nzchar(t1) || !nzchar(t2)) {
        parts <- strsplit(ename, "\\s+v(?:s\\.?)?\\s+", perl = TRUE)[[1]]
        if (length(parts) >= 2L) {
          t1 <- trimws(parts[1]); t2 <- trimws(parts[2])
        }
      }
      dt_str <- as.character(ev$date %||% NA_character_)
      dt_posix <- suppressWarnings(as.POSIXct(
        sub("Z$", "+0000", sub("([+-][0-9]{2}):([0-9]{2})$", "\\1\\2", dt_str)),
        format = "%Y-%m-%dT%H:%M:%S%z", tz = "UTC"
      ))
      if (is.na(dt_posix) && !is.na(dt_str)) {
        dt_posix <- suppressWarnings(as.POSIXct(
          sub("Z$", "+0000", dt_str), format = "%Y-%m-%dT%H:%M%z", tz = "UTC"
        ))
      }
      mins_to <- if (!is.na(dt_posix)) round((as.numeric(dt_posix) - now_num) / 60.0, 1) else NA_real_

      fmt <- .infer_espn_format(class_obj = ev$class, league_name = lname)
      rows[[length(rows) + 1L]] <- data.frame(
        match_id = eid,
        league_id = lid,
        league_name = lname,
        event_name = ename,
        team1_name = t1,
        team2_name = t2,
        format = fmt,
        state = tolower(as.character(ev$status %||% "")),
        status_summary = as.character(ev$summary %||% ""),
        start_time_utc = dt_str,
        mins_to_start = mins_to,
        summary_url = sprintf(
          "https://site.web.api.espn.com/apis/site/v2/sports/cricket/%s/summary?event=%s",
          lid, eid
        ),
        stringsAsFactors = FALSE
      )
    }
  }
  if (length(rows) == 0L) return(empty_df)
  out <- do.call(rbind, rows)
  rownames(out) <- NULL
  out
}

#' Parse Live Toss & Confirmed Playing XI from ESPN Public Cricket Summary JSON
#'
#' Parses the JSON response of
#' `https://site.web.api.espn.com/apis/site/v2/sports/cricket/{league_id}/summary?event={match_id}`
#' into the standardized live post-toss structure consumed by
#' [update_predictions_post_toss()] and [score_cricket_t15m_reprice()].
#'
#' Handles both standard 11-player XIs and 12-player IPL/BBL Impact/Designated
#' player match sheets (`notes[type == "playersperside"]`).
#'
#' @param espn_data JSON string, file path to saved JSON, or parsed nested list
#'   (`simplifyVector = FALSE`).
#' @param match_id Optional fallback match ID string.
#' @param league_id Optional ESPN league ID string.
#' @return Standardized named list matching [parse_cricinfo_live_toss()] with
#'   additional metadata (`league_id`, `format`, `match_state`,
#'   `start_time_utc`, `present_local_time`, `venue_city`, `venue_country`,
#'   `toss_text`, `players_per_side`, `xi_team1_roles`, `xi_team2_roles`,
#'   `xi_team1_bowling_styles`, `xi_team2_bowling_styles`).
#' @export
parse_espn_live_toss <- function(espn_data, match_id = NA_character_, league_id = NA_character_) {
  sd <- espn_data
  if (is.character(sd) && length(sd) == 1L) {
    if (file.exists(sd)) {
      sd <- paste(readLines(sd, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
    }
    sd <- jsonlite::fromJSON(sd, simplifyVector = FALSE)
  }
  if (!is.list(sd)) {
    cli::cli_abort("{.arg espn_data} must be an ESPN summary JSON string, file path, or parsed list.")
  }

  hdr <- sd$header %||% list()
  comps <- hdr$competitions %||% list()
  comp0 <- if (length(comps) >= 1L) comps[[1]] else list()
  competitors <- comp0$competitors %||% list()

  t1_c <- if (length(competitors) >= 1L) competitors[[1]] else list()
  t2_c <- if (length(competitors) >= 2L) competitors[[2]] else list()
  t1_obj <- t1_c$team %||% list()
  t2_obj <- t2_c$team %||% list()

  t1_id <- as.character(t1_obj$id %||% NA_character_)
  t2_id <- as.character(t2_obj$id %||% NA_character_)
  t1_name <- as.character(t1_obj$displayName %||% t1_obj$name %||% NA_character_)
  t2_name <- as.character(t2_obj$displayName %||% t2_obj$name %||% NA_character_)

  t1_aliases <- unique(stats::na.omit(as.character(c(
    t1_obj$displayName, t1_obj$name, t1_obj$shortDisplayName, t1_obj$nickname, t1_obj$abbreviation
  ))))
  t2_aliases <- unique(stats::na.omit(as.character(c(
    t2_obj$displayName, t2_obj$name, t2_obj$shortDisplayName, t2_obj$nickname, t2_obj$abbreviation
  ))))

  # Extract notes: toss, playersperside, matchdays
  notes <- sd$notes %||% list()
  toss_raw <- NA_character_
  pps_raw <- NA_character_
  matchdays_raw <- ""
  for (nt in notes) {
    ntype <- tolower(as.character(nt$type %||% ""))
    ntxt <- as.character(nt$text %||% "")
    if (identical(ntype, "toss") && nzchar(ntxt)) toss_raw <- ntxt
    if (identical(ntype, "playersperside") && nzchar(ntxt)) pps_raw <- ntxt
    if (identical(ntype, "matchdays") && nzchar(ntxt)) matchdays_raw <- ntxt
  }
  status_obj <- comp0$status %||% list()
  toss_parsed <- .parse_espn_toss_note(
    toss_text = toss_raw,
    status_summary = status_obj$summary %||% "",
    t1_names = t1_aliases,
    t2_names = t2_aliases
  )

  # Players per side (11 standard, 12 for BBL/IPL impact rules)
  pps_n <- 11L
  if (!is.na(pps_raw)) {
    m_pps <- regmatches(pps_raw, regexec("^([0-9]+)", trimws(pps_raw)))[[1]]
    if (length(m_pps) >= 2L) pps_n <- as.integer(m_pps[2])
  }

  # Venue & start time
  venue_obj <- (sd$gameInfo %||% list())$venue %||% list()
  venue_name <- as.character(venue_obj$fullName %||% venue_obj$shortName %||% NA_character_)
  venue_city <- as.character((venue_obj$address %||% list())$city %||% NA_character_)
  venue_country <- as.character((venue_obj$address %||% list())$country %||% NA_character_)

  # Extract confirmed Playing XIs from sd$rosters
  rosters <- sd$rosters %||% list()
  extract_espn_xi <- function(target_id, target_aliases) {
    for (ro in rosters) {
      rt <- ro$team %||% list()
      rid <- as.character(rt$id %||% NA_character_)
      rnm <- as.character(rt$displayName %||% rt$name %||% NA_character_)
      matched <- (!is.na(target_id) && !is.na(rid) && identical(rid, target_id)) ||
        (!is.na(rnm) && .norm_cricket_team(rnm) %in% .norm_cricket_team(target_aliases))
      if (!matched) next

      entries <- ro$roster %||% list()
      ids <- character(); nms <- character(); dobs <- character()
      roles <- character(); bstyles <- character()
      for (en in entries) {
        # Respect starter flag when explicitly FALSE (non-playing bench)
        if (!is.null(en$starter) && identical(en$starter, FALSE)) next
        ath <- en$athlete %||% list()
        pid <- as.character(ath$id %||% NA_character_)
        pnm <- as.character(ath$displayName %||% ath$name %||% ath$fullName %||% NA_character_)
        if (is.na(pid) && is.na(pnm)) next
        role_nm <- as.character((ath$position %||% en$position %||% list())$name %||% NA_character_)
        bstyle <- NA_character_
        for (st in (ath$style %||% list())) {
          if (identical(tolower(as.character(st$type %||% "")), "bowling")) {
            bstyle <- as.character(st$description %||% st$shortDescription %||% NA_character_)
          }
        }
        ids <- c(ids, if (!is.na(pid)) pid else pnm)
        nms <- c(nms, if (!is.na(pnm)) pnm else pid)
        dobs <- c(dobs, .extract_cricinfo_dob(ath))
        roles <- c(roles, role_nm)
        bstyles <- c(bstyles, bstyle)
      }
      return(list(ids = ids, names = nms, dobs = dobs, roles = roles, bstyles = bstyles))
    }
    list(ids = character(), names = character(), dobs = character(), roles = character(), bstyles = character())
  }

  xi1 <- extract_espn_xi(t1_id, t1_aliases)
  xi2 <- extract_espn_xi(t2_id, t2_aliases)

  mid_out <- as.character(comp0$id %||% hdr$id %||% match_id)
  lg_out <- as.character((hdr$league %||% list())$id %||% league_id %||% NA_character_)
  lg_name <- as.character((hdr$league %||% list())$name %||% "")
  fmt_out <- .infer_espn_format(class_obj = comp0$class, league_name = lg_name, matchdays_text = matchdays_raw)

  list(
    source = "espn_api",
    match_id = mid_out,
    league_id = lg_out,
    league_name = lg_name,
    format = fmt_out,
    match_state = tolower(as.character((status_obj$type %||% list())$state %||% NA_character_)),
    start_time_utc = as.character(comp0$date %||% NA_character_),
    present_local_time = as.character(status_obj$presentLocalTime %||% NA_character_),
    team1_id = t1_id,
    team1_name = t1_name,
    team2_id = t2_id,
    team2_name = t2_name,
    venue_name = venue_name,
    venue_city = venue_city,
    venue_country = venue_country,
    toss_winner = toss_parsed$toss_winner,
    toss_decision = toss_parsed$toss_decision,
    toss_text = toss_parsed$toss_text,
    players_per_side = pps_n,
    players_per_side_note = pps_raw,
    xi_team1 = xi1$ids,
    xi_team2 = xi2$ids,
    xi_team1_names = xi1$names,
    xi_team2_names = xi2$names,
    xi_team1_dob = xi1$dobs,
    xi_team2_dob = xi2$dobs,
    xi_team1_roles = xi1$roles,
    xi_team2_roles = xi2$roles,
    xi_team1_bowling_styles = xi1$bstyles,
    xi_team2_bowling_styles = xi2$bstyles,
    xi_confirmed = (length(xi1$ids) >= 11L && length(xi2$ids) >= 11L)
  )
}

#' Fetch and Parse Live Toss & Confirmed Playing XI from ESPN / Cricinfo
#'
#' Resolves live match toss outcomes, venue metadata, and confirmed Playing XIs.
#' Because ESPNcricinfo HTML pages (`espncricinfo.com` / `cricinfo.com`) now
#' return Akamai HTTP 403 to direct HTTP clients, `fetch_cricinfo_live_toss()`
#' automatically routes Cricinfo match URLs and bare numeric Cricinfo `match_id`s
#' through ESPN's unauthenticated public cricket summary API
#' (`site.web.api.espn.com/apis/site/v2/sports/cricket/{league_id}/summary?event={match_id}`),
#' falling back to direct `__NEXT_DATA__` HTML parsing only when needed.
#' Local saved `.html` or `.json` files (either ESPN summary JSON or Cricinfo
#' `__NEXT_DATA__`) are also supported offline.
#'
#' @param url_or_path Full ESPN summary API URL, ESPNcricinfo match URL, bare
#'   numeric Cricinfo `match_id` (e.g. `"1545498"`), or local `.html`/`.json` path.
#' @param match_id Optional fallback match ID string.
#' @param timeout_sec HTTP request timeout in seconds (default `15`).
#' @param league_id Optional ESPN league ID (skips scoreboard discovery when known).
#' @param cache_dir Optional directory for TTL response caching.
#' @param cache_ttl_sec Cache TTL in seconds (default `180`).
#' @return Standardized live post-toss list from [parse_espn_live_toss()] or
#'   [parse_cricinfo_live_toss()], or `NULL` (with warning) if unreachable.
#' @export
fetch_cricinfo_live_toss <- function(url_or_path,
                                     match_id = NA_character_,
                                     timeout_sec = 15,
                                     league_id = NULL,
                                     cache_dir = NULL,
                                     cache_ttl_sec = 180) {
  if (is.character(url_or_path) && length(url_or_path) == 1L && file.exists(url_or_path)) {
    raw_txt <- paste(readLines(url_or_path, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
    is_espn_json <- grepl('^\\s*\\{', raw_txt) && grepl('"rosters"|"gameInfo"|"matchcards"', raw_txt)
    if (is_espn_json) {
      return(parse_espn_live_toss(raw_txt, match_id = match_id, league_id = league_id %||% NA_character_))
    }
    return(parse_cricinfo_live_toss(raw_txt, match_id = match_id))
  }

  target <- trimws(as.character(url_or_path %||% ""))
  is_espn_summary <- grepl("site\\.web\\.api\\.espn\\.com/apis/site/v2/sports/cricket/[^/]+/summary", target, ignore.case = TRUE)
  is_cricinfo_or_id <- grepl("cricinfo\\.com", target, ignore.case = TRUE) || grepl("^[0-9]{5,9}$", target)

  espn_url <- if (is_espn_summary) target else NA_character_
  resolved_mid <- if (!is.na(match_id) && nzchar(as.character(match_id))) as.character(match_id) else .extract_cricinfo_match_id(target)
  resolved_lid <- if (!is.null(league_id) && !is.na(league_id) && nzchar(as.character(league_id))) as.character(league_id) else NA_character_

  if (is.na(espn_url) && is_cricinfo_or_id && !is.na(resolved_mid)) {
    if (is.na(resolved_lid)) {
      disc <- suppressWarnings(discover_espn_live_cricket(
        timeout_sec = timeout_sec, cache_dir = cache_dir, cache_ttl_sec = cache_ttl_sec
      ))
      if (nrow(disc) > 0L) {
        hit <- which(as.character(disc$match_id) == resolved_mid)
        if (length(hit) >= 1L) {
          resolved_lid <- as.character(disc$league_id[hit[1L]])
          espn_url <- as.character(disc$summary_url[hit[1L]])
        }
      }
    } else {
      espn_url <- sprintf(
        "https://site.web.api.espn.com/apis/site/v2/sports/cricket/%s/summary?event=%s",
        resolved_lid, resolved_mid
      )
    }
  }

  # Primary path: ESPN public summary JSON API (zero Akamai 403)
  if (!is.na(espn_url) && nzchar(espn_url)) {
    cache_file <- if (!is.null(cache_dir) && nzchar(cache_dir) && !is.na(resolved_mid)) {
      file.path(cache_dir, sprintf("espn_summary_%s.json", resolved_mid))
    } else {
      NULL
    }
    raw_espn <- .read_cache_text(cache_file, cache_ttl_sec)
    if (is.null(raw_espn)) {
      raw_espn <- tryCatch({
        resp <- httr2::request(espn_url) |>
          httr2::req_headers(
            `User-Agent` = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
            `Accept` = "application/json"
          ) |>
          httr2::req_timeout(timeout_sec) |>
          httr2::req_retry(max_tries = 2L, backoff = ~ 1.5) |>
          httr2::req_perform()
        txt <- httr2::resp_body_string(resp)
        .write_cache_text(cache_file, txt)
        txt
      }, error = function(e) {
        cli::cli_warn(
          "Live Cricinfo fetch failed via ESPN summary API for {.val {espn_url}} (match_id={.val {resolved_mid}}): {conditionMessage(e)}; returning NULL."
        )
        NULL
      })
    }
    if (!is.null(raw_espn) && nzchar(raw_espn)) {
      return(parse_espn_live_toss(raw_espn, match_id = resolved_mid %||% match_id, league_id = resolved_lid))
    }
    if (is_espn_summary || grepl("^[0-9]{5,9}$", target)) {
      return(NULL)
    }
  }

  # Fallback path: direct URL fetch for __NEXT_DATA__ HTML or custom endpoints
  if (!grepl("^https?://", target, ignore.case = TRUE)) {
    cli::cli_warn(
      "Live Cricinfo fetch failed for {.val {url_or_path}} (match_id={.val {match_id}}): could not resolve ESPN league_id and input is not an HTTP URL; returning NULL."
    )
    return(NULL)
  }

  tryCatch({
    resp <- httr2::request(target) |>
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

#' Map ESPN / Cricinfo Numeric Player IDs to Cricsheet Canonical Player IDs
#'
#' Bridges live ESPN/Cricinfo numeric `athlete.id` values (e.g., `"253802"`) to
#' Bouncerverse's 8-character Cricsheet `player_id` keys (e.g., `"ba607b88"`)
#' using `cricsheet.people_register` (`key_cricinfo`, `key_cricinfo_2`,
#' `key_cricinfo_3`), with an unambiguous normalized-name fallback when an ID is
#' absent.
#'
#' @param cricinfo_ids Character vector of ESPN/Cricinfo player IDs.
#' @param player_names Optional character vector of player display/full names
#'   aligned with `cricinfo_ids` for fallback matching.
#' @param people_register Optional data frame with `identifier` (or `player_id`),
#'   `key_cricinfo` (and optional `key_cricinfo_2`, `key_cricinfo_3`, `name`,
#'   `unique_name`). If `NULL` and `conn` is supplied, queried from
#'   `cricsheet.people_register`.
#' @param conn Optional open DBI connection to `bouncer.duckdb`.
#' @return Named list with `cricsheet_ids` (character vector aligned with
#'   `cricinfo_ids`; `NA_character_` when unmatched), `matched` (logical vector),
#'   `n_matched` (integer), `n_total` (integer), and `unmatched_names` (character).
#' @export
resolve_cricinfo_player_ids <- function(cricinfo_ids,
                                        player_names = NULL,
                                        people_register = NULL,
                                        conn = NULL) {
  ci <- trimws(as.character(cricinfo_ids))
  ci <- sub("\\.0+$", "", ci)
  n <- length(ci)
  if (n == 0L) {
    return(list(cricsheet_ids = character(), matched = logical(), n_matched = 0L, n_total = 0L, unmatched_names = character()))
  }
  nms <- if (!is.null(player_names) && length(player_names) == n) as.character(player_names) else rep(NA_character_, n)

  reg <- people_register
  if (is.null(reg)) {
    xw <- load_espn_cricsheet_crosswalk(conn = conn)
    if (!is.null(xw) && nrow(xw) > 0L) {
      reg <- data.frame(
        identifier = xw$cricsheet_id,
        name = xw$name,
        unique_name = xw$unique_name,
        key_cricinfo = xw$espn_id,
        stringsAsFactors = FALSE
      )
    } else if (!is.null(conn)) {
      reg <- tryCatch(
        DBI::dbGetQuery(conn, "
          SELECT identifier, name, unique_name,
                 CAST(key_cricinfo AS VARCHAR) AS key_cricinfo,
                 CAST(key_cricinfo_2 AS VARCHAR) AS key_cricinfo_2,
                 CAST(key_cricinfo_3 AS VARCHAR) AS key_cricinfo_3
          FROM cricsheet.people_register
        "),
        error = function(e) NULL
      )
    }
  }
  if (is.null(reg) || nrow(reg) == 0L) {
    return(list(cricsheet_ids = rep(NA_character_, n), matched = rep(FALSE, n),
                n_matched = 0L, n_total = n, unmatched_names = ifelse(!is.na(nms), nms, ci)))
  }

  reg <- as.data.frame(reg, stringsAsFactors = FALSE)
  id_col <- if ("identifier" %in% names(reg)) "identifier" else if ("player_id" %in% names(reg)) "player_id" else {
    cli::cli_abort("{.arg people_register} must have an {.val identifier} or {.val player_id} column.")
  }
  pid_vec <- as.character(reg[[id_col]])

  # Build Cricinfo key -> Cricsheet ID lookup across key_cricinfo, key_cricinfo_2, key_cricinfo_3
  key_cols <- intersect(c("key_cricinfo", "key_cricinfo_2", "key_cricinfo_3"), names(reg))
  k_all <- character(); v_all <- character()
  for (kc in key_cols) {
    kv <- trimws(sub("\\.0+$", "", as.character(reg[[kc]])))
    ok <- !is.na(kv) & nzchar(kv) & !(tolower(kv) %in% c("na", "none", "nan")) & !is.na(pid_vec) & nzchar(pid_vec)
    if (any(ok)) {
      k_all <- c(k_all, kv[ok])
      v_all <- c(v_all, pid_vec[ok])
    }
  }
  keep_k <- !duplicated(k_all)
  id_map <- stats::setNames(v_all[keep_k], k_all[keep_k])

  out_ids <- unname(id_map[ci])

  # Unambiguous normalized-name fallback for any still-unmatched players
  miss_idx <- which(is.na(out_ids))
  if (length(miss_idx) > 0L && any(!is.na(nms[miss_idx]) & nzchar(nms[miss_idx]))) {
    norm_p <- function(x) trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", tolower(as.character(x)))))
    name_cols <- intersect(c("unique_name", "name"), names(reg))
    if (length(name_cols) > 0L) {
      nk <- character(); nv <- character()
      for (nc in name_cols) {
        nn <- norm_p(reg[[nc]])
        ok <- !is.na(nn) & nzchar(nn) & !is.na(pid_vec) & nzchar(pid_vec)
        if (any(ok)) {
          nk <- c(nk, nn[ok]); nv <- c(nv, pid_vec[ok])
        }
      }
      # Only use unambiguous names (mapping to a single distinct Cricsheet ID)
      df_n <- unique(data.frame(k = nk, v = nv, stringsAsFactors = FALSE))
      cnt <- table(df_n$k)
      unambig <- df_n[df_n$k %in% names(cnt[cnt == 1L]), , drop = FALSE]
      name_map <- stats::setNames(unambig$v, unambig$k)
      for (idx in miss_idx) {
        if (!is.na(nms[idx]) && nzchar(nms[idx])) {
          hit <- unname(name_map[norm_p(nms[idx])])
          if (!is.na(hit) && nzchar(hit)) out_ids[idx] <- hit
        }
      }
    }
  }

  matched <- !is.na(out_ids) & nzchar(out_ids)
  unmatched_names <- ifelse(!is.na(nms[!matched]) & nzchar(nms[!matched]), nms[!matched], ci[!matched])

  list(
    cricsheet_ids = out_ids,
    matched = matched,
    n_matched = sum(matched),
    n_total = n,
    unmatched_names = unmatched_names
  )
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
#' @param people_register Optional people-register / crosswalk data frame for
#'   bridging ESPN numeric player IDs to Cricsheet hex8 IDs (auto-loaded from
#'   `cricsheet_people.csv` when `NULL`).
#' @return Copy of `pre_preds` with post-toss columns appended:
#'   `prob_team1_post_toss`, `prob_team2_post_toss`, `fair_odds_team1_post_toss`,
#'   `fair_odds_team2_post_toss`, `post_toss_shift_pp`, `toss_logit_shift`,
#'   `xi_logit_shift`, `context_logit_shift`, `toss_applied`, `xi_confirmed`,
#'   `team1_bats_first`, `b2b_diff`, `is_franchise_t20`, and `t20_model_engine`.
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
                                         bowl_col = "bowl_raa",
                                         people_register = NULL) {
  df <- as.data.frame(pre_preds, stringsAsFactors = FALSE)
  if (nrow(df) == 0L) return(df)

  prob_col <- if ("prob_team1" %in% names(df)) {
    "prob_team1"
  } else if ("win_prob_team1" %in% names(df)) {
    "win_prob_team1"
  } else if ("team1_win_prob" %in% names(df)) {
    "team1_win_prob"
  } else {
    cli::cli_abort("{.arg pre_preds} must include a {.val prob_team1}, {.val win_prob_team1}, or {.val team1_win_prob} column.")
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
        ids_aligned <- align_player_id_schemes(
          source_ids = as.character(ids[fill_idx]),
          ref_ids = names(dob_map),
          crosswalk = people_register,
          context = "update_predictions_post_toss xi vs player_dob"
        )
        d_vec[fill_idx] <- unname(dob_map[ids_aligned])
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
  out_is_fran <- rep(FALSE, n)
  out_engine <- rep(NA_character_, n)

  for (i in seq_len(n)) {
    p0 <- as.numeric(df[[prob_col]][i])
    mid <- if ("match_id" %in% names(df)) df$match_id[i] else NA_character_
    t1 <- as.character(df$team1[i])
    t2 <- as.character(df$team2[i])
    fmt_raw <- tolower(as.character(if ("format" %in% names(df)) df$format[i] else "t20"))
    # Never route Test/multi-day fixtures through 2-way T20 post-toss repricing (would destroy draw_prob)
    if (grepl("test|mdm|fc|first", fmt_raw)) {
      p2_keep <- if ("team2_win_prob" %in% names(df) && is.finite(as.numeric(df$team2_win_prob[i]))) {
        as.numeric(df$team2_win_prob[i])
      } else {
        1.0 - p0
      }
      out_p1[i] <- p0
      out_p2[i] <- p2_keep
      out_fo1[i] <- if (is.finite(p0) && p0 > 0) 1.0 / p0 else NA_real_
      out_fo2[i] <- if (is.finite(p2_keep) && p2_keep > 0) 1.0 / p2_keep else NA_real_
      out_shift_pp[i] <- 0.0
      out_toss_sh[i] <- 0.0; out_xi_sh[i] <- 0.0; out_ctx_sh[i] <- 0.0
      out_toss_ok[i] <- FALSE; out_xi_ok[i] <- FALSE; out_t1_bat[i] <- NA
      out_is_fran[i] <- FALSE; out_engine[i] <- "test_passthrough"
      next
    }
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

    # Weather dew / swing / night / humidity
    dew_v <- 0.0; swg_v <- 0.0
    is_n_v <- if ("is_night" %in% names(df)) suppressWarnings(as.numeric(df$is_night[i])) else if ("is_night_clean" %in% names(df)) suppressWarnings(as.numeric(df$is_night_clean[i])) else 0.0
    if (!is.finite(is_n_v)) is_n_v <- 0.0
    hum_v <- if ("humidity_mean" %in% names(df)) suppressWarnings(as.numeric(df$humidity_mean[i])) else NA_real_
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
        if ("is_night" %in% names(weather_df) && is.finite(as.numeric(weather_df$is_night[w_hit[1]]))) {
          is_n_v <- as.numeric(weather_df$is_night[w_hit[1]])
        }
        if ("humidity_mean" %in% names(weather_df) && is.finite(as.numeric(weather_df$humidity_mean[w_hit[1]]))) {
          hum_v <- as.numeric(weather_df$humidity_mean[w_hit[1]])
        }
      }
    }

    # Confirmed XI vs expected XI delta (bridge ESPN numeric <-> Cricsheet hex8 IDs when schemes differ)
    d1_bat <- 0.0; d1_bwl <- 0.0; d2_bat <- 0.0; d2_bwl <- 0.0
    if (xi_conf && !is.null(player_ratings) && !is.null(expected_xis)) {
      pr_ref_ids <- if (id_col %in% names(player_ratings)) as.character(player_ratings[[id_col]]) else character()
      bridge_ids <- function(ids) {
        if (length(ids) == 0L || length(pr_ref_ids) == 0L) return(as.character(ids))
        align_player_id_schemes(
          source_ids = as.character(ids),
          ref_ids = pr_ref_ids,
          crosswalk = people_register,
          context = "update_predictions_post_toss xi vs player_ratings"
        )
      }
      xi1_res <- bridge_ids(xi1)
      xi2_res <- bridge_ids(xi2)
      exp1 <- expected_xis[[paste0(mid, "::", t1)]] %||% expected_xis[[t1]]
      exp2 <- expected_xis[[paste0(mid, "::", t2)]] %||% expected_xis[[t2]]
      if (!is.null(exp1) && length(exp1) > 0L) {
        exp1_res <- bridge_ids(exp1)
        dx1 <- compute_confirmed_xi_delta(xi1_res, exp1_res, player_ratings, id_col = id_col, bat_col = bat_col, bowl_col = bowl_col)
        d1_bat <- dx1$delta_bat; d1_bwl <- dx1$delta_bowl
      }
      if (!is.null(exp2) && length(exp2) > 0L) {
        exp2_res <- bridge_ids(exp2)
        dx2 <- compute_confirmed_xi_delta(xi2_res, exp2_res, player_ratings, id_col = id_col, bat_col = bat_col, bowl_col = bowl_col)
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

    ev_nm <- if ("event_name" %in% names(df)) {
      as.character(df$event_name[i])
    } else if ("league_name" %in% names(df)) {
      as.character(df$league_name[i])
    } else if (!is.null(rec) && !is.null(rec$league_name)) {
      as.character(rec$league_name)
    } else {
      NULL
    }
    tt_nm <- if ("team_type" %in% names(df)) as.character(df$team_type[i]) else NULL
    gn_nm <- if ("gender" %in% names(df)) as.character(df$gender[i]) else NULL
    veb_v <- if ("venue_chase_eb" %in% names(df) && is.finite(as.numeric(df$venue_chase_eb[i]))) as.numeric(df$venue_chase_eb[i]) else NULL
    ev45_v <- if ("ev45_chase_eb" %in% names(df) && is.finite(as.numeric(df$ev45_chase_eb[i]))) as.numeric(df$ev45_chase_eb[i]) else 0.0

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
      format = fmt,
      event_name = ev_nm,
      team1 = t1,
      team2 = t2,
      team_type = tt_nm,
      gender = gn_nm,
      xi_confirmed = xi_conf,
      venue_chase_eb = veb_v,
      ev45_chase_eb = ev45_v,
      is_night = is_n_v,
      humidity_mean = hum_v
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
    out_is_fran[i] <- isTRUE(rp$is_franchise_t20)
    out_engine[i] <- as.character(rp$t20_model_engine %||% "legacy_post_toss")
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
  df$is_franchise_t20 <- out_is_fran
  df$t20_model_engine <- out_engine
  df
}
