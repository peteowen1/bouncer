# ESPN Numeric <-> Cricsheet Hex8 Player ID Crosswalk & Match Orientation Guard
#
# After the Cricinfo-only unification (`ingest_unified_cricinfo(replace_cricsheet_views = TRUE)`),
# live tables (`main.match_squads`, `main.cricsheet_ball_raa`, `cricsheet.deliveries`,
# live ESPN toss XIs) use numeric ESPN player IDs (e.g. "253802"), while legacy /
# pre-cutover rating tables (`main.player_rating_v2_snapshots`, `main.player_dob`,
# `main.{gender}_{format}_3way_elo`, `main.{format}_player_skill`, and
# `dual_track_ball_residuals_*.parquet`) still use 8-char hex Cricsheet IDs
# (e.g. "ba607b88"). Joining across these tables without bridging silently yields
# 0% overlap.
#
# Similarly, `t20_prediction_features.rds` (built pre-cutover) can list `(team1, team2)`
# in the reverse order of `cricsheet.matches` (`cricinfo_unified.matches`), silently
# inverting differential signs on ~30% of matches unless oriented before joining.

.crosswalk_cache <- new.env(parent = emptyenv())


#' Detect Player ID Scheme (ESPN Numeric vs Cricsheet Hex8)
#'
#' Classifies a vector of player identifiers as `"cricsheet"` (8-character
#' lowercase hexadecimal hashes), `"espn"` (pure numeric ESPNcricinfo IDs),
#' `"empty"`, or `"other"` (e.g. bare names or synthetic test IDs).
#'
#' @param ids Character or numeric vector of player identifiers.
#' @return Single character string: `"cricsheet"`, `"espn"`, `"empty"`, or
#'   `"other"`.
#' @export
detect_player_id_scheme <- function(ids) {
  x <- trimws(sub("\\.0+$", "", as.character(ids)))
  x <- x[!is.na(x) & nzchar(x)]
  if (length(x) == 0L) return("empty")
  # Sample up to 2,000 unique IDs for instant O(1) classification on multi-million-row tables
  ux <- unique(x)
  if (length(ux) > 2000L) ux <- ux[seq_len(2000L)]
  ux_low <- tolower(ux)

  is_hex8 <- grepl("^[0-9a-f]{8}$", ux_low)
  is_hex8_alpha <- is_hex8 & grepl("[a-f]", ux_low)
  is_num <- grepl("^[0-9]{1,9}$", ux)

  # A Cricsheet hex8 pool has ~97.7% IDs containing at least one [a-f] character
  if (mean(is_hex8_alpha) >= 0.30 || (any(is_hex8_alpha) && mean(is_hex8) >= 0.70)) {
    return("cricsheet")
  }
  if (mean(is_num) >= 0.50) {
    return("espn")
  }
  "other"
}


# Internal helper: expand a people-register data.frame into (cricsheet_id, espn_id, name, unique_name)
.expand_people_register <- function(reg_df) {
  empty <- data.table::data.table(
    cricsheet_id = character(),
    espn_id = character(),
    name = character(),
    unique_name = character()
  )
  if (is.null(reg_df) || nrow(reg_df) == 0L) return(empty)
  reg <- data.table::as.data.table(reg_df)
  nms <- names(reg)

  if (all(c("cricsheet_id", "espn_id") %in% nms)) {
    out <- data.table::data.table(
      cricsheet_id = trimws(as.character(reg[["cricsheet_id"]])),
      espn_id = trimws(sub("\\.0+$", "", as.character(reg[["espn_id"]]))),
      name = if ("name" %in% nms) as.character(reg[["name"]]) else NA_character_,
      unique_name = if ("unique_name" %in% nms) as.character(reg[["unique_name"]]) else NA_character_
    )
    out <- out[!is.na(cricsheet_id) & nzchar(cricsheet_id) &
                 !is.na(espn_id) & nzchar(espn_id) &
                 !(tolower(espn_id) %in% c("na", "none", "nan")) &
                 cricsheet_id != espn_id]
    return(unique(out, by = c("cricsheet_id", "espn_id")))
  }

  id_col <- if ("identifier" %in% nms) "identifier" else if ("player_id" %in% nms) "player_id" else return(empty)
  key_cols <- intersect(c("key_cricinfo", "key_cricinfo_2", "key_cricinfo_3"), nms)
  if (length(key_cols) == 0L) return(empty)

  pid_vec <- trimws(as.character(reg[[id_col]]))
  nm_vec <- if ("name" %in% nms) as.character(reg[["name"]]) else rep(NA_character_, nrow(reg))
  unm_vec <- if ("unique_name" %in% nms) as.character(reg[["unique_name"]]) else nm_vec

  parts <- lapply(seq_along(key_cols), function(k_idx) {
    kc <- key_cols[k_idx]
    kv <- trimws(sub("\\.0+$", "", as.character(reg[[kc]])))
    ok <- !is.na(kv) & nzchar(kv) & !(tolower(kv) %in% c("na", "none", "nan")) &
      !is.na(pid_vec) & nzchar(pid_vec) & (pid_vec != kv)
    if (!any(ok)) return(NULL)
    data.table::data.table(
      cricsheet_id = pid_vec[ok],
      espn_id = kv[ok],
      name = nm_vec[ok],
      unique_name = unm_vec[ok],
      .prio = k_idx
    )
  })
  parts <- Filter(Negate(is.null), parts)
  if (length(parts) == 0L) return(empty)

  out <- data.table::rbindlist(parts, use.names = TRUE)
  data.table::setorderv(out, c(".prio", "cricsheet_id", "espn_id"))
  out <- unique(out, by = c("cricsheet_id", "espn_id"))
  out[, .prio := NULL]
  out[]
}


#' Load Bidirectional ESPN Numeric <-> Cricsheet Hex8 Player ID Crosswalk
#'
#' Loads the mapping between 8-character Cricsheet `player_id`s and numeric
#' ESPNcricinfo player IDs from the first available non-degenerate source:
#' \enumerate{
#'   \item An explicit `people_register` data frame (if supplied).
#'   \item An explicit `people_csv` path (if supplied and readable).
#'   \item `cricsheet_archive.people_register` or a non-identity
#'     `cricsheet.people_register` table in `conn` (skipping the post-cutover
#'     compatibility view where `identifier == key_cricinfo`).
#'   \item `BOUNCER_PEOPLE_CSV` environment variable or auto-discovered
#'     `<bouncerdata>/source/cricsheet_people.csv`.
#' }
#'
#' @param conn Optional open DBI connection to `bouncer.duckdb`.
#' @param people_csv Optional path to Cricsheet's `people.csv` /
#'   `cricsheet_people.csv`.
#' @param people_register Optional in-memory data frame with `identifier` (or
#'   `player_id`) and `key_cricinfo` (plus optional `key_cricinfo_2`,
#'   `key_cricinfo_3`, `name`, `unique_name`), or pre-expanded
#'   `(cricsheet_id, espn_id)`.
#' @return A `data.table` with columns `cricsheet_id`, `espn_id`, `name`, and
#'   `unique_name` (0 rows if no crosswalk source is available).
#' @export
load_espn_cricsheet_crosswalk <- function(conn = NULL,
                                          people_csv = NULL,
                                          people_register = NULL) {
  # 1. Explicit in-memory register / crosswalk
  if (!is.null(people_register)) {
    return(.expand_people_register(people_register))
  }

  parts <- list()

  # 2. Explicit CSV path
  read_csv_cached <- function(fp) {
    if (is.null(fp) || !is.character(fp) || length(fp) != 1L || !nzchar(fp) || !file.exists(fp)) {
      return(NULL)
    }
    norm_fp <- normalizePath(fp, winslash = "/", mustWork = FALSE)
    mt <- as.character(file.info(norm_fp)$mtime)
    ckey <- paste0(norm_fp, "::", mt)
    if (exists(ckey, envir = .crosswalk_cache, inherits = FALSE)) {
      return(get(ckey, envir = .crosswalk_cache, inherits = FALSE))
    }
    raw <- tryCatch(
      data.table::fread(norm_fp, colClasses = "character", na.strings = c("", "NA", "NaN", "None")),
      error = function(e) NULL
    )
    if (is.null(raw) || nrow(raw) == 0L) return(NULL)
    xw <- .expand_people_register(raw)
    if (nrow(xw) > 0L) {
      assign(ckey, xw, envir = .crosswalk_cache)
    }
    xw
  }

  if (!is.null(people_csv)) {
    xw_csv <- read_csv_cached(people_csv)
    if (!is.null(xw_csv) && nrow(xw_csv) > 0L) return(xw_csv)
  }

  # 3. DuckDB registers (archive first, then cricsheet.people_register if non-degenerate)
  if (!is.null(conn)) {
    for (sch in c("cricsheet_archive", "cricsheet")) {
      tbl_ok <- tryCatch({
        r <- DBI::dbGetQuery(conn, sprintf(
          "SELECT 1 AS ok FROM information_schema.tables WHERE table_schema = '%s' AND table_name = 'people_register' LIMIT 1",
          sch
        ))
        nrow(r) > 0L
      }, error = function(e) FALSE)
      if (!tbl_ok) next

      cols <- tryCatch(
        DBI::dbListFields(conn, DBI::Id(schema = sch, table = "people_register")),
        error = function(e) character()
      )
      if (!all(c("identifier", "key_cricinfo") %in% cols)) next

      sel_cols <- c("CAST(identifier AS VARCHAR) AS identifier",
                    "CAST(key_cricinfo AS VARCHAR) AS key_cricinfo")
      for (opt_c in c("key_cricinfo_2", "key_cricinfo_3", "name", "unique_name")) {
        if (opt_c %in% cols) {
          sel_cols <- c(sel_cols, sprintf("CAST(%s AS VARCHAR) AS %s", opt_c, opt_c))
        }
      }
      reg_db <- tryCatch(
        DBI::dbGetQuery(conn, sprintf(
          "SELECT %s FROM %s.people_register WHERE identifier IS NOT NULL AND key_cricinfo IS NOT NULL AND CAST(identifier AS VARCHAR) <> CAST(key_cricinfo AS VARCHAR)",
          paste(sel_cols, collapse = ", "), sch
        )),
        error = function(e) NULL
      )
      if (!is.null(reg_db) && nrow(reg_db) > 0L) {
        xw_db <- .expand_people_register(reg_db)
        if (nrow(xw_db) > 0L) parts[[length(parts) + 1L]] <- xw_db
      }
    }
  }

  # 4. Auto-discovered cricsheet_people.csv (env var, conn dbdir, or bouncerdata/source/)
  if (length(parts) == 0L) {
    env_csv <- trimws(Sys.getenv("BOUNCER_PEOPLE_CSV", ""))
    cands <- character()
    if (nzchar(env_csv)) cands <- c(cands, env_csv)
    if (!is.null(conn)) {
      db_dir <- tryCatch({
        p <- conn@driver@dbdir
        if (is.character(p) && length(p) == 1L && nzchar(p) && !identical(p, ":memory:")) {
          dirname(normalizePath(p, winslash = "/", mustWork = FALSE))
        } else NULL
      }, error = function(e) NULL)
      if (!is.null(db_dir) && nzchar(db_dir)) {
        cands <- c(
          cands,
          file.path(db_dir, "source", "cricsheet_people.csv"),
          file.path(db_dir, "cricsheet_people.csv")
        )
      }
    }
    bd <- tryCatch(find_bouncerdata_dir(create = FALSE), error = function(e) NULL)
    if (!is.null(bd) && nzchar(bd)) {
      cands <- c(
        cands,
        file.path(bd, "source", "cricsheet_people.csv"),
        file.path(bd, "cricsheet_people.csv")
      )
    }
    for (cp in unique(cands)) {
      xw_auto <- read_csv_cached(cp)
      if (!is.null(xw_auto) && nrow(xw_auto) > 0L) {
        parts[[length(parts) + 1L]] <- xw_auto
        break
      }
    }
  }

  if (length(parts) == 0L) {
    return(data.table::data.table(
      cricsheet_id = character(),
      espn_id = character(),
      name = character(),
      unique_name = character()
    ))
  }
  out <- data.table::rbindlist(parts, use.names = TRUE, fill = TRUE)
  unique(out, by = c("cricsheet_id", "espn_id"))[]
}


#' Translate Player IDs Between Numeric ESPN and Hex8 Cricsheet Schemes
#'
#' Maps a vector of player identifiers into either `"cricsheet"` (8-char hex)
#' or `"espn"` (numeric) form using [load_espn_cricsheet_crosswalk()]. IDs
#' already in the target scheme (or unmatched when `keep_unmatched = TRUE`) are
#' preserved intact.
#'
#' @param ids Character or numeric vector of player IDs.
#' @param target Character. Target ID scheme: `"cricsheet"` or `"espn"`.
#' @param crosswalk Optional pre-loaded crosswalk `data.table` / `data.frame`
#'   from [load_espn_cricsheet_crosswalk()] (or raw `people_register`).
#' @param conn Optional open DBI connection.
#' @param people_csv Optional path to `cricsheet_people.csv`.
#' @param player_names Optional character vector of player names aligned with
#'   `ids` for unambiguous normalized-name fallback when an ID is missing from
#'   the crosswalk.
#' @param keep_unmatched Logical. If `TRUE` (default), unmatched IDs retain
#'   their original value; if `FALSE`, unmatched IDs are returned as
#'   `NA_character_`.
#' @return Character vector aligned with `ids`, with diagnostic attributes
#'   `n_mapped`, `n_unmatched`, and `target`.
#' @export
normalize_player_id_crosswalk <- function(ids,
                                          target = c("cricsheet", "espn"),
                                          crosswalk = NULL,
                                          conn = NULL,
                                          people_csv = NULL,
                                          player_names = NULL,
                                          keep_unmatched = TRUE) {
  target <- match.arg(target)
  raw <- trimws(sub("\\.0+$", "", as.character(ids)))
  n <- length(raw)
  if (n == 0L) {
    out <- character(0L)
    attr(out, "n_mapped") <- 0L
    attr(out, "n_unmatched") <- 0L
    attr(out, "target") <- target
    return(out)
  }

  xw <- if (!is.null(crosswalk)) {
    .expand_people_register(crosswalk)
  } else {
    load_espn_cricsheet_crosswalk(conn = conn, people_csv = people_csv)
  }

  if (is.null(xw) || nrow(xw) == 0L) {
    out <- if (isTRUE(keep_unmatched)) raw else rep(NA_character_, n)
    attr(out, "n_mapped") <- 0L
    attr(out, "n_unmatched") <- sum(!is.na(raw) & nzchar(raw))
    attr(out, "target") <- target
    return(out)
  }

  if (identical(target, "cricsheet")) {
    src_col <- "espn_id"
    dst_col <- "cricsheet_id"
    xw_u <- unique(xw, by = "espn_id")
  } else {
    src_col <- "cricsheet_id"
    dst_col <- "espn_id"
    xw_u <- unique(xw, by = "cricsheet_id")
  }

  idx <- data.table::chmatch(raw, xw_u[[src_col]])
  mapped <- xw_u[[dst_col]][idx]
  already_dst_pre <- is.na(mapped) & !is.na(raw) & nzchar(raw) & (raw %in% xw_u[[dst_col]])

  # Optional unambiguous normalized-name fallback for still-unmatched IDs (skip IDs already in target scheme)
  miss <- which(is.na(mapped) & !already_dst_pre & !is.na(raw) & nzchar(raw))
  if (length(miss) > 0L && !is.null(player_names) && length(player_names) == n) {
    nms <- as.character(player_names)
    if (any(!is.na(nms[miss]) & nzchar(nms[miss]))) {
      norm_p <- function(s) trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", tolower(as.character(s)))))
      nk <- character(); nv <- character()
      for (nc in intersect(c("unique_name", "name"), names(xw_u))) {
        nn <- norm_p(xw_u[[nc]])
        ok <- !is.na(nn) & nzchar(nn) & !is.na(xw_u[[dst_col]]) & nzchar(xw_u[[dst_col]])
        if (any(ok)) {
          nk <- c(nk, nn[ok])
          nv <- c(nv, xw_u[[dst_col]][ok])
        }
      }
      if (length(nk) > 0L) {
        df_n <- unique(data.frame(k = nk, v = nv, stringsAsFactors = FALSE))
        cnt <- table(df_n$k)
        unambig <- df_n[df_n$k %in% names(cnt[cnt == 1L]), , drop = FALSE]
        if (nrow(unambig) > 0L) {
          hit_n <- data.table::chmatch(norm_p(nms[miss]), unambig$k)
          ok_n <- !is.na(hit_n)
          if (any(ok_n)) mapped[miss[ok_n]] <- unambig$v[hit_n[ok_n]]
        }
      }
    }
  }

  hit_any <- !is.na(mapped) & nzchar(mapped)
  already_dst <- !hit_any & !is.na(raw) & nzchar(raw) & (raw %in% xw_u[[dst_col]])
  if (isTRUE(keep_unmatched)) {
    out <- ifelse(hit_any, mapped, raw)
  } else {
    out <- ifelse(hit_any, mapped, ifelse(already_dst, raw, NA_character_))
  }
  attr(out, "n_mapped") <- as.integer(sum(hit_any))
  attr(out, "n_unmatched") <- as.integer(sum(!hit_any & !already_dst & !is.na(raw) & nzchar(raw)))
  attr(out, "target") <- target
  out
}


#' Align Source Player IDs to Reference Player ID Scheme
#'
#' Automatically detects when `source_ids` and `ref_ids` live in opposite
#' schemes (`"espn"` numeric vs `"cricsheet"` hex8) and bridges `source_ids`
#' into `ref_ids`'s scheme via [normalize_player_id_crosswalk()]. When both
#' vectors already share a scheme (or use synthetic test IDs), returns
#' `as.character(source_ids)` unchanged. Emits a loud warning if both sides are
#' non-empty in opposite schemes yet bridging still produces 0% overlap.
#'
#' @param source_ids Character or numeric vector of player IDs to align.
#' @param ref_ids Character or numeric vector of reference player IDs defining
#'   the target ID scheme.
#' @param crosswalk Optional pre-loaded crosswalk `data.table` / `data.frame`.
#' @param conn Optional open DBI connection.
#' @param people_csv Optional path to `cricsheet_people.csv`.
#' @param player_names Optional character vector of player names aligned with
#'   `source_ids`.
#' @param context Optional short label for warning messages (e.g.
#'   `"player_rating_v2_snapshots vs match_squads"`).
#' @param check_overlap Logical. When `TRUE` (default), warns if bridging still
#'   produces 0% overlap with `ref_ids`. Set `FALSE` when `ref_ids` is only a
#'   small sample used for scheme detection (still warns if 0 source IDs could
#'   be mapped via the crosswalk).
#' @return Character vector aligned with `source_ids`, with attributes
#'   `src_scheme`, `ref_scheme`, `bridged`, `n_mapped`, `overlap_before`, and
#'   `overlap_after`.
#' @export
align_player_id_schemes <- function(source_ids,
                                    ref_ids,
                                    crosswalk = NULL,
                                    conn = NULL,
                                    people_csv = NULL,
                                    player_names = NULL,
                                    context = NULL,
                                    check_overlap = TRUE) {
  src <- as.character(source_ids)
  ref <- as.character(ref_ids)
  src_scheme <- detect_player_id_scheme(src)
  ref_scheme <- detect_player_id_scheme(ref)

  u_src <- unique(src[!is.na(src) & nzchar(src)])
  u_ref <- unique(ref[!is.na(ref) & nzchar(ref)])
  ov_before <- if (length(u_src) > 0L && length(u_ref) > 0L) {
    sum(!is.na(data.table::chmatch(u_src, u_ref)))
  } else {
    0L
  }

  needs_bridge <- (src_scheme %in% c("espn", "cricsheet")) &&
    (ref_scheme %in% c("espn", "cricsheet")) &&
    !identical(src_scheme, ref_scheme)

  if (!needs_bridge) {
    attr(src, "src_scheme") <- src_scheme
    attr(src, "ref_scheme") <- ref_scheme
    attr(src, "bridged") <- FALSE
    attr(src, "n_mapped") <- 0L
    attr(src, "overlap_before") <- as.integer(ov_before)
    attr(src, "overlap_after") <- as.integer(ov_before)
    return(src)
  }

  mapped <- normalize_player_id_crosswalk(
    ids = src,
    target = ref_scheme,
    crosswalk = crosswalk,
    conn = conn,
    people_csv = people_csv,
    player_names = player_names,
    keep_unmatched = TRUE
  )
  u_map <- unique(mapped[!is.na(mapped) & nzchar(mapped)])
  ov_after <- if (length(u_map) > 0L && length(u_ref) > 0L) {
    sum(!is.na(data.table::chmatch(u_map, u_ref)))
  } else {
    0L
  }

  n_mapped_v <- as.integer(attr(mapped, "n_mapped") %||% 0L)
  if (length(u_src) > 0L && length(u_ref) > 0L) {
    ctx_str <- if (!is.null(context) && nzchar(context)) paste0(" [", context, "]") else ""
    if (isTRUE(check_overlap) && ov_after == 0L) {
      cli::cli_warn(paste0(
        "ESPN<->Cricsheet ID crosswalk{ctx_str} produced 0% overlap ({src_scheme} -> {ref_scheme}, ",
        "{length(u_src)} source IDs vs {length(u_ref)} reference IDs). ",
        "Check cricsheet_people.csv / people_register availability."
      ))
    } else if (!isTRUE(check_overlap) && n_mapped_v == 0L) {
      cli::cli_warn(paste0(
        "ESPN<->Cricsheet ID crosswalk{ctx_str} mapped 0 of {length(u_src)} source IDs ({src_scheme} -> {ref_scheme}). ",
        "Check cricsheet_people.csv / people_register availability."
      ))
    }
  }

  attr(mapped, "src_scheme") <- src_scheme
  attr(mapped, "ref_scheme") <- ref_scheme
  attr(mapped, "bridged") <- TRUE
  attr(mapped, "overlap_before") <- as.integer(ov_before)
  attr(mapped, "overlap_after") <- as.integer(ov_after)
  mapped
}


# Internal canonical team-name normalizer for match-orientation comparison
.norm_orientation_team <- function(x) {
  s <- tolower(trimws(as.character(x)))
  s <- gsub("\\s*\\((women|woman|men|w|m|npl|bpl|cpl|ipl|bbl|wbbl|wpl|il20|ilt20|sa20|psl|lpl)\\)\\s*$", "", s)
  s <- gsub("\\s+(women|woman|womens|men|xi|1st xi|cricket team)$", "", s)
  s <- gsub("[^a-z0-9]+", " ", s)
  s <- trimws(gsub("\\s+", " ", s))

  aliases <- c(
    # Country abbreviations commonly used in ESPN Women's/short team labels
    "aus" = "australia",
    "eng" = "england",
    "ind" = "india",
    "nz"  = "new zealand",
    "pak" = "pakistan",
    "sa"  = "south africa",
    "sl"  = "sri lanka",
    "wi"  = "west indies",
    "ban" = "bangladesh",
    "zim" = "zimbabwe",
    "ire" = "ireland",
    "afg" = "afghanistan",
    "sco" = "scotland",
    "nl"  = "netherlands",
    "ned" = "netherlands",
    "png" = "papua new guinea",
    "p n g" = "papua new guinea",
    "uae" = "united arab emirates",
    "u a e" = "united arab emirates",
    "usa" = "united states of america",
    "u s a" = "united states of america",
    "nam" = "namibia",
    "oma" = "oman",
    "nep" = "nepal",
    "can" = "canada",
    "hk"  = "hong kong",
    "ken" = "kenya",
    "uga" = "uganda",
    "tha" = "thailand",
    "thai" = "thailand",
    "sin" = "singapore",
    "mas" = "malaysia",
    "mal" = "malaysia",
    "ber" = "bermuda",
    "jer" = "jersey",
    "gue" = "guernsey",
    "ita" = "italy",
    "ger" = "germany",
    "den" = "denmark",
    "fra" = "france",
    "esp" = "spain",
    "aut" = "austria",
    "bel" = "belgium",
    "nor" = "norway",
    "swe" = "sweden",
    "fin" = "finland",
    "por" = "portugal",
    "cze" = "czech republic",
    "rom" = "romania",
    "hun" = "hungary",
    "lux" = "luxembourg",
    "mlt" = "malta",
    "gib" = "gibraltar",
    "rwa" = "rwanda",
    "tan" = "tanzania",
    "nig" = "nigeria",
    "gha" = "ghana",
    "bot" = "botswana",
    "mwi" = "malawi",
    "moz" = "mozambique",
    "sle" = "sierra leone",
    "van" = "vanuatu",
    "fij" = "fiji",
    "sam" = "samoa",
    "arg" = "argentina",
    "bra" = "brazil",
    "bhr" = "bahrain",
    "kuw" = "kuwait",
    "qat" = "qatar",
    "ksa" = "saudi arabia",
    "chn" = "china",
    "jpn" = "japan",
    "kor" = "south korea",
    "idn" = "indonesia",
    "phi" = "philippines",
    # Domestic / franchise spelling & rename aliases
    "keralam" = "kerala",
    "royal challengers bengaluru" = "royal challengers bangalore",
    "delhi capitals" = "delhi daredevils",
    "punjab kings" = "kings xi punjab",
    "rising pune supergiant" = "rising pune supergiants",
    "st lucia stars" = "st lucia kings",
    "st lucia zouks" = "st lucia kings",
    "barbados tridents" = "barbados royals",
    "icc world" = "world",
    "world" = "world"
  )
  hit <- match(s, names(aliases))
  s[!is.na(hit)] <- unname(aliases[hit[!is.na(hit)]])
  s
}


#' Align Pre-Match Features Table Orientation to Reference Matches (`team1`/`team2` Guard)
#'
#' Guards against silent `(team1, team2)` swaps when joining cached pre-match
#' feature tables (such as `t20_prediction_features.rds`) to `cricsheet.matches`
#' (post-Cricinfo cutover, ~30% of T20 matches list `(team1, team2)` in opposite
#' order between legacy Cricsheet and ESPN/Cricinfo).
#'
#' For every matched row whose `(feat_t1, feat_t2)` is swapped relative to
#' `ref_matches_df`'s `(ref_t1, ref_t2)`:
#' \itemize{
#'   \item Swaps `feat_t1` <-> `feat_t2` and all paired `team1_*` <-> `team2_*`
#'     and `t1_*` <-> `t2_*` columns.
#'   \item Negates all signed antisymmetric differential, advantage, home/chase
#'     side, and margin columns (`_diff`, `_eta`, `_shrunk`, `_side`, `_chase`,
#'     `_x_`, `_advantage`, `bat_advantage_*`, `*_margin`, `team1_is_home`,
#'     `home_side`).
#'   \item Flips single-side count/probability/toss columns (`team1_h2h_wins`,
#'     `team1_h2h_win_pct`, `kal_p`, `team1_won_toss`, `toss_chose_bat_first`,
#'     `toss_venue_interaction`) and `team1_wins` when `flip_target = TRUE`.
#' }
#'
#' @param features_df Data frame or `data.table` of pre-match features.
#' @param ref_matches_df Data frame or `data.table` of reference matches with
#'   canonical `(ref_t1, ref_t2)` orientation (e.g. `cricsheet.matches`).
#' @param match_id_col Match ID column name present in both tables (default
#'   `"match_id"`).
#' @param feat_t1,feat_t2 Team 1 / Team 2 column names in `features_df`.
#' @param ref_t1,ref_t2 Team 1 / Team 2 column names in `ref_matches_df`.
#' @param flip_target Logical. If `TRUE` (default), flips `team1_wins` to
#'   `1 - team1_wins` on swapped rows.
#' @param drop_unmatched Logical. If `TRUE`, drops rows whose `match_id` exists
#'   in `ref_matches_df` but whose teams could not be matched in either
#'   orientation (default `FALSE`, preserving them with a warning).
#' @return A copy of `features_df` (preserving `data.table` / `data.frame`
#'   class) oriented to match `ref_matches_df`, with diagnostic attribute
#'   `attr(out, "orientation_summary")`.
#' @export
align_match_features_orientation <- function(features_df,
                                             ref_matches_df,
                                             match_id_col = "match_id",
                                             feat_t1 = "team1",
                                             feat_t2 = "team2",
                                             ref_t1 = "team1",
                                             ref_t2 = "team2",
                                             flip_target = TRUE,
                                             drop_unmatched = FALSE) {
  is_dt <- data.table::is.data.table(features_df)
  out <- data.table::copy(data.table::as.data.table(features_df))
  ref <- data.table::as.data.table(ref_matches_df)

  if (nrow(out) == 0L || nrow(ref) == 0L) {
    attr(out, "orientation_summary") <- list(
      n_total = nrow(out), n_matched_id = 0L, n_same = 0L, n_swapped = 0L, n_unmatched = 0L
    )
    return(if (is_dt) out[] else as.data.frame(out))
  }

  req_f <- c(match_id_col, feat_t1, feat_t2)
  req_r <- c(match_id_col, ref_t1, ref_t2)
  if (!all(req_f %in% names(out))) {
    cli::cli_abort("features_df is missing column{?s}: {.val {setdiff(req_f, names(out))}}.")
  }
  if (!all(req_r %in% names(ref))) {
    cli::cli_abort("ref_matches_df is missing column{?s}: {.val {setdiff(req_r, names(ref))}}.")
  }

  ref_u <- unique(
    data.table::data.table(
      .mid = as.character(ref[[match_id_col]]),
      .rt1 = as.character(ref[[ref_t1]]),
      .rt2 = as.character(ref[[ref_t2]])
    ),
    by = ".mid"
  )
  m_idx <- data.table::chmatch(as.character(out[[match_id_col]]), ref_u$.mid)
  has_ref <- !is.na(m_idx)

  status <- rep("no_ref", nrow(out))
  if (any(has_ref)) {
    h_i <- which(has_ref)
    nf1 <- .norm_orientation_team(out[[feat_t1]][h_i])
    nf2 <- .norm_orientation_team(out[[feat_t2]][h_i])
    nr1 <- .norm_orientation_team(ref_u$.rt1[m_idx[h_i]])
    nr2 <- .norm_orientation_team(ref_u$.rt2[m_idx[h_i]])

    exact_same <- nzchar(nf1) & nzchar(nf2) & (nf1 == nr1) & (nf2 == nr2)
    exact_swap <- nzchar(nf1) & nzchar(nf2) & (nf1 == nr2) & (nf2 == nr1)

    # Single-side unambiguous fallback (handles franchise renames when the opponent matches cleanly)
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
  unm_i <- which(status == "unmatched")

  if (length(swap_i) > 0L) {
    nm <- names(out)

    # 1. Swap feat_t1 <-> feat_t2
    tmp_t1 <- out[[feat_t1]][swap_i]
    data.table::set(out, swap_i, feat_t1, out[[feat_t2]][swap_i])
    data.table::set(out, swap_i, feat_t2, tmp_t1)

    # 2. Swap all paired team1_* <-> team2_* and t1_* <-> t2_* columns
    for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
      c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
      if (c2 %in% nm) {
        tmp <- out[[c1]][swap_i]
        data.table::set(out, swap_i, c1, out[[c2]][swap_i])
        data.table::set(out, swap_i, c2, tmp)
      }
    }

    # 3. Negate all numeric antisymmetric differentials, advantages, sides, and margins
    anti_pat <- paste0(
      "(_diff($|_)|_eta$|_shrunk$|_side$|^home_side$|_chase$|_x_|_advantage$|",
      "^bat_advantage_|^(predicted|expected|actual|unified|team1)_margin$)"
    )
    for (dc in grep(anti_pat, nm, value = TRUE)) {
      if (is.numeric(out[[dc]])) {
        data.table::set(out, swap_i, dc, -out[[dc]][swap_i])
      }
    }
    if ("team1_is_home" %in% nm && is.numeric(out[["team1_is_home"]])) {
      data.table::set(out, swap_i, "team1_is_home", -out[["team1_is_home"]][swap_i])
    }

    # 4. Flip single-side H2H wins/probabilities & toss ownership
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
    if ("team1_won_toss" %in% nm && is.numeric(out[["team1_won_toss"]])) {
      tw_v <- out[["team1_won_toss"]][swap_i]
      ok_tw <- is.finite(tw_v) & (tw_v %in% c(0, 1))
      new_tw <- tw_v
      new_tw[ok_tw] <- 1 - tw_v[ok_tw]
      if (is.integer(out[["team1_won_toss"]])) new_tw <- as.integer(new_tw)
      data.table::set(out, swap_i, "team1_won_toss", new_tw)
      if ("toss_chose_bat_first" %in% nm && "toss_elect_bat" %in% nm) {
        data.table::set(out, swap_i, "toss_chose_bat_first",
                        as.numeric(out[["team1_won_toss"]][swap_i]) * as.numeric(out[["toss_elect_bat"]][swap_i]))
      }
      if ("toss_venue_interaction" %in% nm && "venue_chase_success_rate" %in% nm) {
        data.table::set(out, swap_i, "toss_venue_interaction",
                        as.numeric(out[["team1_won_toss"]][swap_i]) * (as.numeric(out[["venue_chase_success_rate"]][swap_i]) - 0.5))
      }
    }

    # 5. Flip binary target when requested
    if (isTRUE(flip_target) && "team1_wins" %in% nm && is.numeric(out[["team1_wins"]])) {
      y_v <- out[["team1_wins"]][swap_i]
      new_y <- 1 - y_v
      if (is.integer(out[["team1_wins"]])) new_y <- as.integer(round(new_y))
      data.table::set(out, swap_i, "team1_wins", new_y)
    }
  }

  if (length(unm_i) > 0L) {
    cli::cli_warn(paste0(
      "align_match_features_orientation(): {length(unm_i)} match{?es} matched by {match_id_col} ",
      "could not align team1/team2 names cleanly",
      if (isTRUE(drop_unmatched)) " (dropping unmatched rows)." else " (left unswapped)."
    ))
    if (isTRUE(drop_unmatched)) {
      out <- out[-unm_i]
    }
  }

  summary_info <- list(
    n_total = nrow(features_df),
    n_matched_id = as.integer(sum(has_ref)),
    n_same = as.integer(sum(status == "same")),
    n_swapped = as.integer(length(swap_i)),
    n_unmatched = as.integer(length(unm_i))
  )

  res <- if (is_dt) out[] else as.data.frame(out)
  attr(res, "orientation_summary") <- summary_info
  res
}
