# The same ground appears under several venue names (bouncerverse#73).
#
# Geocoding 289 Test venues produced 67 coordinate keys shared by more than one
# name, and across all formats 16,141 of 21,776 matches (74.1%) sit on a venue
# whose coordinates are shared. Four distinct causes, and only two of them are
# aliases:
#
#   suffix creep  Brisbane Cricket Ground | ..., Woolloongabba |
#                 ..., Woolloongabba, Brisbane      -- the Gabba, three times
#   renames       Feroz Shah Kotla -> Arun Jaitley Stadium
#   spellings     Daren vs Darren Sammy National Cricket Stadium
#   PROXIMITY     the Colombo cluster -- SSC, NCC, Colts, P Sara and others are
#                 genuinely different grounds within a kilometre
#
# Why this is not cosmetic: every venue-keyed feature is computed on a fraction
# of the ground's real history. venue_result_rate is 13.9% of model A's gain in
# Test win probability, and time_causal_venue_mean() reports n_prior -- matches
# at the ground BEFORE this one -- so an aliased ground looks like it has less
# history than it does and is shrunk further toward the prior than it should be.
#
# COORDINATES ARE NOT A SAFE MERGE KEY ON THEIR OWN. Checked against cricsheet's
# own `city` column, which the geocoder never saw:
#
#   County Ground             261 matches | 6 cities: Bristol, Chelmsford, Derby, Hove, ...
#   Lord's                    102 matches | 1 city:   London
#
# `County Ground` is a generic English name covering at least six grounds, and
# it geocoded to one arbitrary point. Seventeen venue names span more than one
# city (884 matches). So a coordinate collision means "same ground", "adjacent
# grounds", or "the geocoder had to guess", and only names can tell them apart.
#
# The rule below therefore merges only where BOTH agree: one name is a prefix of
# another modulo punctuation, they share coordinates, AND every name involved
# maps to exactly one city. Everything else is reported for a human, the way
# build_player_id_map() excludes 58 ambiguous player names rather than guessing.

#' Normalise a venue name for comparison
#' @keywords internal
.venue_norm <- function(x) tolower(gsub("[^a-z0-9]", "", tolower(x)))

#' The merge rules, separated from the database so they can be tested
#'
#' @param d data.table with `venue`, `city`, `matches`, `latitude`, `longitude`
#'   and optionally `n_cities` (how many distinct cities the name is used in).
#' @param has_ncities Logical. TRUE if `d` already carries `n_cities`.
#' @param min_matches Integer. Alias names below this are left alone.
#' @return As [build_venue_id_map()].
#' @keywords internal
.venue_map_from <- function(d, has_ncities = FALSE, min_matches = 1L) {
  d <- data.table::as.data.table(data.table::copy(d))
  if (!has_ncities && !"n_cities" %in% names(d)) d[, n_cities := 1L]
  d[, coord_key := sprintf("%.2f_%.2f", round(latitude, 2), round(longitude, 2))]
  d[, nname := .venue_norm(venue)]

  # A name used in more than one city cannot be resolved by coordinates. It is
  # not an alias of anything -- it is one label over several grounds.
  ambiguous <- d[n_cities > 1]
  d <- d[n_cities <= 1]

  groups <- d[, .N, by = coord_key][N > 1, coord_key]
  keep <- list(); review <- list()

  for (k in groups) {
    g <- d[coord_key == k]
    longest <- g$nname[which.max(nchar(g$nname))]
    is_creep <- all(vapply(g$nname, function(x) startsWith(longest, x), logical(1)))
    cities <- unique(g$city[!is.na(g$city)])
    if (!is_creep) {
      review[[length(review) + 1L]] <- data.table::data.table(
        coord_key = k, reason = "names are not one prefix family",
        venues = paste(g$venue, collapse = " | "))
      next
    }
    if (length(cities) > 1) {
      review[[length(review) + 1L]] <- data.table::data.table(
        coord_key = k, reason = "prefix family spans several cities",
        venues = paste(g$venue, collapse = " | "))
      next
    }
    # Canonical = the most-used name, so the merge disturbs the fewest rows.
    data.table::setorder(g, -matches)
    canon <- g$venue[1]
    src <- g[venue != canon & matches >= min_matches, venue]
    if (length(src)) {
      keep[[length(keep) + 1L]] <- data.table::data.table(
        venue = src, canonical_venue = canon)
    }
  }

  out <- if (length(keep)) data.table::rbindlist(keep) else
    data.table::data.table(venue = character(), canonical_venue = character())

  # A source must never also be a target, or applying the map twice would move
  # rows again -- the same invariant build_player_id_map() asserts.
  stopifnot("a venue cannot be both an alias and a canonical target" =
              !any(out$canonical_venue %in% out$venue))

  data.table::setattr(out, "ambiguous",
    if (nrow(ambiguous)) ambiguous[, .(venue, matches, n_cities)] else
      data.table::data.table(venue = character(), matches = numeric(), n_cities = integer()))
  data.table::setattr(out, "review",
    if (length(review)) data.table::rbindlist(review) else
      data.table::data.table(coord_key = character(), reason = character(), venues = character()))
  out[]
}

#' Build a Venue Name Crosswalk
#'
#' Maps alias venue names to a canonical one. Mirrors
#' [build_player_id_map()]: conservative, auditable, and it declines rather
#' than guesses.
#'
#' @param conn DBI connection; opened read-only and closed on exit if NULL.
#' @param min_matches Integer. Ignore names with fewer than this many matches
#'   when deciding a canonical target. Default 1.
#'
#' @return data.table with `venue` (the alias) and `canonical_venue`. Carries
#'   two attributes for inspection: `ambiguous`, the names spanning several
#'   cities, and `review`, coordinate groups that were NOT merged and why.
#' @export
build_venue_id_map <- function(conn = NULL, min_matches = 1L) {
  own <- is.null(conn)
  if (own) {
    conn <- get_db_connection(read_only = TRUE)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }

  v <- data.table::as.data.table(DBI::dbGetQuery(conn, "
    SELECT m.venue,
           COUNT(*) AS matches,
           COUNT(DISTINCT m.city) FILTER (WHERE m.city IS NOT NULL) AS n_cities,
           ANY_VALUE(m.city) AS city
    FROM cricsheet.matches m WHERE m.venue IS NOT NULL GROUP BY 1"))
  co <- load_venue_coordinates(conn)
  if (is.null(co) || !nrow(co)) {
    cli::cli_warn("No venue coordinates available; returning an empty crosswalk.")
    return(data.table::data.table(venue = character(), canonical_venue = character()))
  }

  d <- merge(v, co[, .(venue, latitude, longitude)], by = "venue")
  .venue_map_from(d, has_ncities = TRUE, min_matches = min_matches)
}

#' Apply a Venue Crosswalk in Place
#'
#' Modifies `dt` by reference when it is already a data.table, matching
#' [canonicalise_player_ids()].
#'
#' @section Why not as.data.table():
#' `as.data.table()` on an object that is ALREADY a data.table performs a full
#' deep copy -- it is not the no-op it looks like. Writing
#' `d <- as.data.table(dt)` and then updating `d` therefore updates a throwaway
#' and leaves the caller's table untouched, silently. That is exactly what this
#' function did until the effect measurement came back reporting no change at
#' all, which is the only reason it was caught.
#'
#' @param dt data.table with a `venue` column, modified by reference.
#' @param map Output of [build_venue_id_map()].
#' @return `dt`, invisibly, with `venue` canonicalised.
#' @export
canonicalise_venues <- function(dt, map) {
  stopifnot(is.data.frame(dt), "venue" %in% names(dt))
  if (!nrow(map)) return(invisible(dt))
  if (!data.table::is.data.table(dt)) {
    dt <- data.table::as.data.table(dt)
  }
  data.table::setDT(dt)
  dt[data.table::as.data.table(map), on = "venue", venue := i.canonical_venue]
  invisible(dt[])
}


#' Flatten Multi-Hop Chains and Cycles in venue_aliases
#'
#' `venue_aliases` must maintain the invariant that no `canonical_venue` is
#' ever also an `alias` key -- a single-hop lookup (this table's own normal
#' read pattern, `match(venue, alias)`) silently stops at an intermediate
#' name otherwise. This bit twice (2026-08-29 commit d6c80c1, and again
#' 2026-09-01 reconciling a large batch of new rows): adding a row whose
#' canonical target is itself an existing alias key creates a chain or, if
#' the existing row points back the other way, a real cycle.
#'
#' Ground truth, not an arbitrary tie-break: every node visited while
#' resolving a chain is checked against how many rows it actually has in
#' `cricsheet.matches` right now, and the one with the most real rows wins.
#' A phantom string (0 rows) never wins against a populated one, and a
#' 2-cycle is resolved the same way rather than by insertion order.
#'
#' @param conn DBI connection with write access; opened and closed if NULL.
#' @param dry_run Logical. TRUE (the default) reports what would change and
#'   writes nothing.
#' @return data.table of the rows that would be, or were, repointed, invisibly.
#' @export
flatten_venue_alias_table <- function(conn = NULL, dry_run = TRUE) {
  own <- is.null(conn)
  if (own) {
    conn <- get_db_connection(read_only = dry_run)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }
  if (!table_exists(conn, "venue_aliases")) return(invisible(data.table::data.table()))

  va <- data.table::as.data.table(DBI::dbGetQuery(conn, "SELECT alias, canonical_venue FROM venue_aliases"))
  if (!nrow(va)) return(invisible(va))

  all_strings <- unique(c(va$alias, va$canonical_venue))
  counts_df <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf(
    "SELECT venue, COUNT(*) AS n FROM cricsheet.matches WHERE venue IN (%s) GROUP BY 1",
    paste(sprintf("'%s'", gsub("'", "''", all_strings)), collapse = ","))))
  row_count <- stats::setNames(rep(0L, length(all_strings)), all_strings)
  if (nrow(counts_df)) row_count[counts_df$venue] <- counts_df$n

  # Only re-litigate a row's target if it is ACTUALLY part of a chain --
  # i.e. its current canonical_venue is itself a known alias key. A plain,
  # non-chained mapping is left exactly as-is regardless of relative row
  # counts: re-deriving "the right direction" from corpus volume for every
  # row (not just chained ones) can flip a perfectly correct, deliberately-
  # chosen mapping when both sides happen to have similar volume. Caught by
  # a test before this shipped: a 1-hop alias/canonical pair with equal
  # counts on both sides was getting reversed for no reason.
  resolve_by_ground_truth <- function(v, map, counts, max_hops = 20L) {
    visited <- v
    cur <- v
    for (i in seq_len(max_hops)) {
      hit <- map[alias == cur, canonical_venue]
      if (!length(hit) || hit[1] %in% visited) break
      cur <- hit[1]
      visited <- c(visited, cur)
    }
    n <- counts[visited]
    n[is.na(n)] <- 0L
    visited[which.max(n)]
  }
  is_chained <- va$canonical_venue %in% va$alias
  va[, final := canonical_venue]
  if (any(is_chained)) {
    va[is_chained, final := vapply(alias, resolve_by_ground_truth, character(1),
                                   map = va, counts = row_count)]
  }
  changed <- va[final != canonical_venue]

  final_map <- stats::setNames(va$final, va$alias)
  still_bad <- va[final %in% alias & final != alias & final_map[final] != final]
  if (nrow(still_bad)) {
    cli::cli_abort("{nrow(still_bad)} row{?s} still chain after ground-truth resolution -- investigate before writing.")
  }

  if (!dry_run && nrow(changed)) {
    for (i in seq_len(nrow(changed))) {
      DBI::dbExecute(conn, "UPDATE venue_aliases SET canonical_venue = ? WHERE alias = ?",
                     params = list(changed$final[i], changed$alias[i]))
    }
    self_final <- va[final == alias, alias]
    if (length(self_final)) {
      for (s in self_final) DBI::dbExecute(conn, "DELETE FROM venue_aliases WHERE alias = ?", params = list(s))
    }
    va2 <- data.table::as.data.table(DBI::dbGetQuery(conn, "SELECT alias, canonical_venue FROM venue_aliases"))
    still_bad2 <- va2[canonical_venue %in% alias & canonical_venue != alias]
    if (nrow(still_bad2)) {
      cli::cli_abort("{nrow(still_bad2)} chain{?s} remain after flattening -- did not apply cleanly.")
    }
    cli::cli_alert_success("Flattened {nrow(changed)} row{?s} by ground truth; 0 chains remain ({nrow(va2)} rows).")
  } else if (nrow(changed)) {
    cli::cli_alert_info("{nrow(changed)} row{?s} would be repointed to their ground-truth target (dry run).")
  }
  invisible(changed[, .(alias, canonical_venue, final)])
}


#' Store Derived Aliases in the Existing venue_aliases Table
#'
#' There is already a `venue_aliases` table and a resolver
#' ([normalize_venue()], [add_venue_alias()]), so derived aliases belong THERE
#' rather than in a second mechanism. [build_venue_id_map()] supplies content;
#' this writes it.
#'
#' @section What the existing table contains:
#' 98 hand-curated rows, and only **27 of their aliases appear as a cricsheet
#' venue name at all** -- they are abbreviations like `MCG`, `SCG`, `Gabba` and
#' `WACA` written against a different naming convention. So the machinery is
#' real and its content largely does not match the corpus it is applied to. The
#' derivation adds 116 aliases that DO occur in cricsheet.
#'
#' @param map Output of [build_venue_id_map()].
#' @param conn DBI connection with write access; opened and closed if NULL.
#' @param dry_run Logical. TRUE (the default) reports what would change and
#'   writes nothing. Populating this table moves every venue-keyed feature, so
#'   the write is opt-in.
#' @return data.table of the rows that would be, or were, inserted.
#' @export
store_venue_aliases <- function(map, conn = NULL, dry_run = TRUE) {
  stopifnot(is.data.frame(map), all(c("venue", "canonical_venue") %in% names(map)))
  own <- is.null(conn)
  if (own) {
    conn <- get_db_connection(read_only = dry_run)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }
  m <- data.table::as.data.table(map)[, .(alias = venue, canonical_venue)]
  if (!nrow(m)) return(m[])

  existing <- if (table_exists(conn, "venue_aliases")) {
    data.table::as.data.table(DBI::dbGetQuery(conn,
      "SELECT alias, canonical_venue AS existing_canonical FROM venue_aliases"))
  } else data.table::data.table(alias = character(), existing_canonical = character())

  m <- merge(m, existing, by = "alias", all.x = TRUE)

  # A row already present with a DIFFERENT target is a disagreement between a
  # hand-curated decision and a derived one.
  #
  # Deference is the right default -- but ONLY when the curated target actually
  # exists in the corpus. It usually does not: 12 of the 13 disagreements point
  # at names cricsheet never uses ("Trent Bridge Nottingham" against the real
  # "Trent Bridge, Nottingham"). Keeping those splits the ground rather than
  # merging it, because the alias resolves to a phantom while its sibling keeps
  # the real name. Curation earns deference when its answer is reachable.
  real <- DBI::dbGetQuery(conn,
    "SELECT DISTINCT venue FROM cricsheet.matches WHERE venue IS NOT NULL")$venue
  clash <- m[!is.na(existing_canonical) & existing_canonical != canonical_venue]
  clash[, `:=`(curated_real = existing_canonical %in% real,
               derived_real = canonical_venue %in% real)]
  keep_curated <- clash[curated_real == TRUE]
  fix_curated  <- clash[curated_real == FALSE & derived_real == TRUE]

  if (nrow(keep_curated)) {
    cli::cli_alert_info(
      "{nrow(keep_curated)} derived alias{?es} disagree with a curated mapping whose target IS real; curation kept.")
  }
  if (nrow(fix_curated)) {
    cli::cli_warn(c(
      "{nrow(fix_curated)} curated mapping{?s} point at a venue name cricsheet never uses, so they SPLIT the ground:",
      stats::setNames(sprintf("%s: %s (absent) -> %s",
                              fix_curated$alias, fix_curated$existing_canonical,
                              fix_curated$canonical_venue),
                      rep("*", nrow(fix_curated)))))
    if (!dry_run) {
      for (i in seq_len(nrow(fix_curated))) {
        DBI::dbExecute(conn,
          "UPDATE venue_aliases SET canonical_venue = ? WHERE alias = ?",
          params = list(fix_curated$canonical_venue[i], fix_curated$alias[i]))
      }
      cli::cli_alert_success("Repointed {nrow(fix_curated)} curated alias{?es} at names that exist.")
    }
  }
  new <- m[is.na(existing_canonical), .(alias, canonical_venue)]

  cli::cli_alert_info(
    "{nrow(new)} new alias{?es} to add; {nrow(m) - nrow(new)} already present.")
  if (dry_run) {
    cli::cli_alert_info("Dry run -- nothing written. Pass {.code dry_run = FALSE} to apply.")
    return(new[])
  }
  if (nrow(new)) {
    duckdb::duckdb_register(conn, "va_staging", as.data.frame(new))
    on.exit(duckdb::duckdb_unregister(conn, "va_staging"), add = TRUE)
    DBI::dbExecute(conn,
      "INSERT INTO venue_aliases (alias, canonical_venue) SELECT alias, canonical_venue FROM va_staging")
    cli::cli_alert_success("Inserted {nrow(new)} alias{?es}.")
  }

  # The gap that let a real chain/cycle bug happen twice (2026-08-29,
  # 2026-09-01): this function checks whether an ALIAS it's inserting
  # already exists with a different target, but never checked whether the
  # new CANONICAL is itself an existing alias key. Flatten unconditionally
  # after every write, not just when new rows were added -- fix_curated
  # above can also repoint an existing row onto a target that chains.
  if (nrow(new) || nrow(fix_curated)) {
    flatten_venue_alias_table(conn = conn, dry_run = FALSE)
  }
  new[]
}


# ============================================================================
# CRICSHEET VENUE CANONICALIZER & BALL-WEIGHTED PROFILE DEDUPLICATION
# ============================================================================
#
# Resolves verified Cricsheet spelling/renaming aliases and unambiguous
# "<Ground>" -> "<Ground>, <City>" suffix creep upstream in venue profile
# builders, while guarding generic multi-city names ("County Ground",
# "Queen's Park", "Gymkhana Club Ground", "National Stadium", "Nehru Stadium",
# "Recreation Ground", "Sports Ground", etc.) and sub-ground suffixes
# ("Academy Ground", "Nursery", "Outer Oval", etc.) from false merges.
#
# Note on Motera (Ahmedabad): pre-2015 "Sardar Patel Stadium, Motera"
# (demolished 2015) and post-Feb 2021 "Narendra Modi Stadium, Ahmedabad"
# (new 132k stadium, 5.8-year gap) are intentionally kept distinct per
# data-raw/data-acquisition/fix_motera_split.R; only the pre-2015 Sardar Patel
# spelling variants are merged together.

.VENUE_EXACT_ALIASES <- c(
  # Chattogram / Chittagong (Bangladesh): historical and 2025 rename
  "zahur ahmed chowdhury stadium, chittagong" =
    "Zahur Ahmed Chowdhury Stadium, Chattogram",
  "chittagong divisional stadium" =
    "Zahur Ahmed Chowdhury Stadium, Chattogram",
  "bir sreshtho flight lieutenant matiur rahman stadium, chattogram" =
    "Zahur Ahmed Chowdhury Stadium, Chattogram",

  # Delhi (India): Feroz Shah Kotla -> Arun Jaitley Stadium
  "feroz shah kotla" = "Arun Jaitley Stadium, Delhi",
  "feroz shah kotla, delhi" = "Arun Jaitley Stadium, Delhi",
  "kotla" = "Arun Jaitley Stadium, Delhi",

  # Bengaluru (India): M Chinnaswamy Stadium punctuation & city rename
  "m.chinnaswamy stadium" = "M Chinnaswamy Stadium, Bengaluru",
  "m. chinnaswamy stadium" = "M Chinnaswamy Stadium, Bengaluru",
  "m chinnaswamy stadium, bangalore" = "M Chinnaswamy Stadium, Bengaluru",
  "m.chinnaswamy stadium, bangalore" = "M Chinnaswamy Stadium, Bengaluru",
  "m. chinnaswamy stadium, bangalore" = "M Chinnaswamy Stadium, Bengaluru",
  "m.chinnaswamy stadium, bengaluru" = "M Chinnaswamy Stadium, Bengaluru",
  "m. chinnaswamy stadium, bengaluru" = "M Chinnaswamy Stadium, Bengaluru",

  # Chennai (India): MA Chidambaram Stadium punctuation variants
  "m.a.chidambaram stadium" = "MA Chidambaram Stadium, Chepauk, Chennai",
  "m.a. chidambaram stadium" = "MA Chidambaram Stadium, Chepauk, Chennai",
  "m.a. chidambaram stadium, chepauk" = "MA Chidambaram Stadium, Chepauk, Chennai",
  "m.a. chidambaram stadium, chepauk, chennai" = "MA Chidambaram Stadium, Chepauk, Chennai",
  "ma chidambaram stadium, chepauk" = "MA Chidambaram Stadium, Chepauk, Chennai",

  # Old Motera pre-2015 variants (kept distinct from post-2021 Narendra Modi Stadium)
  "sardar patel (gujarat) stadium, motera" = "Sardar Patel Stadium, Motera",

  # Colombo / Khettarama (Sri Lanka): R Premadasa Stadium
  "r.premadasa stadium, khettarama" = "R Premadasa Stadium, Colombo",
  "r premadasa stadium, khettarama" = "R Premadasa Stadium, Colombo",
  "r.premadasa stadium, colombo" = "R Premadasa Stadium, Colombo",
  "r.premadasa stadium" = "R Premadasa Stadium, Colombo",

  # Visakhapatnam (India): hyphen / city variant
  "dr. y.s. rajasekhara reddy aca vdca cricket stadium" =
    "Dr. Y.S. Rajasekhara Reddy ACA-VDCA Cricket Stadium, Visakhapatnam",
  "dr. y.s. rajasekhara reddy aca vdca cricket stadium, visakhapatnam" =
    "Dr. Y.S. Rajasekhara Reddy ACA-VDCA Cricket Stadium, Visakhapatnam",

  # New Chandigarh / Mullanpur (India)
  "maharaja yadavindra singh international cricket stadium, mullanpur" =
    "Maharaja Yadavindra Singh International Cricket Stadium, New Chandigarh",

  # Mumbai / Navi Mumbai (India): DY Patil Sports Academy
  "dr dy patil sports academy, navi mumbai" =
    "Dr DY Patil Sports Academy, Mumbai",

  # The Hague / Voorburg (Netherlands)
  "sportpark westvliet, voorburg" = "Sportpark Westvliet, The Hague",

  # East London / KuGumpo City (South Africa)
  "buffalo park, kugumpo city" = "Buffalo Park, East London",

  # St George's, Grenada (West Indies)
  "national cricket stadium, grenada" =
    "National Cricket Stadium, St George's, Grenada",

  # Sookholme / Nettleworth (England)
  "the john fretwell sporting complex, nettleworth" =
    "The John Fretwell Sporting Complex, Sookholme",

  # Abu Dhabi (UAE): main stadium only (Nursery 1 & Nursery 2 stay separate)
  "sheikh zayed stadium" = "Zayed Cricket Stadium, Abu Dhabi",
  "sheikh zayed stadium, abu dhabi" = "Zayed Cricket Stadium, Abu Dhabi",
  "sheikh zayed cricket stadium" = "Zayed Cricket Stadium, Abu Dhabi",

  # Johannesburg (South Africa): Wanderers leading-"The" & New Wanderers variants
  "wanderers stadium, johannesburg" = "The Wanderers Stadium, Johannesburg",
  "new wanderers stadium" = "The Wanderers Stadium, Johannesburg",
  "new wanderers stadium, johannesburg" = "The Wanderers Stadium, Johannesburg",

  # English city-qualified County Ground sponsor / leading-"The" variants
  # (bare "County Ground" is generic multi-city and NEVER aliased here)
  "the county ground, hove" = "County Ground, Hove",
  "the county ground, taunton" = "The Cooper Associates County Ground, Taunton",
  "county ground, taunton" = "The Cooper Associates County Ground, Taunton",
  "the royal & sun alliance county ground, bristol" = "County Ground, Bristol",
  "new road, worcester" = "County Ground, New Road, Worcester",

  # Paarl & Port Elizabeth / Gqeberha (South Africa)
  "boland bank park, paarl" = "Boland Park, Paarl",
  "st george's park, gqeberha" = "St George's Park, Port Elizabeth",

  # Wellington (New Zealand): sponsor renames
  "cello basin reserve" = "Basin Reserve, Wellington",
  "westpac stadium" = "Sky Stadium, Wellington",

  # Carrara & Darwin (Australia)
  "people first stadium, carrara" = "Carrara Oval",
  "marrara cricket ground, darwin" = "Marrara Stadium, Darwin",
  "marrara cricket ground" = "Marrara Stadium, Darwin",

  # Sharjah & ICC Academy Ground No 2 (UAE)
  "sharjah cricket association stadium" = "Sharjah Cricket Stadium",
  "icc academy oval 2" = "ICC Academy Ground No 2",

  # Pearland (USA), Chandigarh Sector 16 & Vadodara (India)
  "choice moosa stadium, pearland" = "Moosa Cricket Stadium, Pearland",
  "cricket stadium, sector-16" = "Sector 16 Stadium",
  "reliance cricket stadium" = "Reliance Stadium",

  # Kuala Lumpur (Malaysia), Harare (Zimbabwe), Sylhet (Bangladesh), Sedbergh (England)
  "kinrara oval" = "Kinrara Academy Oval",
  "old hararians sports club" = "Old Hararians",
  "sylhet stadium" = "Sylhet International Cricket Stadium",
  "the cricket field, sedbergh school" = "Sedbergh School",

  # Gros Islet, St Lucia (West Indies): Darren/Daren spelling & Beausejour rename
  "darren sammy national cricket stadium" =
    "Daren Sammy National Cricket Stadium, Gros Islet, St Lucia",
  "darren sammy national cricket stadium, gros islet, st lucia" =
    "Daren Sammy National Cricket Stadium, Gros Islet, St Lucia",
  "beausejour cricket ground, gros islet, st lucia" =
    "Daren Sammy National Cricket Stadium, Gros Islet, St Lucia"
)

# Generic multi-city ground names that MUST NEVER be merged by comma-prefix
# matching, even when only one "<Base>, <City>" variant happens to appear in a
# single format slice (e.g. "Queen's Park" vs "Queen's Park, Chesterfield").
.GENERIC_VENUE_BASES <- c(
  "county ground",
  "the county ground",
  "queen's park",
  "queens park",
  "gymkhana club ground",
  "gymkhana club",
  "national stadium",
  "nehru stadium",
  "recreation ground",
  "sports ground",
  "cricket ground",
  "sports club",
  "sports club ground",
  "club ground",
  "municipal stadium",
  "central ground",
  "central recreation ground",
  "university ground",
  "university oval",
  "memorial ground",
  "victoria park"
)

# Comma-suffixes that indicate a distinct adjacent sub-ground rather than a
# city/region qualifier (e.g. "Sylhet International Cricket Stadium, Academy Ground").
.VENUE_SUBGROUND_REGEX <- paste0(
  "\\b(",
  "academy|outer|ground|oval|field|fields|turf|pitch|nursery|",
  "annex|annexe|practice|no\\.?\\s*[0-9]+|b\\s+ground|[0-9]+",
  ")\\b"
)

#' Normalise whitespace and case for venue alias lookup
#' @keywords internal
.venue_ws_norm <- function(x) {
  tolower(trimws(gsub("\\s+", " ", as.character(x))))
}

#' Return Verified Cricsheet Venue Exact Aliases and Generic Guards
#'
#' Exposes the curated single-hop Cricsheet venue alias lookup used by
#' [canonicalise_venue_names()] and [deduplicate_venue_profiles()].
#'
#' @return A `data.table` with columns `alias_norm` (normalised lowercase key)
#'   and `canonical_venue`. Carries attribute `generic_bases` listing bare
#'   multi-city ground names protected from comma-prefix merging.
#' @export
canonical_venue_aliases <- function() {
  out <- data.table::data.table(
    alias_norm      = names(.VENUE_EXACT_ALIASES),
    canonical_venue = unname(.VENUE_EXACT_ALIASES)
  )
  data.table::setattr(out, "generic_bases", .GENERIC_VENUE_BASES)
  out[]
}

#' Coerce optional extra_aliases input into a normalised named character vector
#' @keywords internal
.parse_extra_venue_aliases <- function(extra_aliases) {
  if (is.null(extra_aliases) || length(extra_aliases) == 0L) {
    return(stats::setNames(character(0), character(0)))
  }
  if (is.data.frame(extra_aliases)) {
    if (!nrow(extra_aliases)) {
      return(stats::setNames(character(0), character(0)))
    }
    src_col <- if ("alias" %in% names(extra_aliases)) "alias" else
      if ("venue" %in% names(extra_aliases)) "venue" else NULL
    if (is.null(src_col) || !"canonical_venue" %in% names(extra_aliases)) {
      cli::cli_abort("`extra_aliases` data frame must contain (`alias` or `venue`) and `canonical_venue`.")
    }
    k <- .venue_ws_norm(extra_aliases[[src_col]])
    v <- trimws(as.character(extra_aliases$canonical_venue))
    ok <- !is.na(k) & nzchar(k) & !is.na(v) & nzchar(v)
    return(stats::setNames(v[ok], k[ok]))
  }
  if (is.character(extra_aliases) && !is.null(names(extra_aliases))) {
    k <- .venue_ws_norm(names(extra_aliases))
    v <- trimws(as.character(extra_aliases))
    ok <- !is.na(k) & nzchar(k) & !is.na(v) & nzchar(v)
    return(stats::setNames(v[ok], k[ok]))
  }
  cli::cli_abort("`extra_aliases` must be a named character vector or a data frame with `alias`/`venue` and `canonical_venue`.")
}

#' Canonicalise Cricsheet Venue Names
#'
#' Resolves verified Cricsheet spelling, city-rename, and venue-rename aliases
#' plus unambiguous `<Ground>` -> `<Ground>, <City>` suffix pairs, while
#' strictly protecting generic multi-city ground names (`County Ground`,
#' `Queen's Park`, `Gymkhana Club Ground`, `National Stadium`, `Nehru Stadium`,
#' `Recreation Ground`, `Sports Ground`, etc.) and adjacent sub-grounds
#' (`Academy Ground`, `Nursery`, `Outer Oval`, etc.).
#'
#' The mapping is strictly idempotent: applying `canonicalise_venue_names()`
#' twice produces the exact same output.
#'
#' @param venues Character vector of raw venue names.
#' @param extra_aliases Optional additional alias mapping: either a named
#'   character vector (`c("Alias" = "Canonical")`) or a data frame with
#'   columns `alias` (or `venue`) and `canonical_venue`. Built-in verified
#'   aliases take precedence on conflicts after single-hop flattening.
#' @param known_venues Optional character vector of known canonical venue names
#'   in the target corpus (e.g., from an existing venue profile table) used
#'   when resolving unambiguous `<Ground>` -> `<Ground>, <City>` extensions for
#'   single-venue lookups.
#'
#' @return Character vector of the same length as `venues` with canonicalised
#'   venue names (`NA` and empty strings preserved).
#' @export
canonicalise_venue_names <- function(venues, extra_aliases = NULL, known_venues = NULL) {
  n <- length(venues)
  if (n == 0L) return(character(0))

  raw <- as.character(venues)
  valid <- !is.na(raw) & nzchar(trimws(raw))
  if (!any(valid)) return(raw)

  # Build combined exact alias lookup (extra_aliases first, built-in verified overrides)
  alias_map <- .parse_extra_venue_aliases(extra_aliases)
  if (length(alias_map) > 0L) {
    # Built-in verified aliases override any conflicting extra_aliases key
    alias_map <- c(alias_map[!names(alias_map) %in% names(.VENUE_EXACT_ALIASES)], .VENUE_EXACT_ALIASES)
  } else {
    alias_map <- .VENUE_EXACT_ALIASES
  }

  apply_exact <- function(x) {
    out <- trimws(gsub("\\s+", " ", x))
    # Bounded multi-hop flatten (at most 5 hops, cycle-safe)
    for (hop in seq_len(5L)) {
      keys <- .venue_ws_norm(out)
      hit <- keys %in% names(alias_map)
      if (!any(hit)) break
      nxt <- unname(alias_map[keys[hit]])
      if (identical(out[hit], nxt)) break
      out[hit] <- nxt
    }
    out
  }

  mapped <- raw
  mapped[valid] <- apply_exact(raw[valid])

  kv_clean <- character(0)
  if (!is.null(known_venues) && length(known_venues) > 0L) {
    kv_raw <- as.character(known_venues)
    kv_ok <- !is.na(kv_raw) & nzchar(trimws(kv_raw))
    if (any(kv_ok)) kv_clean <- unique(apply_exact(kv_raw[kv_ok]))
  }

  # Collapse pure case/whitespace variants deterministically (prefer known_venues spelling)
  pool <- unique(c(kv_clean, mapped[valid]))
  pool_norm <- .venue_ws_norm(pool)
  canon_case <- pool[!duplicated(pool_norm)]
  names(canon_case) <- pool_norm[!duplicated(pool_norm)]

  mapped[valid] <- unname(canon_case[.venue_ws_norm(mapped[valid])])
  uniq <- unique(c(unname(canon_case[.venue_ws_norm(kv_clean)]), mapped[valid]))
  uniq_norm <- .venue_ws_norm(uniq)

  # Unambiguous "<Ground>" -> "<Ground>, <City>" prefix resolution
  prefix_map <- stats::setNames(character(0), character(0))
  for (i in seq_along(uniq)) {
    a <- uniq[i]
    al <- uniq_norm[i]
    if (al %in% .GENERIC_VENUE_BASES) next

    pref <- paste0(al, ",")
    cand_idx <- which(startsWith(uniq_norm, pref))
    if (!length(cand_idx)) next

    # Guard against adjacent sub-ground suffixes (e.g. ", Academy Ground")
    suffixes <- trimws(substring(uniq_norm[cand_idx], nchar(pref) + 1L))
    is_subground <- grepl(.VENUE_SUBGROUND_REGEX, suffixes, perl = TRUE)
    cand_idx <- cand_idx[!is_subground]
    if (!length(cand_idx)) next

    # Keep only maximal extensions (so A -> A, B -> A, B, C collapses cleanly to A, B, C)
    if (length(cand_idx) > 1L) {
      cn <- uniq_norm[cand_idx]
      is_maximal <- vapply(seq_along(cn), function(j) {
        !any(startsWith(cn[-j], paste0(cn[j], ",")))
      }, logical(1))
      cand_idx <- cand_idx[is_maximal]
    }

    if (length(cand_idx) == 1L) {
      prefix_map[[a]] <- uniq[cand_idx]
    }
  }

  if (length(prefix_map) > 0L) {
    hit_p <- mapped[valid] %in% names(prefix_map)
    if (any(hit_p)) {
      mapped[valid][hit_p] <- unname(prefix_map[mapped[valid][hit_p]])
    }
  }

  mapped
}

#' Ball-weighted finite mean helper for venue profile aggregation
#' @keywords internal
.venue_wmean_finite <- function(x, w) {
  x_num <- as.numeric(x)
  ok <- is.finite(x_num) & is.finite(w) & w > 0
  if (any(ok)) {
    return(sum(x_num[ok] * w[ok]) / sum(w[ok]))
  }
  ok_x <- is.finite(x_num)
  if (!any(ok_x)) return(NA_real_)
  mean(x_num[ok_x])
}

#' Deduplicate and Merge Venue Profile Rows via Ball-Weighted Aggregation
#'
#' Canonicalises `venue` via [canonicalise_venue_names()] and merges any
#' duplicate rows within each `(venue, gender)` (or custom `group_cols`) group:
#'
#' - Additive count columns (`matches`, `balls`, `runs`, `wickets`,
#'   `boundaries`, `dots`, `innings`) are summed.
#' - Date columns (`last_match`, `as_at`) take the maximum non-missing date.
#' - Rate, factor, and score columns (`par_score`, `format_par_score`,
#'   `run_factor`, `wicket_factor`, `pace_vs_spin_edge`, `chase_bias`,
#'   `draw_rate`, `bat_first_win_rate`, `boundary_rate`, `dot_rate`,
#'   `run_rate`, `wicket_rate`, plus any other numeric non-count column) are
#'   aggregated via ball-weighted averages (falling back to match weights and
#'   then equal weights when `balls` is zero or absent).
#'
#' @param vp A data frame or `data.table` containing at least a `venue` column
#'   (e.g. output of [calculate_venue_profiles_v3()] or a `{t20,odi,test}-venues.parquet`
#'   table).
#' @param extra_aliases Optional extra aliases forwarded to
#'   [canonicalise_venue_names()].
#' @param group_cols Optional character vector of grouping columns. Defaults to
#'   `intersect(c("venue", "format", "gender"), names(vp))`.
#'
#' @return A deduplicated `data.table` preserving original columns, types, and
#'   `format_defaults` attribute (if present), with zero duplicate rows per
#'   grouping key.
#' @export
deduplicate_venue_profiles <- function(vp, extra_aliases = NULL, group_cols = NULL) {
  stopifnot(is.data.frame(vp), "venue" %in% names(vp))
  orig_cols <- names(vp)
  fd_attr <- attr(vp, "format_defaults", exact = TRUE)

  dt <- data.table::as.data.table(data.table::copy(vp))
  if (!nrow(dt)) {
    if (!is.null(fd_attr)) data.table::setattr(dt, "format_defaults", fd_attr)
    return(dt[])
  }

  if (is.null(group_cols)) {
    group_cols <- intersect(c("venue", "format", "gender"), orig_cols)
  } else {
    stopifnot("venue" %in% group_cols, all(group_cols %in% orig_cols))
  }

  dt[, venue := canonicalise_venue_names(venue, extra_aliases = extra_aliases)]

  # Fast path when already unique
  if (anyDuplicated(dt, by = group_cols) == 0L) {
    if (!is.null(fd_attr)) data.table::setattr(dt, "format_defaults", fd_attr)
    return(dt[])
  }

  sum_cols <- intersect(
    c("matches", "balls", "runs", "wickets", "boundaries", "dots", "innings"),
    orig_cols
  )
  date_cols <- intersect(c("last_match", "as_at"), orig_cols)
  non_group_cols <- setdiff(orig_cols, group_cols)
  int_cols <- non_group_cols[vapply(non_group_cols, function(cc) is.integer(dt[[cc]]), logical(1))]

  agg_group <- function(sd) {
    if (nrow(sd) == 1L) return(sd)

    # Determine weights: prefer balls, fallback to matches, then equal weights
    w <- rep(1.0, nrow(sd))
    if ("balls" %in% names(sd)) {
      wb <- as.numeric(sd$balls)
      wb[!is.finite(wb) | wb < 0] <- 0.0
      if (sum(wb) > 0) {
        w <- wb
      } else if ("matches" %in% names(sd)) {
        wm <- as.numeric(sd$matches)
        wm[!is.finite(wm) | wm < 0] <- 0.0
        if (sum(wm) > 0) w <- wm
      }
    } else if ("matches" %in% names(sd)) {
      wm <- as.numeric(sd$matches)
      wm[!is.finite(wm) | wm < 0] <- 0.0
      if (sum(wm) > 0) w <- wm
    }

    best_idx <- which.max(w)
    res <- vector("list", length(non_group_cols))
    names(res) <- non_group_cols

    for (cc in non_group_cols) {
      vals <- sd[[cc]]
      if (cc %in% sum_cols) {
        tot <- if (all(is.na(vals))) NA_real_ else sum(as.numeric(vals), na.rm = TRUE)
        res[[cc]] <- if (cc %in% int_cols) as.integer(round(tot)) else tot
      } else if (cc %in% date_cols) {
        dvals <- as.Date(vals)
        res[[cc]] <- if (all(is.na(dvals))) as.Date(NA) else max(dvals, na.rm = TRUE)
      } else if (is.numeric(vals)) {
        wm_val <- .venue_wmean_finite(vals, w)
        res[[cc]] <- if (cc %in% int_cols) as.integer(round(wm_val)) else wm_val
      } else {
        res[[cc]] <- vals[best_idx]
      }
    }
    data.table::as.data.table(res)
  }

  out <- dt[, agg_group(.SD), by = group_cols]
  data.table::setcolorder(out, orig_cols)

  sort_cols <- c(
    if ("matches" %in% orig_cols) "matches",
    if ("balls" %in% orig_cols) "balls",
    "venue"
  )
  sort_dirs <- c(
    if ("matches" %in% orig_cols) -1L,
    if ("balls" %in% orig_cols) -1L,
    1L
  )
  data.table::setorderv(out, cols = sort_cols, order = sort_dirs)

  if (!is.null(fd_attr)) data.table::setattr(out, "format_defaults", fd_attr)
  out[]
}
