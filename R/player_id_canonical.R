# Canonical player ids (#43).
#
# `cricsheet_parser.R` resolves a player to an id using that MATCH's
# `info$registry$people` block, and falls back to the player's NAME when he is
# missing from it (lines 236 and 712). The same player is registered properly in
# other matches, so his career splits across two ids: 3,775 of 16,690 registry
# ids are a bare name, 2,903 display names carry both a name id and a hash id,
# and 4.47% of all delivery appearances sit on the wrong side.
#
# The fix is to resolve against a GLOBAL registry instead of a per-match one,
# which is what these functions build. Merging is done conservatively, because
# a wrong merge fuses two real people permanently and is not detectable
# afterwards.

#' Build a Canonical Player ID Map
#'
#' Folds bare-name player ids onto the registry hash id for the same person.
#'
#' Three exclusions, all deliberately conservative:
#' \itemize{
#'   \item the two ids appear in the SAME match — proof of two different
#'     people, since one person cannot bat twice in an innings as two ids. One
#'     name is excluded this way (`E Jones`).
#'   \item two or more hash ids share the display name, so there is no way to
#'     pick a target (57 names, e.g. three different `A Sharma`s).
#'   \item no hash id shares the name at all — a genuinely unregistered
#'     player, with nothing to merge into (872 ids).
#' }
#'
#' 930 bare-name ids are left alone in total, carrying 0.45% of appearances:
#' those 872 plus the 58 caught by the two exclusions above.
#'
#' @param conn DBI connection; opened read-only and closed on exit if NULL.
#' @return data.table of `player_id` (the bare-name id to retire),
#'   `canonical_id`, `player_name` and `apps`.
#' @export
build_player_id_map <- function(conn = NULL) {
  own <- is.null(conn)
  if (own) {
    conn <- get_db_connection(read_only = TRUE)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }

  res <- data.table::as.data.table(DBI::dbGetQuery(conn, "
    WITH p AS (
      SELECT player_id, ANY_VALUE(player_name) AS pn,
             (player_id = ANY_VALUE(player_name)) AS is_name
      FROM cricsheet.players
      GROUP BY player_id
    ),
    app AS (
      SELECT match_id, batter_id AS pid FROM cricsheet.deliveries WHERE batter_id IS NOT NULL
      UNION
      SELECT match_id, bowler_id AS pid FROM cricsheet.deliveries WHERE bowler_id IS NOT NULL
    ),
    joined AS (
      SELECT a.match_id, a.pid, p.pn, p.is_name
      FROM app a
      JOIN p ON a.pid = p.player_id
    ),
    byname AS (
      SELECT pn,
             COUNT(DISTINCT CASE WHEN is_name THEN pid END) AS n_name,
             COUNT(DISTINCT CASE WHEN NOT is_name THEN pid END) AS n_hash
      FROM joined
      GROUP BY pn
      HAVING COUNT(DISTINCT CASE WHEN is_name THEN pid END) >= 1
         AND COUNT(DISTINCT CASE WHEN NOT is_name THEN pid END) >= 1
    ),
    co AS (
      SELECT DISTINCT j.pn
      FROM joined j
      JOIN byname b ON j.pn = b.pn
      GROUP BY j.pn, j.match_id
      HAVING COUNT(DISTINCT j.pid) > 1
    ),
    excl AS (
      SELECT pn FROM co
      UNION
      SELECT pn FROM byname WHERE n_hash > 1
    ),
    ok AS (
      SELECT b.pn FROM byname b LEFT JOIN excl e ON b.pn = e.pn WHERE e.pn IS NULL
    ),
    a AS (
      SELECT j.pn, j.pid, j.is_name, COUNT(*) AS apps
      FROM joined j
      JOIN ok ON j.pn = ok.pn
      GROUP BY j.pn, j.pid, j.is_name
    ),
    tgt AS (
      SELECT pn, MIN(pid) AS canonical_id
      FROM a
      WHERE NOT is_name
      GROUP BY pn
    ),
    mapped AS (
      SELECT s.pid AS player_id,
             t.canonical_id,
             s.pn AS player_name,
             CAST(s.apps AS INTEGER) AS apps
      FROM a s
      JOIN tgt t ON s.pn = t.pn
      WHERE s.is_name
    ),
    excl_cnt AS (
      SELECT CAST(COUNT(*) AS INTEGER) AS n_excl FROM excl
    )
    SELECT m.player_id, m.canonical_id, m.player_name, m.apps, e.n_excl
    FROM excl_cnt e
    LEFT JOIN mapped m ON TRUE
  "))

  n_excl <- if (nrow(res) > 0L) as.integer(res$n_excl[1L]) else 0L
  idmap <- res[!is.na(player_id), .(player_id, canonical_id, player_name, apps)]

  # A source must never also be a target, or applying the map twice would move
  # ids again; and a target must never be a bare name.
  stopifnot(!any(idmap$canonical_id %in% idmap$player_id),
            !any(idmap$canonical_id == idmap$player_name),
            !anyDuplicated(idmap$player_id))

  cli::cli_alert_success(
    "Mapped {nrow(idmap)} bare-name id{?s} onto {data.table::uniqueN(idmap$canonical_id)} canonical id{?s} ({sum(idmap$apps)} appearance{?s}); excluded {n_excl} ambiguous name{?s}.")
  idmap[]
}

#' Apply a Canonical Player ID Map
#'
#' Rewrites id columns in place. Safe to call twice: no canonical id is ever a
#' source, so a second pass is a no-op.
#'
#' @param dt data.table to rewrite.
#' @param map Output of [build_player_id_map()].
#' @param cols Id columns to rewrite.
#' @return `dt`, modified by reference.
#' @export
canonicalise_player_ids <- function(dt, map,
                                    cols = c("batter_id", "bowler_id", "player_id")) {
  stopifnot(data.table::is.data.table(dt))
  if (is.null(map) || !nrow(map)) return(dt)
  ok_m <- !is.na(map$player_id) & !is.na(map$canonical_id)
  if (!any(ok_m)) return(dt)
  p_from <- as.character(map$player_id[ok_m])
  p_to <- as.character(map$canonical_id[ok_m])
  for (cc in intersect(cols, names(dt))) {
    v <- dt[[cc]]
    if (!length(v)) next
    if (!is.character(v)) v <- as.character(v)
    idx_m <- data.table::chmatch(v, p_from)
    hit <- which(!is.na(idx_m))
    if (length(hit)) {
      data.table::set(dt, hit, cc, p_to[idx_m[hit]])
    }
  }
  dt
}
