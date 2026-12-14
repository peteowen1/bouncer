# Shared SQL fragments for the ball-outcome context features.
#
# The knockout / event-tier definitions and the pre-ball innings score CTEs
# were pasted into every query that builds agnostic-model inputs, training and
# serving alike, and the pre-ball batting_score leak fix had to be applied to
# each copy by hand. These builders are the single definition; callers splice
# the result in through a sprintf() "%s" slot, so the LIKE patterns below use
# a single "%".


# DuckDB-compatible RE2 regex for knockout match titles / stage labels.
.KNOCKOUT_SQL_REGEX <- paste0(
  "(^|\\b)(final|semi[- ]?final|quarter[- ]?final|eliminator|qualifier|",
  "play[- ]?off|challenger|knockout|3rd place|third place|5th place|7th place)(\\b|$)"
)


#' Build Safe LEFT JOINs and Title Expression for Knockout Detection
#'
#' `cricsheet.matches.event_match_number` is an INTEGER in DuckDB, so regexing
#' it alone matches 0 real matches. Real knockout stage labels ("Final",
#' "1st Semi-Final", "Qualifier 1", "Eliminator", ...) live in
#' `cricinfo.matches.title` and `cricinfo.fixtures.title`. This helper inspects
#' `conn` (when provided) so queries safely join whichever cricinfo metadata
#' tables exist, while degrading cleanly on minimal in-memory test databases.
#'
#' @param conn Optional DBI connection.
#' @param alias Character. Alias of `cricsheet.matches` in the query.
#' @return List with `joins` (SQL LEFT JOIN clause) and `title_expr` (SQL
#'   expression yielding the coalesced stage/title string, or NULL if no
#'   cricinfo tables exist).
#' @noRd
.knockout_title_source_sql <- function(conn = NULL, alias = "m") {
  has_cm <- FALSE
  has_cf <- FALSE
  if (!is.null(conn)) {
    tbls <- tryCatch(
      DBI::dbGetQuery(conn, "
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'cricinfo' AND table_name IN ('matches', 'fixtures')
      ")$table_name,
      error = function(e) character(0)
    )
    has_cm <- "matches" %in% tbls
    has_cf <- "fixtures" %in% tbls
  }

  joins <- character(0)
  exprs <- character(0)
  if (has_cm) {
    joins <- c(joins, sprintf(
      "LEFT JOIN cricinfo.matches _ko_cm ON CAST(%s.match_id AS VARCHAR) = CAST(_ko_cm.match_id AS VARCHAR)",
      alias
    ))
    exprs <- c(exprs, "_ko_cm.title")
  }
  if (has_cf) {
    joins <- c(joins, sprintf(
      "LEFT JOIN cricinfo.fixtures _ko_cf ON CAST(%s.match_id AS VARCHAR) = CAST(_ko_cf.match_id AS VARCHAR)",
      alias
    ))
    exprs <- c(exprs, "_ko_cf.title")
  }

  list(
    joins = paste(joins, collapse = "\n      "),
    title_expr = if (length(exprs) > 0L) {
      sprintf("COALESCE(%s, '')", paste(exprs, collapse = ", "))
    } else {
      NULL
    }
  )
}


#' SQL CASE expression for is_knockout only
#'
#' @param alias Character. Alias of the matches table in the query.
#' @param title_expr Optional SQL expression yielding match title/stage text
#'   (e.g. from [.knockout_title_source_sql()]).
#' @param include_event_group Logical. Also check `<alias>.event_group`?
#' @return Character. SQL expression aliased `is_knockout`.
#' @noRd
.knockout_case_sql <- function(alias = "m", title_expr = NULL,
                               include_event_group = FALSE) {
  # Escape single quotes if any; .KNOCKOUT_SQL_REGEX has none.
  pat <- .KNOCKOUT_SQL_REGEX
  checks <- sprintf(
    "regexp_matches(LOWER(COALESCE(CAST(%s.event_match_number AS VARCHAR), '')), '%s')",
    alias, pat
  )
  if (isTRUE(include_event_group)) {
    checks <- c(checks, sprintf(
      "regexp_matches(LOWER(COALESCE(CAST(%s.event_group AS VARCHAR), '')), '%s')",
      alias, pat
    ))
  }
  if (!is.null(title_expr) && nzchar(title_expr)) {
    checks <- c(
      sprintf("regexp_matches(LOWER(COALESCE(%s, '')), '%s')", title_expr, pat),
      checks
    )
  }
  sprintf("CASE WHEN %s THEN 1 ELSE 0 END AS is_knockout",
          paste(checks, collapse = "\n          OR "))
}


#' SQL CASE expressions for is_knockout and event_tier
#'
#' @param alias Character. Alias of the cricsheet.matches table in the query.
#' @param title_expr Optional SQL expression yielding match title/stage text
#'   (e.g. from [.knockout_title_source_sql()]). When NULL, checks
#'   `event_match_number` only (preserving backward compatibility on standalone
#'   tables without joined cricinfo metadata).
#' @param include_event_group Logical. Also inspect `<alias>.event_group`?
#' @return Character. Two comma-separated CASE expressions, aliased
#'   `is_knockout` and `event_tier`.
#' @noRd
.match_context_cases_sql <- function(alias = "m", title_expr = NULL,
                                     include_event_group = FALSE) {
  ko_sql <- .knockout_case_sql(
    alias = alias,
    title_expr = title_expr,
    include_event_group = include_event_group
  )
  tier_sql <- sprintf("CASE
          WHEN LOWER(%1$s.event_name) LIKE '%%world cup%%' THEN 1
          WHEN LOWER(%1$s.event_name) LIKE '%%ipl%%' OR LOWER(%1$s.event_name) LIKE '%%indian premier%%' THEN 1
          WHEN LOWER(%1$s.event_name) LIKE '%%big bash%%' OR LOWER(%1$s.event_name) LIKE '%%bbl%%' THEN 2
          WHEN LOWER(%1$s.event_name) LIKE '%%psl%%' OR LOWER(%1$s.event_name) LIKE '%%super league%%' THEN 2
          WHEN LOWER(%1$s.event_name) LIKE '%%cpl%%' OR LOWER(%1$s.event_name) LIKE '%%caribbean%%' THEN 2
          WHEN LOWER(%1$s.match_type) IN ('test', 'odi', 't20i', 'it20') THEN 1
          ELSE 3
        END AS event_tier", alias)
  paste0(ko_sql, ",\n        ", tier_sql)
}


#' SQL CTEs for pre-ball batting and bowling scores
#'
#' Returns the `innings_totals` and `cumulative_scores` CTE definitions
#' (without the leading WITH), for use as `WITH %s, ...`.
#'
#' @param totals_filter Character. WHERE condition on the bare
#'   cricsheet.deliveries table, for innings_totals.
#' @param deliveries_filter Character. WHERE condition on cricsheet.deliveries
#'   aliased `d`, for cumulative_scores.
#' @return Character. Two comma-separated CTE definitions.
#' @noRd
.innings_score_ctes_sql <- function(totals_filter, deliveries_filter) {
  paste0("innings_totals AS (
      SELECT
        match_id,
        innings,
        batting_team,
        MAX(total_runs) AS innings_total
      FROM cricsheet.deliveries
      WHERE ", totals_filter, "
      GROUP BY match_id, innings, batting_team
    ),
    cumulative_scores AS (
      SELECT
        d.*,
        -- FIX: total_runs is the innings score AFTER this delivery (the parser writes
        -- the running total post-ball). Subtract the ball's own runs to get the score
        -- BEFORE it, or runs_difference leaks the target it is used to predict.
        (d.total_runs - (d.runs_batter + d.runs_extras)) AS batting_score,
        COALESCE(
          (SELECT SUM(it.innings_total)
           FROM innings_totals it
           WHERE it.match_id = d.match_id
             AND it.batting_team = d.bowling_team
             AND it.innings < d.innings),
          0
        ) AS bowling_score
      FROM cricsheet.deliveries d
      WHERE ", deliveries_filter, "
    )")
}
