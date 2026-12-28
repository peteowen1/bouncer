% Generated cleanly for ingest_unified_cricinfo
\name{ingest_unified_cricinfo}
\alias{ingest_unified_cricinfo}
\title{Ingest Unified Cricinfo-Only Tables into DuckDB}
\usage{
ingest_unified_cricinfo(
  unified_db_path = NULL,
  path = NULL,
  replace_cricsheet_views = FALSE,
  verbose = TRUE
)
}
\arguments{
\item{unified_db_path}{Character. Path to \code{unified_cricinfo.duckdb}. If NULL,
resolves to \code{<bouncerdata>/espn_playbyplay/unified_cricinfo.duckdb}.}

\item{path}{Character. Target bouncer DuckDB file path. If NULL, uses default.}

\item{replace_cricsheet_views}{Logical. If TRUE, backs up physical \code{cricsheet.*}
tables to \code{cricsheet_archive} and replaces them with views pointing to
\code{cricinfo_unified.*}. Default FALSE.}

\item{verbose}{Logical. Print progress summary. Default TRUE.}
}
\value{
Invisibly returns a named list with row counts (\code{matches}, \code{deliveries},
\code{players}, \code{squads}, \code{hawkeye_deliveries}).
}
\description{
Imports the canonical Cricinfo-only tables (\code{cricinfo_unified.deliveries},
\code{cricinfo_unified.matches}, \code{cricinfo_unified.players}, and
\code{cricinfo_unified.squads}) into the target bouncer DuckDB, with optional
zero-copy compatibility views under \code{cricsheet.*} for seamless Cricsheet
retirement.
}
