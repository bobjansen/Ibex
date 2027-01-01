\name{ibex_read_parquet}
\alias{ibex_read_parquet}
\alias{ibex_read_csv}
\title{Read a Parquet or CSV File as a Lazy Ibex Table}
\usage{
ibex_read_parquet(
  path,
  session = ibex_default_session(),
  name = NULL,
  fallback = c("r", "warn", "error", "collect")
)

ibex_read_csv(
  path,
  delim = ",",
  col_names = TRUE,
  col_types = NULL,
  na = c("", "NA"),
  tz = "UTC",
  session = ibex_default_session(),
  name = NULL,
  fallback = c("r", "warn", "error", "collect")
)
}
\arguments{
\item{path}{A local path: a file, a folder such as \code{"trades/"}, or a pattern such as \code{"trades/year=2026/*.parquet"}.}
\item{delim}{The character between fields.}
\item{col_names}{Whether the first row holds the column names. Without them the columns are called \code{col1}, \code{col2} and so on.}
\item{col_types}{A character vector of column types: \code{"int"}, \code{"double"}, \code{"str"}, \code{"cat"} (text that collects as a factor and groups faster), \code{"date"}, \code{"timestamp"} or \code{"decimal(p,s)"}. With names, each is the type of the column of that name. Without, they go by position. Other columns are inferred.}
\item{na}{The texts read as \code{NA}. \code{""} is an empty field.}
\item{tz}{The time zone of the timestamps in the file, such as \code{"America/New_York"}, as in \code{data.table::fread()}. The columns also carry this zone afterwards, so that days begin at its midnight. It applies to the columns \code{col_types} calls \code{"timestamp"}; to give one column another zone, write its type as \code{"timestamp(Europe/London)"}. A time the clocks skipped is an error, and one they repeated is the earlier of the two.}
\item{session}{A persistent Ibex session. Defaults to the shared session returned by \code{ibex_default_session()}.}
\item{name}{An optional display name used when printing the lazy table.}
\item{fallback}{What to do with an expression or a verb that Ibex cannot run: by default, run it in R and go on in Ibex. See \code{\link{ibex_tbl}}.}
}
\value{
An immutable lazy \code{ibex_tbl} backed by the file.
}
\description{
Ibex reads the file itself, so the data does not pass through R: dplyr verbs add
to the plan, and only the result of \code{collect()} becomes an R object.
}
\details{
\code{ibex_read_parquet()} reads nothing but the file's description at first. When the
plan runs, it reads the columns the plan uses, and skips rows a filter rules out
where it can. Timestamps keep the time zone the file names.

A folder is read as one table, with its subfolders, and so is a pattern: \code{*}
stands for any text in one name, \code{?} for one character and \code{**} for any
folders. The rows come in the order of the sorted paths. All files must have the
same columns, in any order. A folder called \code{year=2026} gives every row in it
the value 2026 in the column \code{year}, and \code{filter(year == 2026)} then reads
only that folder. Such columns hold whole numbers or dates if all their values are,
and otherwise text, which collects as a factor.

\code{ibex_read_csv()} reads the whole file at once, and its rows stay in Ibex. It also
takes a folder or a pattern, for all \code{.csv} and \code{.csv.gz} files, as above, but
then reads them all: to read one year, name its folder in \code{path}. Numbers
are recognised, in a folder by the values of all files together; dates and timestamps need \code{col_types}, or they are read as
text. A timestamp looks like \code{2026-01-05 09:30:00}. A CSV file cannot say
which time zone such times are in, so name it with \code{tz} if it is not UTC. A
timestamp that ends in \code{Z} or an offset such as \code{+01:00} needs no such
help. A file compressed with gzip, such as \code{trades.csv.gz}, is read as it is.
}
\examples{
\dontrun{
library(dplyr)

ibex_read_parquet("trades.parquet") |>
  filter(price > 10) |>
  summarise(volume = sum(volume), .by = symbol) |>
  collect()

# Reads only the folder trades/year=2026/.
ibex_read_parquet("trades/") |>
  filter(year == 2026) |>
  count(symbol) |>
  collect()

ibex_read_csv("trades.csv", col_types = c(symbol = "cat", date = "date")) |>
  count(symbol, date) |>
  collect()
}
}
