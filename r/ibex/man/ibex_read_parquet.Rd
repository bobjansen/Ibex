\name{ibex_read_parquet}
\alias{ibex_read_parquet}
\alias{ibex_read_csv}
\title{Read a Parquet or CSV File as a Lazy Ibex Table}
\usage{
ibex_read_parquet(
  path,
  session = ibex_default_session(),
  name = NULL,
  fallback = c("warn", "error", "collect")
)

ibex_read_csv(
  path,
  delim = ",",
  col_names = TRUE,
  col_types = NULL,
  na = c("", "NA"),
  session = ibex_default_session(),
  name = NULL,
  fallback = c("warn", "error", "collect")
)
}
\arguments{
\item{path}{A local path.}
\item{delim}{The character between fields.}
\item{col_names}{Whether the first row holds the column names. Without them the columns are called \code{col1}, \code{col2} and so on.}
\item{col_types}{A character vector of column types: \code{"int"}, \code{"double"}, \code{"str"}, \code{"cat"} (text that collects as a factor and groups faster), \code{"date"}, \code{"timestamp"} or \code{"decimal(p,s)"}. With names, each is the type of the column of that name. Without, they go by position. Other columns are inferred.}
\item{na}{The texts read as \code{NA}. \code{""} is an empty field.}
\item{session}{A persistent Ibex session. Defaults to the shared session returned by \code{ibex_default_session()}.}
\item{name}{An optional display name used when printing the lazy table.}
\item{fallback}{The policy for unsupported expressions. \code{"warn"} and \code{"collect"} collect the native prefix and replay the complete current verb in local dplyr; \code{"error"} prohibits that boundary.}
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

\code{ibex_read_csv()} reads the whole file at once, and its rows stay in Ibex. Numbers
are recognised; dates and timestamps need \code{col_types}, or they are read as
text. A timestamp looks like \code{2026-01-05 09:30:00}, and is UTC unless it
ends in an offset such as \code{+01:00}.
}
\examples{
\dontrun{
library(dplyr)

ibex_read_parquet("trades.parquet") |>
  filter(price > 10) |>
  summarise(volume = sum(volume), .by = symbol) |>
  collect()

ibex_read_csv("trades.csv", col_types = c(symbol = "cat", date = "date")) |>
  count(symbol, date) |>
  collect()
}
}
