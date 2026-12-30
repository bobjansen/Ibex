\name{ibex_tbl}
\alias{ibex_tbl}
\title{Create a Lazy dplyr Table Backed by Ibex}
\usage{
ibex_tbl(
  x,
  session = ibex_default_session(),
  name = NULL,
  fallback = c("warn", "error", "collect", "r"),
  categorical_strings = FALSE
)
}
\arguments{
\item{x}{An in-memory data frame, tibble, or nanoarrow-compatible table.}
\item{session}{A persistent \code{ibex} session. Defaults to the shared
session returned by \code{\link{ibex_default_session}}, so that separately
wrapped tables can still be joined natively.}
\item{name}{An optional display name. Native binding names are generated.}
\item{fallback}{The policy for unsupported expressions. \code{"warn"} and
\code{"collect"} collect the native prefix and replay the complete current
verb in local dplyr; \code{"error"} prohibits that boundary. With \code{"r"},
\code{mutate()}, \code{transmute()}, \code{filter()} and \code{summarise()} run such
an expression in R, on the columns it reads, and the table stays in Ibex; other
verbs then do as with \code{"warn"}.}
\item{categorical_strings}{Whether to bind \code{character} columns as Ibex
\code{Categorical}. Grouping, \code{distinct()} and sorting are then faster, but
the columns collect as factors.}
}
\value{
An immutable lazy \code{ibex_tbl}. Use \code{dplyr::show_query()} to inspect
generated Ibex, \code{dplyr::compute()} to materialize inside the session, or
\code{dplyr::collect()} to return a tibble.
}
\description{
Binds an in-memory table once and translates a documented subset of dplyr into
an Ibex-native lazy plan.
}
\details{
Captured length-one R values cross as typed scalar bindings and are not
interpolated into source. Unsupported calls are classified when their verb is
constructed. Once a permitted fallback returns a local tibble, later verbs stay
local. Arbitrary R closures never execute as Ibex worker kernels.

\code{dplyr::slice_sample()} takes the rows that dplyr takes from the same seed.
With \code{options(ibex.sampling = "ibex")} Ibex draws them, which is faster but
gives other rows. \code{set.seed()} repeats those too.

The installed \file{dplyr-compatibility.md} file contains the supported verb,
function, type, null, grouping, and ordering matrix.
}
\examples{
\dontrun{
library(dplyr)

query <- ibex_tbl(trades, fallback = "error") |>
  filter(price > 10) |>
  group_by(symbol) |>
  summarise(total = sum(price), .groups = "drop")

show_query(query)
result <- collect(query)
}
}
