\name{ibex_write_parquet}
\alias{ibex_write_parquet}
\alias{ibex_write_csv}
\title{Write a Table to a Parquet or CSV File}
\usage{
ibex_write_parquet(x, path, compression = c("zstd", "snappy", "uncompressed"))

ibex_write_csv(x, path)
}
\arguments{
\item{x}{An \code{ibex_tbl}, or a data frame. Groups are not written.}
\item{path}{The path of the local file to write.}
\item{compression}{\code{"zstd"}, \code{"snappy"} or \code{"uncompressed"}.}
}
\value{
\code{x}, invisibly.
}
\description{
Ibex runs the query and writes its result itself, so that the rows do not pass
through R. A query on a Parquet file is written while it is read where that is
possible, so the data may be larger than memory.
}
\details{
Missing values are empty fields in a CSV file, and dates and times are written as
\code{2026-01-05} and \code{2026-01-05T09:30:00Z}, in UTC. To read those back as
dates and times, name them in the \code{col_types} of \code{\link{ibex_read_csv}()}.
A Parquet file keeps all types, and factors as text with a dictionary.

Folders that do not exist yet are made, and a file that does is replaced. A Parquet
file may be replaced by a query that reads it.
}
\examples{
\dontrun{
library(dplyr)

ibex_read_csv("trades.csv.gz") |>
  filter(price > 10) |>
  ibex_write_parquet("trades.parquet")
}
}
