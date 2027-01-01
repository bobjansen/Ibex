\name{ibex_write_parquet}
\alias{ibex_write_parquet}
\alias{ibex_write_csv}
\title{Write a Table to a Parquet or CSV File}
\usage{
ibex_write_parquet(
  x,
  path,
  by = NULL,
  existing = c("error", "replace"),
  compression = c("zstd", "snappy", "uncompressed")
)

ibex_write_csv(x, path)
}
\arguments{
\item{x}{An \code{ibex_tbl}, or a data frame. Groups are not written.}
\item{path}{The path of the local file to write, or with \code{by} of the folder.}
\item{by}{The names of columns to divide the rows by, from the outer folder in.}
\item{existing}{With \code{by}, what to do if the folder has files in it already. By
default that is an error. \code{"replace"} puts the new files in place of those in the
same folders, and leaves the other folders as they are: to write one year again,
write only that year.}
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

With \code{by}, \code{ibex_write_parquet()} divides the rows over folders.
\code{by = "year"} makes the folders \code{year=2025}, \code{year=2026} and so on below
\code{path}, with the rows of each year. \code{ibex_read_parquet(path)} gives the whole
table back, with \code{year} as its last column, and a filter on \code{year} then reads
only the folders it needs. The columns can hold whole numbers (integers, not doubles),
dates or text. Text that looks like a number, such as \code{"01"}, is read back as one.
All files are complete before any is put in place, so an error leaves the folder as it
was.
}
\examples{
\dontrun{
library(dplyr)

ibex_read_csv("trades.csv.gz") |>
  filter(price > 10) |>
  ibex_write_parquet("trades.parquet")

# One folder for each year
ibex_read_parquet("trades.parquet") |>
  ibex_write_parquet("trades", by = "year")
}
}
