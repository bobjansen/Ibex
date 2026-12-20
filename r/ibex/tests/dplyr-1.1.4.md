# Upstream dplyr conformance pilot

Source is [dplyr 1.1.4](https://github.com/tidyverse/dplyr/tree/74de24448833278fc03c8ba5f455aa7c888295b8/tests/testthat)
(commit `74de24448833278fc03c8ba5f455aa7c888295b8`, MIT, copyright the dplyr authors). CI runs the required pilot under dplyr 1.1.0 and 1.2.1.

| Source file and case | Adaptation |
|---|---|
| test-filter.R, filter discards NA | Use a tibble and compare all surviving rows. |
| test-mutate.R, mutations applied progressively | Use the first assertion and inject the input. |
| test-summarise.R, works with empty data frames | Use the zero-row count and sum assertion. |
| test-slice.R, functions silently truncate results and slice helpers with n = 0 return no rows | Use the head assertions and compare the selected rows. |
| test-join.R, filtering joins preserve row and column order of x (#2964) | Use tibbles and compare both columns of the semi and anti join results. |
| test-rank.R, rank functions deal pass NA (and NaN) through (#774, #1132) | Use the min-rank assertion in a mutate field. |
| test-lead-lag.R, lead / lag get the direction right | Use both assertions in mutate fields. |

Each adaptation runs locally before running with an Ibex input. Comparisons
check order and types with `expect_identical()`. At each affected call site the
expected output converts Ibex Int64 columns to R doubles, matching the default
bridge conversion.
## MIT license

Copyright (c) 2023 dplyr authors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
