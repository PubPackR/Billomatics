# extract_all_table_names() gives collect_and_log() the tables a query reads. Its recursive
# search used to write into a `result` it could not reach (`<<-`), so every join failed with
# "object 'result' not found", or wrote into a global `result` when one existed.

join_tables <- function() {
  con <- dbplyr::simulate_postgres()
  list(
    a = dbplyr::tbl_lazy(data.frame(id = 1L, x = 1), con = con, name = I("raw.table_a")),
    b = dbplyr::tbl_lazy(data.frame(id = 1L, y = 2), con = con, name = I("raw.table_b")),
    c = dbplyr::tbl_lazy(data.frame(id = 1L, z = 3), con = con, name = I("processed.table_c"))
  )
}

test_that("extract_all_table_names() returns every table of a join", {
  skip_if_not_installed("dbplyr")
  t <- join_tables()

  two <- dplyr::left_join(t$a, t$b, by = "id")
  expect_equal(extract_all_table_names(two$lazy_query), c("raw.table_a", "raw.table_b"))

  three <- dplyr::inner_join(two, t$c, by = "id")
  expect_equal(extract_all_table_names(three$lazy_query),
               c("raw.table_a", "raw.table_b", "processed.table_c"))
})

test_that("extract_all_table_names() leaves out the empty name dbplyr gives a subquery", {
  skip_if_not_installed("dbplyr")
  t <- join_tables()
  counts <- dplyr::summarise(dplyr::group_by(t$b, id), n = dplyr::n())

  q <- dplyr::left_join(t$a, counts, by = "id")
  expect_equal(extract_all_table_names(q$lazy_query), "raw.table_a")
})

test_that("extract_all_table_names() leaves a global `result` alone", {
  skip_if_not_installed("dbplyr")
  skip_if(exists("result", envir = globalenv(), inherits = FALSE), "the session has its own global `result`")
  assign("result", "kept", envir = globalenv())
  withr::defer(rm("result", envir = globalenv()))
  t <- join_tables()

  q <- dplyr::left_join(t$a, t$b, by = "id")
  expect_equal(extract_all_table_names(q$lazy_query), c("raw.table_a", "raw.table_b"))
  expect_identical(get("result", envir = globalenv()), "kept")
})
