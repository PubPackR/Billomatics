# collect_and_log, postgres_select, postgres_add_metadata and custom_decrypt_db.
# collect_and_log and postgres_select run on an in-memory SQLite (local_sqlite_table
# below); the DBI call of postgres_add_metadata is stubbed.

local_sqlite_table <- function(env = parent.frame()) {
  testthat::skip_if_not_installed("RSQLite")
  con <- DBI::dbConnect(RSQLite::SQLite(), ":memory:")
  withr::defer(DBI::dbDisconnect(con), envir = env)
  DBI::dbExecute(con, "ATTACH ':memory:' AS raw")
  DBI::dbWriteTable(con, DBI::Id(schema = "raw", table = "table_a"), data.frame(id = 1:2, x = c(1, 2)))
  con
}

test_that("collect_and_log returns the result when logging fails", {
  con <- local_sqlite_table()
  local_mocked_bindings(postgres_log_data_selection = function(...) stop("log table is gone"))

  expect_warning(
    result <- collect_and_log(dplyr::tbl(con, I("raw.table_a")), con = con),
    "could not log the tables it read: log table is gone"
  )
  expect_equal(nrow(result), 2)
})

test_that("collect_and_log logs a failed query with its tables and passes the error on", {
  con <- local_sqlite_table()
  logged <- list()
  local_mocked_bindings(postgres_log_data_selection = function(con, original_input, success, error_message) {
    logged[[length(logged) + 1]] <<- list(table = original_input, success = success)
  })
  # The query is built while the table exists and fails in collect() once it is gone
  broken <- dplyr::filter(dplyr::tbl(con, I("raw.table_a")), x > 0)
  DBI::dbExecute(con, "DROP TABLE raw.table_a")

  expect_error(collect_and_log(broken, con = con), "no such table")
  expect_equal(logged, list(list(table = "raw.table_a", success = FALSE)))
})

test_that("postgres_select returns the rows and logs the read", {
  con <- local_sqlite_table()
  logged <- list()
  local_mocked_bindings(postgres_log_data_selection = function(con, original_input, success, error_message) {
    logged[[length(logged) + 1]] <<- list(table = original_input, success = success)
  })

  result <- postgres_select(con, "raw", "table_a", columns = c("id", "x"), where = "x > 1", limit = 5)

  expect_equal(result, data.frame(id = 2L, x = 2))
  expect_equal(logged, list(list(table = "raw.table_a", success = TRUE)))
})

test_that("postgres_select stops on a failed query, names the table and logs the reason", {
  con <- local_sqlite_table()
  logged <- list()
  local_mocked_bindings(postgres_log_data_selection = function(con, original_input, success, error_message) {
    logged[[length(logged) + 1]] <<- list(table = original_input, success = success, error = error_message)
  })

  expect_error(postgres_select(con, "raw", "table_b"), "could not read raw.table_b: no such table", fixed = TRUE)
  expect_error(postgres_select(con, "raw", "table_a", columns = "y"), "could not read raw.table_a: no such column",
               fixed = TRUE)

  expect_equal(vapply(logged, `[[`, "", "table"), c("raw.table_b", "raw.table_a"))
  expect_false(any(vapply(logged, `[[`, NA, "success")))
  expect_match(logged[[1]]$error, "no such table")
})

test_that("postgres_select keeps the rows and the query's own error when logging fails", {
  con <- local_sqlite_table()
  local_mocked_bindings(postgres_log_data_selection = function(...) stop("log table is gone"))

  expect_warning(
    result <- postgres_select(con, "raw", "table_a"),
    "could not log the read of raw.table_a: log table is gone"
  )
  expect_equal(nrow(result), 2)

  expect_warning(
    expect_error(postgres_select(con, "raw", "table_b"), "no such table"),
    "could not log the read of raw.table_b: log table is gone"
  )
})

test_that("a failed log line stops a good read when the caller has a transaction open", {
  con <- local_sqlite_table()
  local_mocked_bindings(
    postgres_log_data_selection = function(...) stop("log table is gone"),
    in_open_transaction = function(con) TRUE
  )

  expect_error(postgres_select(con, "raw", "table_a"), "could not log the read of raw.table_a: log table is gone")
  expect_error(collect_and_log(dplyr::tbl(con, I("raw.table_a")), con = con), "could not log .*: log table is gone")
  # A failed query still raises its own error
  expect_warning(expect_error(postgres_select(con, "raw", "table_b"), "no such table"), "log table is gone")
})

test_that("in_open_transaction is FALSE without a usable RPostgres connection", {
  con <- local_sqlite_table()
  expect_false(in_open_transaction(con))
  expect_false(in_open_transaction(structure(list(), class = "PqConnection")))
  expect_false(in_open_transaction(stop("object 'con' not found")))
})

test_that("collect_and_log without a connection to log on warns once, about the log line", {
  con <- local_sqlite_table()

  warnings <- testthat::capture_warnings(
    result <- collect_and_log(dplyr::tbl(con, I("raw.table_a")), con = stop("object 'con' not found"))
  )

  expect_equal(nrow(result), 2)
  expect_length(warnings, 1)
  expect_match(warnings, "could not log .*object 'con' not found")
})

test_that("postgres_add_metadata quotes key and value and sends NA as NULL", {
  sent <- character()
  mockery::stub(postgres_add_metadata, "DBI::dbExecute", function(con, sql) {
    sent <<- c(sent, as.character(sql))
    1
  })

  suppressMessages(postgres_add_metadata(DBI::ANSI(), "job's key", NA))

  expect_match(sent, "VALUES ('job''s key', NULL)", fixed = TRUE)
})

test_that("custom_decrypt_db decrypts every column when columns_to_decrypt is NULL", {
  key <- strrep("k", 32)
  encrypt <- function(text) {
    iv <- openssl::rand_bytes(16)
    base64enc::base64encode(c(iv, openssl::aes_cbc_encrypt(charToRaw(text), key = charToRaw(key), iv = iv)))
  }
  df <- data.frame(a = encrypt("first"), b = encrypt("second"))

  decrypted <- custom_decrypt_db(df, columns_to_decrypt = NULL, key = key)

  expect_equal(unname(unlist(decrypted[1, ])), c("first", "second"))
})
