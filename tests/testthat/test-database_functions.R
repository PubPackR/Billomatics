# collect_and_log, postgres_add_metadata and custom_decrypt_db. collect_and_log runs on an
# in-memory SQLite (local_sqlite_table below); the DBI call of postgres_add_metadata is
# stubbed.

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
