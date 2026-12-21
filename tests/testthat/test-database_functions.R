# collect_and_log, postgres_add_metadata, custom_decrypt_db and postgres_rename_table.
# The DBI calls are stubbed; the rename also runs against a real PostgreSQL when one is
# configured (helper-postgres.R).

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

test_that("postgres_rename_table goes ahead when the new name is free", {
  executed <- character()
  mockery::stub(postgres_rename_table, "DBI::dbGetQuery", function(con, sql) {
    # to_regclass() gives NULL, arriving as NA, for a table that does not exist
    data.frame(to_regclass = if (grepl("old_table", sql)) "raw.old_table" else NA_character_)
  })
  mockery::stub(postgres_rename_table, "DBI::dbWithTransaction", function(conn, code) code)
  mockery::stub(postgres_rename_table, "DBI::dbExecute", function(con, sql) {
    executed <<- c(executed, as.character(sql))
    0
  })

  expect_true(suppressMessages(postgres_rename_table(DBI::ANSI(), "raw", "old_table", "processed.new_table")))
  expect_length(executed, 3)
  expect_match(executed[3], "ALTER TABLE \"processed\".\"temp_[0-9]+\" RENAME TO \"new_table\"")
})

test_that("postgres_rename_table stops when the old table does not exist", {
  mockery::stub(postgres_rename_table, "DBI::dbGetQuery", function(con, sql) data.frame(to_regclass = NA_character_))

  expect_error(postgres_rename_table(DBI::ANSI(), "raw", "old_table", "new_table"), "does not exist")
})

test_that("postgres_rename_table renames within a schema and moves across schemas", {
  db <- local_test_schema()
  other <- paste0(db$schema, "_other")
  DBI::dbExecute(db$con, paste("CREATE SCHEMA", other))
  withr::defer(DBI::dbExecute(db$con, paste("DROP SCHEMA", other, "CASCADE")))
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.a (id int)"))

  expect_true(suppressMessages(postgres_rename_table(db$con, db$schema, "a", "b")))
  expect_true(suppressMessages(postgres_rename_table(db$con, db$schema, "b", paste0(other, ".c"))))
  expect_false(is.na(DBI::dbGetQuery(db$con, glue::glue("SELECT to_regclass('{other}.c')"))[[1]]))
})

test_that("postgres_rename_table moves a table through a pool and returns the pool's connection", {
  db <- local_test_schema()
  testthat::skip_if_not_installed("pool")
  pg <- pool::dbPool(RPostgres::Postgres(), host = "localhost", port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")),
                     user = "postgres", dbname = "postgres", minSize = 1, maxSize = 1)
  withr::defer(pool::poolClose(pg))
  other <- paste0(db$schema, "_other")
  DBI::dbExecute(db$con, paste("CREATE SCHEMA", other))
  withr::defer(DBI::dbExecute(db$con, paste("DROP SCHEMA", other, "CASCADE")))
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.a (id int)"))

  expect_true(suppressMessages(postgres_rename_table(pg, db$schema, "a", paste0(other, ".c"))))
  # With maxSize 1 this query only runs once the rename has returned its connection
  expect_false(is.na(DBI::dbGetQuery(pg, glue::glue("SELECT to_regclass('{other}.c')"))[[1]]))
})
