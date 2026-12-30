# postgres_upsert_data without a database: the DBI calls are stubbed and record what
# would be sent. test-postgres_upsert_data_pg.R runs the same cases against a real
# PostgreSQL when one is configured.

# A copy of postgres_upsert_data whose database is a table with the given columns. table_rows and
# deleted_rows are the table's rows and the rows without a match that the max_delete_share count
# returns; deleted_rows is also what the DELETE of delete_missing reports
fake_upsert <- function(table_columns, array_cols = character(), table_rows = 0, deleted_rows = 0) {
  recorded <- new.env()
  recorded$sql <- character()
  recorded$tables <- list()
  recorded$removed <- character()
  # Whether each write (temp table, statement, drop) ran inside the transaction
  recorded$transactions <- 0
  recorded$in_transaction <- FALSE
  recorded$written_in_transaction <- logical()
  note_write <- function() recorded$written_in_transaction <- c(recorded$written_in_transaction, recorded$in_transaction)
  col_types <- data.frame(
    column_name = table_columns,
    data_type = ifelse(table_columns %in% array_cols, "ARRAY", "text"),
    udt_name = ifelse(table_columns %in% array_cols, "_text", "text")
  )
  upsert <- postgres_upsert_data
  mockery::stub(upsert, "run_in_transaction", function(con, write) {
    recorded$transactions <- recorded$transactions + 1
    recorded$in_transaction <- TRUE
    on.exit(recorded$in_transaction <- FALSE)
    write(con)
  })
  mockery::stub(upsert, "DBI::dbListFields", function(...) table_columns)
  mockery::stub(upsert, "DBI::dbWriteTable", function(con, name, value, ...) {
    note_write()
    recorded$tables[[length(recorded$tables) + 1]] <- value
  })
  mockery::stub(upsert, "DBI::dbExecute", function(con, sql) {
    note_write()
    recorded$sql <- c(recorded$sql, as.character(sql))
    if (grepl("DELETE FROM", sql, fixed = TRUE)) deleted_rows else 0
  })
  mockery::stub(upsert, "DBI::dbGetQuery", function(con, sql) {
    if (grepl("information_schema", sql)) return(col_types)
    note_write()
    recorded$sql <- c(recorded$sql, as.character(sql))
    if (grepl("count(*)", sql, fixed = TRUE)) return(data.frame(n_rows = table_rows, n_delete = deleted_rows))
    data.frame()
  })
  mockery::stub(upsert, "DBI::dbRemoveTable", function(con, name, ...) {
    note_write()
    recorded$removed <- c(recorded$removed, name)
    TRUE
  })
  list(upsert = upsert, recorded = recorded)
}

test_that("pg_array_literal quotes each element and writes NA as NULL", {
  expect_equal(pg_array_literal(c("a,b", NA, "q\"t", "back\\slash")), "{\"a,b\",NULL,\"q\\\"t\",\"back\\\\slash\"}")
  expect_equal(pg_array_literal(c(1e5, 2.5)), "{\"100000\",\"2.5\"}")
  expect_true(is.na(pg_array_literal(NULL)))
  expect_true(is.na(pg_array_literal(character())))
})

test_that("pg_timestamp_text rounds to the microsecond in UTC and keeps NA", {
  x <- as.POSIXct("2024-01-01 10:00:00", tz = "Europe/Berlin") + c(0.238, 0.9999996, NA)

  expect_equal(pg_timestamp_text(x), c("2024-01-01 09:00:00.238000+00", "2024-01-01 09:00:01.000000+00", NA))
})

test_that("postgres_upsert_data stops before any write on match_cols id with delete_missing but no manual ids", {
  db <- fake_upsert(c("id", "v"))

  expect_error(
    db$upsert(DBI::ANSI(), "raw", "t", data.frame(id = 1:2, v = "a"), match_cols = "id", delete_missing = TRUE),
    "allow_manual_id is FALSE"
  )
  expect_length(db$recorded$tables, 0)
  expect_length(db$recorded$sql, 0)
})

test_that("postgres_upsert_data still inserts new rows on match_cols id without delete_missing", {
  db <- fake_upsert(c("id", "v"))

  expect_message(
    db$upsert(DBI::ANSI(), "raw", "t", data.frame(id = NA, v = "a"), match_cols = "id"),
    "every row is inserted as a new row"
  )
  expect_length(db$recorded$sql, 1)
  expect_match(db$recorded$sql, "INSERT INTO", fixed = TRUE)
})

test_that("postgres_upsert_data stops before any write on an NA key with delete_missing", {
  db <- fake_upsert(c("id", "k", "v"))

  expect_error(
    db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = c("a", NA), v = 1:2), match_cols = "k", delete_missing = TRUE),
    "1 row\\(s\\) have NA in the match_cols \\(k\\)"
  )
  expect_length(db$recorded$tables, 0)
  expect_length(db$recorded$sql, 0)
})

test_that("postgres_upsert_data warns about an NA key without delete_missing and inserts the row", {
  db <- fake_upsert(c("id", "k", "v"))

  expect_warning(
    db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = c("a", NA), v = 1:2), match_cols = "k"),
    "inserted as new rows"
  )
  expect_length(db$recorded$sql, 1)
})

test_that("postgres_upsert_data runs all its writes in one transaction and drops both temp tables", {
  db <- fake_upsert(c("id", "k", "v"))

  db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = "a", v = 1L), match_cols = "k", delete_missing = TRUE)

  expect_equal(db$recorded$transactions, 1)
  # two temp tables, INSERT, DELETE and two drops
  expect_equal(db$recorded$written_in_transaction, rep(TRUE, 6))
  expect_equal(substr(db$recorded$removed, 1, 12), c("temp_upsert_", "temp_delete_"))
})

test_that("max_delete_share stops above the share before the INSERT and the DELETE, and names the numbers", {
  db <- fake_upsert(c("id", "k", "v"), table_rows = 10, deleted_rows = 3)

  expect_error(
    db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = "a", v = 1L), match_cols = "k", delete_missing = TRUE,
              max_delete_share = 0.2),
    "delete_missing would delete 3 of 10 rows \\(30.0 %\\) of raw.t, more than max_delete_share = 0.2"
  )
  # Only the count ran: the table's rows and the rows without a match in the delete keys, in one scan
  expect_length(db$recorded$sql, 1)
  expect_match(db$recorded$sql, "count(*)", fixed = TRUE)
  expect_match(db$recorded$sql, "LEFT JOIN", fixed = TRUE)
  expect_false(any(grepl("INSERT INTO|DELETE FROM", db$recorded$sql)))
})

test_that("max_delete_share lets a delete below or at the share through", {
  for (deleted in c(0, 1, 2)) {
    db <- fake_upsert(c("id", "k", "v"), table_rows = 10, deleted_rows = deleted)

    expect_no_error(db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = "a", v = 1L), match_cols = "k",
                              delete_missing = TRUE, max_delete_share = 0.2))
    expect_match(db$recorded$sql[3], "DELETE FROM", fixed = TRUE)
  }
})

test_that("max_delete_share skips the check on an empty table", {
  db <- fake_upsert(c("id", "k", "v"), table_rows = 0, deleted_rows = 0)

  expect_no_error(db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = "a", v = 1L), match_cols = "k",
                            delete_missing = TRUE, max_delete_share = 0))
})

test_that("without max_delete_share the table is not counted and any delete goes ahead", {
  db <- fake_upsert(c("id", "k", "v"), table_rows = 10, deleted_rows = 9)

  expect_no_error(db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = "a", v = 1L), match_cols = "k",
                            delete_missing = TRUE))
  expect_false(any(grepl("count(*)", db$recorded$sql, fixed = TRUE)))
})

test_that("an invalid max_delete_share stops before any write", {
  for (share in list(NA, NA_real_, -0.1, 1.5, c(0.1, 0.2), "0.2", TRUE)) {
    db <- fake_upsert(c("id", "k", "v"))

    expect_error(
      db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = "a", v = 1L), match_cols = "k", delete_missing = TRUE,
                max_delete_share = share),
      "max_delete_share must be NULL or one number from 0 to 1"
    )
    expect_length(db$recorded$tables, 0)
    expect_length(db$recorded$sql, 0)
  }
})

test_that("max_delete_share without delete_missing stops before any write", {
  db <- fake_upsert(c("id", "k", "v"))

  expect_error(
    db$upsert(DBI::ANSI(), "raw", "t", data.frame(k = "a", v = 1L), match_cols = "k", max_delete_share = 0.2),
    "max_delete_share only applies with delete_missing = TRUE"
  )
  expect_length(db$recorded$tables, 0)
  expect_length(db$recorded$sql, 0)
})

test_that("run_in_transaction runs a write on any other connection through dbWithTransaction", {
  in_transaction <- run_in_transaction
  seen <- new.env()
  mockery::stub(in_transaction, "DBI::dbWithTransaction", function(conn, code) {
    seen$conn <- conn
    code
  })

  expect_equal(in_transaction(DBI::ANSI(), function(conn) "written"), "written")
  expect_s4_class(seen$conn, "AnsiConnection")
  expect_null(in_transaction(DBI::ANSI(), function(conn) NULL))
})

test_that("postgres_upsert_data quotes column names, casts timestamps back and returns only its own rows", {
  db <- fake_upsert(c("id", "Key", "order", "ts"))
  data <- data.frame(Key = "a", order = 1L, ts = as.POSIXct("2024-01-01 10:00:00.238", tz = "UTC"))

  db$upsert(DBI::ANSI(), "raw", "t", data, match_cols = "Key", returning_cols = c("id", "Key"))

  sql <- db$recorded$sql
  expect_length(sql, 1)
  expect_match(sql, "INSERT INTO \"raw\".\"t\" (\"Key\", \"order\", \"ts\")", fixed = TRUE)
  expect_match(sql, "SELECT \"Key\", \"order\", \"ts\"::timestamptz", fixed = TRUE)
  expect_match(sql, "ON CONFLICT (\"Key\")", fixed = TRUE)
  expect_match(sql, "\"order\" = EXCLUDED.\"order\"", fixed = TRUE)
  expect_match(sql, "RETURNING \"id\", \"Key\"", fixed = TRUE)
  expect_equal(db$recorded$tables[[1]]$ts, "2024-01-01 10:00:00.238000+00")
})

test_that("postgres_upsert_data casts timestamps back in the delete_missing join", {
  db <- fake_upsert(c("id", "ts", "v"))
  data <- data.frame(ts = as.POSIXct("2024-01-01 10:00:00.238", tz = "UTC"), v = "a")

  db$upsert(DBI::ANSI(), "raw", "t", data, match_cols = "ts", delete_missing = TRUE)

  expect_length(db$recorded$sql, 2)
  expect_match(db$recorded$sql[2], "t.\"ts\" = temp.\"ts\"::timestamptz", fixed = TRUE)
  # The delete keys are written first, before the upsert's own temporary table
  expect_equal(db$recorded$tables[[1]]$ts, "2024-01-01 10:00:00.238000+00")
})

test_that("postgres_upsert_data matches on a list column for an array column", {
  db <- fake_upsert(c("id", "tags", "v"), array_cols = "tags")
  data <- data.frame(v = 1:2)
  data$tags <- list(c("a", NA), "c")

  db$upsert(DBI::ANSI(), "raw", "t", data, match_cols = "tags", delete_missing = TRUE)

  expect_length(db$recorded$sql, 2)
  expect_match(db$recorded$sql[1], "ON CONFLICT (\"tags\")", fixed = TRUE)
  expect_match(db$recorded$sql[2], "t.\"tags\" = temp.\"tags\"::text[]", fixed = TRUE)
})

test_that("postgres_upsert_data counts a NULL or empty array key as NA", {
  db <- fake_upsert(c("id", "tags", "v"), array_cols = "tags")
  data <- data.frame(v = 1:3)
  data$tags <- list("a", NULL, character())

  expect_error(
    db$upsert(DBI::ANSI(), "raw", "t", data, match_cols = "tags", delete_missing = TRUE),
    "2 row\\(s\\) have NA in the match_cols \\(tags\\)"
  )
  expect_length(db$recorded$tables, 0)
})

test_that("postgres_upsert_data writes list columns for array columns as quoted literals", {
  db <- fake_upsert(c("id", "k", "tags"), array_cols = "tags")
  data <- data.frame(k = "x")
  data$tags <- list(c("a,b", NA))

  db$upsert(DBI::ANSI(), "raw", "t", data, match_cols = "k")

  expect_equal(db$recorded$tables[[1]]$tags, "{\"a,b\",NULL}")
  expect_match(db$recorded$sql, "\"tags\"::text[]", fixed = TRUE)
})
