# postgres_upsert_data against a real PostgreSQL; see helper-postgres.R for the setup.

quiet_upsert <- function(...) suppressMessages(postgres_upsert_data(...))

test_that("a timestamp key read back from the table matches its row again", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, ts timestamptz UNIQUE, v text)"))
  data <- data.frame(ts = as.POSIXct("2024-01-01 10:00:00", tz = "UTC") + seq(0, 49) + seq(0.001, 0.999, length.out = 50),
                     v = "a")
  quiet_upsert(db$con, db$schema, "t", data, match_cols = "ts", delete_missing = TRUE)
  before <- DBI::dbGetQuery(db$con, glue::glue("SELECT id, ts, v FROM {db$schema}.t"))

  read_back <- before[, c("ts", "v")]
  read_back$v <- "b"
  quiet_upsert(db$con, db$schema, "t", read_back, match_cols = "ts", delete_missing = TRUE)
  after <- DBI::dbGetQuery(db$con, glue::glue("SELECT id, v FROM {db$schema}.t"))

  expect_setequal(after$id, before$id)
  expect_true(all(after$v == "b"))
})

test_that("a list column keeps commas inside its elements and writes NA as NULL", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE, tags text[])"))
  data <- data.frame(k = "x")
  data$tags <- list(c("a,b", NA, "q\"t"))

  quiet_upsert(db$con, db$schema, "t", data, match_cols = "k")
  stored <- DBI::dbGetQuery(db$con, glue::glue(
    "SELECT array_length(tags, 1) AS n, tags[1] AS first, tags[2] IS NULL AS second_null, tags[3] AS third FROM {db$schema}.t"
  ))

  expect_equal(stored$n, 3)
  expect_equal(stored$first, "a,b")
  expect_true(stored$second_null)
  expect_equal(stored$third, "q\"t")
})

test_that("mixed-case and reserved column names are upserted", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue('CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, "Key" text UNIQUE, "order" int)'))

  quiet_upsert(db$con, db$schema, "t", data.frame(Key = c("a", "b"), order = 1:2), match_cols = "Key")
  quiet_upsert(db$con, db$schema, "t", data.frame(Key = "a", order = 5L), match_cols = "Key")
  stored <- DBI::dbGetQuery(db$con, glue::glue('SELECT "Key", "order" FROM {db$schema}.t ORDER BY "Key"'))

  expect_equal(stored$order, c(5L, 2L))
})

test_that("returning_cols returns the rows of this call only", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE, v int)"))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t (k, v) SELECT 'old' || g, g FROM generate_series(1, 5) g"))

  returned <- quiet_upsert(db$con, db$schema, "t", data.frame(k = c("new", "old1"), v = c(9L, 8L)),
                           match_cols = "k", returning_cols = c("k", "v"))

  expect_setequal(returned$k, c("new", "old1"))
})

test_that("match_cols id with delete_missing stops and leaves the table as it was", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, v text)"))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t (v) VALUES ('a'), ('b')"))
  data <- DBI::dbGetQuery(db$con, glue::glue("SELECT id, v FROM {db$schema}.t"))
  data$v <- toupper(data$v)

  expect_error(quiet_upsert(db$con, db$schema, "t", data, match_cols = "id", delete_missing = TRUE), "allow_manual_id")
  stored <- DBI::dbGetQuery(db$con, glue::glue("SELECT id, v FROM {db$schema}.t ORDER BY id"))
  expect_equal(stored$v, c("a", "b"))
})

# A table t whose row "old" is referenced from c, so delete_missing fails on deleting it
local_fk_blocked_table <- function(db) {
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE)"))
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.c (t_id int REFERENCES {db$schema}.t (id))"))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t (k) VALUES ('old')"))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.c SELECT id FROM {db$schema}.t"))
}

stored_keys <- function(db) DBI::dbGetQuery(db$con, glue::glue("SELECT k FROM {db$schema}.t ORDER BY k"))$k

test_that("a failing delete_missing rolls the inserted rows back and leaves no temp table", {
  db <- local_test_schema()
  local_fk_blocked_table(db)
  temp_before <- upsert_temp_tables(db$con)

  expect_error(quiet_upsert(db$con, db$schema, "t", data.frame(k = "new"), match_cols = "k", delete_missing = TRUE),
               "foreign key")

  expect_equal(stored_keys(db), "old")
  expect_equal(upsert_temp_tables(db$con), temp_before)
})

test_that("a successful upsert with delete_missing leaves no temp table", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE)"))
  temp_before <- upsert_temp_tables(db$con)

  quiet_upsert(db$con, db$schema, "t", data.frame(k = c("a", "b")), match_cols = "k", delete_missing = TRUE)

  expect_equal(stored_keys(db), c("a", "b"))
  expect_equal(upsert_temp_tables(db$con), temp_before)
})

test_that("through a pool the upsert returns its rows and leaves no temp table", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE)"))
  test_pool <- local_test_pool()
  temp_before <- upsert_temp_tables(db$con)

  returned <- quiet_upsert(test_pool, db$schema, "t", data.frame(k = c("a", "b")), match_cols = "k",
                           delete_missing = TRUE, returning_cols = "k")

  expect_setequal(returned$k, c("a", "b"))
  expect_equal(stored_keys(db), c("a", "b"))
  expect_equal(upsert_temp_tables(db$con), temp_before)
})

test_that("through a pool the upsert needs one connection only", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE, v int)"))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t (k, v) VALUES ('old', 0)"))
  # A pool that can lend no second connection while the transaction holds the first
  test_pool <- local_test_pool(max_size = 1)

  returned <- quiet_upsert(test_pool, db$schema, "t", data.frame(k = c("a", "b"), v = 1:2), match_cols = "k",
                           delete_missing = TRUE, returning_cols = "k")

  expect_setequal(returned$k, c("a", "b"))
  expect_equal(stored_keys(db), c("a", "b"))
})

test_that("through a pool a failing delete_missing rolls the inserted rows back", {
  db <- local_test_schema()
  local_fk_blocked_table(db)
  test_pool <- local_test_pool()
  temp_before <- upsert_temp_tables(db$con)

  expect_error(quiet_upsert(test_pool, db$schema, "t", data.frame(k = "new"), match_cols = "k", delete_missing = TRUE),
               "foreign key")

  expect_equal(stored_keys(db), "old")
  expect_equal(upsert_temp_tables(db$con), temp_before)
})

test_that("Esc during an upsert takes its rows back and stops the script", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (k text UNIQUE, v int)"))
  pool <- local_test_pool()
  count_rows <- function() DBI::dbGetQuery(db$con, glue::glue("SELECT count(*)::int AS n FROM {db$schema}.t"))$n
  stopped <- function(con) {
    write <- function(con) {
      DBI::dbExecute(con, glue::glue("INSERT INTO {db$schema}.t VALUES ('new', 1)"))
      rlang::interrupt()
    }
    tryCatch({
      run_in_transaction(con, write)
      FALSE
    }, interrupt = function(e) TRUE)
  }

  expect_true(stopped(db$con))
  expect_true(stopped(pool))
  expect_identical(count_rows(), 0L)
  # Only the upsert's own part of the caller's transaction is taken back
  DBI::dbBegin(db$con)
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t VALUES ('caller', 1)"))
  expect_true(stopped(db$con))
  DBI::dbCommit(db$con)
  expect_identical(count_rows(), 1L)
})

test_that("inside the caller's transaction a failing upsert rolls back to its savepoint only", {
  db <- local_test_schema()
  local_fk_blocked_table(db)
  DBI::dbBegin(db$con)
  withr::defer(if (RPostgres::postgresIsTransacting(db$con)) DBI::dbRollback(db$con))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t (k) VALUES ('caller')"))

  expect_error(quiet_upsert(db$con, db$schema, "t", data.frame(k = "new"), match_cols = "k", delete_missing = TRUE),
               "foreign key")

  # The caller's transaction is still usable, still open, and still holds its own row
  expect_equal(stored_keys(db), c("caller", "old"))
  expect_true(RPostgres::postgresIsTransacting(db$con))
  DBI::dbCommit(db$con)
  expect_equal(stored_keys(db), c("caller", "old"))
})

test_that("inside the caller's transaction the upsert commits with the caller, not before", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE)"))
  DBI::dbBegin(db$con)
  withr::defer(if (RPostgres::postgresIsTransacting(db$con)) DBI::dbRollback(db$con))

  quiet_upsert(db$con, db$schema, "t", data.frame(k = "a"), match_cols = "k", delete_missing = TRUE)
  expect_true(RPostgres::postgresIsTransacting(db$con))
  DBI::dbRollback(db$con)

  expect_length(stored_keys(db), 0)
})

# A table t with the rows k01 to k<n>, all with v = 0
local_numbered_table <- function(db, n) {
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text UNIQUE, v int)"))
  DBI::dbExecute(db$con, glue::glue(
    "INSERT INTO {db$schema}.t (k, v) SELECT 'k' || lpad(g::text, 2, '0'), 0 FROM generate_series(1, {n}) g"
  ))
}

numbered_keys <- function(n) sprintf("k%02d", n)

test_that("above max_delete_share the upsert stops and leaves the table and its temp tables as they were", {
  db <- local_test_schema()
  local_numbered_table(db, 10)
  temp_before <- upsert_temp_tables(db$con)
  # k01 to k07 updated, k11 new, k08 to k10 gone: 3 of 10 rows
  data <- data.frame(k = c(numbered_keys(1:7), "k11"), v = 1L)

  expect_error(quiet_upsert(db$con, db$schema, "t", data, match_cols = "k", delete_missing = TRUE,
                            max_delete_share = 0.2),
               "would delete 3 of 10 rows")

  stored <- DBI::dbGetQuery(db$con, glue::glue("SELECT k, v FROM {db$schema}.t ORDER BY k"))
  expect_equal(stored$k, numbered_keys(1:10))
  expect_true(all(stored$v == 0))
  expect_equal(upsert_temp_tables(db$con), temp_before)
})

test_that("above max_delete_share the upsert stops before its DELETE runs", {
  db <- local_test_schema()
  local_numbered_table(db, 10)
  # A child row that blocks deleting k08: a DELETE that runs fails on the foreign key first
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.c (t_id int REFERENCES {db$schema}.t (id))"))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.c SELECT id FROM {db$schema}.t WHERE k = 'k08'"))

  expect_error(quiet_upsert(db$con, db$schema, "t", data.frame(k = c(numbered_keys(1:7), "k11"), v = 1L),
                            match_cols = "k", delete_missing = TRUE, max_delete_share = 0.2),
               "would delete 3 of 10 rows")

  expect_equal(stored_keys(db), numbered_keys(1:10))
})

test_that("at or below max_delete_share the upsert deletes as before", {
  db <- local_test_schema()
  local_numbered_table(db, 10)

  # 2 of 10 rows gone is exactly the share
  quiet_upsert(db$con, db$schema, "t", data.frame(k = numbered_keys(1:8), v = 1L), match_cols = "k",
               delete_missing = TRUE, max_delete_share = 0.2)

  expect_equal(stored_keys(db), numbered_keys(1:8))
})

test_that("without max_delete_share a large delete goes ahead as before", {
  db <- local_test_schema()
  local_numbered_table(db, 10)

  quiet_upsert(db$con, db$schema, "t", data.frame(k = "k01", v = 1L), match_cols = "k", delete_missing = TRUE)

  expect_equal(stored_keys(db), "k01")
})

test_that("through a pool a stop above max_delete_share rolls the whole write back", {
  db <- local_test_schema()
  local_numbered_table(db, 10)
  test_pool <- local_test_pool()

  expect_error(quiet_upsert(test_pool, db$schema, "t", data.frame(k = c(numbered_keys(1:7), "k11"), v = 1L),
                            match_cols = "k", delete_missing = TRUE, max_delete_share = 0.2),
               "would delete 3 of 10 rows")

  expect_equal(stored_keys(db), numbered_keys(1:10))
})

test_that("inside the caller's transaction a stop above max_delete_share rolls back to the savepoint only", {
  db <- local_test_schema()
  local_numbered_table(db, 4)
  DBI::dbBegin(db$con)
  withr::defer(if (RPostgres::postgresIsTransacting(db$con)) DBI::dbRollback(db$con))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t (k, v) VALUES ('caller', 0)"))

  # The caller's own row counts: 4 of 5 rows would go
  expect_error(quiet_upsert(db$con, db$schema, "t", data.frame(k = "k01", v = 1L), match_cols = "k",
                            delete_missing = TRUE, max_delete_share = 0.5),
               "would delete 4 of 5 rows")

  expect_equal(stored_keys(db), c("caller", numbered_keys(1:4)))
  expect_true(RPostgres::postgresIsTransacting(db$con))
  DBI::dbCommit(db$con)
  expect_equal(stored_keys(db), c("caller", numbered_keys(1:4)))
})

test_that("without a unique constraint on match_cols the upsert stops with the index hint and leaves no temp table", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id serial PRIMARY KEY, k text)"))
  temp_before <- upsert_temp_tables(db$con)

  expect_error(quiet_upsert(db$con, db$schema, "t", data.frame(k = "a"), match_cols = "k"), "CREATE UNIQUE INDEX")

  expect_length(stored_keys(db), 0)
  expect_equal(upsert_temp_tables(db$con), temp_before)
})
