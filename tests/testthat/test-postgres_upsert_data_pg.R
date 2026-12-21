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
