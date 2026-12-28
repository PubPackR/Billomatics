# postgres_select and collect_and_log inside the caller's transaction, against a real PostgreSQL;
# see helper-postgres.R for the setup. The log line is replaced by a statement that Postgres
# refuses, which aborts an open transaction the way a refused log line does.

local_refused_log <- function(env = parent.frame()) {
  local_mocked_bindings(
    postgres_log_data_selection = function(con, ...) DBI::dbExecute(con, "INSERT INTO no_such_log VALUES (1)"),
    .env = env
  )
}

readers <- list(
  postgres_select = function(con, schema, table) postgres_select(con, schema, table),
  collect_and_log = function(con, schema, table) {
    collect_and_log(dplyr::tbl(con, I(paste0(schema, ".", table))), con = con)
  }
)

for (reader in names(readers)) {
  test_that(paste(reader, "stops when a failed log line aborted the caller's transaction"), {
    db <- local_test_schema()
    local_refused_log()
    DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t (id int)"))

    expect_error(
      DBI::dbWithTransaction(db$con, {
        DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.t VALUES (1)"))
        readers[[reader]](db$con, db$schema, "t")
      }),
      "could not log .*no_such_log"
    )

    # The caller sees the error, the transaction is closed and the connection works again
    expect_equal(DBI::dbGetQuery(db$con, glue::glue("SELECT count(*)::int AS n FROM {db$schema}.t"))$n, 0)
  })

  test_that(paste(reader, "only warns about a failed log line outside a transaction"), {
    db <- local_test_schema()
    local_refused_log()
    DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.t AS SELECT 1 AS id"))

    expect_warning(rows <- readers[[reader]](db$con, db$schema, "t"), "could not log .*no_such_log")
    expect_equal(rows$id, 1)

    pool <- local_test_pool()
    expect_warning(rows <- readers[[reader]](pool, db$schema, "t"), "could not log .*no_such_log")
    expect_equal(rows$id, 1)
  })
}

test_that("a failed query inside the caller's transaction raises its own error, not the log line's", {
  db <- local_test_schema()
  local_refused_log()

  expect_warning(
    expect_error(
      DBI::dbWithTransaction(db$con, postgres_select(db$con, db$schema, "missing")),
      "could not read .*missing.* does not exist"
    ),
    "could not log .*current transaction is aborted"
  )
})
