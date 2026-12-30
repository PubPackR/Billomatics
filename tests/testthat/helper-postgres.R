# Tests against a real PostgreSQL run only when BILLOMATICS_TEST_PG_PORT names a local
# throwaway server with trust login for the user postgres, e.g.:
#   initdb -D <dir> -U postgres -A trust -E UTF8
#   pg_ctl -D <dir> -o "-p 55432 -c listen_addresses=localhost" start
#   BILLOMATICS_TEST_PG_PORT=55432
# Each test works in its own schema and drops it; the sync leaves its own schema billomatics_sync.
# Never point this at a shared database.

local_test_schema <- function(env = parent.frame()) {
  port <- Sys.getenv("BILLOMATICS_TEST_PG_PORT")
  testthat::skip_if(port == "", "BILLOMATICS_TEST_PG_PORT is not set")
  testthat::skip_if_not_installed("RPostgres")
  con <- DBI::dbConnect(RPostgres::Postgres(), host = "localhost", port = as.integer(port),
                        user = "postgres", dbname = "postgres")
  schema <- paste0("upsert_test_", as.integer(Sys.time()), "_", sample.int(1e6, 1))
  DBI::dbExecute(con, paste("CREATE SCHEMA", schema))
  withr::defer({
    DBI::dbExecute(con, paste("DROP SCHEMA", schema, "CASCADE"))
    for (records in list(c("table_copies", "table_name"), c("dropped_views", "view_name"))) {
      if (DBI::dbExistsTable(con, DBI::Id(schema = "billomatics_sync", table = records[1]))) {
        DBI::dbExecute(con, sprintf("DELETE FROM billomatics_sync.%s WHERE %s LIKE '%s.%%'", records[1], records[2],
                                    schema))
      }
    }
    DBI::dbDisconnect(con)
  }, envir = env)
  list(con = con, schema = schema)
}

# A pool on the same throwaway server, closed after the test. Call it after local_test_schema(),
# which skips the test when no server is configured
local_test_pool <- function(env = parent.frame(), max_size = Inf) {
  testthat::skip_if_not_installed("pool")
  test_pool <- pool::dbPool(RPostgres::Postgres(), host = "localhost",
                            port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")),
                            user = "postgres", dbname = "postgres", maxSize = max_size)
  withr::defer(pool::poolClose(test_pool), envir = env)
  test_pool
}

# The upsert's temporary tables in every session on the server: pg_class lists those of other
# sessions too, so this also sees the ones a pool's connection keeps
upsert_temp_tables <- function(con) {
  DBI::dbGetQuery(con, paste(
    "SELECT count(*)::int AS n FROM pg_class WHERE relpersistence = 't'",
    "AND (relname LIKE 'temp\\_upsert\\_%' OR relname LIKE 'temp\\_delete\\_%')"
  ))$n
}

# Marks local tables as copies of an older version, as the first sync of this version does
mark_older_copies <- function(db, ...) {
  for (table in paste0(db$schema, ".", c(...))) {
    record_local_copy(db$con, table)
    DBI::dbExecute(db$con, sprintf("UPDATE billomatics_sync.table_copies SET copy_version = 0 WHERE table_name = '%s'",
                                   table))
  }
}
