# Tests against a real PostgreSQL run only when BILLOMATICS_TEST_PG_PORT names a local
# throwaway server with trust login for the user postgres, e.g.:
#   initdb -D <dir> -U postgres -A trust -E UTF8
#   pg_ctl -D <dir> -o "-p 55432 -c listen_addresses=localhost" start
#   BILLOMATICS_TEST_PG_PORT=55432
# Each test works in its own schema and drops it. Never point this at a shared database.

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
    DBI::dbDisconnect(con)
  }, envir = env)
  list(con = con, schema = schema)
}
