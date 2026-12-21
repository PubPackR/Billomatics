################################################################################-
# ----- Description -------------------------------------------------------------
#
# This Script contains various functions for easier database management
#

################################################################################-
# ----- Start -------------------------------------------------------------------

#' custom_decrypt_db
#'
#' This function is used to decrypt a dataframe that is saved within a sqlite database.
#' You are able to specifiy which columns you want to decrypt.
#'
#' @param df The dataframe to be decrypted.
#' @param columns_to_decrypt The columns that need to be decrpyted.
#' @param key The key.
#' @return The specified columns of the database table gets decrypted
#' @export
custom_decrypt_db <- function(df, columns_to_decrypt, key = NULL) {
  df_decrypted <- df
  columns_to_decrpyt <- columns_to_decrypt %||% names(df)

  df_decrypted[columns_to_decrypt] <- lapply(df[columns_to_decrypt], function(col) {
    sapply(col, function(value) {
      if (!is.na(value)) {
        data <- base64enc::base64decode(value)
        iv <- data[1:16]
        encrypted_data <- data[-(1:16)]
        decrypted <- openssl::aes_cbc_decrypt(encrypted_data, key = charToRaw(key), iv = iv)
        rawToChar(decrypted)
      } else {
        NA
      }
    })
  })
  return(as.data.frame(df_decrypted, stringsAsFactors = FALSE))
}

#' postgres_upsert_data
#'
#' Performs an UPSERT (insert or update) operation into a PostgreSQL table.
#' Optionally, rows that no longer exist in the provided data frame can be deleted,
#' and automatically generated IDs (e.g., serial) can be returned if requested.
#'
#' @param con An active database connection (e.g., created with `DBI::dbConnect()`).
#' @param schema The schema name in the database (e.g., "raw").
#' @param table The table name (e.g., "my_table" or "raw.my_table").
#' @param data A `data.frame` containing the data to be inserted or updated.
#' @param match_cols Character vector of column names used as conflict keys.
#' @param delete_missing Logical. If `TRUE`, rows that are no longer present in the data frame
#'        will be deleted (based on the conflict keys).
#' @param returning_cols Optional character vector of columns to return after the UPSERT.
#' @param allow_manual_id Logical. If `TRUE`, the ID column can be manually provided in `data` and will be used
#'        for insert/update operations. If `FALSE` (default), the ID column is excluded from updates.
#'
#' @return A `data.frame` with the returned columns (if `returning_cols` is set), otherwise `invisible(NULL)`.
#'
#' @details
#' - If `match_cols` is not specified, the function looks for a typical ID column (e.g., "id").
#' - Columns in `data` that do not exist in the target table are ignored with a warning.
#' - Only columns other than `created_at`, `updated_at`, and `match_cols` are updated.
#' - By default, the "id" column is excluded from updates. Set `allow_manual_id = TRUE` to include it.
#' - A temporary table is created and used to perform the UPSERT.
#' - If `delete_missing = TRUE`, all entries not found in the current data based on `match_cols` will be deleted.
#'
#' @examples
#' \dontrun{
#'   # Standard upsert with auto-generated IDs
#'   postgres_upsert_data(
#'     con = my_connection,
#'     schema = "raw",
#'     table = "my_table",
#'     data = my_dataframe,
#'     match_cols = c("id"),
#'     delete_missing = TRUE,
#'     returning_cols = c("id", "updated_at")
#'   )
#'
#'   # Upsert with manually provided IDs (e.g., from external API)
#'   postgres_upsert_data(
#'     con = my_connection,
#'     schema = "raw",
#'     table = "makandra_companies",
#'     data = companies_from_api,  # contains 'id' column from API
#'     match_cols = c("id"),
#'     allow_manual_id = TRUE
#'   )
#' }
#'
#' @export
postgres_upsert_data <- function(con, schema, table, data,
                                 match_cols = NULL,
                                 delete_missing = FALSE,
                                 returning_cols = NULL,
                                 allow_manual_id = FALSE) {

  # Überprüfen, ob das Argument 'data' ein DataFrame ist
  if (!is.data.frame(data)) {
    stop("Das Argument 'data' muss ein Data Frame sein.")
  }

  # Wenn 'data' keine Zeilen enthält, gibt es keine Änderungen
  if (nrow(data) == 0) {
    message("Hinweis: 'data' enth\u00e4lt keine Zeilen \u2013 es wurden keine \u00c4nderungen vorgenommen.")
    return(data)
  }

  # Tabelle vollständig qualifizieren
  full_table <- DBI::dbQuoteIdentifier(con, DBI::Id(schema = schema, table = table))
  colnames_data <- colnames(data)
  table_columns <- DBI::dbListFields(con, DBI::Id(schema = schema, table = table))
  missing_cols <- setdiff(colnames_data, table_columns)
  if (length(missing_cols) > 0) {
    message("Folgende Spalten sind nicht in der Zieltabelle vorhanden und werden ignoriert: ",
            paste(missing_cols, collapse = ", "))
  }
  data <- data[, intersect(colnames_data, table_columns), drop = FALSE]

  # ID-Spalte ausschließen, wenn nicht explizit erlaubt
  cols_to_exclude <- if (allow_manual_id) {
    c("updated_at")
  } else {
    c("id", "updated_at")
  }
  colnames_data <- setdiff(colnames(data), cols_to_exclude)

  # Spalten, die geupdatet werden sollen (ohne created_at und match_cols)
  update_cols <- setdiff(colnames_data, c("created_at", "updated_at", match_cols))

  # Automatically handle 'is_deleted' if present
  if ("is_deleted" %in% table_columns && !"is_deleted" %in% colnames_data) {
    data$is_deleted <- FALSE
    colnames_data <- c(colnames_data, "is_deleted")
    update_cols <- c(update_cols, "is_deleted")
  }

  # Wenn keine 'match_cols' angegeben sind, prüfen, ob es eine typische ID-Spalte gibt
  if (is.null(match_cols)) {
    match_cols <- intersect(colnames_data, c("id"))
    if (length(match_cols) == 0) stop("Keine 'match_cols' angegeben und keine typische ID-Spalte gefunden.")
  }

  # List-Spalten in PostgreSQL Array-Format konvertieren
  data_for_write <- data
  list_cols <- sapply(data_for_write, is.list)
  if (any(list_cols)) {
    for (col_name in names(list_cols)[list_cols]) {
      data_for_write[[col_name]] <- sapply(data_for_write[[col_name]], function(x) {
        if (is.null(x) || length(x) == 0) {
          return(NA_character_)  # NULL wird als NA übergeben
        } else {
          # Konvertiere zu PostgreSQL Array-Format: {element1,element2,element3}
          paste0("{", paste(x, collapse = ","), "}")
        }
      })
    }
  }

  # Temporäre Tabelle erstellen, um die Daten zu übertragen
  temp_table <- paste0("temp_upsert_", format(Sys.time(), "%Y%m%d%H%M%S"), "_",
                       round(as.numeric(Sys.time()) * 1000) %% 1000, "_",
                       sample.int(999999, 1))
  DBI::dbWriteTable(con, temp_table, data_for_write, temporary = TRUE, overwrite = TRUE)

  # Spaltentypen der Zieltabelle abfragen für Array-Casts
  type_query <- glue::glue("
    SELECT column_name, data_type, udt_name
    FROM information_schema.columns
    WHERE table_schema = '{schema}' AND table_name = '{table}'
  ")
  col_types <- DBI::dbGetQuery(con, type_query)

  # SELECT-Spalten mit Casts für Array-Typen erstellen
  select_cols <- sapply(colnames_data, function(col) {
    col_info <- col_types[col_types$column_name == col, ]
    if (nrow(col_info) > 0 && col_info$data_type == "ARRAY") {
      # Array-Typ: z.B. _int8 -> bigint[], _int4 -> integer[], _text -> text[]
      array_type <- sub("^_", "", col_info$udt_name)
      paste0(col, "::", array_type, "[]")
    } else {
      col
    }
  })

  # Update-Klausel erstellen
  update_clause <- if (length(update_cols) > 0) {
    paste0(update_cols, " = EXCLUDED.", update_cols, collapse = ",\n  ")
  } else {
    ""
  }

  # Konfliktbehandlung (DO UPDATE oder DO NOTHING)
  conflict_action <- if (length(update_cols) > 0) {
    glue::glue("DO UPDATE SET\n  {update_clause}")
  } else {
    message("Keine Spalten zum Aktualisieren vorhanden. Es wird 'DO NOTHING' verwendet. (Nur Unique-Spalten)")
    "DO NOTHING"
  }

  # Die endgültige SQL-Abfrage zusammenstellen
  query <- glue::glue("
    INSERT INTO {full_table} ({paste(colnames_data, collapse = ', ')})
    SELECT {paste(select_cols, collapse = ', ')}
    FROM {DBI::dbQuoteIdentifier(con, temp_table)}
    ON CONFLICT ({paste(match_cols, collapse = ', ')})
    {conflict_action};
  ")

  # Ausführen der Abfrage
  tryCatch({
    DBI::dbExecute(con, query)
  }, error = function(e) {
    if (grepl("no unique or exclusion constraint matching the ON CONFLICT specification",
              e$message)) {
      stop(
        "Fehler beim Upsert: F\u00fcr die angegebenen 'match_cols' existiert kein ",
        "UNIQUE- oder PRIMARY KEY-Constraint.\n",
        glue::glue("  CREATE UNIQUE INDEX ON {schema}.{table}({paste(match_cols, collapse = ', ')});\n")
      )
    } else {
      stop("Fehler beim Upsert: ", e$message)
    }
  })

  # Temporäre Tabelle entfernen
  DBI::dbRemoveTable(con, temp_table)

  # Optional: Löschen von nicht mehr vorhandenen Einträgen
  if (delete_missing) {
    temp_table <- paste0("temp_delete_", format(Sys.time(), "%Y%m%d%H%M%S"), "_",
                         round(as.numeric(Sys.time()) * 1000) %% 1000, "_",
                         sample.int(999999, 1))

    # Temporäre Tabelle erstellen und befüllen (mit konvertierten Daten)
    delete_data <- unique(data_for_write[match_cols])
    DBI::dbWriteTable(con, temp_table, delete_data, temporary = TRUE, overwrite = TRUE)

    # Bedingung für den JOIN bauen
    join_condition <- paste(
      sprintf("t.%s = temp.%s", match_cols, match_cols),
      collapse = " AND "
    )

    delete_query <- glue::glue("
      DELETE FROM {full_table} AS t
      WHERE NOT EXISTS (
        SELECT 1
        FROM {`temp_table`} AS temp
        WHERE {join_condition}
      );
    ")

    DBI::dbExecute(con, delete_query)
  }

  # Rückgabe-Abfrage nach match_cols (optional)
  if (!is.null(returning_cols)) {

    # SQL-Query ohne WHERE-Klausel
    select_query <- glue::glue("
      SELECT {paste(returning_cols, collapse = ', ')}
      FROM {full_table};
    ")

    return(DBI::dbGetQuery(con, select_query))
  }

  # Das Ergebnis (die zurückgegebenen Spalten) zurückgeben
  return(invisible(NULL))
}


#' postgres_add_metadata
#'
#' Adds or updates metadata in the PostgreSQL database. If the `is_new` argument is set to `TRUE`, it ensures that
#' the metadata with the given key does not already exist in the database. If the metadata exists, an error is raised.
#' If `is_new` is `FALSE` (default), it performs an upsert (insert or update), updating the metadata value for the
#' given key.
#'
#' @param con The database connection object, created using DBI.
#' @param key The metadata key. This is a unique identifier for the metadata.
#' @param value The metadata value that will be associated with the given key.
#' @param is_new A logical value indicating whether the metadata should be treated as new. If set to `TRUE`, an error
#'               will be raised if the metadata with the given key already exists. The default value is `FALSE`, in
#'               which
#'               case the metadata will be updated if it already exists.
#' @return A message indicating whether the metadata was successfully added or updated, or an error message if the
#'         metadata already exists and `is_new` is `TRUE`.
#' @details
#' - The function checks whether a metadata entry already exists for the given key if `is_new == TRUE`.
#' - If the metadata exists and `is_new == TRUE`, an error is raised with a message indicating the conflict.
#' - If `is_new == FALSE`, the function uses an `INSERT ... ON CONFLICT` statement to either insert new metadata or
#'   update
#'   the existing metadata value.
#' - The table `raw.metadata_jobs_and_datafiles` is used to store the metadata. The table should have at least two
#'   columns:
#'   `key` and `value`.
#'
#' @examples
#' \dontrun{
#' # Example usage:
#' connection <- DBI::dbConnect(RPostgres::Postgres(), dbname = "my_database")
#' postgres_add_metadata(connection, "job_1", "Completed", is_new = TRUE)
#' }
#'
#' @export
postgres_add_metadata <- function(con, key, value, is_new = FALSE) {
  # Check if metadata already exists (if is_new is TRUE)
  if (is_new) {
    check_query <- sprintf("
      SELECT COUNT(*) FROM raw.metadata_jobs_and_datafiles WHERE key = '%s';
    ", key)
    count_result <- DBI::dbGetQuery(con, check_query)

    if (count_result$count > 0) {
      stop(sprintf("Error: Metadata with key '%s' already exists and is not allowed to be updated.
                   If you want to only update the values, use is_new == FALSE as Parameter.", key))
    }
  }

  # Perform the insert or update operation
  query <- sprintf("
    INSERT INTO raw.metadata_jobs_and_datafiles (key, value)
    VALUES ('%s', '%s')
    ON CONFLICT (key)
    DO UPDATE SET value = EXCLUDED.value, updated_at = NOW();
  ", key, value)

  DBI::dbExecute(con, query)
  message(sprintf("Metadata for key '%s' has been successfully added/updated.", key))
}

#' postgres_read_metadata
#'
#' Reads metadata from the PostgreSQL database based on a specified key.
#' This function retrieves the `key`, `value`, and `updated_at` of the metadata entry associated with the provided key.
#' If the key doesn't exist in the metadata table, it returns NULL.
#'
#' @param con The database connection object, created using DBI.
#' @param key The metadata key to retrieve.
#' @return A data frame containing the metadata `key`, `value`, and `updated_at`.
#'         If the key doesn't exist, it returns `NULL` and prints a message indicating that no metadata was found.
#' @details
#' - The function performs a `SELECT` query to retrieve the metadata entry associated with the provided `key` from the
#'   table
#'   `raw.metadata_jobs_and_datafiles`.
#' - The returned data frame contains three columns: `key`, `value`, and `updated_at`.
#' - If no metadata entry is found for the specified key, the function returns `NULL` and prints a message indicating
#'   that no
#'   metadata was found for the given key.
#'
#' @examples
#' \dontrun{
#' # Example usage:
#' connection <- DBI::dbConnect(RPostgres::Postgres(), dbname = "my_database")
#' metadata <- postgres_read_metadata(connection, "job_1")
#' print(metadata)
#' }
#'
#' @export
postgres_read_metadata <- function(con, key) {
  query <- sprintf("
    SELECT key, value, updated_at FROM raw.metadata_jobs_and_datafiles WHERE key = '%s';
  ", key)

  result <- DBI::dbGetQuery(con, query)

  # Check if result is empty
  if (nrow(result) == 0) {
    message(sprintf("No metadata found for key '%s'.", key))
    return(NULL)
  }

  return(result)
}

#' assert_jobs_fresh
#'
#' Checks the run marks of upstream jobs and aborts loudly when one of them is
#' missing or stale. Meant for scripts that compute on the output of other jobs.
#'
#' FlowForce does not model job dependencies: it starts scripts at a time of day,
#' not after a predecessor. A script that does not check its upstream job keeps
#' computing on yesterday's stock after that job failed, and materialises the
#' result as an official figure.
#'
#' What is checked is the run mark in `raw.metadata_jobs_and_datafiles`, written
#' by [postgres_add_metadata()] -- NOT the age of the source tables. Measured on
#' 2026-08-31, the Billomat upsert only bumps rows that actually changed: 2 to 32
#' out of 16,163 per night, with regular three-day gaps. `max(updated_at)` on a
#' source table therefore measures data change and not job execution, and no
#' threshold separates "upstream failed" from "nothing happened".
#'
#' Lookup tables for a person or product axis deliberately get no check. Stale,
#' they yield one person too few, never a wrong figure.
#'
#' All database timestamps are UTC. The comparison against `Sys.time()` runs on
#' the instant, not on the label, so no conversion is needed.
#'
#' @param con The database connection object (pool or DBI connection).
#' @param job_keys Character vector of run mark keys, e.g.
#'   `"job_billomat_processed_export"`.
#' @param max_age_hours Maximum age per mark in hours. Default 26 allows a
#'   nightly predecessor two hours of delay while still catching a failed run.
#' @return Invisibly, a data frame with `job_key` and `last_run`. The function is
#'   called for its abort, not for its value.
#' @details
#' - A missing key aborts rather than passing: it is indistinguishable from a job
#'   that never ran.
#' - Consequence: the first run after a deploy fails until the predecessor has
#'   stamped once.
#'
#' @examples
#' \dontrun{
#' con <- postgres_connect(needed_tables = c("raw.metadata_jobs_and_datafiles"))
#' assert_jobs_fresh(con, c("job_billomat_processed_export"))
#' }
#'
#' @export
assert_jobs_fresh <- function(con, job_keys, max_age_hours = 26) {

  # Deliberately without a WHERE clause and without a bound array: RPostgres does
  # not map an R vector onto a Postgres array, so `= ANY($1)` does not carry. The
  # table holds a handful of rows, filtering in R costs nothing.
  all_marks <- DBI::dbGetQuery(
    con,
    "SELECT key, updated_at FROM raw.metadata_jobs_and_datafiles"
  )

  check_job_marks(all_marks, job_keys, max_age_hours)
}

#' check_job_marks
#'
#' The decision half of [assert_jobs_fresh()], separated from the database read
#' so it can be tested against a plain data frame -- no connection, no mocking.
#'
#' @param all_marks A data frame with `key` and `updated_at`, as read from
#'   `raw.metadata_jobs_and_datafiles`.
#' @param job_keys Character vector of run mark keys that must be present and
#'   fresh.
#' @param max_age_hours Maximum age per mark in hours.
#' @param now Reference point for the age comparison. Only worth setting in
#'   tests; the default is the current time.
#' @return Invisibly, a data frame with `job_key` and `last_run`.
#'
#' @keywords internal
check_job_marks <- function(all_marks, job_keys, max_age_hours = 26,
                            now = Sys.time()) {

  limit <- now - as.difftime(max_age_hours, units = "hours")

  marks <- all_marks[all_marks$key %in% job_keys, ]

  missing <- setdiff(job_keys, marks$key)

  if (length(missing) > 0) {
    stop(
      "No run mark for: ", paste(missing, collapse = ", "),
      ". Either the upstream job never ran, or it does not write its mark yet - ",
      "both are a reason to abort, not a reason to keep computing."
    )
  }

  status <- data.frame(
    job_key = marks$key,
    last_run = marks$updated_at,
    stringsAsFactors = FALSE
  )

  stale <- status[is.na(status$last_run) | status$last_run < limit, ]

  if (nrow(stale) > 0) {
    stop(
      "Upstream jobs are older than ", max_age_hours, " hours: ",
      paste0(
        stale$job_key, " (",
        ifelse(
          is.na(stale$last_run),
          "no timestamp",
          format(stale$last_run, "%Y-%m-%d %H:%M")
        ),
        ")",
        collapse = ", "
      ),
      ". Aborting instead of computing on stale data."
    )
  }

  invisible(status)
}

#' postgres_select
#'
#' Selects data from a PostgreSQL table and logs the access in raw.metadata_data_selection_log.
#' This function performs a safe SQL `SELECT` operation on the specified table and optionally applies a `WHERE` clause
#' and row limit.
#' It also logs the data selection operation for audit purposes.
#'
#' @param con The database connection object, created using DBI. This object should represent a valid connection to a
#'   PostgreSQL database.
#' @param schema The schema of the table where the data will be selected from. This is a required parameter if `table`
#'   is provided with a schema (e.g., `public.my_table`).
#' @param table The name of the table from which data is selected. The table name should be specified as `schema.table`
#'   or just `table` if the schema is provided separately.
#' @param columns A character vector of column names to select. If not specified, all columns (`*`) are selected by
#'   default.
#'                Example: `columns = c("column1", "column2")`. Default is `*`.
#' @param where Optional SQL `WHERE` clause (without the word WHERE). This is a string that specifies the condition for
#'   filtering the rows to be selected.
#'              It should not include the word `WHERE`. Example: `where = "age > 30"`.
#' @param limit Optional number of rows to limit the result. If not provided, no limit is applied. Example: `limit = 10`
#'   will return at most 10 rows.
#'
#' @return A data frame containing the selected rows from the specified table. If the query fails, an empty data frame
#'   is returned,
#'         and an error message is logged.
#'
#' @details
#' - This function builds a SQL `SELECT` query by combining the specified columns, table, optional `WHERE` clause, and
#'   row limit.
#' - The function logs the successful execution of the query along with the number of rows retrieved in the
#'   `raw.metadata_data_selection_log` table.
#' - In case of an error, the failure is logged, including the SQL query and the error message.
#' - SQL parameters (such as in the `WHERE` clause) should be sanitized and handled appropriately to avoid SQL injection
#'   risks.
#'
#' @examples
#' \dontrun{
#' # Example usage:
#' connection <- DBI::dbConnect(RPostgres::Postgres(), dbname = "my_database")
#' # Select all data from the 'public.users' table
#' result <- postgres_select(connection, "public", "users")
#' # Select specific columns with a WHERE clause
#' result <- postgres_select(connection, "public", "users", columns = c("id", "name"), where = "age > 30", limit = 10)
#' }
#'
#' @export
postgres_select <- function(con, schema, table, columns = "*", where = NULL, limit = NULL) {
  # Determine full schema.table name for logging
  original_input <- if (!is.null(schema)) paste0(schema, ".", table) else table

  # Extract schema and table if combined in `table`
  if (grepl("\\.", table)) {
    parts <- strsplit(table, "\\.")[[1]]
    if (length(parts) == 2) {
      schema <- parts[1]
      table <- parts[2]
    } else {
      stop("Invalid table format. Use 'schema.table' or specify schema separately.")
    }
  } else if (is.null(schema)) {
    stop("Schema must be provided either via `schema` argument or in `table` as 'schema.table'.")
  }

  # Prepare query
  cols <- if (length(columns) == 1 && columns == "*") "*" else paste(columns, collapse = ", ")
  query <- "SELECT %s FROM %s.%s"
  query <- sprintf(query, cols, schema, table)

  if (!is.null(where)) {
    query <- paste(query, "WHERE", where)
  }
  if (!is.null(limit)) {
    query <- paste(query, "LIMIT", limit)
  }

  # Ausführung + Logging
  result <- tryCatch({
    df <- DBI::dbGetQuery(con, query)
    postgres_log_data_selection(con, original_input, success = TRUE)
    df
  }, error = function(e) {
    postgres_log_data_selection(con, original_input, success = FALSE, error_message = e$message)
    message("Error in postgres_select: ", e$message)
    return(NULL)
  })

  return(result)
}

#' postgres_log_data_selection
#'
#' Logs access to a PostgreSQL table in `raw.metadata_data_selection_log` for audit and tracking purposes.
#'
#' @param con Database connection object, created using DBI. This object should represent a valid connection to a
#'   PostgreSQL database.
#' @param original_input Full schema.table name as a string. This is the table name and schema where the data was
#'   selected from.
#' @param success Logical value indicating whether the data access was successful. Default is `TRUE`.
#' @param error_message Optional error message, which will be logged if `success` is `FALSE`. If the operation was
#'   successful, this can be omitted (default is `NA_character_`).
#'
#' @details
#' - This function logs the access of a table in the `raw.metadata_data_selection_log` table. It captures the time of
#'   access, the user who executed the query, the working directory, the success status, and any error messages if
#'   applicable.
#' - The `raw.metadata_data_selection_log` table is automatically created if it does not already exist.
#' - This function is useful for tracking data access and operations performed on tables for auditing and
#'   troubleshooting purposes.
#' - The `error_message` is only recorded when `success` is `FALSE`, and is left empty (NA) if the operation was
#'   successful.
#'
#' @examples
#' \dontrun{
#' # Example usage:
#' connection <- DBI::dbConnect(RPostgres::Postgres(), dbname = "my_database")
#' # Log successful data selection from the "public.users" table
#' postgres_log_data_selection(connection, "public.users", success = TRUE)
#' # Log a failed data selection with an error message
#' postgres_log_data_selection(connection, "public.users", success = FALSE,
#'                             error_message = "Query failed due to timeout.")
#' }
#'
#' @export
postgres_log_data_selection <- function(con, original_input, success = TRUE, error_message = NA_character_) {

  # Infos sammeln
  username <- Sys.info()[["user"]]
  working_dir <- getwd()
  timestamp <- Sys.time()

  # Log-Tabelle anlegen, falls sie nicht existiert
  logging_table_exists <- DBI::dbExistsTable(con, DBI::Id(schema = "raw", table = "metadata_data_selection_log"))

  if (!logging_table_exists) {
    DBI::dbExecute(con, "
      CREATE TABLE raw.metadata_data_selection_log (
        id SERIAL PRIMARY KEY,
        schema_table TEXT,
        timestamp TIMESTAMP,
        working_directory TEXT,
        username TEXT,
        success BOOLEAN,
        error_message TEXT
      );
    ")
  }

  # Logging durchführen
  DBI::dbExecute(con, glue::glue_sql("
    INSERT INTO raw.metadata_data_selection_log
    (schema_table, timestamp, working_directory, username, success, error_message)
    VALUES ({original_input}, {timestamp}, {working_dir}, {username}, {success}, {error_message})
  ", .con = con))
}

#' Collect Data and Log the Table Names
#'
#' Executes a `dbplyr` query and logs the names of all involved database tables.
#'
#' @param tbl Ein `dbplyr`-Lazy Query-Objekt, dessen Ergebnis abgefragt wird.
#' @param con Die Datenbankverbindung für das Logging. Standardmäßig wird `con` aus der globalen Umgebung gezogen.
#'
#' @return Das Ergebnis von `dplyr::collect(tbl)`, typischerweise ein Data Frame.
#'
#' @details
#' Die Funktion ermittelt Tabellen-Namen aus `tbl$lazy_query` über eine rekursive Suche.
#' Diese Namen werden in eine Protokolltabelle geschrieben.
#' Bei Fehlern wird dies ebenfalls protokolliert und der Fehler erneut geworfen.
#'
#' @examples
#' \dontrun{
#' tbl <- dplyr::tbl(con, "some_table")
#' df <- collect_and_log(tbl)
#' }
#'
#' @export
collect_and_log <- function(tbl, con = get("con", envir = globalenv())) {
  tryCatch({
    # Run the query
    result <- dplyr::collect(tbl)

    table_names <- suppressWarnings(extract_all_table_names(tbl$lazy_query))

    # Log each table
    for (tbl_name in unique(table_names)) {
      Billomatics::postgres_log_data_selection(
        con = con,
        original_input = tbl_name,
        success = TRUE
      )
    }

    return(result)

  }, error = function(e) {
    # Attempt to extract table names from lazy_query$table_names if it exists
    table_names <- suppressWarnings(extract_all_table_names(tbl$lazy_query))

    for (tbl_name in unique(table_names)) {
      Billomatics::postgres_log_data_selection(
        con = con,
        original_input = tbl_name,
        success = FALSE,
        error_message = conditionMessage(e)
      )
    }

    stop(e)
  })
}

################################################################################-
# ----- Internal Functions -----

#' Extract All Table Names from a Lazy Query Object
#'
#' Rekursiv alle Tabellen-Namen aus einem `lazy_query`-Objekt extrahieren.
#'
#' @param x Das `lazy_query`-Objekt eines `tbl`.
#' @return Ein Character-Vektor mit eindeutigen Tabellennamen.
#'
#' @keywords internal
extract_all_table_names <- function(x) {
  result <- recursive_search(x)

  if (length(result) == 0) {
    return(as.character(x$x))
  } else {
    # Each element is a join's table_names: `name` holds the tables, a subquery's name is "".
    table_names <- unlist(lapply(result, function(join_tables) as.character(join_tables$name)), use.names = FALSE)
    return(setdiff(table_names, ""))
  }
}
