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
#' @param columns_to_decrypt The columns that need to be decrpyted. NULL decrypts every column.
#' @param key The key.
#' @return The specified columns of the database table gets decrypted
#' @export
custom_decrypt_db <- function(df, columns_to_decrypt, key = NULL) {
  df_decrypted <- df
  columns_to_decrypt <- columns_to_decrypt %||% names(df)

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
#' @param con An active database connection (e.g., created with `DBI::dbConnect()`), or a pool such as the one
#'   `postgres_connect()` returns.
#' @param schema The schema name in the database (e.g., "raw").
#' @param table The table name (e.g., "my_table" or "raw.my_table").
#' @param data A `data.frame` containing the data to be inserted or updated.
#' @param match_cols Character vector of column names used as conflict keys.
#' @param delete_missing Logical. If `TRUE`, rows that are no longer present in the data frame
#'        will be deleted (based on the conflict keys).
#' @param returning_cols Optional character vector of columns to return after the UPSERT.
#' @param allow_manual_id Logical. If `TRUE`, the ID column can be manually provided in `data` and will be used
#'        for insert/update operations. If `FALSE` (default), the ID column is excluded from updates.
#' @param max_delete_share `NULL` (default, no limit) or one number from 0 to 1: with `delete_missing = TRUE`, the
#'   largest share of the table's rows that one call may delete. Above it the function stops with an error and
#'   writes nothing.
#'
#' @return A `data.frame` with the `returning_cols` of the rows this call inserted or updated (if `returning_cols`
#'   is set; rows left alone by `DO NOTHING` are not in it), otherwise `invisible(NULL)`.
#'
#' @details
#' - If `match_cols` is not specified, the function looks for a typical ID column (e.g., "id").
#' - Columns in `data` that do not exist in the target table are ignored with a warning.
#' - Only columns other than `created_at`, `updated_at`, and `match_cols` are updated.
#' - By default, the "id" column is excluded from updates. Set `allow_manual_id = TRUE` to include it.
#' - With `match_cols = "id"` and `allow_manual_id = FALSE` the ids are not written, so every row is inserted as a
#'   new one. Combined with `delete_missing = TRUE` the function stops before any write.
#' - A row with NA in a `match_cols` column (in a list column: a NULL or empty element) never matches a stored row:
#'   it is inserted as a new row, with a warning. With `delete_missing = TRUE` the function stops before any write.
#' - A temporary table is created and used to perform the UPSERT. POSIXct columns are sent with microsecond
#'   precision, list columns for array columns as quoted array literals (NA elements become NULL), and column names
#'   are quoted.
#' - If `delete_missing = TRUE`, all entries not found in the current data based on `match_cols` will be deleted.
#' - With `max_delete_share`, the function counts the table's rows and the rows the DELETE would remove before its
#'   INSERT, so the INSERT's own rows do not count. Above the share it stops before the INSERT and the DELETE run.
#'   A delete of exactly the share goes ahead, and an empty table is not checked. `max_delete_share` without
#'   `delete_missing = TRUE` stops before any write.
#' - The temporary tables, the INSERT and the DELETE run on one connection in one transaction: if one of them fails,
#'   nothing is written and no temporary table is left. On an RPostgres connection with a transaction already open
#'   (e.g. inside `pool::poolWithTransaction()`), the upsert uses a savepoint instead: an error takes back only the
#'   upsert, and its rows are committed with the caller's transaction.
#'
#' @examples
#' \dontrun{
#'   # Standard upsert on a natural key, with auto-generated IDs
#'   postgres_upsert_data(
#'     con = my_connection,
#'     schema = "raw",
#'     table = "my_table",
#'     data = my_dataframe,
#'     match_cols = c("external_id"),
#'     delete_missing = TRUE,
#'     returning_cols = c("id", "external_id", "updated_at")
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
                                 allow_manual_id = FALSE,
                                 max_delete_share = NULL) {

  # Überprüfen, ob das Argument 'data' ein DataFrame ist
  if (!is.data.frame(data)) {
    stop("Das Argument 'data' muss ein Data Frame sein.")
  }

  # The delete limit is NULL (off) or one share from 0 to 1, and only means something with delete_missing
  if (!is.null(max_delete_share)) {
    if (!is.numeric(max_delete_share) || length(max_delete_share) != 1 || is.na(max_delete_share) ||
          max_delete_share < 0 || max_delete_share > 1) {
      stop("max_delete_share must be NULL or one number from 0 to 1.")
    }
    if (!isTRUE(delete_missing)) {
      stop("max_delete_share only applies with delete_missing = TRUE.")
    }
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

  # "id" as a key without allow_manual_id: the id is not written, so ON CONFLICT (id) never fires and
  # every row is inserted as a new one. delete_missing would then compare the table with ids that were
  # never written and delete the rows it has just inserted, so that combination stops before any write
  id_not_written <- "id" %in% match_cols && !allow_manual_id
  if (id_not_written && delete_missing) {
    stop("match_cols contains \"id\", but allow_manual_id is FALSE, so the ids are not written and every row is ",
         "inserted as a new one. delete_missing = TRUE would then delete these rows again. Set allow_manual_id = TRUE ",
         "or match on a natural key.")
  }
  if (id_not_written) {
    message("match_cols contains \"id\", but allow_manual_id is FALSE: every row is inserted as a new row.")
  }

  # A key with NA never matches a stored row, so its row is inserted again on every run. With
  # delete_missing the same call would delete it again, with every other row whose key is NA
  key_cols <- intersect(if (id_not_written) setdiff(match_cols, "id") else match_cols, colnames(data))
  # A list column (an array key) is NULL in the database where its element is NULL or empty, which
  # is also where pg_array_literal() gives NA; complete.cases() cannot take a list column at all
  key_is_na <- function(values) {
    if (is.list(values)) vapply(values, function(x) is.null(x) || length(x) == 0, logical(1)) else is.na(values)
  }
  na_key_rows <- sum(Reduce(`|`, lapply(data[key_cols], key_is_na), rep(FALSE, nrow(data))))
  if (na_key_rows > 0) {
    na_key_message <- paste0(na_key_rows, " row(s) have NA in the match_cols (", paste(key_cols, collapse = ", "), ")")
    if (delete_missing) {
      stop(na_key_message, ": with delete_missing = TRUE they would be inserted and deleted again. ",
           "Fill or drop these rows first.")
    }
    warning(na_key_message, ": they never match a stored row and are inserted as new rows.", call. = FALSE)
  }

  # Spaltentypen der Zieltabelle abfragen für Array-Casts
  type_query <- glue::glue("
    SELECT column_name, data_type, udt_name
    FROM information_schema.columns
    WHERE table_schema = {DBI::dbQuoteString(con, schema)} AND table_name = {DBI::dbQuoteString(con, table)}
  ")
  col_types <- DBI::dbGetQuery(con, type_query)
  array_cols <- col_types$column_name[col_types$data_type == "ARRAY"]

  # List-Spalten in PostgreSQL Array-Format konvertieren
  data_for_write <- data
  list_cols <- sapply(data_for_write, is.list)
  if (any(list_cols)) {
    for (col_name in names(list_cols)[list_cols]) {
      # An array column gets quoted elements, so a comma stays inside its element and NA becomes NULL.
      # Any other target column keeps the unquoted form it got before
      to_literal <- if (col_name %in% array_cols) pg_array_literal else function(x) {
        if (is.null(x) || length(x) == 0) NA_character_ else paste0("{", paste(x, collapse = ","), "}")
      }
      data_for_write[[col_name]] <- vapply(data_for_write[[col_name]], to_literal, character(1), USE.NAMES = FALSE)
    }
  }

  # Timestamps go to the temporary table as UTC text with microseconds and are cast back below. Written as
  # POSIXct, a sub-second value arrives truncated (.238 as .237999) and no longer matches its stored key
  timestamp_cols <- names(data_for_write)[vapply(data_for_write, inherits, logical(1), "POSIXct")]
  for (col_name in timestamp_cols) {
    data_for_write[[col_name]] <- pg_timestamp_text(data_for_write[[col_name]])
  }

  # Column names are quoted throughout, so mixed-case and reserved names work
  quote_col <- function(col) as.character(DBI::dbQuoteIdentifier(con, col))
  cast_col <- function(col, prefix = "") {
    quoted <- paste0(prefix, quote_col(col))
    if (col %in% timestamp_cols) {
      paste0(quoted, "::timestamptz")
    } else if (col %in% array_cols) {
      # Array-Typ: z.B. _int8 -> bigint[], _int4 -> integer[], _text -> text[]
      paste0(quoted, "::", sub("^_", "", col_types$udt_name[col_types$column_name == col][1]), "[]")
    } else {
      quoted
    }
  }

  # SELECT-Spalten mit Casts für Array- und Zeitstempel-Typen erstellen
  select_cols <- vapply(colnames_data, cast_col, character(1), USE.NAMES = FALSE)

  # Update-Klausel erstellen
  update_clause <- if (length(update_cols) > 0) {
    paste0(quote_col(update_cols), " = EXCLUDED.", quote_col(update_cols), collapse = ",\n  ")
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

  # The rows this call inserted or updated, if they are to be returned (DO NOTHING rows are not)
  returning_clause <- if (!is.null(returning_cols)) {
    paste("RETURNING", paste(quote_col(returning_cols), collapse = ", "))
  } else {
    ""
  }

  # Everything is quoted before the transaction: con may be a pool, and quoting through it inside the
  # transaction would take a second connection from it
  insert_cols <- paste(quote_col(colnames_data), collapse = ", ")
  conflict_cols <- paste(quote_col(match_cols), collapse = ", ")
  # Bedingung für den JOIN bauen (timestamps cast back, as in the INSERT)
  join_condition <- paste(
    paste0("t.", quote_col(match_cols), " = ", vapply(match_cols, cast_col, character(1), prefix = "temp.")),
    collapse = " AND "
  )
  # A key column of the delete keys: in a LEFT JOIN on them it is NULL exactly where a stored row has no match,
  # since with delete_missing no key is NA (checked above)
  match_marker <- paste0("temp.", quote_col(match_cols[1]))

  # The temporary tables, the INSERT and the DELETE run on one connection in one transaction: a
  # failing DELETE takes the INSERT back with it, and the rollback removes the temporary tables too
  write <- function(conn) {
    # The keys to keep go to a temporary table first, so max_delete_share is checked before any write
    if (delete_missing) {
      delete_table <- paste0("temp_delete_", format(Sys.time(), "%Y%m%d%H%M%S"), "_",
                             round(as.numeric(Sys.time()) * 1000) %% 1000, "_",
                             sample.int(999999, 1))
      delete_data <- unique(data_for_write[match_cols])
      DBI::dbWriteTable(conn, delete_table, delete_data, temporary = TRUE, overwrite = TRUE)
    }

    # The table's rows and the rows the DELETE would remove, in one scan before the INSERT. The keys are unique,
    # so a stored row matches at most one of them. Above the share the function stops before it writes anything
    if (!is.null(max_delete_share)) {
      counts <- DBI::dbGetQuery(conn, glue::glue("
        SELECT count(*)::float8 AS n_rows, (count(*) - count({match_marker}))::float8 AS n_delete
        FROM {full_table} AS t
        LEFT JOIN {`delete_table`} AS temp ON {join_condition};
      "))
      if (counts$n_rows > 0 && counts$n_delete / counts$n_rows > max_delete_share) {
        stop(sprintf(
          "delete_missing would delete %s of %s rows (%.1f %%) of %s.%s, more than max_delete_share = %s. %s",
          format(counts$n_delete, scientific = FALSE), format(counts$n_rows, scientific = FALSE),
          100 * counts$n_delete / counts$n_rows, schema, table, format(max_delete_share), "Nothing was written."
        ), call. = FALSE)
      }
    }

    # Temporäre Tabelle erstellen, um die Daten zu übertragen
    temp_table <- paste0("temp_upsert_", format(Sys.time(), "%Y%m%d%H%M%S"), "_",
                         round(as.numeric(Sys.time()) * 1000) %% 1000, "_",
                         sample.int(999999, 1))
    DBI::dbWriteTable(conn, temp_table, data_for_write, temporary = TRUE, overwrite = TRUE)

    # Die endgültige SQL-Abfrage zusammenstellen
    query <- glue::glue("
      INSERT INTO {full_table} ({insert_cols})
      SELECT {paste(select_cols, collapse = ', ')}
      FROM {DBI::dbQuoteIdentifier(conn, temp_table)}
      ON CONFLICT ({conflict_cols})
      {conflict_action}
      {returning_clause};
    ")

    # Ausführen der Abfrage
    returned_rows <- tryCatch({
      if (is.null(returning_cols)) DBI::dbExecute(conn, query) else DBI::dbGetQuery(conn, query)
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
    DBI::dbRemoveTable(conn, temp_table)

    # Optional: Löschen von nicht mehr vorhandenen Einträgen
    if (delete_missing) {
      delete_query <- glue::glue("
        DELETE FROM {full_table} AS t
        WHERE NOT EXISTS (
          SELECT 1
          FROM {`delete_table`} AS temp
          WHERE {join_condition}
        );
      ")

      DBI::dbExecute(conn, delete_query)
      DBI::dbRemoveTable(conn, delete_table)
    }

    returned_rows
  }
  returned_rows <- run_in_transaction(con, write)

  # The rows of this call, from the INSERT's RETURNING
  if (!is.null(returning_cols)) {
    return(returned_rows)
  }

  # Das Ergebnis (die zurückgegebenen Spalten) zurückgeben
  return(invisible(NULL))
}

#' Run several writes in one transaction (internal)
#'
#' A pool lends one connection for the whole transaction. An RPostgres connection with a transaction
#' already open gets a savepoint instead: RPostgres refuses a nested BEGIN, the caller's transaction
#' stays the one that commits, and an error takes back only this write. Any other connection gets a
#' transaction of its own. Esc takes the writes back too, and goes on as an interrupt.
#'
#' @param con A pool or a DBI connection.
#' @param write A function of one connection that does all the writes on it.
#' @return What `write` returns.
#' @noRd
run_in_transaction <- function(con, write) {
  # ---- start ---- #
  if (inherits(con, "PqConnection") && RPostgres::postgresIsTransacting(con)) {
    savepoint <- "billomatics_write"
    DBI::dbBegin(con, name = savepoint)
    released <- FALSE
    on.exit(if (!released) DBI::dbRollback(con, name = savepoint), add = TRUE)
    result <- write(con)
    DBI::dbCommit(con, name = savepoint)
    released <- TRUE
    return(result)
  }
  # A list, so that a NULL from `write` is not taken for an Esc: DBI and pool then roll back too, but go on with NULL
  result <- if (inherits(con, "Pool")) {
    pool::poolWithTransaction(con, function(con) list(write(con)))
  } else {
    DBI::dbWithTransaction(con, list(write(con)))
  }
  if (is.null(result)) rlang::interrupt()
  result[[1]]
}

#' Format one element of a list column as a PostgreSQL array literal
#'
#' Every element is quoted, with `"` and `\` escaped, so a comma stays inside its element; NA becomes NULL.
#' Numbers are written without scientific notation, so 1e5 arrives as 100000.
#'
#' @param x One element of a list column: a vector, NULL or empty.
#' @return One string such as `{"a,b","c",NULL}`, or NA for NULL and empty vectors.
#' @noRd
pg_array_literal <- function(x) {
  # ---- start ---- #
  if (is.null(x) || length(x) == 0) {
    return(NA_character_)
  }
  elements <- vapply(seq_along(x), function(i) {
    value <- x[i]
    if (is.na(value)) {
      return("NULL")
    }
    text <- if (inherits(value, "integer64")) {
      as.character(value)
    } else if (is.numeric(value)) {
      format(value, scientific = FALSE, trim = TRUE, digits = 15)
    } else {
      as.character(value)
    }
    paste0("\"", gsub("([\"\\\\])", "\\\\\\1", text), "\"")
  }, character(1))
  paste0("{", paste(elements, collapse = ","), "}")
}

#' Format POSIXct values as UTC text with microseconds
#'
#' Rounds to the nearest microsecond; format() with %OS6 would truncate, and .238 is stored as .2379999.
#'
#' @param x A POSIXct vector.
#' @return A character vector such as "2024-01-01 10:00:00.238000+00", NA where x is NA.
#' @noRd
pg_timestamp_text <- function(x) {
  # ---- start ---- #
  seconds <- as.numeric(x)
  whole <- floor(seconds)
  micro <- round((seconds - whole) * 1e6)
  # .9999996 rounds up to the next second
  whole <- whole + (micro == 1e6)
  micro[micro == 1e6] <- 0
  text <- paste0(
    format(as.POSIXct(whole, origin = "1970-01-01", tz = "UTC"), "%Y-%m-%d %H:%M:%S", tz = "UTC"),
    sprintf(".%06d", as.integer(micro)),
    "+00"
  )
  text[is.na(seconds)] <- NA_character_
  text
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
  # key and value go in as quoted literals: an apostrophe stays text and NA becomes NULL
  if (is_new) {
    check_query <- glue::glue_sql("
      SELECT COUNT(*) FROM raw.metadata_jobs_and_datafiles WHERE key = {key};
    ", .con = con)
    count_result <- DBI::dbGetQuery(con, check_query)

    if (count_result$count > 0) {
      stop(sprintf("Error: Metadata with key '%s' already exists and is not allowed to be updated.
                   If you want to only update the values, use is_new == FALSE as Parameter.", key))
    }
  }

  # Perform the insert or update operation
  query <- glue::glue_sql("
    INSERT INTO raw.metadata_jobs_and_datafiles (key, value)
    VALUES ({key}, {value})
    ON CONFLICT (key)
    DO UPDATE SET value = EXCLUDED.value, updated_at = NOW();
  ", .con = con)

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
#' @return A data frame containing the selected rows from the specified table. The function stops when the query fails;
#'   the message names the table and holds the database's own error.
#'
#' @details
#' - This function builds a SQL `SELECT` query by combining the specified columns, table, optional `WHERE` clause, and
#'   row limit.
#' - The function logs the successful read of the table in `raw.metadata_data_selection_log`.
#' - When the query fails, the table and the error message are logged with `success = FALSE` before the function stops.
#' - When the logging itself fails, the function warns and still returns the rows, or raises the query's own error.
#'   After a good read inside a transaction the caller opened on an RPostgres connection it stops instead: the failed
#'   line aborts that transaction, and its COMMIT would drop the caller's writes without an error.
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

  # Logging has its own tryCatch: a failed log line neither loses the rows nor hides the query's error
  log_read <- function(success, error_message = NA_character_) {
    tryCatch(
      postgres_log_data_selection(con, original_input, success = success, error_message = error_message),
      error = function(e) {
        text <- paste0("postgres_select could not log the read of ", original_input, ": ", conditionMessage(e))
        # The failed line aborted the caller's transaction: its COMMIT would drop the writes without an error
        if (success && in_open_transaction(con)) stop(text, call. = FALSE)
        warning(text, call. = FALSE)
      }
    )
  }

  result <- tryCatch(DBI::dbGetQuery(con, query), error = function(e) {
    log_read(success = FALSE, error_message = conditionMessage(e))
    stop("postgres_select could not read ", original_input, ": ", conditionMessage(e), call. = FALSE)
  })
  log_read(success = TRUE)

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
#' The function takes the table names from the whole query tree in `tbl$lazy_query`: the table of a plain
#' query, both sides of a join or union, and the tables inside subqueries. It writes one log row per table.
#' When the query fails, the tables are logged with `success = FALSE` and the error is raised again.
#' When the logging itself fails, the function warns and still returns the result, or raises the query's own error.
#' After a good read inside a transaction the caller opened on an RPostgres connection it stops instead: the failed
#' line aborts that transaction, and its COMMIT would drop the caller's writes without an error.
#'
#' @examples
#' \dontrun{
#' tbl <- dplyr::tbl(con, "some_table")
#' df <- collect_and_log(tbl)
#' }
#'
#' @export
collect_and_log <- function(tbl, con = get("con", envir = globalenv())) {
  # The tables are named before the query runs; a query whose tables cannot be named is still collected
  table_names <- tryCatch(extract_all_table_names(tbl$lazy_query), error = function(e) character())

  # Logging has its own tryCatch: a failed log line neither loses a collected result nor hides a query error
  log_tables <- function(success, error_message = NA_character_) {
    tryCatch({
      for (tbl_name in unique(table_names)) {
        Billomatics::postgres_log_data_selection(
          con = con,
          original_input = tbl_name,
          success = success,
          error_message = error_message
        )
      }
    }, error = function(e) {
      text <- paste0("collect_and_log could not log the tables it read: ", conditionMessage(e))
      # The failed line aborted the caller's transaction: its COMMIT would drop the writes without an error
      if (success && in_open_transaction(con)) stop(text, call. = FALSE)
      warning(text, call. = FALSE)
    })
  }

  result <- tryCatch(dplyr::collect(tbl), error = function(e) {
    log_tables(success = FALSE, error_message = conditionMessage(e))
    stop(e)
  })
  log_tables(success = TRUE)
  result
}

################################################################################-
# ----- Internal Functions -----

#' Tell whether the caller has a transaction open (internal)
#'
#' Sees the transactions of `DBI::dbBegin()`, `DBI::dbWithTransaction()` and `pool::poolWithTransaction()` on an
#' RPostgres connection, not a BEGIN sent with `DBI::dbExecute()`. A pool itself never has one open.
#'
#' @param con A pool or a DBI connection.
#' @return TRUE or FALSE; FALSE too when `con` is closed or does not exist.
#' @noRd
in_open_transaction <- function(con) {
  # ---- start ---- #
  # A caller's `con` that failed to evaluate before is evaluated again here, and R warns about that
  tryCatch(
    suppressWarnings(inherits(con, "PqConnection") && RPostgres::postgresIsTransacting(con)),
    error = function(e) FALSE # nolint: silent_error_handler_linter.
  )
}

#' Extract All Table Names from a Lazy Query Object
#'
#' Walks the whole query tree and returns the table of every base query in it: of a plain table, of each side of
#' a join or union, and of the tables inside a subquery.
#'
#' @param x Das `lazy_query`-Objekt eines `tbl`.
#' @return Ein Character-Vektor mit eindeutigen Tabellennamen, in the order they appear in the query.
#'
#' @keywords internal
extract_all_table_names <- function(x) {
  # ---- start ---- #
  if (inherits(x, "lazy_base_remote_query")) {
    return(as.character(unclass(x$x)))
  }
  # A tbl_lazy() without a database keeps its table name in `name`
  if (inherits(x, "lazy_base_local_query")) {
    return(if (is.null(x$name)) character() else as.character(unclass(x$name)))
  }
  # A union keeps its other side as a whole tbl
  if (inherits(x, "tbl_lazy")) {
    return(extract_all_table_names(x$lazy_query))
  }
  # Data frames are walked too: a join keeps its tables in the list column joins$table.
  # unclass(), as unname() would call dbplyr's dimnames() method
  if (!is.list(x)) {
    return(character())
  }
  unique(unlist(lapply(unclass(x), extract_all_table_names), use.names = FALSE))
}
