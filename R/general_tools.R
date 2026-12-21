# -------------------------- Start script --------------------------------

#' generate_password
#'
#' This function creates a random password of a specified length using lowercase
#' letters, uppercase letters, numbers, and special characters, ensuring at
#' least one character from each set. The characters come from a cryptographic
#' random source (`openssl::rand_bytes()`), so `set.seed()` does not make them reproducible.

#' @param length the length of the password you want to generate, at least 4
#' @return a password including lower and upper case letters, numbers and special characters

#' @export
generate_password <- function(length = 10) {
  if (length(length) != 1 || is.na(length) || length < 4) {
    stop("generate_password needs a length of at least 4: one character of each of the four sets.")
  }

  # Define the character sets
  character_sets <- list(
    lowercase = setdiff(letters, c("i", "j", "o")),
    uppercase = setdiff(LETTERS, c("I", "J", "O")),
    numbers = as.character(1:9),
    special_characters = c("!", "@", "#", "$", "%", "&", "*", "(", ")", "-", "_", "=", "+", "|", "<", ">", "?", "/")
  )
  all_characters <- unlist(character_sets, use.names = FALSE)

  # One character of each set, the rest from all of them
  password <- c(
    vapply(character_sets, function(set) set[secure_random_index(length(set), 1)], character(1)),
    all_characters[secure_random_index(length(all_characters), length - length(character_sets))]
  )

  # Shuffle (Fisher-Yates), so the four guaranteed characters are not always in front
  for (i in rev(seq_along(password))[-length(password)]) {
    j <- secure_random_index(i, 1)
    password[c(i, j)] <- password[c(j, i)]
  }

  # Return the password as a single string
  return(paste(password, collapse = ""))
}

#' Uniform random indices from a cryptographic source (internal)
#'
#' @param n Size of the range 1..n, at most `.Machine$integer.max`.
#' @param size Number of indices.
#' @return An integer vector of `size` indices in 1..n.
#' @noRd
secure_random_index <- function(n, size) {
  # ---- start ---- #
  # As many bytes per draw as n needs: one up to 256, two up to 65536, and so on.
  # With one byte for every n, a range above 256 had nothing to draw from
  n_bytes <- 1
  while (256^n_bytes < n) n_bytes <- n_bytes + 1
  draw_range <- 256^n_bytes
  # Draws at or above the last multiple of n are dropped, so every index is equally likely
  limit <- draw_range - draw_range %% n
  indices <- integer()
  while (length(indices) < size) {
    bytes <- matrix(as.integer(openssl::rand_bytes(n_bytes * 2 * size)), nrow = n_bytes)
    draws <- colSums(bytes * 256^(seq_len(n_bytes) - 1))
    indices <- c(indices, as.integer(draws[draws < limit] %% n) + 1L)
  }
  indices[seq_len(size)]
}

#' save_downloadable_excel
#'
#' @description
#' `r lifecycle::badge("deprecated")`
#'
#' This function is deprecated. Please use [save_downloadable_excel_2()] instead.
#'
#' This function generates a random password, creates a downloadable Excel file
#' with the provided filename, and saves it in the specified directory. It also
#' manages password encryption and updates the password log.
#'
#' @param data A data frame to be saved
#' @param billomat_key The encryption key for password storage
#' @param file_name the name of the Excel file to be generated
#' @param dashboard_nr_string the dashboard number to be included in the file path
#' @param shiny_download_files Path to the download files directory
#' @return no return values
#'
#' @export
save_downloadable_excel <- function(data, billomat_key, file_name, dashboard_nr_string = "02",
                                    shiny_download_files = "../../base-data/shiny_download_files") {

  .Deprecated("save_downloadable_excel_2", package = "Billomatics",
              msg = "save_downloadable_excel() is deprecated. Please use save_downloadable_excel_2() instead.")
  billomatics_require("xlsx", "save_downloadable_excel(); save_downloadable_excel_2() works without it")

  # Generate a random password for Excel file encryption
  pwd_excel <- generate_password(12)

  # Create the Excel file with KPI data and password protection
  data %>%
    xlsx::write.xlsx(paste0(shiny_download_files, "/shiny_", dashboard_nr_string, "/", file_name), password = pwd_excel)

  # Load and update the password log, encrypting it for security
  readRDS(paste0(shiny_download_files, "/encryption_download_files.RDS")) %>%
    safer::decrypt_object(billomat_key) %>%
    bind_rows(data.frame(file = paste0("shiny_", dashboard_nr_string, "/", file_name), password = pwd_excel,
                         ts = Sys.time())) %>%
    arrange(ts) %>%
    group_by(file) %>%
    summarise_all(last) %>%
    safer::encrypt_object(billomat_key) %>%
    saveRDS(paste0(shiny_download_files, "/encryption_download_files.RDS"))
}

#' Replace Internal IDs with External IDs
#'
#' This function takes a table containing internal IDs and replaces them (or
#' adds a new column with) corresponding external IDs by joining with a
#' separate ID mapping table.
#'
#' @param internal_table A data frame that contains the internal IDs you want to replace.
#' @param internal_id_column A string. The name of the column in `internal_table`
#'   that holds the internal IDs. This column will be used as the join key.
#' @param id_mapping_table A data frame that serves as the mapping between
#'   internal and external IDs. It must contain a column named `id` (for internal IDs)
#'   and a column specified by `external_id_column`.
#' @param external_id_column A string. The name of the column in `id_mapping_table`
#'   that holds the external IDs.
#' @param new_column_name A string. The desired name for the column containing
#'   the external IDs in the output table. Defaults to `internal_id_column`,
#'   which means the original internal ID column will be overwritten.
#'
#' @return A data frame similar to `internal_table`, but with the specified
#'   internal ID column replaced by or augmented with the corresponding external IDs.
#'   If an internal ID does not have a match in the mapping table, the external ID
#'   will be `NA`.
#'
#' @importFrom dplyr select mutate left_join rename sym
#' @importFrom stats setNames
#' @importFrom rlang `:=`
#' @export
#'
#' @examples
#' \dontrun{
#'   internal_data <- data.frame(
#'     user_id = c(1, 2, 3, 4),
#'     value = c("A", "B", "C", "D")
#'   )
#'
#'   id_map <- data.frame(
#'     id = c(1, 2, 3, 5),
#'     external_user_id = c("ext_A", "ext_B", "ext_C", "ext_E")
#'   )
#'
#'   # Overwrite the 'user_id' column with external IDs
#'   result_overwrite <- replace_internal_ids_with_external(
#'     internal_table = internal_data,
#'     internal_id_column = "user_id",
#'     id_mapping_table = id_map,
#'     external_id_column = "external_user_id"
#'   )
#'   print(result_overwrite)
#'
#'   # Create a new column named 'new_external_id'
#'   result_new_column <- replace_internal_ids_with_external(
#'     internal_table = internal_data,
#'     internal_id_column = "user_id",
#'     id_mapping_table = id_map,
#'     external_id_column = "external_user_id",
#'     new_column_name = "new_external_id"
#'   )
#'   print(result_new_column)
#' }
replace_internal_ids_with_external <- function(internal_table, internal_id_column, id_mapping_table,
                                               external_id_column, new_column_name = internal_id_column) {

  # The mapping's external ids get a name of their own, so a column of internal_table with the same
  # name (internal_id_column itself included) does not clash with them in the join
  external_id <- "..billomatics_external_id"
  id_mapping_prepared <- id_mapping_table %>%
    dplyr::select(id, !!external_id := !!dplyr::sym(external_id_column))

  join_by_args <- stats::setNames("id", internal_id_column)

  joined_table <- internal_table %>%
    dplyr::left_join(id_mapping_prepared, by = join_by_args)

  if (new_column_name == internal_id_column) {
    final_table <- joined_table %>%
      dplyr::mutate(
        !!dplyr::sym(internal_id_column) := .data[[external_id]]
      ) %>%
      dplyr::select(-dplyr::all_of(external_id))
  } else {
    final_table <- joined_table %>%
      dplyr::mutate(!!dplyr::sym(new_column_name) := .data[[external_id]]) %>%
      dplyr::select(-dplyr::all_of(c(internal_id_column, external_id)))
  }

  return(final_table)
}

#' Replace External IDs with Internal IDs
#'
#' This function takes a table containing external IDs and replaces them (or
#' adds a new column with) corresponding internal IDs by joining with a
#' separate ID mapping table.
#'
#' @param external_table A data frame that contains the external IDs you want to replace.
#' @param external_id_column A string. The name of the column in `external_table`
#'   that holds the external IDs. This column will be used as the join key.
#' @param id_mapping_table A data frame that serves as the mapping between
#'   internal and external IDs. It must contain a column named `id` (for internal IDs)
#'   and a column specified by `external_id_column_mapping`.
#' @param external_id_column_mapping A string. The name of the column in `id_mapping_table`
#'   that holds the external IDs. This column will be used as the join key from the mapping table.
#' @param new_column_name A string. The desired name for the column containing
#'   the internal IDs in the output table. Defaults to `external_id_column`,
#'   which means the original external ID column will be overwritten.
#'
#' @return A data frame similar to `external_table`, but with the specified
#'   external ID column replaced by or augmented with the corresponding internal IDs.
#'   If an external ID does not have a match in the mapping table, the internal ID
#'   will be `NA`.
#'
#' @importFrom dplyr select mutate left_join sym
#' @importFrom stats setNames
#' @importFrom rlang `:=`
#' @export
#'
#' @examples
#' \dontrun{
#'   external_data_with_external_ids <- data.frame(
#'     item_id = c("ext_A", "ext_B", "ext_Z", "ext_D"),
#'     quantity = c(10, 20, 15, 30)
#'   )
#'
#'   id_map <- data.frame(
#'     id = c(1, 2, 3, 5),
#'     external_user_id = c("ext_A", "ext_B", "ext_C", "ext_E")
#'   )
#'
#'   # Overwrite the 'item_id' column with internal IDs
#'   result_overwrite_internal <- replace_external_ids_with_internal(
#'     external_table = external_data_with_external_ids,
#'     external_id_column = "item_id",
#'     id_mapping_table = id_map,
#'     external_id_column_mapping = "external_user_id"
#'   )
#'   print(result_overwrite_internal)
#'
#'   # Create a new column named 'internal_item_id'
#'   result_new_column_internal <- replace_external_ids_with_internal(
#'     external_table = external_data_with_external_ids,
#'     external_id_column = "item_id",
#'     id_mapping_table = id_map,
#'     external_id_column_mapping = "external_user_id",
#'     new_column_name = "internal_item_id"
#'   )
#'   print(result_new_column_internal)
#' }
replace_external_ids_with_internal <- function(external_table, external_id_column, id_mapping_table,
                                               external_id_column_mapping, new_column_name = external_id_column) {

  # The mapping's id gets a name of its own, so an `id` column of external_table does not clash with it
  internal_id <- "..billomatics_internal_id"
  id_mapping_prepared <- id_mapping_table %>%
    dplyr::select(!!internal_id := id, !!dplyr::sym(external_id_column_mapping))

  # Join by column with same name in both
  join_by_args <- stats::setNames(external_id_column_mapping, external_id_column)

  joined_table <- external_table %>%
    dplyr::left_join(id_mapping_prepared, by = join_by_args)

  if (new_column_name == external_id_column) {
    final_table <- joined_table %>%
      dplyr::mutate(
        !!dplyr::sym(external_id_column) := .data[[internal_id]]
      ) %>%
      dplyr::select(-dplyr::all_of(internal_id))
  } else {
    final_table <- joined_table %>%
      dplyr::mutate(!!dplyr::sym(new_column_name) := .data[[internal_id]]) %>%
      dplyr::select(-dplyr::all_of(c(external_id_column, internal_id)))
  }

  return(final_table)
}

#' save_downloadable_excel_2
#'
#' This function creates a password-protected Excel file (msoc encryption) from a
#' data frame or openxlsx2 workbook and saves it to the shiny_download_files directory.
#' Additionally, it creates a YAML metadata file containing the original title and description.
#'
#' @param data A data frame or openxlsx2 wbWorkbook object to be saved
#' @param billomat_key The password for the Excel file encryption
#' @param title The title for the export (used for filename and YAML metadata)
#' @param description A description of the data (saved in YAML metadata)
#' @param shiny_download_files Path to the download files directory (default: "../../base-data/shiny_download_files")
#' @param download_encrypted Logical indicating if download is encrypted (default: TRUE, saved in YAML metadata)
#' @param shiny_repos Character vector of shiny repository names (saved as comma-separated string in YAML metadata)
#' @param shiny_users Character vector of shiny login names (saved as comma-separated
#'   string in YAML metadata). Restricts the download to those users within the
#'   repos named in \code{shiny_repos}. Leave at \code{NULL} to make the file
#'   visible to every user of those repos (previous behaviour). Login names must
#'   match the \code{user} column in shiny_users.sqlite exactly.
#'
#' @return Invisibly returns the file path of the created Excel file
#'
#' @importFrom yaml write_yaml
#' @export
save_downloadable_excel_2 <- function(data,
                                      billomat_key,
                                      title,
                                      description,
                                      shiny_download_files = "../../base-data/shiny_download_files",
                                      download_encrypted = TRUE,
                                      shiny_repos = NULL,
                                      shiny_users = NULL) {

  # Create filename from title (convert umlauts, remove spaces and special characters)

  file_name_base <- title %>%
    stringr::str_replace_all("\u00e4|\u00c4", "ae") %>%
    stringr::str_replace_all("\u00f6|\u00d6", "oe") %>%
    stringr::str_replace_all("\u00fc|\u00dc", "ue") %>%
    stringr::str_replace_all("\u00df", "ss") %>%
    stringr::str_replace_all("\\s+", "_") %>%
    stringr::str_replace_all("[^a-zA-Z0-9_-]", "") %>%
    tolower()

  # Define file paths
  xlsx_path <- file.path(shiny_download_files, paste0(file_name_base, ".xlsx"))
  yaml_path <- file.path(shiny_download_files, paste0(file_name_base, ".yaml"))

  # Create or use existing workbook
  if (inherits(data, "wbWorkbook")) {
    # data is already an openxlsx2 workbook
    wb <- data
  } else if (is.data.frame(data)) {
    # data is a data.frame, create workbook
    wb <- openxlsx2::wb_workbook() %>%
      openxlsx2::wb_add_worksheet(sheet = "Data") %>%
      openxlsx2::wb_add_data(sheet = "Data", x = data)
  } else {
    stop("data must be either a data.frame or an openxlsx2 wbWorkbook object")
  }

  # Save the Excel file to a temp file and encrypt it into the download folder,
  # so an unencrypted copy never reaches the folder, even when the encryption fails
  if (!requireNamespace("msoc", quietly = TRUE)) {
    stop("Package 'msoc' is required for Excel encryption but is not installed. Install with: install.packages('msoc')")
  }
  plain_path <- tempfile(fileext = ".xlsx")
  on.exit(unlink(plain_path), add = TRUE)
  openxlsx2::wb_save(wb, file = plain_path)
  msoc::encrypt(plain_path, xlsx_path, pass = billomat_key)

  # Create and save YAML metadata
  metadata <- list(
    title = title,
    description = description,
    created_at = as.character(Sys.time()),
    file_name = paste0(file_name_base, ".xlsx"),
    download_encrypted = download_encrypted,
    shiny_repos = if (!is.null(shiny_repos) && length(shiny_repos) > 0) paste(shiny_repos, collapse = ",") else "",
    shiny_users = if (!is.null(shiny_users) && length(shiny_users) > 0) paste(shiny_users, collapse = ",") else ""
  )

  yaml::write_yaml(metadata, yaml_path)

  message("Password-protected Excel file saved: ", xlsx_path)
  message("YAML metadata saved: ", yaml_path)

  invisible(xlsx_path)
}
