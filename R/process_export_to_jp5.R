
#' aggregation for excel files for export to jp5
#'
#' The function compiles excel files in a given directory and returns a large excelfile
#' @param tmp_folder the location where the temporary files are stored
#' @param output_folder the location where the final combined file is stored
#'
#' @return this fcuntion returns nothing, but has side effects.
#'
#' @export
aggregate_export_jp5 <- function(tmp_folder = "../../base-data/PMI/export/tmp/",
                                 output_folder = "../../base-data/PMI/export/") {


  # iterate over all names and cbind them. A file whose name has no "_2<date>" part has no prefix and stays out.
  # The prefix comes from the file name: cut from the whole path at its first "/tmp/", it took in the
  # directories of a folder path that holds "/tmp/" twice, as under Linux's /tmp
  files <- list.files(tmp_folder, full.names = TRUE) %>%
    file.info() %>%
    dplyr::mutate(name = rownames(.),
                  filename = stringr::str_extract(basename(name), "^.*(?=_2)")) %>%
    dplyr::filter(!is.na(filename)) %>%
    dplyr::distinct(filename, .keep_all = TRUE)

  # I want to get all unique names and then get the start
  aggregate_files <- function(tmp_folder, name_starts_with = "") {
    Billomatics::read_most_recent_data(location = tmp_folder, filetype = "xlsx",
                                       name_starts_with = name_starts_with) %>%
      dplyr::mutate(dplyr::across(starts_with("Kopftext"), as.character),
                    dplyr::across(dplyr::starts_with("Positionstext"), as.character),
                    dplyr::across(dplyr::starts_with("Sachkonto_GL_account"), as.character),
                    dplyr::across(dplyr::starts_with("Kundenauftrag_sales_order"), as.character),
                    dplyr::across(dplyr::starts_with("Kostenstelle_customer_cost_center"), as.character),
                    dplyr::across(dplyr::starts_with("PSPElement_Kunde"), as.character),
                    dplyr::across(dplyr::starts_with("Steuerklassi_fikation_Kunde_tax_classification_customer"),
                                  as.character),
                    dplyr::across(dplyr::contains("Vertrag"), as.character),
                    dplyr::across(everything(), as.character),

                    Referenz = as.character(Referenz),
                    Belegnummer_documentno = as.character(Belegnummer_documentno))
  }

  if (nrow(files) == 0) {
    print("no files to export to jp5")
    return(NULL)
  }

  files_combined <- purrr::map(seq_len(nrow(files)),
                               ~ aggregate_files(tmp_folder, name_starts_with = files$filename[.])) %>%
    purrr::list_rbind() %>%
    group_by(Belegnummer_documentno, Position, Auftragsart_order_type) %>%
    mutate(Nummer = row_number(),
           Belegnummer_documentno = case_when(Nummer > 1 ~ paste0(Belegnummer_documentno, "_", Nummer),
                                              TRUE ~ Belegnummer_documentno)) %>%
    select(-Nummer)

  ## clean up the temporary folder after combining: only the xlsx files of the prefixes just read.
  ## The newest file of a prefix was read, its older files are superseded by it; any other file stays
  all_files <- list.files(tmp_folder, full.names = TRUE)
  combined_or_superseded <- grepl("\\.xlsx$", all_files) &
    vapply(basename(all_files), function(file_name) any(startsWith(file_name, files$filename)), logical(1))
  unlink(all_files[combined_or_superseded])

  return(files_combined)
}
