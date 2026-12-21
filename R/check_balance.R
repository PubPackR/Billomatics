
#' set_label_invoice
#'
#' @param invoices_checked_df The df with the checked invoices, this means that all invoices for a contract
#' have are in sum equal to the contracts total net
#' @param invoice_draft_df The df which should be processed to add the label check or remove the label check
#' @return The function returns the invoice_draft_df with the mutated label: a checked invoice has "/ checked" once,
#'   also when its label is empty, and an unchecked invoice has none. Running it again changes no label.
#'
#' @export
set_label_invoice <- function(invoices_checked_df,
                              invoice_draft_df) {

  invoice_draft_df %>%
    mutate(
      is_checked = id %in% invoices_checked_df$id,
      has_check = !is.na(label) & str_detect(label, "/ checked"),
      label = case_when(
        # already marked: keep, so the label does not flip on the next run
        is_checked & has_check ~ label,
        is_checked ~ trimws(paste(coalesce(label, ""), "/ checked")),
        # the space paste() put before the mark goes with it
        TRUE ~ stringr::str_remove_all(label, "\\s*/ checked")
      )
    ) %>%
    select(-has_check)

}


#' put_invoice_value
#'
#' This function puts a value in a selected field via Billomat API for each invoice in a df
#'
#' @param billomat_api_key The Billomat API key
#' @param invoice_draft_df The df containing the invoices
#' @param field The field (e.g., "label", "intro", etc.) that should be put to Billomat
#'
#' @export
put_invoice_value <- function(billomat_api_key, invoice_draft_df, field) {

  billomat_id <- "k16917022"

  header <- c("X-BillomatApiKey" = billomat_api_key,
              "Content-Type" = "application/json")

  entity_id <- invoice_draft_df$id

  field_text <- invoice_draft_df[[field]]

  for (i in seq_len(nrow(invoice_draft_df))) {

    api_endpoint <- paste0("https://", billomat_id, ".billomat.net/api/invoices/", entity_id[i])

    body_values <- list()
    body_values[["invoices"]][[field]] <- field_text[i]

    response <- httr::PUT(
      url = api_endpoint,
      httr::add_headers(header),
      body = jsonlite::toJSON(body_values),
      httr::accept("application/json")
    )

    content <- httr::content(response)

    print(paste("Der Statuscode:", response[["status_code"]]))

    if (response[["status_code"]] != 200) {
      print(content[["errors"]])
    }
  }
}
