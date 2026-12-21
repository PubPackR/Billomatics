#' Classify First Order (New vs. Recurring Business)
#'
#' This function adds a column `is_first_order` to the provided dataframe.
#' It classifies contracts as first order (TRUE) or follow-up order (FALSE)
#' based on the gap between the previous contract's service end date and the current order date.
#'
#' A contract is classified as first order (TRUE) if:
#' \enumerate{
#'   \item The client has no previous contracts within the dataset.
#'   \item The gap between the previous contract's \code{service_end} and the
#'         current \code{order_date} is greater than 24 months (indicating no revenue
#'         in the preceding 24 months).
#' }
#' Otherwise, it is classified as follow-up order (FALSE).
#'
#' A contract is one confirmation. When its rows have different \code{service_end} dates (one row per
#' position or month), the latest one counts. Contracts of a client ordered on the same day are taken in the
#' order of their \code{confirmation_number}. The result therefore does not depend on the order of the rows.
#'
#' @param df A dataframe containing contract data. Must include the columns:
#'   \code{client_id}, \code{confirmation_number}, \code{order_date},
#'   \code{service_start}, and \code{service_end}.
#'
#' @return The original dataframe with an additional column \code{is_first_order}.
#' @export
#' @importFrom dplyr distinct arrange group_by mutate lag if_else case_when ungroup select left_join %>%
classify_first_order <- function(df) {

  # 1. Validate required columns
  required_cols <- c("client_id", "confirmation_number", "order_date", "service_start", "service_end")
  if (!all(required_cols %in% names(df))) {
    missing <- setdiff(required_cols, names(df))
    stop(paste("Missing required columns in dataframe:", paste(missing, collapse = ", ")))
  }

  # 2. One row per contract, the one with its latest service_end (NA only when all are NA).
  #    A confirmation has a row per position and month, and its positions can end on different
  #    dates: distinct() alone kept whichever row came first, so the result depended on row order
  contracts <- df %>%
    dplyr::arrange(confirmation_number, dplyr::desc(service_end), order_date, client_id) %>%
    dplyr::distinct(confirmation_number, .keep_all = TRUE) %>%
    # confirmation_number decides between contracts ordered on the same day
    dplyr::arrange(dplyr::desc(is.na(order_date)), client_id, order_date, confirmation_number)

  # 3. Classify based on revenue gaps (service_end -> next order_date)
  contracts_classified <- contracts %>%
    dplyr::group_by(client_id) %>%
    dplyr::mutate(
      # Get the service_end date of the immediately preceding contract
      previous_service_end = dplyr::lag(service_end),

      # Calculate months from previous contract's END to this contract's ORDER
      # Using 30.44 days as the average month length
      months_since_last_revenue = dplyr::if_else(
        is.na(previous_service_end) | is.na(order_date),
        NA_real_,
        as.numeric(difftime(order_date, previous_service_end, units = "days")) / 30.44
      ),

      # Apply classification logic:
      # - No previous contract (NA) -> Erstauftrag
      # - Gap > 24 months -> Erstauftrag
      # - Gap <= 24 months -> Folgeauftrag
      is_first_order = dplyr::case_when(
        is.na(order_date) ~ NA,
        is.na(previous_service_end) ~ TRUE,
        is.na(months_since_last_revenue) ~ NA,
        months_since_last_revenue > 24 ~ TRUE,
        TRUE ~ FALSE
      )
    ) %>%
    dplyr::ungroup() %>%
    dplyr::select(confirmation_number, is_first_order)

  # 4. Join the classification back to the original data
  df %>%
    dplyr::left_join(contracts_classified, by = "confirmation_number")
}
