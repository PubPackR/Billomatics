test_that("get_confirmations_2_bill leaves out a confirmation with a CPC item", {
  confirmations <- tibble::tibble(
    id = c("11", "12"),
    confirmation_number = c("AB-1", "AB-2"),
    date = lubridate::today(),
    status = "COMPLETED"
  )
  # Item ids differ from confirmation ids, as in Billomat
  items <- tibble::tibble(
    id = c("901", "902"),
    confirmation_id = c("11", "12"),
    article_id = c("1248678", "1"),
    description = c("CPC Kampagne", "Banner"),
    total_net = c(0, 500)
  )

  result <- get_confirmations_2_bill(
    df_reale_starts = tibble::tibble(confirmation_number = character(), Laufzeit_Start = as.Date(character())),
    df_confirmations = confirmations,
    df_invoices = tibble::tibble(confirmation_id = character(), status = character()),
    df_confirmation_items = items,
    df_confirmation_number_bill_date = tibble::tibble(confirmation_number = character(),
                                                      Anzahl_Rechnungen = numeric()),
    billomatDB = NULL,
    encryption_key_db = "enc",
    create_delayed_7_days = TRUE
  )

  expect_equal(result$id, "12")
})
