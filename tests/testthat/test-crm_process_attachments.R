test_that("get_expanded_AB_AN_from_CRM() takes the start and end dates from its latest_rev_per_mensem argument", {
  confirmations_billomat <- data.frame(confirmation_number = "AB2024001", offer_id = 1, status = "PAID")
  offers_billomat <- data.frame(
    id = 1, offer_number = "AN2024001", date = as.Date("2024-01-10"),
    updated = "2024-01-11", status = "ACCEPTED"
  )
  attachments <- data.frame(
    attachment_attachable_id = 501L,
    attachment_filename = "AB2024001_Auftrag.pdf",
    attachment_created_at = "2024-01-12"
  )
  simplified_protocols <- data.frame(person_ids = 7001L, protocol_email_person_ids = NA_integer_, id = "501")
  companies <- data.frame(crm_company_id = 9001L, person_id = 7001L)
  latest_rev_per_mensem <- data.frame(
    confirmation_number = "AB2024001",
    StartDate = as.Date("2024-02-01"),
    EndDate = as.Date("2024-04-30"),
    Auftragsdatum = as.Date("2024-01-12")
  )

  result <- get_expanded_AB_AN_from_CRM(
    confirmations_billomat, offers_billomat, attachments, simplified_protocols, companies,
    latest_rev_per_mensem
  )

  expect_equal(nrow(result), 1L)
  expect_equal(result$confirmation_number, "AB2024001")
  expect_equal(result$offer_number, "AN2024001")
  expect_equal(result$StartDate, as.Date("2024-02-01"))
  expect_equal(result$crm_company_id, 9001L)
})
