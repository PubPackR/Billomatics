test_that("set_label_invoice marks checked drafts once, unmarks the others and is stable on a second run", {
  drafts <- tibble::tibble(
    id = 1:5,
    label = c("A / checked", "B", "C / checked", NA, NA)
  )
  checked <- tibble::tibble(id = c(1L, 2L, 5L))

  first_run <- set_label_invoice(invoices_checked_df = checked, invoice_draft_df = drafts)
  second_run <- set_label_invoice(invoices_checked_df = checked, invoice_draft_df = first_run)

  expect_equal(first_run$label, c("A / checked", "B / checked", "C", NA, "/ checked"))
  expect_equal(first_run$is_checked, c(TRUE, TRUE, FALSE, FALSE, TRUE))
  expect_equal(second_run$label, first_run$label)
  expect_named(first_run, c("id", "label", "is_checked"))
})
