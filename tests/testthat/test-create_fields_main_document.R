
testthat::test_that("create_header_billing_info_text", {

  #### read the test data----
  df_positions_test<- readRDS(testthat::test_path("df_positions_test.RDS"))
  df_information_bill_test <- readRDS(testthat::test_path("consolidateInfo_intro_out.RDS"))
  #### read the expected resulting data
  df_create_header_billing_info_out <- readRDS(testthat::test_path("create_header_billing_info_text_intro_out.RDS"))
  #### run the test ----
  fun_out <- create_header_billing_info_text(df_positions = df_positions_test,
                                             df_information_bill = df_information_bill_test)

  testthat::expect_equal(fun_out,df_create_header_billing_info_out)


})




testthat::test_that("get_deviating_invoice_recipient",{
  # These fixtures were never committed (.gitignore has *.rds, which also matches .RDS).
  fixtures <- c("df_info_invoice_recipient_test.RDS", "df_info_deviating_recipient_out.RDS")
  testthat::skip_if_not(all(file.exists(testthat::test_path(fixtures))), "fixtures missing from the repository")
  df_info_test <-  readRDS(testthat::test_path("df_info_invoice_recipient_test.RDS"))
  df_info_rec_out <- readRDS(testthat::test_path("df_info_deviating_recipient_out.RDS"))


  ### run the test ----
  fun_out <-get_deviating_invoice_recipient(Information_bill_df = df_info_test)
  testthat::expect_equal(fun_out,df_info_rec_out)


})


testthat::test_that("create_invoice_recipient",{
  # These fixtures were never committed (.gitignore has *.rds, which also matches .RDS).
  fixtures <- c("df_doc_invoice_recipient_test.RDS", "df_info_invoice_recipient_test.RDS", "create_invoice_recipient_out.RDS")
  testthat::skip_if_not(all(file.exists(testthat::test_path(fixtures))), "fixtures missing from the repository")
  df_doc_test<- readRDS(testthat::test_path("df_doc_invoice_recipient_test.RDS"))
  df_info_test <-  readRDS(testthat::test_path("df_info_invoice_recipient_test.RDS"))

  df_fun_out <-  readRDS(testthat::test_path("create_invoice_recipient_out.RDS"))



  ### run the test ----
  fun_out <-create_invoice_recipient(df_positions = df_doc_test,
                                     Information_bill_df = df_info_test)

  testthat::expect_equal(fun_out,df_fun_out)


})

testthat::test_that("the Debitor and recipient fallbacks join on a character document_id", {
  # A batch in which no document has the key: both helpers take their fallback
  info <- tibble::tibble(document_id = "1", key = "Kostenstelle", value = "100")
  positions <- tibble::tibble(document_id = "1")

  debitor <- get_alternative_debitor(info)
  recipient <- get_deviating_invoice_recipient(info)

  testthat::expect_type(debitor$document_id, "character")
  testthat::expect_type(recipient$document_id, "character")
  testthat::expect_no_error(dplyr::left_join(positions, debitor, by = "document_id"))
  testthat::expect_no_error(dplyr::left_join(positions, recipient, by = "document_id"))
})
