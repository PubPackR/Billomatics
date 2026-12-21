test_that("crm_id() prints IDs in full, never in scientific notation", {
  # paste0(44000000) gives "4.4e+07", and the CRM answers that URL with a 404
  expect_equal(crm_id(44000000), "44000000")
  expect_equal(crm_id(c(123456, 44000000)), c("123456", "44000000"))
  expect_equal(crm_id(44000000L), "44000000")
  expect_equal(crm_id(bit64::as.integer64("44000000")), "44000000")
  expect_equal(crm_id("44000000"), "44000000")
})

test_that("build_crm_delete_url() builds a URL a double ID with trailing zeros can reach", {
  expect_equal(
    build_crm_delete_url("people", 44000000, "tags", 1200000),
    "https://api.centralstationcrm.net/api/people/44000000/tags/1200000"
  )
})
