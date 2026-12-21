test_that("apply_mapping_vectorized keeps the first match when a name equals its category", {
  mapping <- tibble::tibble(
    pattern = c("Employer Branding", "Branding"),
    product_shortname = c("Employer Branding", "Branding Berufe")
  )

  result <- apply_mapping_vectorized(
    c("Employer Branding", "Branding Videos", "Sonstiges", NA),
    mapping,
    "product_shortname"
  )

  expect_equal(result, c("Employer Branding", "Branding Berufe", "Sonstiges", NA))
})
