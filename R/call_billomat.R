

#' billomat_wait
#'
#' Pauses between two attempts of a Billomat request. A function of its own so tests can
#' replace it.
#' @param seconds how long to wait
#' @return NULL, invisibly
#' @keywords internal
billomat_wait <- function(seconds) {
  # ---- start ---- #
  Sys.sleep(seconds)
  invisible(NULL)
}

#' billomat_get_xml
#'
#' GETs a Billomat API url and parses the body as XML. A transport error, a response with an
#' HTTP error or a body that is not XML (error page, rate limit, empty body) is requested
#' again after a pause; after a 429 the pause lasts until `x-rate-limit-reset`. Only when every attempt fails does it
#' stop, with the HTTP status and the start of
#' the body, never the url (it carries the API key).
#' @param call the full request url
#' @param wait_seconds pauses before the second, third, ... attempt; its length plus one is
#'   the number of attempts
#' @param max_reset_wait upper bound in seconds for waiting on `x-rate-limit-reset` after a 429
#' @return a list with `response` (the httr response) and `body` (the parsed XML document)
#' @keywords internal
billomat_get_xml <- function(call, wait_seconds = c(5, 30, 120), max_reset_wait = 900) {
  # ---- start ---- #
  max_tries <- length(wait_seconds) + 1
  for (attempt in seq_len(max_tries)) {
    # A transport error (timeout, reset connection) counts as a failed attempt too
    response <- tryCatch(httr::GET(call), error = function(e) e)

    if (inherits(response, "error")) {
      problem <- paste0("request error: ",
                        gsub("api_key=[^&[:space:]]*", "api_key=***", conditionMessage(response)))
      wait <- wait_seconds[attempt]
    } else {
      status <- httr::status_code(response)
      body <- if (status < 400) {
        # A body that is not XML is retried below and reported with its first 200 bytes
        tryCatch(xml2::read_xml(response$content), error = function(e) NULL) # nolint: silent_error_handler_linter.
      } else {
        NULL
      }
      if (!is.null(body)) {
        return(list(response = response, body = body))
      }
      snippet <- tryCatch(rawToChar(utils::head(response$content, 200)),
                          error = function(e) "<not text>")
      problem <- paste0("HTTP ", status, ", body starts with: ", snippet)

      # Rate limit: wait until Billomat resets the quota (epoch seconds), capped
      wait <- wait_seconds[attempt]
      if (status == 429) {
        reset <- suppressWarnings(as.numeric(httr::headers(response)$`x-rate-limit-reset`))
        if (length(reset) == 1 && !is.na(reset)) {
          until_reset <- ceiling(reset - as.numeric(Sys.time())) + 1
          wait <- min(max(wait, until_reset), max_reset_wait)
        }
      }
    }

    if (attempt == max_tries) {
      stop("Billomat request failed after ", max_tries, " attempts: ", problem, call. = FALSE)
    }
    message("Billomat request failed (attempt ", attempt, " of ", max_tries, "), retrying in ",
            wait, "s: ", problem)
    billomat_wait(wait)
  }
}

#' curl_fetch_header
#'
#' this function carries out the call to get the header
#'
#' @param content the name of the tables you are interested in, this is one string
#' @param page which page to get
#' @param per_page how many entries per page to get
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @return the call returns a list with the header information

#' @export
curl_fetch_header <- function(content = c("articles",
                                          "clients",
                                          "offers",
                                          "invoices",
                                          "confirmations"),
                              page = 1,
                              per_page = 1,
                              billomatApiKey = billomatApiKey,
                              billomatID = billomatID) {
  call <- paste0("https://",
                 billomatID, ## this is the url of the site, but it contains all information necessary
                 ".billomat.net/api/",
                 content, # this s what i want
                 "?api_key=", # this is my key
                 billomatApiKey,
                 "&per_page=", # this is my limit per page
                 per_page,
                 "&page=",
                 page) # my page number
  # so for this to work, i have to cycle through all pages, as the number increases
  # i need to stop when reaching the last page -> how do I know how many pages there are?
  # GET with retry: an HTTP error or a body without XML is requested again (billomat_get_xml)
  fetched <- billomat_get_xml(call)
  response <- fetched$response
  # the response contains the header, the method and content as well as additional information
  remaining_limit <- as.numeric(httr::headers(response)$`x-rate-limit-remaining`)
  # this tells me how many more calls are possible -- not important at this point
  body <- fetched$body
  # this is the content of this call for the results of page 1
  num_results <- httr::headers(response)$`x-total-count`
  # this tells me how many results are on each page, i can keep calling pages forever,
  # but they will have 0 length, which means I should stop at this point
  cat(content, "header", "\n", "total rows:", num_results, "remaining_limit:", remaining_limit)
  return(list(headers = httr::headers(response)))
}

#' fetch_header_httr2
#'
#' this function carries out the call to get the header
#'
#' @param content the name of the tables you are interested in, this is one string
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @return the call returns a list with the header information

#' @export
fetch_header_httr2 <- function(content = c("articles",
                                           "clients",
                                           "offers",
                                           "invoices",
                                           "confirmations"),
                               billomatApiKey = billomatApiKey,
                               billomatID = billomatID) {

  req <- httr2::request(paste0("https://", billomatID, ".billomat.net/api/")) %>%
    httr2::req_headers(`X-BillomatApiKey` = billomatApiKey) %>%
    httr2::req_url_path_append(content) %>%
    httr2::req_url_query(page = 1, per_page = 1)
  response <- req %>% httr2::req_perform()

  # the response contains the header, the method and content as well as additional information
  remaining_limit <- as.numeric(httr2::resp_headers(response)$`x-rate-limit-remaining`)
  # this tells me how many more calls are possible -- not important at this point
  # this is the content of this call for the results of page 1
  num_results <- httr2::resp_headers(response)$`x-total-count`
  # this tells me how many results are on each page, i can keep calling pages forever,
  # but they will have 0 length, which means I should stop at this point
  cat(content, "header", "\n", "total rows:", num_results, "remaining_limit:", remaining_limit)
  return(list(headers = httr2::resp_headers(response)))
}

#' curl_fetch_billomat
#' this function carries out the call to get the header
#' @param content the name of the tables you are interested in, this is one string
#' @param page which page to get
#' @param per_page how many entries per page to get
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @return the call returns a list with the header information

#' @export
curl_fetch_billomat <- function(content = c("articles",
                                            "clients",
                                            "offers",
                                            "invoices",
                                            "confirmations"),
                                page = 1,
                                per_page = per_page,
                                billomatApiKey = billomatApiKey,
                                billomatID = billomatID) {
  call <- paste0("https://",
                 billomatID, ## this is the url of the site, but it contains all information necessary
                 ".billomat.net/api/",
                 content, # this s what i want
                 "?api_key=", # this is my key
                 billomatApiKey,
                 "&per_page=", # this is my limit per page
                 per_page,
                 "&page=",
                 page) # my page number
  # so for this to work, i have to cycle through all pages, as the number increases
  # i need to stop when reaching the last page -> how do I know how many pages there are?
  # GET with retry: an HTTP error or a body without XML is requested again (billomat_get_xml)
  fetched <- billomat_get_xml(call)
  response <- fetched$response
  # the response contains the header, the method and content as well as additional information
  remaining_limit <- as.numeric(httr::headers(response)$`x-rate-limit-remaining`)
  # this tells me how many more calls are possible -- not important at this point
  body <- fetched$body
  # this is the content of this call for the results of page 1
  num_results <-  xml2::xml_length(body)
  # this tells me how many results are on each page, i can keep calling pages forever,
  # but they will have 0 length, which means I should stop at this point
  cat("\n", content, "page:", page, "\n")
  return(list(body = body))
}

#' retrieveData
#' this function carries out the call to get all the content of the call
#' @param content the name of the tables you are interested in, this is one string
#' @param per_page how many entries per page to get
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @return the call returns a list with the header information
### ergänzen der fehlenden params
#' @export
retrieveData <- function(content,
                         per_page,
                         billomatApiKey = billomatApiKey,
                         billomatID = billomatID) {
  page_result1 <-
    curl_fetch_header(
      page = 1,
      content = content,
      per_page = per_page,
      billomatApiKey = billomatApiKey,
      billomatID = billomatID
    )
  how_many_entries <- page_result1$headers$`x-total-count` %>% as.numeric()
  max_pages <- ceiling(how_many_entries / per_page) # to know at what page to stop

  # this allows me to retrieve the data for all pages that are in .x
  all_pages <-
    purrr::map(.x = 1:max_pages,
               ~ curl_fetch_billomat(
                 page = .,
                 content = content,
                 per_page = per_page,
                 billomatApiKey = billomatApiKey,
                 billomatID = billomatID
               ))
}

#' retrieveData_withCheck
#' this function carries out the call to get all the content of the call with validation
#' @param content the name of the tables you are interested in, this is one string
#' @param per_page how many entries per page to get
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @param logger a log4r logger object for logging validation results
#' @return the call returns a list with all pages and logs whether the expected row count matches the actual count
#' @export
retrieveData_withCheck <- function(content, per_page, billomatApiKey = billomatApiKey, billomatID = billomatID,
                                   logger = NULL) {
  page_result1 <-
    curl_fetch_header(
      page = 1,
      content = content,
      per_page = per_page,
      billomatApiKey = billomatApiKey,
      billomatID = billomatID
    )
  expected_count <- page_result1$headers$`x-total-count` %>% as.numeric()
  max_pages <- ceiling(expected_count / per_page)

  all_pages <-
    purrr::map(.x = 1:max_pages,
               ~ curl_fetch_billomat(
                 page = .,
                 content = content,
                 per_page = per_page,
                 billomatApiKey = billomatApiKey,
                 billomatID = billomatID
               ))

  actual_count <- sum(purrr::map_int(all_pages, ~ xml2::xml_length(.x$body)))

  if (!is.null(logger)) {
    if (actual_count == expected_count) {
      log4r::info(logger, paste0(content, " is complete"))
    } else {
      log4r::warn(logger, paste0(content, " data incomplete. Expected: ", expected_count, ", Got: ", actual_count))
    }
  }

  return(all_pages)
}


#' fetch_all_entries
#' this function carries out the call to get all the content of the call
#' This is a new function using httr2
#' @param content the name of the tables you are interested in, this is one string
#' @param per_page how many entries per page to get
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @return the call returns a list for each page
### ergänzen der fehlenden params
#' @export
fetch_all_entries <- function(billomatID, content, billomatApiKey, per_page = 100) {

  # get the header to see the max pages

  req <- httr2::request(paste0("https://", billomatID, ".billomat.net/api/")) %>%
    httr2::req_headers(`X-BillomatApiKey` = billomatApiKey) %>%
    httr2::req_url_path_append(content)
  response <- req %>% httr2::req_perform()
  headers <- resp_headers(response)

  remaining_calls <- headers[["X-Rate-Limit-Remaining"]]

  # Display the remaining calls and rate limit
  cat("Remaining API calls:", remaining_calls, "\n")

  # get the total pages
  total_entries <- headers[["X-Total-Count"]] %>% as.numeric()
  max_page <- ceiling(total_entries / as.numeric(per_page))


  results <- list()   # To store all results
  page <- 1


  for (page in (1:max_page)) {
    print(paste0(page, " of ", max_page))
    req <- httr2::request(paste0("https://", billomatID, ".billomat.net/api/")) %>%
      httr2::req_headers(`X-BillomatApiKey` = billomatApiKey,
                         `Accept` = "xml") %>%
      httr2::req_url_path_append(content) %>%
      httr2::req_url_query(page = page, per_page = per_page) # Pagination params


    #  Perform the request and parse the response
    resp <- req %>%
      httr2::req_perform() %>%
      httr2::resp_body_xml()

    # Optionally inspect as a list
    list_resp <- xml2::as_list(resp)
    #
    results <- c(list_resp[[1]], results)
  }
  ## return the final list
  return(results)
}


#' extract_single_entry
#' this function extracts a single entry from an xml
#' @param entry_as_xml the name of the entry in an xml you are interested in
#' @return the call returns a dataframe which contains the id of the entry and all information in one long df
#' @export
extract_single_entry <- function(entry_as_xml) {
  entry_as_df <- unlist(entry_as_xml) %>% tibble::enframe()
  ids <- dplyr::filter(entry_as_df, name == "id") %>% dplyr::pull(value)
  entry_as_df$ids <- as.character(ifelse(is.null(ids), as.integer(runif(1, 0, 100000)), ids))
  entry_as_df$name <- as.character(entry_as_df$name)
  entry_as_df
}


#' extract_xml
#' this function extracts a all entries from an xml
#' @param data the name of the entry in an xml you are interested in
#' @param list_num the index ot the list which contains the data
#' @return the call returns a dataframe which contains the id of the entry and all information in one long df
#' @export
extract_xml <-
  function(data, list_num) {

    purrr::map_dfr(xml2::as_list(data[[list_num]]$body)[[1]], ~extract_single_entry(.))

  }

#' retrieve_and_store_db
#'
#' this function pulls a table from the Billomat API and stores it in the local Billomat db. The data is encrypted
#' entry wise with symmetric encryption; an existing table of the same name is replaced.
#' @param content the name of the table you are interested in, this is one string
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @param billomatDB the connection to the local billomat db
#' @param encryption_key_db the key the entries are encrypted with
#' @export
retrieve_and_store_db <- function(content,
                                  billomatApiKey = billomatApiKey,
                                  billomatID = billomatID,
                                  billomatDB = billomatDB,
                                  encryption_key_db = encryption_key_db) {
  # Checked before the API calls, so no data is fetched that cannot be stored.
  billomatics_require("shinymanager", "the encrypted local Billomat database")
  data <- retrieveData(content,
                       per_page = 250,
                       billomatApiKey = billomatApiKey,
                       billomatID = billomatID)
  # now I have the whole result from the get call in one big list of lists
  # i now need to turn this list into a tibble but keep the
  # first I extract the xml body as a list
  data_db <- purrr::map_df(seq_along(data), ~ extract_xml(data, list_num = .), progress = TRUE, .id = "page")
  data_db$downloaded <- as.character(lubridate::as_datetime((lubridate::now())))
  # create a function to save the respective content
  content <- stringr::str_replace_all(pattern = c("-" = "_",
                                                  "`" = ""), string = content)
  # delete the table if it exists
  if (DBI::dbExistsTable(billomatDB, name = content)) {
    DBI::dbRemoveTable(billomatDB, name = content)
  }

  # write the new tables
  shinymanager::write_db_encrypt(conn = billomatDB, name =  content, value =  data_db, passphrase = encryption_key_db)
}


#' download_all_tables
#' this function download pulls the selected tables from the Billomat API
#' @param content the name of the entry in an xml you are interested in
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @param billomatDB DBI connection to the local billomat SQLite db; the tables are written into it
#' @param encryption_key_db the key the entries are encrypted with
#' @return the call returns a dataframe which contains the id of the entry and all information in one long df
#' @export
download_all_tables <- function(content,
                                billomatApiKey = billomatApiKey,
                                billomatID = billomatID,
                                billomatDB = billomatDB,
                                encryption_key_db = encryption_key_db) {
  tables <-
    c(
      "invoices",
      "`invoice-items`",
      "confirmations",
      "`confirmation-items`",
      "clients",
      "offers",
      "`offer-items`",
      "articles",
      "`offer-tags`",
      "templates"
    )
  #per_page = 10
  # here I get the index of each table
  index_table <- which(tables %in% content)

  # billomatDB is the caller's connection, as every caller passes it: it stays open
  for (table in index_table) {
    retrieve_and_store_db(tables[table],
                          billomatApiKey = billomatApiKey,
                          billomatID = billomatID,
                          billomatDB = billomatDB,
                          encryption_key_db = encryption_key_db)
  }
}

#' create_contacts_tibble
#' Function takes the list wise returned values from the api call to get contacts and
#' turns them into a tibble
#' @param df_list a list where each entry is its own list.
#' @return the call returns a tibble
#' @export
create_contacts_tibble <- function(df_list) {
  purrr::map(seq_along(df_list), function(.) {

    contact_data <- df_list[[.]]  # Safely access contact data

    tibble(
      id = if (!is.null(contact_data[["id"]]) &&
                 length(contact_data[["id"]]) > 0)
        contact_data[["id"]][[1]]
      else
        NA,
      client_id = if (!is.null(contact_data[["client_id"]]) &&
                        length(contact_data[["client_id"]]) > 0)
        contact_data[["client_id"]][[1]]
      else
        NA,
      created = if (!is.null(contact_data[["created"]]) &&
                      length(contact_data[["created"]]) > 0)
        contact_data[["created"]][[1]]
      else
        NA,
      updated = if (!is.null(contact_data[["updated"]]) &&
                      length(contact_data[["updated"]]) > 0)
        contact_data[["updated"]][[1]]
      else
        NA,
      name = if (!is.null(contact_data[["name"]]) &&
                   length(contact_data[["name"]]) > 0)
        contact_data[["name"]][[1]]
      else
        NA,
      deviating_invoice_recipient = if (!is.null(contact_data[["label"]]) &&
                                          length(contact_data[["label"]]) > 0)
        contact_data[["label"]][[1]]
      else
        NA,
      street = if (!is.null(contact_data[["street"]]) &&
                     length(contact_data[["street"]]) > 0)
        contact_data[["street"]][[1]]
      else
        NA,
      city = if (!is.null(contact_data[["city"]]) &&
                   length(contact_data[["city"]]) > 0)
        contact_data[["city"]][[1]]
      else
        NA,
      zip = if (!is.null(contact_data[["zip"]]) &&
                  length(contact_data[["zip"]]) > 0)
        contact_data[["zip"]][[1]]
      else
        NA,
      country_code = if (!is.null(contact_data[["country_code"]]) &&
                           length(contact_data[["country_code"]]) > 0)
        contact_data[["country_code"]][[1]]
      else
        NA
    )
  }) %>% dplyr::bind_rows()
}

#' convert_list_to_tibble
#' General function to convert each contact into a tibble row
#' @param df_list a list where each entry is its own list.
#' @return the call returns a tibble
#' @export
convert_list_to_tibble <- function(df_list) {
  ## take the list and get each individual entry
  purrr::map(seq_along(df_list), function(.x) {
    ## only get the entry
    one_list_entry <- df_list[[.x]]  # Safely access data
    ## get all the names in this entry
    field_names <- names(one_list_entry)

    ## extract the data of fields
    extracted_data <- purrr::map(field_names, function(field) {
      # If field exists and has a value, return it; otherwise return NA
      if (!is.null(one_list_entry[[field]]) &&
            length(one_list_entry[[field]]) > 0) {
        return(one_list_entry[[field]][[1]])
      } else {
        return(NA)
      }
    })

    # Convert the named list to a tibble
    data_row <- rlang::set_names(extracted_data, field_names)

    # Return the row as a tibble, only keep one row per id
    dplyr::tibble(!!!data_row) %>%
      dplyr::distinct(id, .keep_all = TRUE)
  }) %>%

    dplyr::bind_rows()
}


#' create_new_database
#'
#' this function deletes the db if it exists and adds the new data as new table.
#'
#' @param billomatDB is an DBI object containing the path to the db
#' @param content is the name of the table
#' @param data_db the tibble containing the data
#' @param keys_db the encryption key for the database
#' @export
create_new_database <- function(billomatDB, content, data_db, keys_db) {
  # Checked before the table is dropped, so a missing package cannot leave the
  # database without the table.
  billomatics_require("shinymanager", "the encrypted local Billomat database")
  if (DBI::dbExistsTable(billomatDB, name = content)) {
    DBI::dbRemoveTable(billomatDB, name = content)
    print(paste("deleted old db:", content))
  }

  # write the new tables
  shinymanager::write_db_encrypt(
    conn = billomatDB,
    name =  content,
    value =  data_db,
    passphrase = keys_db
  )
  print(paste("added new db:", content))
}

#' stop_unless_billomat_created
#'
#' Stops when Billomat did not create the posted record. Billomat answers 201 for a created record; any other
#' status counts as a failed call. The message holds the status and Billomat's error text, never the API key.
#' @param response the httr response of the POST
#' @param action what was done, for the message, e.g. "posting invoice"
#' @return the response, invisibly, when its status is 201
#' @keywords internal
stop_unless_billomat_created <- function(response, action) {
  # ---- start ---- #
  if (response$status_code == 201) {
    return(invisible(response))
  }

  body <- httr::content(response, as = "text", encoding = "UTF-8")
  # An error page or an empty body is no JSON: the message then shows the start of the body.
  reason <- tryCatch(
    unlist(jsonlite::parse_json(body)[["errors"]]),
    error = function(e) NULL # nolint: silent_error_handler_linter.
  )
  if (length(reason) == 0) {
    reason <- if (length(body) == 1 && nzchar(body)) substr(body, 1, 200) else "empty body"
  }

  stop("Billomat answered HTTP ", response$status_code, " when ", action, ": ",
       paste(reason, collapse = "; "), call. = FALSE)
}

##### comments ------
#' get_comments
#'
#' this function pulls all the comments for a list of given ids and endpoint
#'
#' @param ids a vector of ids numbers
#' @param endpoint is the name of the endpoint
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @return a tibble with one row per comment; a document without comments adds no row. Stops when Billomat answers
#'   a call with a status other than 200.
#' @export
get_comments <- function(ids,
                         endpoint = "confirmation",
                         billomatApiKey = billomatApiKey,
                         billomatID = billomatID) {
  i <- 1
  comments <- dplyr::tibble()
  for (id in ids) {
    response <- httr::GET(
      paste0(
        "https://",
        billomatID,
        ".billomat.net/api/",
        endpoint, "-comments",
        ## ich gebe mit ? die Parameter mit und dann mit & wird der Api key übermittelt
        "?", endpoint, "_id=",
        id,
        "&api_key=",
        billomatApiKey
      )
    )
    # Stop on a failed call: its body is an error, not comments. The message leaves
    # out the URL, which holds the API key
    if (response$status_code != 200) {
      stop("Billomat answered HTTP ", response$status_code, " for the comments of ", endpoint, " ", id)
    }

    total <- length(ids)

    # get the body of the response which contains all the information and turn it to a list
    data_xml <- xml2::as_list(xml2::read_xml(response$content))

    print(paste0("Getting comment:", i, " of ", total))
    i <- i + 1

    # A document without comments has an empty root; it adds no rows
    if (length(data_xml[[1]]) == 0) {
      next
    }

    endpoint_comment <- paste0(endpoint, "-comments")
    # create a tibble from the list that contains the field names
    comment <- tibble::as_tibble(data_xml) %>%

      # I unnest so that it keeps the node name as id
      tidyr::unnest_longer(col = !!sym(endpoint_comment)) %>%
      # I unnest only the values of the confirmation-comments column
      tidyr::unnest(cols = !!sym(endpoint_comment)) %>%
      # only keep relevant information
      dplyr::filter(!!sym(
        paste0(endpoint_comment, "_id")
      ) %in% c("id", paste0(endpoint, "_id"), "created", "comment")) %>%

      # turn the table wider so each comment has the all information in one row
      tidyr::pivot_wider(names_from = !!sym(paste0(endpoint_comment, "_id")),
                         values_from = !!sym(endpoint_comment),
                         values_fn = list) %>%

      # because all cols are a list I have to unnest everything
      tidyr::unnest(cols = everything())

    # append the new comment to the existing comments
    comments <- dplyr::bind_rows(comments,
                                 comment)
  }
  # return all comments
  return(comments)
}

#### client properties ------


#' extract_single_entry_client_properties
#'
#' this function extracts the properties of a single entry
#'
#' @param entry_as_xml is the data of one entry as an xml

#' @export
extract_single_entry_client_properties <- function(entry_as_xml) {
  # this function takes a single entry and turns it into a dataframe, it is a helper function to create entries for page
  entry_as_df <- unlist(entry_as_xml) %>% tibble::enframe()
  ids <- dplyr::filter(entry_as_df, name == "client-property-value.client_id") %>% dplyr::pull(value)
  id_property <- dplyr::filter(entry_as_df, name == "client-property-value.client_property_id") %>% dplyr::pull(value)

  entry_as_df$ids <- as.character(ifelse(is.null(ids), as.integer(runif(1, 0, 100000)), ids))
  entry_as_df$id_property <- as.character(ifelse(is.null(id_property), as.integer(runif(1, 0, 100000)), id_property))
  entry_as_df$property_name <- dplyr::filter(entry_as_df, name == "client-property-value.name") %>% dplyr::pull(value)
  entry_as_df
}

#' create_entries_for_page
#'
#' this function uses
#'
#' @param entry_as_xml is the data of one entry as extract_single_entry_client_properties

#' @export
create_entries_for_page <- function(entry_as_xml) {
  # this function takes all entries on a page and creates one large table binding individual entries
  all_entries_this_page <-
    purrr::map_dfr(
      seq_along(entry_as_xml),
      ~ extract_single_entry_client_properties(entry_as_xml[.])
    )
  return(all_entries_this_page)
}

#' create_entries_for_all_pages
#'
#' this function uses the create_entries_for_page an purrrs over all pages
#'
#' @param data are all pages that are retrieved as xml

#' @export
create_entries_for_all_pages <- function(data) {

  purrr::map_dfr(seq_along(data), ~ create_entries_for_page(xml2::as_list(data[[.]]$body)[[1]]))
}


#' get_all_client_properties
#'
#' this function downloads all client properties and saves them in the billomat db
#'
#' @param content the name of the tables you are interested in, this is one string
#' @param billomatApiKey please provide your billomat Api key here
#' @param billomatID please provide your billomat ID here
#' @param billomatDB the connection to the local billomat db; the table is written into it and it stays open
#' @param encryption_key_db the key the entries are encrypted with
#' @export
get_all_client_properties <- function(content = "`client-property-values`",
                                      billomatApiKey = billomatApiKey,
                                      billomatID = billomatID,
                                      billomatDB = billomatDB,
                                      encryption_key_db) {
  # Checked before the API calls and before the table is dropped.
  billomatics_require("shinymanager", "the encrypted local Billomat database")

  data <- Billomatics::retrieveData(content = content,
                                    per_page = 250,
                                    billomatApiKey = billomatApiKey,
                                    billomatID = billomatID)
  data_db <- create_entries_for_all_pages(data)

  data_db$downloaded <- as.character(lubridate::as_datetime((lubridate::now())))
  # create a function to save the respective content
  content <- stringr::str_replace_all(pattern = c("-" = "_",
                                                  "`" = ""), string = content)

  # delete the table if it exists
  if (DBI::dbExistsTable(billomatDB, name = content)) {
    DBI::dbRemoveTable(billomatDB, name = content)
  }

  # write the new tables
  shinymanager::write_db_encrypt(conn = billomatDB, name =  content, value =  data_db, passphrase = encryption_key_db)
}

##### Post resource  ------
#' Post a resource to Billomat API
#'
#' This function posts a resource to the Billomat API with specified values.
#'
#' @param billomat_id The Billomat account ID.
#' @param billomat_api_key The Billomat API key.
#' @param resource The resource you want to post (e.g., "invoice", "client", etc.). Always resource in singular!
#' @param ... Additional values corresponding to the resource (see Billomat API documentation).
#' @return The httr response when Billomat created the record. Stops with Billomat's error text on any other status
#'   than 201.

#' @export
post_resource <- function(billomat_id, billomat_api_key, resource, ...) {
  #set the api endpoint
  api_endpoint <- paste0("https://", billomat_id, ".billomat.net/api/", resource, "s")

  # set header
  header <- c("X-BillomatApiKey" = billomat_api_key,
              "Content-Type" = "application/json")

  # set body
  body_values <- list()
  body_values[[resource]] <- list(...)

  # make the POST call
  response <- POST(
    url = api_endpoint,
    add_headers(header),
    body = toJSON(body_values),
    accept("application/json")
  )

  # print the status code of the request
  print(paste("Der Statuscode:", response[["status_code"]]))

  stop_unless_billomat_created(response, paste("posting", resource))

  return(response)

}

##### Write comments   ------
#' Posts comments to a resource via Billomat API
#'
#' This function posts comments to a selected resource via Billomat API with the desired comment.
#'
#' @param billomat_id The Billomat account ID.
#' @param billomat_api_key The Billomat API key.
#' @param comment The comment you want to post.
#' @param resource The resource you want to put (e.g., "invoice", "client", etc.). Always resource in singular!
#' @param entity_id The entity id of your object. Findable in the URL.
#' @return The httr response when Billomat created the comment. Stops with Billomat's error text on any other status
#'   than 201.

#' @export
post_comment <- function(billomat_id, billomat_api_key, comment, resource, entity_id) {

  # set the api endpoint for the desired resource
  api_endpoint <- paste0("https://", billomat_id, ".billomat.net/api/", gsub("_", "-", resource), "-comments")

  # set the header with format to json
  header <- c("X-BillomatApiKey" = billomat_api_key,
              "Content-Type" = "application/json")

  # set the body
  resource_comment <- paste0(gsub("_", "-", resource), "-comment")
  resource_id <- paste0(gsub("-", "_", resource), "_id")

  comment_data <- list()
  comment_data[[resource_comment]] <- list()
  comment_data[[resource_comment]][[resource_id]] <- entity_id
  comment_data[[resource_comment]][["comment"]] <- comment


  # send the POST request
  response <- POST(
    url = api_endpoint,
    add_headers(header),
    body = toJSON(comment_data),
    accept("application/json")
  )

  # print the status code of the request
  print(paste("Der Statuscode:", response[["status_code"]]))

  stop_unless_billomat_created(response, paste("commenting on", resource, entity_id))

  return(response)

}
