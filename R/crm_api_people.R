################################################################################-
# ----- Description -------------------------------------------------------------
#
# Functions for interacting with the CRM People API endpoint.
# Includes functions to get contacts and determine responsible persons.
#
# ------------------------------------------------------------------ #
# Authors@R: Moritz Hemmann
# Date: 2024/08
#
################################################################################-
# ----- Start -------------------------------------------------------------------

#' get_central_station_contacts
#'
#' this function calls the crm api and downloads all fields that belong to a contact.
#' The notes and protocols are NOT downloaded.

#' @param api_key the api key you have to provide
#' @param person_id optional person_id to load a single contact (default: NULL loads all contacts)
#' @param pages the setting to call all pages (default), or a specific number of pages (one page includes 250 entries)
#' @param includes optional includes parameter (default: "all"). Examples: "all", "tags custom_fields", "tags"
#' @param methods optional methods parameter (default: "all")
#' @return the tibble which contains all information, this can be stored in a single vector or lists

#' @export
get_central_station_contacts <- function(api_key, pages = "all", person_id = NULL, includes = "all", methods = "all") {
  # define header
  headers <- c(
    "content-type" = "application/json",
    "X-apikey" = api_key,
    "Accept" = "*/*"
  )

  # if person_id is provided, load single contact
  if (!is.null(person_id)) {
    url <- paste0("https://api.centralstationcrm.net/api/people/", crm_id(person_id))
    response <- crm_GET(url, headers, query = list(includes = includes, methods = methods))
    data <- jsonlite::fromJSON(httr::content(response, "text"))

    # data$person contains the actual person data with nested data frames
    # wrap only multi-value elements in list to create list-columns where needed
    data$person <- lapply(data$person, function(x) {
      if (is.null(x)) {
        NA
      } else if (is.data.frame(x) || is.list(x) || length(x) > 1) {
        list(x)
      } else {
        x
      }
    })
    return(tibble::as_tibble(data$person))
  }

  # if the pages are set to "all" then all pages will be downloaded
  # if pages is set to a specific number, then this number of pages will be downloaded

  #define url to count all people
  url <- "https://api.centralstationcrm.net/api/people/count"

  # create access with crm_GET (waits and retries on 429 rate limit)
  response <- crm_GET(url, headers)

  # make response answer readable with jsonlite::fromJSON
  data <- jsonlite::fromJSON(httr::content(response, "text"))

  # save the answer in the variable number_of_persons
  number_of_persons <- data$total_entries
  # if the pages is set to "all" then the ceiling of all persons / 50 is the max number of pages
  if (pages == "all") {
    pages <- ceiling(number_of_persons / 250)
  } else {
    # if the pages is set to a specific number
    pages <- pages
  }

  #number_of_persons <- 200
  ################################################################################

  persons <- tidyr::tibble() # create an data.frame for persons

  # set url with "page=" so you can add endpoints
  url <-
    "https://api.centralstationcrm.net/api/people?perpage=250&page="

  for (i in 1:pages) {
    print(paste0("Page:", i, " of ", ceiling(number_of_persons / 250)))
    # create an response with crm_GET (waits and retries on 429 rate limit). In the
    # function you paste url and your endpoint and you also need the headers
    response <-
      crm_GET(
        paste0(url, i),
        headers,
        query = list(includes = includes, methods = methods)
      )

    # make response answer readable with jsonlite::fromJSON
    data <- jsonlite::fromJSON(httr::content(response, "text"))

    # check if the data already exists in "persons" to avoid duplicates
    if (!identical(data, persons[nrow(persons), ])) {
      # if the data is not yet available then add to persons
      persons <- dplyr::bind_rows(persons, data)
    }
  }
  persons <- persons %>% tidyr::unnest(person)

  # on a page where no person has e.g. tags or custom_fields, jsonlite returns
  # list() instead of a data.frame for every row -> tidyr::unnest() downstream
  # can't combine it with the data.frames of other pages. Empty entries -> NULL.
  list_cols <- vapply(persons, function(col) is.list(col) && !is.data.frame(col), logical(1))
  persons[list_cols] <- lapply(persons[list_cols], function(col) {
    lapply(col, function(x) if (is.list(x) && !is.data.frame(x) && length(x) == 0) NULL else x)
  })

  persons
}

#' get_responsible_person
#'
#' This function extracts the responsible person for each entity based on the applied tags.
#' It prioritizes tags that start with 'W', followed by 'U', and finally 'O'.

#' @param persons Dataframe containing persons with associated tags.
#' @param employees Dataframe containing Vertriebler and Tierpool.
#' @param o_tag_responsible Dataframe containing O-Tags and zuständig_group (Zuständiger fuer O-Tag)
#' @return persons_to_include A dataframe containing `id` and `responsible`, which indicates the
#' responsible person or group for each `id`, determined by the tag priority ('W', 'U', 'O').

#' @export
get_responsible_person <- function(persons, employees, o_tag_responsible) {

  persons_to_include <- persons %>%
    mutate(id = as.integer(id)) %>%
    mutate(created_at = as_datetime(created_at, tz = "Europe/Berlin")) %>%
    unnest(tags, names_sep = "_") %>%
    select(id, tags_name) %>%
    filter(grepl("^W ", tags_name) & !grepl("Termin", tags_name) | grepl("^U ", tags_name) |
             grepl("^O ", tags_name)) %>%
    mutate(w_tag = ifelse(grepl("^W", tags_name), sub("W ", "", tags_name), NA)) %>%
    mutate(u_tag = ifelse(grepl("^U", tags_name), tags_name, NA)) %>%
    mutate(o_tag = ifelse(grepl("^O", tags_name), tags_name, NA)) %>%

    # na_matches = "never": a row without U tag must not pick up an employee without Tierpool
    left_join(employees, by = c("u_tag" = "Tierpool"), na_matches = "never") %>%
    filter(!(!is.na(u_tag) & is.na(Vertriebler))) %>%
    mutate(u_tag = Vertriebler) %>%
    select(-Vertriebler) %>%

    left_join(o_tag_responsible, by = c("o_tag" = "O-Tags"), na_matches = "never") %>%
    # The column is "zuständig_group"; R code may only hold the umlaut as an escape
    filter(!(!is.na(o_tag) & is.na(.data[["zust\u00e4ndig_group"]]))) %>%
    mutate(o_tag = .data[["zust\u00e4ndig_group"]]) %>%
    select(-dplyr::all_of("zust\u00e4ndig_group")) %>%

    mutate(prio = ifelse(is.na(w_tag), ifelse(is.na(u_tag), 3, 2), 1)) %>%
    group_by(id) %>%
    slice_min(prio, with_ties = TRUE) %>%
    ungroup() %>%

    mutate(responsible = ifelse(is.na(w_tag), ifelse(is.na(u_tag), o_tag, u_tag), w_tag)) %>%
    distinct(id, responsible)

}


#' update_crm_person
#'
#' This function calls the CRM API and updates basic person information
#' (salutation, first_name, last_name, background, user_id, group_id).
#'  attachable_id - id of the person (required)
#'  action - has to be value "update"
#'  field_type - has to be value "person"
#'  salutation - optional
#'  first_name - optional
#'  last_name - optional (API field: 'name')
#'  background - optional (description/notes)
#'  user_id - optional (responsible user in CRM)
#'  group_id - optional (group assignment in CRM)

#' @param headers the header informations you have to send with your request
#' @param df the dataframe which should include the following fields:
#' @return no return values

#' @export
update_crm_person <- function(headers, df) {
  # Filter by field_type and action
  df <- filter_by_field_and_action(df, "person", "update")

  if (is.null(df)) {
    return(invisible(NULL))
  }

  # Validate required columns
  validate_required_columns(df, c("attachable_id"))
  validate_attachable_id(df)

  # Skip protected test leads
  df <- filter_protected_leads(df)
  if (is.null(df)) {
    return(invisible(NULL))
  }

  # Iterate over every row
  for (p in seq_len(nrow(df))) {
    # Build person data list - only with fields that have values
    person_data <- list(person = list())

    # Add optional fields only if they exist and are not NA/empty
    if (has_valid_value(df, "salutation", p)) {
      person_data$person$salutation <- df$salutation[p]
    }
    if (has_valid_value(df, "first_name", p)) {
      person_data$person$first_name <- df$first_name[p]
    }
    if (has_valid_value(df, "last_name", p)) {
      person_data$person$name <- df$last_name[p]  # API uses 'name' for last name
    }
    if (has_valid_value(df, "background", p)) {
      person_data$person$background <- df$background[p]
    }
    if (has_valid_value(df, "user_id", p)) {
      person_data$person$user_id <- df$user_id[p]
    }
    if (has_valid_value(df, "group_id", p)) {
      person_data$person$group_id <- df$group_id[p]
    }

    # Check if we have any updates
    if (length(person_data$person) == 0) {
      warning(paste0("\u26a0\ufe0f No person data to update for row ", p, ", skipping"))
      next
    }

    # Convert to JSON
    body_string <- jsonlite::toJSON(person_data, auto_unbox = TRUE)

    # Execute PUT request
    response <- crm_PUT(
      paste0("https://api.centralstationcrm.net/api/people/", crm_id(df$attachable_id[p])),
      headers,
      body_string,
      "json"
    )

    # Check response status
    if (!httr::status_code(response) %in% c(200, 201, 204)) {
      warning(paste0("\u26a0\ufe0f Failed to update person ID ", df$attachable_id[p],
                     " - Status: ", httr::status_code(response)))
    }
  }
}


#' create_crm_person
#'
#' Create new person in CRM
#' Required columns: action, field_type
#' Optional columns: salutation, first_name, last_name, background
#' action must be "create", field_type must be "person"
#'
#' @param headers API headers with authentication
#' @param df Dataframe with person information
#' @return Tibble with created person data (id, name, salutation, created_at, etc.) or NULL if no rows processed
#'
#' @export
create_crm_person <- function(headers, df) {
  # Filter by field_type and action
  df <- filter_by_field_and_action(df, "person", "create")

  if (is.null(df)) {
    return(invisible(NULL))
  }

  # Iterate over every row and collect responses
  all_responses <- tibble::tibble()

  for (p in seq_len(nrow(df))) {
    # Build person data list
    person_data <- list(
      person = list()
    )

    # Add optional fields only if they exist and are not NA/empty
    if (has_valid_value(df, "salutation", p)) {
      person_data$person$salutation <- get_optional_value(df, "salutation", p)
    }
    if (has_valid_value(df, "first_name", p)) {
      person_data$person$first_name <- get_optional_value(df, "first_name", p)
    }
    if (has_valid_value(df, "last_name", p)) {
      person_data$person$name <- get_optional_value(df, "last_name", p)  # API uses 'name' for last name
    }
    if (has_valid_value(df, "background", p)) {
      person_data$person$background <- get_optional_value(df, "background", p)
    }

    body_string <- jsonlite::toJSON(person_data, auto_unbox = TRUE)

    # Create person using POST /api/people
    response <- crm_POST(
      "https://api.centralstationcrm.net/api/people",
      headers,
      body_string,
      "json"
    )

    # Check response status
    if (httr::status_code(response) %in% c(200, 201)) {
      new_response <- jsonlite::fromJSON(httr::content(response, "text"))
      person_tibble <- as_tibble(
        lapply(new_response$person, function(x) if (length(x) == 0) NA else x),
        .name_repair = "unique"
      )
      all_responses <- bind_rows(all_responses, person_tibble)
    } else {
      warning(paste0("\u26a0\ufe0f Failed to create person in row ", p,
                     " - Status: ", httr::status_code(response)))
    }
  }

  # Combine all successful responses
  if (length(all_responses) > 0) {
    return(all_responses)
  } else {
    return(NULL)
  }
}


#' delete_crm_person
#'
#' This function calls the CRM API and deletes a person by their ID.
#' Required columns: attachable_id, action, field_type
#' action must be "delete", field_type must be "person"
#'
#' @param headers API headers with authentication (including X-apikey)
#' @param df Dataframe with person information to delete
#' @return No return value (invisible NULL)
#'
#' @export
delete_crm_person <- function(headers, df) {
  # Filter by field_type and action
  df <- filter_by_field_and_action(df, "person", "delete")

  if (is.null(df)) {
    return(invisible(NULL))
  }

  # Validate required columns
  validate_required_columns(df, c("attachable_id"))
  validate_attachable_id(df)

  # Skip protected test leads
  df <- filter_protected_leads(df)
  if (is.null(df)) {
    return(invisible(NULL))
  }

  # Iterate over every row
  for (p in seq_len(nrow(df))) {
    # Execute DELETE request
    response <- crm_DELETE(
      paste0("https://api.centralstationcrm.net/api/people/", crm_id(df$attachable_id[p])),
      headers
    )

    # Check response status
    if (httr::status_code(response) %in% c(200, 204)) {
      message(paste0("\u2713 Successfully deleted person ID ", df$attachable_id[p]))
    } else {
      warning(paste0("\u26a0\ufe0f Failed to delete person ID ", df$attachable_id[p],
                     " - Status: ", httr::status_code(response)))
    }
  }

  return(invisible(NULL))
}
