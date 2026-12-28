################################################################################-
# ----- Description -------------------------------------------------------------
#
# Methods for the Asana API
#
################################################################################-
# ----- Settings ----------------------------------------------------------------

## ----- libraries -----
# Imported in R/Billomatics-package.R. A library() call here would only run
# when the package is built or loaded from source, never in a job's session.

################################################################################-
# ----- Get information -----

#' get_asana_task_details
#'
#' Retrieves details of a task from Asana
#' @param task_id The Asana task ID
#' @param api_token The Asana API token
#' @param logger The logger object
#' @return A list containing task details or NULL
#' @export
get_asana_task_details <- function(task_id, api_token, logger) {

  url <- paste0("https://app.asana.com/api/1.0/tasks/", task_id)

  # Attempt the request with tryCatch to handle any network errors
  resp <- tryCatch(
    request(url) |>
      req_auth_bearer_token(token = api_token) |>
      req_error(is_error = function(resp) FALSE) |>
      req_perform(),
    error = function(e) {
      error(logger, paste("\u274c Network error while retrieving task details:", e$message))
      return(NULL)
    }
  )

  # If we got NULL here, a network error occurred
  if (is.null(resp)) {
    error(logger, paste("\U0001f6ab No response received from Asana API for task ID:", task_id))
    return(NULL)
  }

  # Extract the status code
  status_code <- resp_status(resp)

  # Handle API response
  if (status_code == 200) {
    # Parse JSON and return
    return(fromJSON(resp_body_string(resp)))

  } else {
    error_message <- switch(
      as.character(status_code),
      "400" = "\u274c Bad Request: The task ID may be invalid.",
      "401" = "\u274c Unauthorized: Invalid or missing API token.",
      "403" = "\u274c Forbidden: Insufficient permissions to access the task.",
      "404" = "\u274c Not Found: Task does not exist or is inaccessible.",
      paste0("\u274c Unexpected error (HTTP ", status_code, ").")
    )
    error(logger, paste(error_message, "| Response body:", resp_body_string(resp)))
    return(NULL)
  }
}

################################################################################-
# ----- Write comment -----

#' post_asana_comment
#'
#' Posts a comment to an Asana task
#'
#' @param task_gid The unique identifier (GID) of the Asana task
#' @param comment_text The text of the comment to be posted
#' @param api_token The Asana personal access token for authentication
#' @param logger A log4r logger object for logging messages
#' @return TRUE if the comment was successfully posted, FALSE otherwise
#' @export
post_asana_comment <- function(task_gid, comment_text, api_token, logger) {
  # Validate inputs
  if (missing(task_gid) || missing(comment_text) || missing(api_token)) {
    log4r::error(logger, "Missing required arguments for post_asana_comment function.")
    return(FALSE)
  }

  # Asana API endpoint
  url <- paste0("https://app.asana.com/api/1.0/tasks/", task_gid, "/stories")

  # Create the request body
  body <- list(data = list(text = comment_text))

  tryCatch({
    # Make the API request using httr2
    response <- request(url) |>
      req_method("POST") |>
      req_headers(
        "Authorization" = paste("Bearer", api_token),
        "Content-Type" = "application/json"
      ) |>
      req_body_json(body) |>
      req_error(is_error = function(resp) FALSE) |>
      req_perform()

    # Check response status
    status_code <- resp_status(response)

    if (status_code == 201) {
      log4r::info(logger, paste("Comment successfully posted on task:", task_gid))
      return(TRUE)
    } else {
      error_msg <- paste("Error:", status_code, resp_body_string(response))
      log4r::error(logger, error_msg)
      return(FALSE)
    }

  }, error = function(e) {
    log4r::error(logger, paste("Failed to post comment:", e$message))
    return(FALSE)
  })
}




################################################################################-
# ----- Tags -----

#' add_asana_tag_to_task
#'
#' Adds a tag to an Asana task
#'
#' @param task_gid The GID of the task
#' @param tag_gid The GID of the tag to add
#' @param api_token The Asana API token
#' @param logger The logger object
#' @return TRUE if the tag was added successfully, FALSE otherwise
#' @export
add_asana_tag_to_task <- function(task_gid, tag_gid, api_token, logger) {
  # API endpoint for adding a tag to a task
  url <- paste0("https://app.asana.com/api/1.0/tasks/", task_gid, "/addTag")

  # Request body
  body <- list(
    data = list(
      tag = tag_gid
    )
  )

  # Perform the POST request
  resp <- request(url) |>
    req_auth_bearer_token(token = api_token) |>
    req_method("POST") |>
    req_body_json(body, auto_unbox = TRUE) |>
    req_error(is_error = function(resp) FALSE) |>
    req_perform()

  # Handle response
  status_code <- resp_status(resp)
  response_body <- resp_body_string(resp)

  if (status_code == 200) {
    info(logger, paste("\u2705 Successfully added tag", tag_gid, "to task", task_gid))
    return(TRUE)
  } else {
    error(logger, paste("\u274c Error (HTTP", status_code, ") while adding tag", tag_gid, "to task", task_gid, ":",
                        response_body))
    return(FALSE)
  }
}

################################################################################-
# ----- Create Task -----

#' create_asana_task
#'
#' Creates a new task in an Asana project
#'
#' @param project_gid The GID of the target Asana project
#' @param task_name The name/title of the task
#' @param notes Optional notes/description for the task
#' @param api_token The Asana personal access token for authentication
#' @param logger A log4r logger object for logging messages
#' @param due_on Optional due date as character string in "YYYY-MM-DD" format
#' @param custom_fields Optional named list of custom field GIDs to values
#'   (e.g. \code{list("1209106213751972" = 1)} for story points)
#' @return The GID of the created task (character), or NULL on failure
#' @export
create_asana_task <- function(project_gid, task_name, notes = NULL, api_token, logger,
                              due_on = NULL, custom_fields = NULL) {

  url <- "https://app.asana.com/api/1.0/tasks"

  task_data <- list(
    name     = task_name,
    notes    = if (!is.null(notes)) notes else "",
    projects = list(project_gid)
  )

  if (!is.null(due_on))        task_data$due_on        <- due_on
  if (!is.null(custom_fields)) task_data$custom_fields <- custom_fields

  body <- list(data = task_data)

  .log <- function(level, msg) {
    if (!is.null(logger)) {
      switch(level,
        info  = log4r::info(logger, msg),
        error = log4r::error(logger, msg)
      )
    } else {
      base::message(paste0("[", toupper(level), "] create_asana_task: ", msg))
    }
  }

  resp <- tryCatch({
    request(url) |>
      req_auth_bearer_token(api_token) |>
      req_method("POST") |>
      req_body_json(body, auto_unbox = TRUE) |>
      req_error(is_error = function(resp) FALSE) |>
      req_perform()
  }, error = function(e) {
    .log("error", paste("\u274c Network error while creating Asana task:", e$message))
    return(NULL)
  })

  if (is.null(resp)) {
    .log("error", "\U0001f6ab No response received from Asana API when creating task.")
    return(NULL)
  }

  status_code <- resp_status(resp)
  response_body <- resp_body_string(resp)

  if (status_code == 201) {
    parsed <- fromJSON(response_body)
    task_gid <- parsed$data$gid
    .log("info", paste("\u2705 Asana task created:", task_name, "| GID:", task_gid))
    return(task_gid)
  } else {
    error_message <- switch(
      as.character(status_code),
      "400" = "\u274c Bad Request: Invalid task data.",
      "401" = "\u274c Unauthorized: Invalid or missing API token.",
      "403" = "\u274c Forbidden: Insufficient permissions to create tasks.",
      "404" = "\u274c Not Found: Project GID may be incorrect.",
      paste0("\u274c Unexpected error (HTTP ", status_code, ").")
    )
    .log("error", paste(error_message, "| Response body:", response_body))
    return(NULL)
  }
}

################################################################################-
# ----- Move Task to Other Section -----

#' move_asana_task_to_section
#'
#' Moves a task to a specific section in Asana with logging
#'
#' @param task_id The GID of the task to move
#' @param section_id The GID of the target section
#' @param api_token Your Asana API token
#' @param logger The log4r logger object
#' @return TRUE if the move was successful, FALSE otherwise
#' @export
move_asana_task_to_section <- function(task_id, section_id, api_token, logger) {

  # Correct endpoint
  url <- paste0("https://app.asana.com/api/1.0/sections/", section_id, "/addTask")

  # Request body with 'data' wrapper
  body <- list(
    data = list(
      task = as.character(task_id)
    )
  )

  # Perform the API request with error handling
  resp <- tryCatch({
    request(url) |>
      req_auth_bearer_token(api_token) |>
      req_method("POST") |>
      req_body_json(body, auto_unbox = TRUE) |>
      req_error(is_error = function(resp) FALSE) |>
      req_perform()
  }, error = function(e) {
    error(logger, paste("\u274c Network error while moving task:", e$message))
    return(NULL)
  })

  # Handle null response (network failure)
  if (is.null(resp)) {
    error(logger, paste("\U0001f6ab No response received from Asana API when moving task:", task_id))
    return(FALSE)
  }

  # Check response status
  status_code <- resp_status(resp)
  response_body <- resp_body_string(resp)

  if (status_code == 200) {
    info(logger, paste("\u2705 Successfully moved task", task_id, "to section", section_id))
    return(TRUE)
  } else {
    error(logger, paste(
      "\u274c Failed to move task", task_id, "to section", section_id,
      "- Status code:", status_code, "- Response:", response_body
    ))
    return(FALSE)
  }
}
