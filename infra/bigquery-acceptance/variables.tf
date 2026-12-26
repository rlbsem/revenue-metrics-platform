variable "project_id" {
  description = "Owner-approved Google Cloud Free Trial project ID."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a valid 6-30 character lowercase GCP project ID."
  }
}

variable "run_id" {
  description = "Unique 4-12 char lowercase alphanumeric acceptance run identifier."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{4,12}$", var.run_id))
    error_message = "run_id must be 4-12 lowercase alphanumeric characters."
  }
}

variable "location" {
  description = "Single GCP region co-locating GCS staging bucket and BigQuery datasets (zero cross-region egress)."
  type        = string
  default     = "us-central1"

  validation {
    condition     = contains(["us-central1", "us-east1", "us-west1"], var.location)
    error_message = "location must be an approved US Always-Free-aligned single region."
  }
}

variable "owner_principal" {
  description = "Authenticated IAM member (e.g. user:owner@example.com) permitted short-lived impersonation of the 4 ephemeral SAs."
  type        = string

  validation {
    condition     = can(regex("^(user|serviceAccount):.+@.+\\..+$", var.owner_principal))
    error_message = "owner_principal must be formatted as user:<email> or serviceAccount:<email>."
  }
}

variable "table_expiration_hours" {
  description = "Fallback TTL in hours for ephemeral BigQuery tables (never a substitute for verified terraform destroy)."
  type        = number
  default     = 24

  validation {
    condition     = var.table_expiration_hours >= 1 && var.table_expiration_hours <= 48
    error_message = "table_expiration_hours must be between 1 and 48."
  }
}
