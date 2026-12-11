variable "region" {
  type    = string
  default = "eu-west-2"
}
variable "environment" {
  type    = string
  default = "dev"
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod"
  }
}
variable "enable_msk" {
  description = "Create MSK Serverless (hourly cost). Off by default."
  type        = bool
  default     = false
}
variable "vpc_id" {
  type    = string
  default = null
}
variable "vpc_cidr" {
  type    = string
  default = "10.0.0.0/16"
}
variable "subnet_ids" {
  type    = list(string)
  default = []
}
variable "monthly_budget_usd" {
  type    = string
  default = "25"
}
variable "budget_email" {
  type    = string
  default = null
}
