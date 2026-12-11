variable "name" { type = string }
variable "bucket" { type = string }
variable "bucket_arn" { type = string }
variable "tables" {
  type = map(list(string))
  default = {
    bronze = ["payments", "quarantine"]
    silver = ["payments", "merchants", "fx_rates"]
    gold   = ["minute_metrics", "fraud_alerts"]
  }
}
variable "crawler_schedule" {
  type    = string
  default = "cron(0 */6 * * ? *)"
}
variable "tags" {
  type    = map(string)
  default = {}
}
