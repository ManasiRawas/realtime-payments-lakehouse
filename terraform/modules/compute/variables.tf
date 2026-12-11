variable "name" { type = string }
variable "bucket_arn" { type = string }
variable "msk_cluster_arn" {
  type    = string
  default = null
}
variable "release_label" {
  type    = string
  default = "emr-7.12.0"
}
variable "max_vcpu" {
  type    = string
  default = "16 vCPU"
}
variable "max_memory" {
  type    = string
  default = "64 GB"
}
variable "tags" {
  type    = map(string)
  default = {}
}
