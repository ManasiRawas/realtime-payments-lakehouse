output "lake_bucket" { value = module.storage.bucket }
output "glue_databases" { value = module.catalog.databases }
output "emr_application_id" { value = module.compute.application_id }
output "emr_job_role_arn" { value = module.compute.job_role_arn }
output "msk_cluster_arn" { value = module.streaming.cluster_arn }
output "submit_example" {
  value = <<-EOT
    aws emr-serverless start-job-run --application-id ${module.compute.application_id} \
      --execution-role-arn ${module.compute.job_role_arn} \
      --job-driver '{"sparkSubmit":{"entryPoint":"s3://${module.storage.bucket}/code/run_pipeline.py","entryPointArguments":["run"]}}'
  EOT
}
