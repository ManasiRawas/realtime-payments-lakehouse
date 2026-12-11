output "application_id" { value = aws_emrserverless_application.spark.id }
output "job_role_arn" { value = aws_iam_role.job.arn }
