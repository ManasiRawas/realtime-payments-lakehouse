output "databases" { value = { for k, d in aws_glue_catalog_database.layer : k => d.name } }
