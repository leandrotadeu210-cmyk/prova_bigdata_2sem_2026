output "bucket_name" {
  description = "Nome do bucket criado pelo stack CloudFormation."
  value       = local.bucket
}

output "cloudformation_stack" {
  description = "Nome do stack CloudFormation que contém o bucket."
  value       = aws_cloudformation_stack.bucket.name
}

output "s3_camadas" {
  description = "URIs das camadas no S3."
  value = {
    raw        = local.s3_raw
    silver     = local.s3_silver
    gold       = local.s3_gold
    quarentena = local.s3_quarentena
  }
}

output "glue_job_name" {
  description = "Nome do job Glue (aws glue start-job-run --job-name ...)."
  value       = aws_glue_job.etl.name
}

output "glue_crawler_name" {
  description = "Nome do crawler da camada gold."
  value       = aws_glue_crawler.gold.name
}

output "glue_database" {
  description = "Banco do Glue Data Catalog consultado pelo Athena."
  value       = aws_glue_catalog_database.lab.name
}

output "athena_output" {
  description = "Local de resultados das consultas do Athena."
  value       = local.s3_athena
}

output "script_s3_uri" {
  description = "Local do script do job no S3."
  value       = "s3://${local.bucket}/${aws_s3_object.script_job.key}"
}
