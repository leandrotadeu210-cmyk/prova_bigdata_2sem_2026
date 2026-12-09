# Infra do lab MercadoFacil: bucket S3 (via CloudFormation), banco do Glue
# Data Catalog, job Glue 4.0 e crawler da camada gold.
#
# Restrições do AWS Academy Learner Lab tratadas aqui (detalhes em ../nuvem.md):
# - aws_s3_bucket é bloqueado por SCP -> o bucket é um AWS::S3::Bucket dentro
#   de um aws_cloudformation_stack;
# - não é permitido criar roles/policies IAM -> job e crawler usam a LabRole
#   existente, recebida por ARN (var.lab_role_arn).

locals {
  bucket = aws_cloudformation_stack.bucket.outputs["BucketName"]

  s3_raw         = "s3://${local.bucket}/raw/"
  s3_silver      = "s3://${local.bucket}/silver/"
  s3_gold        = "s3://${local.bucket}/gold/"
  s3_quarentena  = "s3://${local.bucket}/quarentena/"
  s3_athena      = "s3://${local.bucket}/athena-results/"
  s3_temp        = "s3://${local.bucket}/tmp/glue/"
  script_key     = "scripts/etl_job.py"
  script_arquivo = "${path.module}/../job/etl_job.py"
}

# ---------------------------------------------------------------------------
# Bucket S3 privado via CloudFormation (alternativa ao aws_s3_bucket)
# ---------------------------------------------------------------------------

resource "aws_cloudformation_stack" "bucket" {
  name = "${var.projeto}-bucket"

  template_body = jsonencode({
    AWSTemplateFormatVersion = "2010-09-09"
    Description              = "Bucket privado do lab MercadoFacil (raw/silver/gold/quarentena)."
    Resources = {
      BucketLab = {
        Type = "AWS::S3::Bucket"
        # Sem Retain: o bucket é apagado junto com o stack (depois de esvaziado
        # pelo terraform_data.esvaziar_bucket abaixo).
        DeletionPolicy      = "Delete"
        UpdateReplacePolicy = "Delete"
        Properties = {
          BucketName = var.bucket_name
          PublicAccessBlockConfiguration = {
            BlockPublicAcls       = true
            BlockPublicPolicy     = true
            IgnorePublicAcls      = true
            RestrictPublicBuckets = true
          }
          BucketEncryption = {
            ServerSideEncryptionConfiguration = [{
              ServerSideEncryptionByDefault = { SSEAlgorithm = "AES256" }
            }]
          }
          OwnershipControls = {
            Rules = [{ ObjectOwnership = "BucketOwnerEnforced" }]
          }
          # Resultados do Athena e temporários do Glue não precisam ficar.
          LifecycleConfiguration = {
            Rules = [
              {
                Id                             = "expira-athena-results"
                Status                         = "Enabled"
                Prefix                         = "athena-results/"
                ExpirationInDays               = 7
                AbortIncompleteMultipartUpload = { DaysAfterInitiation = 1 }
              },
              {
                Id               = "expira-tmp"
                Status           = "Enabled"
                Prefix           = "tmp/"
                ExpirationInDays = 3
              }
            ]
          }
        }
      }
    }
    Outputs = {
      BucketName = { Value = { Ref = "BucketLab" } }
      BucketArn  = { Value = { "Fn::GetAtt" = ["BucketLab", "Arn"] } }
    }
  })
}

# Esvazia o bucket no destroy. O CloudFormation não apaga bucket com objetos,
# então este recurso (que depende do stack) é destruído ANTES dele e roda
# "aws s3 rm --recursive". Exige a AWS CLI instalada e com as mesmas
# credenciais da sessão do Learner Lab na máquina que roda o terraform.
resource "terraform_data" "esvaziar_bucket" {
  input = local.bucket

  provisioner "local-exec" {
    when    = destroy
    command = "aws s3 rm s3://${self.input} --recursive --only-show-errors"
  }

  depends_on = [aws_cloudformation_stack.bucket]
}

# ---------------------------------------------------------------------------
# Script do job
# ---------------------------------------------------------------------------

resource "aws_s3_object" "script_job" {
  bucket       = local.bucket
  key          = local.script_key
  source       = local.script_arquivo
  source_hash  = filemd5(local.script_arquivo)
  content_type = "text/x-python"
}

# ---------------------------------------------------------------------------
# Glue Data Catalog, job e crawler
# ---------------------------------------------------------------------------

resource "aws_glue_catalog_database" "lab" {
  name        = var.glue_database_name
  description = "Tabelas gold (e de comparação do Athena) do lab MercadoFacil."
}

resource "aws_glue_job" "etl" {
  name              = "${var.projeto}-etl"
  description       = "raw -> silver (validada, com quarentena) -> gold (receita e funil por categoria, receita diária)."
  role_arn          = var.lab_role_arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_workers
  timeout           = var.glue_timeout_minutos
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${local.bucket}/${aws_s3_object.script_job.key}"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"                  = "false"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--TempDir"                          = local.s3_temp
    "--raw"                              = local.s3_raw
    "--silver"                           = local.s3_silver
    "--gold"                             = local.s3_gold
    "--quarentena"                       = local.s3_quarentena
    "--preco_maximo"                     = var.preco_maximo
    "--fonte_eventos"                    = var.fonte_eventos
  }
}

resource "aws_glue_crawler" "gold" {
  name          = "${var.projeto}-crawler-gold"
  description   = "Cataloga as tabelas Parquet de s3://<bucket>/gold/<tabela>/."
  database_name = aws_glue_catalog_database.lab.name
  role          = var.lab_role_arn

  s3_target {
    path       = local.s3_gold
    exclusions = ["**/_SUCCESS", "**/_temporary/**", "**.crc"]
  }

  # Nível 3 = s3://bucket(1)/gold(2)/<tabela>(3): uma tabela por pasta.
  configuration = jsonencode({
    Version  = 1.0
    Grouping = { TableLevelConfiguration = 3 }
  })

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DELETE_FROM_DATABASE"
  }

  recrawl_policy {
    recrawl_behavior = "CRAWL_EVERYTHING"
  }
}
