# Variáveis do que muda por aluno/sessão. Valores reais ficam em
# terraform.tfvars (não versionado); veja terraform.tfvars.example.

variable "region" {
  description = "Região AWS. O Learner Lab só garante us-east-1."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.region == "us-east-1"
    error_message = "A prova exige a região us-east-1 (Learner Lab)."
  }
}

variable "lab_role_arn" {
  description = "ARN da LabRole do Learner Lab (arn:aws:iam::<conta>:role/LabRole). Usada pelo job e pelo crawler; nenhuma role é criada."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/.+$", var.lab_role_arn))
    error_message = "lab_role_arn deve ser um ARN de role IAM (arn:aws:iam::<12 dígitos>:role/<nome>)."
  }
}

variable "bucket_name" {
  description = "Nome globalmente único do bucket S3 do lab (ex.: mercadofacil-<ra>-lab)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.bucket_name))
    error_message = "bucket_name deve ter 3 a 63 caracteres: minúsculas, dígitos, ponto ou hífen."
  }
}

variable "projeto" {
  description = "Prefixo dos nomes dos recursos (job, crawler, stack) e tag de projeto."
  type        = string
  default     = "mercadofacil"
}

variable "glue_database_name" {
  description = "Nome do banco no Glue Data Catalog (só minúsculas, dígitos e _)."
  type        = string
  default     = "mercadofacil_lab"

  validation {
    condition     = can(regex("^[a-z0-9_]+$", var.glue_database_name))
    error_message = "glue_database_name deve conter só minúsculas, dígitos e _ (exigência do Athena)."
  }
}

variable "glue_worker_type" {
  description = "Tipo de worker do Glue (G.1X = 1 DPU: 4 vCPU, 16 GB). Justificativa em aws-lab/nuvem.md."
  type        = string
  default     = "G.1X"

  validation {
    condition     = contains(["G.1X", "G.2X"], var.glue_worker_type)
    error_message = "Use G.1X ou G.2X."
  }
}

variable "glue_workers" {
  description = "Número de workers do job (mínimo 2 no Glue 4.0: 1 driver + executores)."
  type        = number
  default     = 2

  validation {
    condition     = var.glue_workers >= 2 && var.glue_workers <= 10
    error_message = "glue_workers deve ficar entre 2 e 10 (limite prático do Learner Lab)."
  }
}

variable "glue_timeout_minutos" {
  description = "Timeout do job em minutos; evita que uma execução travada consuma o orçamento da sessão."
  type        = number
  default     = 30
}

variable "preco_maximo" {
  description = "Teto de preço (R$) da regra de preço da silver; repassado ao job como --preco_maximo."
  type        = string
  default     = "1000.00"
}

variable "fonte_eventos" {
  description = "Formato de events lido da raw pelo job: jsonl (padrão) ou parquet."
  type        = string
  default     = "jsonl"

  validation {
    condition     = contains(["jsonl", "parquet"], var.fonte_eventos)
    error_message = "fonte_eventos deve ser jsonl ou parquet."
  }
}
