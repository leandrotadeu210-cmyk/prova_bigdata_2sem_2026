# Versões fixadas do Terraform e do provider.
# O enunciado exige o provider hashicorp/aws exatamente na 5.31.0.
terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "5.31.0"
    }
  }
}

provider "aws" {
  region = var.region

  # Credenciais NÃO ficam aqui: vêm do ambiente (AWS_ACCESS_KEY_ID,
  # AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN) ou de ~/.aws/credentials,
  # copiadas de "AWS Details" no Learner Lab a cada sessão.
  default_tags {
    tags = {
      projeto    = var.projeto
      gerenciado = "terraform"
    }
  }
}
