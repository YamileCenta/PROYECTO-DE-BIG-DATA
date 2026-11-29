variable "aws_region" {
  type    = string
  default = "us-east-2"
}

variable "project_name" {
  type    = string
  default = "sis-mimic-bigdata"
}

variable "bucket_suffix" {
  type = string
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{3,30}[a-z0-9]$", var.bucket_suffix))
    error_message = "Usa un sufijo de bucket de 5 a 32 caracteres validos."
  }
}

variable "quicksight_principal_arn" {
  description = "ARN del usuario o grupo de QuickSight que podra ver el dashboard."
  type        = string
  validation {
    condition     = can(regex("^arn:[^:]+:quicksight:[^:]+:[0-9]{12}:(user|group)/", var.quicksight_principal_arn))
    error_message = "Configura un ARN de usuario o grupo de QuickSight existente."
  }
}

variable "glue_database" {
  type    = string
  default = "sis_gold"
}

variable "glue_table" {
  type    = string
  default = "indicadores_departamento"
}

variable "athena_workgroup" {
  type    = string
  default = "sis-mimic-bigdata-sis"
}
