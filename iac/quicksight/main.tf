provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project   = var.project_name
      ManagedBy = "Terraform"
      Component = "QuickSight"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  sis_bucket     = "${var.project_name}-sis-${var.bucket_suffix}"
  athena_bucket  = "${var.project_name}-athena-${var.bucket_suffix}"
  account_id     = data.aws_caller_identity.current.account_id
  glue_table_arn = "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:table/${var.glue_database}/${var.glue_table}"
}

data "aws_iam_policy_document" "quicksight_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["quicksight.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:${data.aws_partition.current.partition}:quicksight:${var.aws_region}:${local.account_id}:*"]
    }
  }
}

resource "aws_iam_role" "quicksight_athena" {
  name               = "${var.project_name}-quicksight-athena"
  assume_role_policy = data.aws_iam_policy_document.quicksight_assume.json
}

data "aws_iam_policy_document" "quicksight_athena" {
  statement {
    sid       = "AthenaQuery"
    actions   = ["athena:BatchGetQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:GetQueryResultsStream", "athena:GetWorkGroup", "athena:ListQueryExecutions", "athena:StartQueryExecution", "athena:StopQueryExecution"]
    resources = ["arn:${data.aws_partition.current.partition}:athena:${var.aws_region}:${local.account_id}:workgroup/${var.athena_workgroup}"]
  }
  statement {
    sid       = "AthenaDiscovery"
    actions   = ["athena:GetDataCatalog", "athena:ListDataCatalogs", "athena:ListWorkGroups"]
    resources = ["*"]
  }
  statement {
    sid     = "GlueRead"
    actions = ["glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartition", "glue:GetPartitions"]
    resources = [
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:catalog",
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:database/${var.glue_database}",
      local.glue_table_arn,
    ]
  }
  statement {
    sid       = "ReadPublishedAggregates"
    actions   = ["s3:GetBucketAcl", "s3:GetBucketLocation", "s3:ListBucket"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.sis_bucket}"]
  }
  statement {
    sid       = "ReadPublishedAggregateObjects"
    actions   = ["s3:GetObject"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.sis_bucket}/gold/runs/*/indicadores_departamento/*"]
  }
  statement {
    sid       = "AthenaResults"
    actions   = ["s3:GetBucketAcl", "s3:GetBucketLocation", "s3:ListBucket"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.athena_bucket}"]
  }
  statement {
    sid       = "AthenaResultObjects"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.athena_bucket}/results/*"]
  }
}

resource "aws_iam_role_policy" "quicksight_athena" {
  name   = "${var.project_name}-quicksight-athena"
  role   = aws_iam_role.quicksight_athena.id
  policy = data.aws_iam_policy_document.quicksight_athena.json
}

resource "aws_quicksight_data_source" "athena" {
  data_source_id = "${var.project_name}-athena"
  name           = "SIS Gold - Athena"
  type           = "ATHENA"

  parameters {
    athena {
      work_group = var.athena_workgroup
      role_arn   = aws_iam_role.quicksight_athena.arn
    }
  }

  depends_on = [aws_iam_role_policy.quicksight_athena]
}

resource "aws_quicksight_data_set" "indicators" {
  data_set_id = "${var.project_name}-indicadores-departamento"
  name        = "Indicadores SIS por departamento"
  import_mode = "DIRECT_QUERY"

  physical_table_map {
    physical_table_map_id = "indicadores-departamento"
    relational_table {
      data_source_arn = aws_quicksight_data_source.athena.arn
      catalog         = "AwsDataCatalog"
      schema          = var.glue_database
      name            = var.glue_table

      input_columns {
        name = "FECHA_CORTE"
        type = "DATETIME"
      }
      input_columns {
        name = "DEPARTAMENTO"
        type = "STRING"
      }
      input_columns {
        name = "total_registros"
        type = "INTEGER"
      }
      input_columns {
        name = "con_dato_hosp"
        type = "INTEGER"
      }
      input_columns {
        name = "registros_hospitalizados"
        type = "INTEGER"
      }
      input_columns {
        name = "sin_referencia_mimic"
        type = "INTEGER"
      }
      input_columns {
        name = "sin_dato_hosp"
        type = "INTEGER"
      }
      input_columns {
        name = "tasa_hospitalizacion"
        type = "DECIMAL"
      }
    }
  }

  permissions {
    principal = var.quicksight_principal_arn
    actions = [
      "quicksight:DescribeDataSet",
      "quicksight:DescribeDataSetPermissions",
      "quicksight:PassDataSet",
      "quicksight:DescribeIngestion",
      "quicksight:ListIngestions",
    ]
  }
}

resource "aws_quicksight_dashboard" "indicators" {
  dashboard_id        = "${var.project_name}-hospitalizacion-sis"
  name                = "Hospitalizacion SIS por departamento"
  version_description = "Tasas e indicadores agregados SIS"

  permissions {
    principal = var.quicksight_principal_arn
    actions = [
      "quicksight:DescribeDashboard",
      "quicksight:ListDashboardVersions",
      "quicksight:QueryDashboard",
    ]
  }

  definition {
    data_set_identifiers_declarations {
      data_set_arn = aws_quicksight_data_set.indicators.arn
      identifier   = "sis_indicators"
    }

    sheets {
      sheet_id = "departamentos"
      title    = "Hospitalizacion por departamento"

      visuals {
        bar_chart_visual {
          visual_id = "tasa_departamento"

          title {
            format_text {
              plain_text = "Tasa promedio de hospitalizacion reportada por departamento"
            }
          }

          chart_configuration {
            field_wells {
              bar_chart_aggregated_field_wells {
                category {
                  categorical_dimension_field {
                    field_id = "departamento"
                    column {
                      data_set_identifier = "sis_indicators"
                      column_name         = "DEPARTAMENTO"
                    }
                  }
                }
                values {
                  numerical_measure_field {
                    field_id = "tasa_hospitalizacion"
                    column {
                      data_set_identifier = "sis_indicators"
                      column_name         = "tasa_hospitalizacion"
                    }
                    aggregation_function {
                      simple_numerical_aggregation = "AVERAGE"
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  depends_on = [aws_quicksight_data_set.indicators]
}
