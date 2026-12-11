# Glue Data Catalog: one database per layer, and a crawler that registers the Delta tables
# so Athena (or any Glue-aware engine) can query them.
resource "aws_glue_catalog_database" "layer" {
  for_each = toset(["bronze", "silver", "gold"])
  name     = "${replace(var.name, "-", "_")}_${each.key}"
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "crawler" {
  name               = "${var.name}-glue-crawler"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "crawler_service" {
  role       = aws_iam_role.crawler.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "crawler_read_lake" {
  role = aws_iam_role.crawler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:ListBucket"]
      Resource = [var.bucket_arn, "${var.bucket_arn}/lake/*"]
    }]
  })
}

resource "aws_glue_crawler" "delta" {
  for_each      = aws_glue_catalog_database.layer
  name          = "${var.name}-${each.key}-delta"
  database_name = each.value.name
  role          = aws_iam_role.crawler.arn
  schedule      = var.crawler_schedule

  delta_target {
    delta_tables              = [for t in var.tables[each.key] : "s3://${var.bucket}/lake/${each.key}/${t}/"]
    write_manifest            = false
    create_native_delta_table = true
  }
  tags = var.tags
}
