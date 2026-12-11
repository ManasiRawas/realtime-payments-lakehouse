# Amazon MSK Serverless (Kafka) with IAM authentication. Optional: billed hourly per cluster,
# so it is off by default (enable_msk = false) and the jobs can point at any Kafka instead.
resource "aws_security_group" "msk" {
  count       = var.enabled ? 1 : 0
  name        = "${var.name}-msk"
  description = "MSK Serverless clients"
  vpc_id      = var.vpc_id

  ingress {
    description = "Kafka IAM auth from inside the VPC"
    from_port   = 9098
    to_port     = 9098
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  tags = var.tags
}

resource "aws_msk_serverless_cluster" "this" {
  count        = var.enabled ? 1 : 0
  cluster_name = "${var.name}-kafka"

  vpc_config {
    subnet_ids         = var.subnet_ids
    security_group_ids = [aws_security_group.msk[0].id]
  }
  client_authentication {
    sasl {
      iam { enabled = true }
    }
  }
  tags = var.tags
}
