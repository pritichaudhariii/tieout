data "aws_subnet" "first" {
  id = var.private_subnet_ids[0]
}

resource "aws_db_subnet_group" "positions" {
  name       = "${var.name}-positions"
  subnet_ids = var.private_subnet_ids
}

resource "aws_security_group" "glue" {
  name   = "${var.name}-glue"
  vpc_id = var.vpc_id
  # Glue workers talk to each other on all ports (required for a Glue connection).
  ingress {
    from_port = 0
    to_port   = 65535
    protocol  = "tcp"
    self      = true
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "aurora" {
  name   = "${var.name}-aurora"
  vpc_id = var.vpc_id
  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.glue.id]
  }
}

resource "aws_rds_cluster" "positions" {
  cluster_identifier          = "${var.name}-positions"
  engine                      = "aurora-postgresql"
  engine_mode                 = "provisioned"
  engine_version              = "16.4"
  database_name               = "tieout"
  master_username             = "tieout"
  manage_master_user_password = true # password lives in Secrets Manager, read by load_positions
  db_subnet_group_name        = aws_db_subnet_group.positions.name
  vpc_security_group_ids      = [aws_security_group.aurora.id]
  storage_encrypted           = true
  backup_retention_period     = 7
  skip_final_snapshot         = false
  final_snapshot_identifier   = "${var.name}-positions-final"
  serverlessv2_scaling_configuration {
    min_capacity = 0.5
    max_capacity = 4
  }
}

resource "aws_rds_cluster_instance" "positions" {
  identifier         = "${var.name}-positions-1"
  cluster_identifier = aws_rds_cluster.positions.id
  instance_class     = "db.serverless"
  engine             = aws_rds_cluster.positions.engine
  engine_version     = aws_rds_cluster.positions.engine_version
}
