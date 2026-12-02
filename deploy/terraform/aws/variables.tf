variable "aws_region" {
  description = "AWS region (São Paulo default for low latency in Brazil)"
  type        = string
  default     = "sa-east-1"
}

variable "project_name" {
  type    = string
  default = "embedded-ledger"
}

variable "environment" {
  type    = string
  default = "production"
}

variable "container_registry" {
  description = "GHCR or AWS ECR registry prefix"
  type        = string
  default     = "ghcr.io/codevil1"
}

variable "image_tag" {
  type    = string
  default = "latest"
}

variable "api_desired_count" {
  type    = number
  default = 2
}

variable "rds_instance_class" {
  type    = string
  default = "db.t4g.micro"
}

variable "mysql_username" {
  type    = string
  default = "ledger"
}

variable "mysql_password" {
  type      = string
  sensitive = true
}

variable "kafka_brokers_override" {
  description = "Bootstrap servers (MSK Serverless or Confluent Cloud)"
  type        = string
  default     = ""
}
