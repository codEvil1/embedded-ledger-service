output "alb_public_url" {
  description = "Public URL of the Embedded Ledger API (Developer Portal & Swagger UI)"
  value       = "http://${aws_lb.api.dns_name}"
}

output "swagger_url" {
  description = "Interactive Swagger UI URL"
  value       = "http://${aws_lb.api.dns_name}/swagger/index.html"
}

output "rds_endpoint" {
  description = "Amazon RDS MySQL 8.4 endpoint"
  value       = aws_db_instance.mysql.address
}

output "msk_cluster_arn" {
  description = "Amazon MSK Serverless cluster ARN"
  value       = aws_msk_serverless_cluster.kafka.arn
}
