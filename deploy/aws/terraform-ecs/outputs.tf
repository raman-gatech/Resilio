output "alb_public_url" {
  description = "Public URL for the Resilio Operations Console and API"
  value       = "http://${aws_lb.public.dns_name}"
}

output "rds_endpoint" {
  description = "RDS PostgreSQL endpoint"
  value       = aws_db_instance.postgres.endpoint
}

output "redis_endpoint" {
  description = "ElastiCache Redis primary node address"
  value       = aws_elasticache_cluster.redis.cache_nodes[0].address
}

