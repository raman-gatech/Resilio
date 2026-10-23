variable "aws_region" {
  description = "AWS region for the Resilio control plane"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment name"
  type        = string
  default     = "production"
}

variable "backend_image" {
  description = "Container image for Resilio backend services"
  type        = string
  default     = "ghcr.io/raman-gatech/resilio-backend:latest"
}

variable "frontend_image" {
  description = "Container image for Resilio React console"
  type        = string
  default     = "ghcr.io/raman-gatech/resilio-frontend:latest"
}

variable "db_instance_class" {
  description = "RDS PostgreSQL instance class"
  type        = string
  default     = "db.t4g.micro"
}

variable "db_password" {
  description = "RDS PostgreSQL master password"
  type        = string
  sensitive   = true
}

variable "api_min_capacity" {
  description = "Minimum ECS Fargate replicas for the API service"
  type        = number
  default     = 2
}

variable "api_max_capacity" {
  description = "Maximum ECS Fargate replicas for the API service under load"
  type        = number
  default     = 10
}

variable "worker_min_capacity" {
  description = "Minimum ECS Fargate replicas for the Worker fleet"
  type        = number
  default     = 3
}

variable "worker_max_capacity" {
  description = "Maximum ECS Fargate replicas for the Worker fleet under load"
  type        = number
  default     = 24
}

