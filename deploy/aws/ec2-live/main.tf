terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "instance_type" {
  type    = string
  default = "t3.small"
}

variable "domain_name" {
  description = "Optional custom domain for automatic Let's Encrypt HTTPS (defaults to :80 HTTP)"
  type        = string
  default     = ":80"
}

provider "aws" {
  region = var.aws_region
}

data "aws_ssm_parameter" "ubuntu_ami" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

resource "aws_security_group" "resilio_live" {
  name        = "resilio-live-demo-sg"
  description = "Allow HTTP/HTTPS and SSH access to Resilio live demo instance"

  ingress {
    from_port   = 80
    to_port     = 80
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "resilio" {
  ami                    = nonsensitive(data.aws_ssm_parameter.ubuntu_ami.value)
  instance_type          = var.instance_type
  vpc_security_group_ids = [aws_security_group.resilio_live.id]

  root_block_device {
    volume_size = 20
    volume_type = "gp3"
  }

  user_data = <<-EOF
              #!/bin/bash
              set -euxo pipefail
              apt-get update
              apt-get install -y ca-certificates curl git docker.io docker-compose-v2
              systemctl enable --now docker
              git clone https://github.com/raman-gatech/Resilio.git /opt/resilio
              cd /opt/resilio/deploy/aws/ec2-live
              export RESILIO_DOMAIN="${var.domain_name}"
              docker compose -f docker-compose.prod.yml up -d --build
              for i in $(seq 1 30); do
                if curl -sf http://localhost/ready; then
                  curl -sf -X POST http://localhost/v1/operations/demo-burst -H "Content-Type: application/json" -d '{"runs_per_template": 3}' || true
                  break
                fi
                sleep 2
              done
              EOF

  tags = {
    Name = "resilio-live-demo"
  }
}

resource "aws_eip" "resilio" {
  instance = aws_instance.resilio.id
  domain   = "vpc"
}

output "live_public_url" {
  description = "Shareable public URL for the Resilio Operations Console"
  value       = "http://${aws_eip.resilio.public_ip}"
}

output "live_api_docs_url" {
  description = "Shareable public URL for interactive OpenAPI documentation"
  value       = "http://${aws_eip.resilio.public_ip}/docs"
}

