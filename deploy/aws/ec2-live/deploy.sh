#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

if ! command -v terraform >/dev/null 2>&1; then
  echo "Error: terraform is required (brew install terraform)." >&2
  exit 1
fi

if ! command -v aws >/dev/null 2>&1; then
  echo "Error: aws CLI is required (brew install awscli && aws configure)." >&2
  exit 1
fi

echo "==> Verifying AWS credentials..."
aws sts get-caller-identity >/dev/null

echo "==> Initializing and applying AWS live deployment..."
terraform init
terraform apply -auto-approve

echo ""
echo "=========================================================="
echo "Resilio Live AWS Deployment Complete!"
echo "Console URL:  $(terraform output -raw live_public_url)"
echo "API Docs URL: $(terraform output -raw live_api_docs_url)"
echo "=========================================================="

