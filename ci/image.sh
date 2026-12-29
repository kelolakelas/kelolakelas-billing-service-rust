#!/usr/bin/env bash
set -euo pipefail

docker build -t kel284-billing .
python3 ci/image_smoke.py
docker build --target https-check -t kel284-billing-https .
docker run --rm --read-only kel284-billing-https
echo "HTTPS with native roots passed"
