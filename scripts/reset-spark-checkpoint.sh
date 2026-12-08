#!/usr/bin/env bash
set -euo pipefail
TARGET="$(cd "$(dirname "$0")/.." && pwd)/spark_checkpoint_sqlite"
if [ ! -d "$TARGET" ]; then
  echo "spark_checkpoint_sqlite/ does not exist."
  exit 0
fi
read -r -p "Delete spark_checkpoint_sqlite/ (keeps ecommerce_analytics.db)? [y/N] " ans
if [[ "$ans" == "y" || "$ans" == "Y" ]]; then
  rm -rf "$TARGET"
  echo "Deleted spark_checkpoint_sqlite/."
else
  echo "Aborted."
fi
