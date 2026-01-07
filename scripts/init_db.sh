#!/usr/bin/env sh
set -e

echo "Applying schema.sql and views.sql inside Postgres container..."

docker exec -i etl_postgres psql -U etl_user -d etl_db < database/schema.sql
docker exec -i etl_postgres psql -U etl_user -d etl_db < database/views.sql

echo "Done."
