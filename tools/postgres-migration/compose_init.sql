\getenv app_password AGENT2API_PG_PASSWORD
SELECT :'app_password' ~ '^[0-9a-fA-F]{64}$' AS valid_password \gset
\if :valid_password
CREATE ROLE agent2api LOGIN PASSWORD :'app_password' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE agent2api OWNER agent2api;
\else
DO $$ BEGIN RAISE EXCEPTION 'The Agent2API PostgreSQL password must contain 64 hexadecimal characters'; END $$;
\endif
