CREATE ROLE agent2api_fixture LOGIN PASSWORD 'fixture-app-only';
ALTER DATABASE agent2api_fixture OWNER TO agent2api_fixture;
CREATE DATABASE agent2api_account_fixture OWNER agent2api_fixture;
CREATE DATABASE agent2api_cloud_sync_fixture OWNER agent2api_fixture;
