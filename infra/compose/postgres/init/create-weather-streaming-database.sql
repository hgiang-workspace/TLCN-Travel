CREATE DATABASE weather_streaming;

\connect weather_streaming

BEGIN;
SET LOCAL search_path TO pg_catalog;
\ir schema/weather_streaming.sql
COMMIT;
