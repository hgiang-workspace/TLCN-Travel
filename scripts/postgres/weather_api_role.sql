-- Run as the database administrator in weather_streaming.
\set ON_ERROR_STOP on

BEGIN;

DO $role$
BEGIN
    IF current_database() <> 'weather_streaming' THEN
        RAISE EXCEPTION 'Connect to weather_streaming before provisioning weather_api';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'weather_api') THEN
        CREATE ROLE weather_api LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
            NOREPLICATION NOBYPASSRLS NOINHERIT;
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_roles AS role
        WHERE role.rolname = 'weather_api'
          AND (NOT role.rolcanlogin OR role.rolsuper OR role.rolcreatedb
               OR role.rolcreaterole OR role.rolreplication OR role.rolbypassrls
               OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member = role.oid))
    ) OR has_schema_privilege('weather_api', 'weather_streaming', 'CREATE')
      OR has_table_privilege('weather_api', 'weather_streaming.producer_state', 'SELECT')
      OR EXISTS (
        SELECT 1 FROM pg_tables
        WHERE schemaname = 'weather_streaming'
          AND has_table_privilege(
              'weather_api', format('%I.%I', schemaname, tablename),
              'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER'
          )
    ) THEN
        RAISE EXCEPTION 'Existing weather_api permissions conflict with a read-only role';
    END IF;
END;
$role$;

GRANT CONNECT ON DATABASE weather_streaming TO weather_api;
GRANT USAGE ON SCHEMA weather_streaming TO weather_api;
GRANT SELECT ON TABLE weather_streaming.cities,
    weather_streaming.hourly_forecast, weather_streaming.daily_forecast,
    weather_streaming.ingestion_status TO weather_api;

COMMIT;
