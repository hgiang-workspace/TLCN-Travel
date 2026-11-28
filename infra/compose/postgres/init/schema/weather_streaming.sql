-- Run inside a transaction in the target database.
DO $initialize$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('weather_streaming', 0));
    CREATE SCHEMA IF NOT EXISTS weather_streaming;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_class AS cls
        JOIN pg_catalog.pg_namespace AS ns ON ns.oid = cls.relnamespace
        WHERE ns.nspname = 'weather_streaming'
            AND cls.relname IN (
                'cities', 'hourly_forecast', 'daily_forecast',
                'producer_state', 'ingestion_status'
            )
    ) THEN
        CREATE TABLE weather_streaming.cities (
            city_id varchar PRIMARY KEY,
            city_name varchar,
            latitude double precision,
            longitude double precision,
            timezone varchar
        );

        CREATE TABLE weather_streaming.hourly_forecast (
            city_id varchar REFERENCES weather_streaming.cities (city_id),
            forecast_time timestamptz,
            temperature_2m real,
            relative_humidity_2m real,
            apparent_temperature real,
            precipitation real,
            precipitation_probability real,
            wind_speed_10m real,
            weather_code smallint,
            weather_description varchar,
            travel_weather_score real,
            event_id text,
            fetched_at timestamptz,
            processed_at timestamptz,
            PRIMARY KEY (city_id, forecast_time)
        );

        CREATE TABLE weather_streaming.daily_forecast (
            city_id varchar REFERENCES weather_streaming.cities (city_id),
            forecast_date date,
            temperature_2m_max real,
            temperature_2m_min real,
            precipitation_sum real,
            precipitation_probability_max real,
            wind_speed_10m_max real,
            uv_index_max real,
            weather_code smallint,
            sunrise timestamptz,
            sunset timestamptz,
            travel_weather_score real,
            event_id text,
            fetched_at timestamptz,
            processed_at timestamptz,
            PRIMARY KEY (city_id, forecast_date)
        );

        CREATE TABLE weather_streaming.producer_state (
            record_key varchar PRIMARY KEY,
            city_id varchar NOT NULL REFERENCES weather_streaming.cities (city_id),
            dataset_type varchar,
            last_payload jsonb,
            published_at timestamptz,
            expires_at timestamptz
        );

        CREATE TABLE weather_streaming.ingestion_status (
            city_id varchar PRIMARY KEY REFERENCES weather_streaming.cities (city_id),
            last_checked_at timestamptz,
            last_success_at timestamptz,
            last_published_at timestamptz,
            status varchar,
            error_message text
        );

        ALTER TABLE weather_streaming.cities
            ADD FOREIGN KEY (city_id) REFERENCES weather_streaming.ingestion_status (city_id)
            DEFERRABLE INITIALLY DEFERRED;
    END IF;
END;
$initialize$;
