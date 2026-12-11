\connect weather_streaming

BEGIN;

CREATE TEMP TABLE weather_city_seed (
    city_name text NOT NULL CHECK (btrim(city_name) <> ''),
    latitude double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    -- Match the geo IDs in configs/geography/province_aliases.yaml.
    city_id text GENERATED ALWAYS AS (
        'vn-travel-geo:' || btrim(regexp_replace(
            lower(translate(regexp_replace(normalize(btrim(city_name), NFD),
                U&'[\0300-\036F]', '', 'g'), 'Đđ', 'dd')),
            '[^a-z0-9]+', '-', 'g'), '-')
    ) STORED PRIMARY KEY CHECK (city_id <> 'vn-travel-geo:')
) ON COMMIT DROP;

\if :{?seed_from_stdin}
\copy pg_temp.weather_city_seed (city_name, latitude, longitude) FROM PSTDIN WITH (FORMAT csv, DELIMITER ';', ENCODING 'UTF8')
\else
\copy pg_temp.weather_city_seed (city_name, latitude, longitude) FROM '/run/weather-cities.csv' WITH (FORMAT csv, DELIMITER ';', ENCODING 'UTF8')
\endif

WITH new_cities AS (
    INSERT INTO weather_streaming.cities (city_id, city_name, latitude, longitude, timezone)
    SELECT city_id, btrim(city_name), latitude, longitude, 'Asia/Ho_Chi_Minh'
    FROM pg_temp.weather_city_seed
    ORDER BY city_id
    ON CONFLICT (city_id) DO NOTHING
    RETURNING city_id
)
INSERT INTO weather_streaming.ingestion_status (city_id)
SELECT city_id FROM new_cities;

COMMIT;
