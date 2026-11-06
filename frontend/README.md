# Travel Intelligence frontend

React 19 + TypeScript + Vite UI for the TripAdvisor Gold MVP. The browser reads
data only through FastAPI; it does not connect to Trino or Iceberg directly.

## Local startup

Start the read-only API from the repository root:

```bash
TRINO_HOST=localhost uv run uvicorn travel_intelligence.api.main:app \
  --host 127.0.0.1 --port 8000
```

Then start the existing UI:

```bash
cd frontend
cp .env.example .env.local
npm install
npm run dev
```

`VITE_API_BASE_URL` controls the API origin and defaults to
`http://localhost:8000`. FastAPI must allow the Vite origin through
`CORS_ORIGINS` (default: `http://localhost:5173`).

## Checks

```bash
npm run lint
npm test
npm run build
```

The UI uses the six `/api/v1` TripAdvisor endpoints. Domain categorization,
resolved geography filters, raw review evidence, semantic search, coordinates
and temporal trends remain visibly unsupported rather than being synthesized.

## Compose demo

From the repository root, build and start the existing lakehouse plus the two
application services:

```bash
docker compose --env-file .env \
  -f infra/compose/compose.lakehouse.yaml \
  -f infra/compose/compose.app.yaml \
  up -d --build api frontend
```

The browser uses `VITE_API_BASE_URL`; it must be a host URL, not the internal
Compose service name. The API uses the internal `trino:8080` address.
