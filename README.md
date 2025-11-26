# Succinct Prover Dashboard

The dashboard is made up of a Go backend scraper/API and a React/Vite frontend. Data is now persisted in PostgreSQL so the API can survive restarts and the frontend no longer depends on in-memory data.

| Path | Description |
| --- | --- |
| `backend/` | Go scraper + HTTP API serving prover activity, prover stats, and dashboard aggregates. |
| `frontend/` | Vite/React dashboard that consumes the backend APIs. |
| `request_data/` | Standalone helper to fetch an individual request’s detail page on demand. |
| `github.com/succinctlabs/network` | Generated protobuf definitions used by the backend gRPC client. |

- Go 1.21+
- Node.js 18+
- PostgreSQL 14+ (or Docker to run the compose stack)

### Persistence & Configuration

The backend reads and writes every request summary/detail record from PostgreSQL. Tables are migrated automatically on startup and seeded from the JSON files in `backend/public/data` when the database is empty.

Set `DATABASE_URL` to point at your database. When not provided the backend falls back to `postgres://postgres:postgres@postgres:5432/succinct?sslmode=disable` (the value used by Docker Compose).

Other useful environment variables:

- `PORT` (default `8080`)
- `DETAIL_VERBOSE` (extra logging for detail fetches)
- `SUCCINCT_PROVER_ADDRESS` (defaults to the production prover address)
- `SUCCINCT_RPC_ENDPOINT`, `SUCCINCT_RPC_SERVER_NAME`, `SUCCINCT_RPC_USER_AGENT`, `SUCCINCT_RPC_INSECURE` to control the gRPC client used for live auctions and prover stats

### Backend local run

```powershell
# start postgres however you like; docker compose up postgres -d works too
cd backend
docker compose up postgres -d
set DATABASE_URL=postgres://postgres:postgres@localhost:5432/succinct?sslmode=disable
go run .
```

$env:DATABASE_URL = "postgres://postgres:newpass123@localhost:5432/bastion?sslmode=disable"


Swagger docs remain available at `http://localhost:8080/swagger/index.html`.

### Live requested auction feed

The backend now exposes `/api/auction/active`, a lightweight JSON snapshot that proxies the Succinct gRPC API. It returns the oldest request that is still in the `REQUESTED` state plus its latest bids, time remaining before the auction expires, and other metadata. The frontend component `RequestedAuction.jsx` polls this endpoint every two seconds to stay in sync.


### Frontend local run

```bash
cd frontend
npm install
 $env:VITE_API_BASE_URL = "http://localhost:8000"
 $env:VITE_DAEMON_EXEC_URL = "http://localhost:8090/api/daemon/exec"
 $env:VITE_FS_API_BASE_URL = "http://localhost:8090"
npm run dev
```
```
cd  succinct\cmd
 go run ./daemon
go run ./bastion

```

Vite serves the UI at `http://localhost:5173`.

### Containerized stack

A full stack is available through Docker Compose. It builds the Go API (including Chromium so the scraper works), the Vite frontend, and runs PostgreSQL with a persistent volume.

```powershell
# from the repo root
docker compose up --build
```

Services:

- `postgres` � port `5432`, data volume `postgres-data`
- `backend` � port `8080`, `DATABASE_URL` wired to the postgres service
- `frontend` � nginx serves the static build on port `4173`

Useful commands:

- `docker compose logs backend -f` � watch scraper output
- `curl http://localhost:8080/api/healthz` � quick health check
- `docker compose down -v` � stop everything and wipe the persisted database

### Production build outputs

Frontend production assets land in `frontend/dist/` (the Docker build copies them into nginx). The backend binary is named `succinct-backend` inside the container image.
### VS Code debugging

Use the preconfigured `.vscode/launch.json` to attach Delve to the Go backend:

1. Open VS Code in the repo root and install the official Go extension.
2. Select **Run and Debug ? Backend: Debug Succinct API**.
3. Press **F5**. The debugger launches `go run ./backend` with your existing environment variables, so you can set breakpoints anywhere in the API while the frontend consumes it.

### Viewing scraper logs inside the dashboard
1. Start the backend (`cd backend && go run .`). The API now exposes `/api/logs` and stores the latest ~2,000 scraper entries in the Postgres `dashboard_logs` table.
2. Run the scraper (`cd succinct_scrapper && go run .`). The provided `.env` points `DASHBOARD_ENDPOINT` at `http://localhost:8080/api/logs` so batches land in the backend automatically.
3. Launch the frontend (`cd frontend && npm install && npm run dev`).
4. Open the UI at http://localhost:5173 and use the **Logs** button in the header to view the live feed with regex filtering.

The backend enforces retention in Postgres, so you can restart either service without losing the recent log stream and query the table directly (SELECT * FROM dashboard_logs ORDER BY created_at DESC LIMIT 50).

Use `succinct_scrapper/cmd/mockserver` if you want to test the UI without the main backend (override `DASHBOARD_ENDPOINT` to `http://localhost:9000/logs`).

#### Bidder log payload reference
Each log emitted by `succinct_scrapper` mirrors the bidder state observed from the prover auctions so you can reconstruct decisions later. When the log contains a `history` object the following fields are present:

- `history.total_entries` – number of bids returned in the history query for that request.
- `history.highest_amount` – the highest bid amount seen (string for exact precision).
- `history.highest_bidder` – short hex identifier for the bidder that currently leads.
- `history.our_latest_amount` – amount from our most recent bid, if any.
- `history.we_are_leading` – boolean indicating if our prover currently leads.
- `history.detected_outbid` – true if we previously bid but someone else now leads.

When a bid is rejected you’ll also see the rejection reason (for example “invalid request id length”), which helps explain why the daemon skipped a request. The latest bidder snapshot also includes gas limits, deadlines, bid classification (small vs large), and the submitted bid amount – all of which are persisted in `dashboard_logs` so the UI can be filtered by any of those fields later.

### Bid Manager & succinct_daemon integration
The dashboard now ships with a **Bid Manager** page (see the header navigation) that persists succinct daemon overrides and sends them to the daemon for you.

- Configure `SUCCINCT_DAEMON_ENDPOINT` in the backend environment so the API knows how to reach `succinct_daemon` (for example `http://localhost:8081`).
- The backend keeps every change in the `daemon_bid_configs` table and exposes `/api/daemon/configs`:
  - `GET /api/daemon/configs?limit=25` – returns the latest saved config plus a descending history list.
- `POST /api/daemon/configs` – accepts `{ "small_bid": 1.23, "large_bid": 2.5, "max_concurrency": 8 }`, stores it, and forwards it to `succinct_daemon` via `/set?small_bid=...`.
- The frontend form writes through this endpoint, shows the last applied values, and renders an audit trail pulled from Postgres.

You can still drive the daemon manually via curl if needed:

```bash
curl "http://localhost:8081/set?small_bid=1.23&large_bid=2.5&max_concurrency=8"
```

However the Bid Manager UI keeps everything in sync between the daemon and the database so operators can review exactly when settings were changed and what the daemon returned.

### Shared daemon/logs ingress endpoint
If you have both `succinct_daemon` and `succinct_scrapper` running alongside the backend you can point them at the same HTTP endpoint/port:

- `GET http://<backend-host>:8080/api/integrations/daemon` – returns the most recent daemon configuration (`latest_config`) so the daemon can poll and update itself.
- `POST http://<backend-host>:8080/api/integrations/daemon` – accepts the same JSON payload as `/api/logs` (a `{ "logs": [...] }` object) so the scraper can ship batches without switching ports.

Example POST body:

```json
{
  "logs": [
    {
      "source": "succinct_scrapper",
      "timestamp": "2024-05-06T13:15:00Z",
      "message": "request 0x123... classified=large bid=3.5"
    }
  ]
}
```

Both integrations now share the backend port (default 8080) which simplifies SSH tunnelling and deployment—you only need to expose the backend process and can keep the daemon + scraper internal.
