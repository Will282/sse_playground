# SSE Playground

Small FastAPI playground for server-sent events (SSE).

It serves a simple browser client at `/`, opens an SSE stream at `/stream`, and broadcasts messages sent to `/message`.

## Run

```bash
uv sync
uv run uvicorn main:app --reload
```

Open `http://127.0.0.1:8000/` in a browser.

## Send a message

```bash
curl -X POST http://127.0.0.1:8000/message \
  -H "Content-Type: application/json" \
  -d '{"message":"hello from curl"}'
```

Connected clients will receive the message over SSE.

## Endpoints

- `GET /` serves the demo page
- `GET /stream` opens the SSE connection
- `POST /message` broadcasts a message to all connected clients
