# SeekPlay relay

A tiny WebSocket relay that pairs a SeekPlay room host with its guests and
forwards frames without inspecting them. SeekPlay's end-to-end encryption runs
above this relay, so chat, files, room state and media stay opaque to it.

## Routes

- `GET /health` → `ok`
- `GET /status?room=CODE` → `{"host": boolean, "guests": n}`
- `GET /ws?room=CODE&role=control&key=...` → host control channel
- `GET /ws?room=CODE&role=host&slot=...` → host data channel for one guest
- `GET /ws?room=CODE&role=guest` → guest data channel

## Run

```sh
npm install
PORT=3000 npm start
```

## Deploy on Render

Create a **Web Service** from this public repository:

- Runtime: **Node**
- Build command: `npm install`
- Start command: `npm start`
- Instance type: **Free**

Render sets `PORT`; the server listens on `0.0.0.0:$PORT` automatically.
