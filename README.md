# kvstore

A small, educational Raft-based key–value store refactored into a clean, standalone project. It runs a local Raft cluster over UDP and provides tiny CLI clients to set and get values. The Raft implementation lives in a reusable Go package.

## Features

- Leader election and log replication (Raft-inspired, simplified)
- In-memory key→[]byte state machine
- JSON over UDP for transport (simple and portable)
- Small CLI tools for manual testing
- Public Go package `pkg/raft` you can embed in your own apps

## Repository Layout

- `api/` — wire/message types and cluster configuration helpers
- `pkg/raft/` — Raft server implementation (public library)
- `internal/transport/` — UDP transport helpers used by server and tests
  - `server/` — UDP listener/Send
  - `client/` — simple client used by CLIs and tests
- `cmd/` — command-line tools
  - `server/` — starts a Raft node: `server <index> <config.json>`
  - `client_set/` — set a key/value
  - `client_get/` — get a key
  - `checkconfig/` — validate a cluster config
- `tests/` — integration tests

## Requirements

- Go 1.20+ installed
- A local environment that allows UDP sockets (firewalls can interfere)

## Build

```bash
make
```

This builds the command binaries:

- `cmd/server/server`
- `cmd/client_set/client_set`
- `cmd/client_get/client_get`
- `cmd/checkconfig/checkconfig`

## Run Tests

```bash
make test
```

Notes:
- Tests open UDP sockets on localhost. If you run inside a restricted container/sandbox, they may fail to bind.
- You can also run package tests directly:

```bash
go test ./pkg/raft ./tests
```

## Configuration

Cluster configuration is a JSON file consumed by `api.ParseClusterConfig`:

```json
{
  "Interval": "100ms",
  "MinTimeout": "200ms",
  "MaxTimeout": "400ms",
  "Quorum": 2,
  "Servers": [
    "127.0.0.1:8086",
    "127.0.0.1:8088"
  ]
}
```

Field meanings:

- `Interval`: heartbeat interval (leader)
- `MinTimeout`, `MaxTimeout`: election timeout range (followers/candidates)
- `Quorum`: not currently used by the code path, kept for compatibility
- `Servers`: array of `host:port` UDP addresses for each node

## Quick Start (2 nodes)

1) Create `data/local2.json` with the example above.

2) Start two servers in separate terminals:

```bash
cmd/server/server 0 data/local2.json
cmd/server/server 1 data/local2.json
```

3) Set a value (the client will follow redirects to the leader):

```bash
cmd/client_set/client_set 127.0.0.1:8086 mykey "hello raft"
```

4) Get the value from either node:

```bash
cmd/client_get/client_get 127.0.0.1:8086 mykey
# or
cmd/client_get/client_get 127.0.0.1:8088 mykey
```

## Library Usage

Use the public package `kvstore/pkg/raft` to embed the server in your own program:

```go
package main

import (
    "fmt"
    "kvstore/api"
    "kvstore/pkg/raft"
)

func main() {
    cfg, _ := api.ParseClusterConfigJSON([]byte(`{"Interval":"100ms","MinTimeout":"200ms","MaxTimeout":"400ms","Quorum":2,"Servers":["127.0.0.1:8086","127.0.0.1:8088"]}`))
    s, err := raft.NewRafTMServer(0, &cfg)
    if err != nil { panic(err) }
    defer s.Shutdown()

    // ... interact via UDP clients or directly via the API
    // e.g., read committed values
    v, err := s.GetValue("mykey")
    fmt.Println(string(v), err)
}
```

## Notes

- This is a simplified, educational implementation; it aims to be easy to read and experiment with rather than feature‑complete.
- Transport is JSON over UDP purely for approachability; switch to a different transport by replacing `internal/transport/*`.

