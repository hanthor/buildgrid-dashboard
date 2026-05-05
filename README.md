# buildgrid-dashboard

Live build dashboard for [BuildGrid](https://buildgrid.build/) clusters running
[BuildStream 2](https://buildstream.build/) projects.

![Dashboard showing project build status, BuildGrid worker metrics, and system info]()

## Features

- **Multi-project**: Monitor and trigger builds for multiple BST projects (Bluefin/Dakota, Aurora, XFCE, etc.)
- **BuildGrid metrics**: Live worker count, active jobs, queue depth — queried from the scheduler's PostgreSQL DB
- **Build control**: Start/stop builds per project via UI button or REST API
- **Live log tail**: Real-time build log with element-level status
- **System metrics**: Local + remote node CPU and memory

## Quick start

```bash
python3 dashboard.py
# Open http://localhost:8765
```

## API

| Method | Path | Description |
|--------|------|-------------|
| `GET`  | `/api/projects` | List project names |
| `GET`  | `/api/projects/<name>/state` | Build state for project |
| `POST` | `/api/projects/<name>/start` | Start a build |
| `POST` | `/api/projects/<name>/stop`  | Stop a build |
| `GET`  | `/api/projects/<name>/log`   | Raw log tail (last 500 lines) |
| `GET`  | `/api/sysinfo` | System + BuildGrid cluster metrics |

## Configuration

Projects are configured in `projects.json` (or set `DASHBOARD_CONFIG` env var):

```json
{
  "projects": [
    {
      "name":   "myproject",
      "label":  "My Project",
      "path":   "/path/to/project",
      "target": "oci/myimage.bst",
      "log":    "/var/tmp/myproject-build.log",
      "config": "/path/to/project/buildgrid-remote.conf"
    }
  ]
}
```

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DASHBOARD_PORT` | `8765` | HTTP port |
| `DASHBOARD_CONFIG` | `./projects.json` | Projects config path |
| `BUILDGRID_ENDPOINT` | `grpc://buildgrid.manatee-basking.ts.net:50051` | BuildGrid gRPC endpoint |
| `BUILDGRID_HOST` | `bihar` | SSH host for metrics queries |
| `BUILDGRID_NS` | `buildgrid` | Kubernetes namespace |
| `BST2_IMAGE` | freedesktop-sdk bst2 image | BuildStream 2 container image |

## Helm integration

The dashboard is included in [buildgrid-helm](https://github.com/hanthor/buildgrid-helm):

```yaml
dashboard:
  enabled: true
  buildgridEndpoint: "grpc://buildgrid.example.ts.net:50051"
  tailscale:
    enabled: true
    hostname: "buildgrid-dashboard"
```

## License

Apache 2.0
