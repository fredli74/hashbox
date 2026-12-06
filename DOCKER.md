# Docker setup

Hashbox containers run as a non-root user (default UID/GID 65532). Bind-mounted
host paths must be writable by the chosen UID/GID.
The default container umask is 077 (owner-only) and can be overridden via
`HASHBOX_UMASK` (octal, e.g. `027` for group-readable). The container maps
`HASHBOX_UMASK` to `UMASK`, which the binaries read at startup.

## Quick start
- Create bind mount directories:
  - `mkdir -p ./data ./index`
- Ensure ownership for the container user:
  - `sudo chown -R 65532:65532 ./data ./index`
- Build/run:
  - `./scripts/docker_build.sh`
- Create the first Hashback user:
  - `docker compose run --rm hashbox adduser <username> <password>`
- Start the server:
  - `docker compose up -d`
- Run GC:
  - `./scripts/docker_gc.sh`

## Notes
- Default bind mounts are `./data:/data` and `./index:/index` in
  `docker-compose.yml`. Override with `HASHBOX_DATA_DIR`/`HASHBOX_INDEX_DIR`
  via a `.env` file (see `.env.example`) or your shell environment.
- `HASHBOX_UID`/`HASHBOX_GID` control the user inside the container.
- `HASHBOX_UMASK` controls the runtime umask inside the container (default `077`).
- `hashbox-util` runs as its own service: `docker compose run --rm hashbox-util <command>`.
- Stop the server (`docker compose stop hashbox`) before running `adduser`, `gc`,
  `recover`, `verify -invalidate` or a `hashbox-util` command marked "server
  stopped" in its help. They take a kernel lock on `data/hashbox.lck` and refuse
  to run while the server or another of them holds it, also across containers;
  a crashed holder frees it. `./scripts/docker_gc.sh` stops and restarts the
  server itself.
- Run every container and command as the same user (`HASHBOX_UID`): like the
  `.dat` and `.idx` files, `hashbox.lck` stays on disk with the owner and umask
  of the first run that created it, and the server cannot open it as another user.
- For `docker compose run`, the service entrypoint is already set, so pass the
  subcommand directly (omit `/usr/local/bin/hashbox-server`).
