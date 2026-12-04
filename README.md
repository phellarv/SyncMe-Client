# SyncMe-Client

## TL;DR

Desktop daemon and CLI for SyncMe. Watches local directories and single files, pushes changes to SyncMe-Server and pulls other machines' changes live. Conflicts are kept and shown to you, never silently overwritten.

```bash
uv tool install --editable .              # installs syncme-client in ~/.local/bin
syncme-client init                        # writes ~/.config/SyncMe/config.toml, then stops: no key yet
$EDITOR ~/.config/SyncMe/config.toml      # set url (https://), api_key from the server, [[directories]]
syncme-client init                        # initial two-way sync
syncme-client run                         # live daemon (or: systemd/syncme-client.service)
```

Day to day: `syncme-client status`, `syncme-client conflicts resolve`, `syncme-client history <file>`.
More: [cheat sheet](./TLDR.md) · [SyncMe user guide](https://github.com/phellarv/SyncMe/blob/main/docs/README.md).

---

## Minimal config

`~/.config/SyncMe/config.toml`, mode `0600`. The client refuses to start until `api_key` holds the key from the server and `url` uses `https://` (plain `http://` only for localhost).

```toml
[server]
url = "https://sync.example.com"
api_key = ""            # paste the key from: docker compose run --rm keys add <name>
client_id = "laptop"

[[directories]]
name = "notes"
local_path = "~/Notes"
```

## Documentation

The full guide lives in the [SyncMe repository](https://github.com/phellarv/SyncMe), which ties server and client together:

- [Setup](https://github.com/phellarv/SyncMe/blob/main/docs/setup.md): server and client from scratch
- [Configuration](https://github.com/phellarv/SyncMe/blob/main/docs/configuration.md): `config.toml`, environment variables, `.smignore`
- [Usage](https://github.com/phellarv/SyncMe/blob/main/docs/usage.md): daily CLI use, conflicts, history, Waybar, exit codes
- [Operations](https://github.com/phellarv/SyncMe/blob/main/docs/operations.md): keys, status, backup and restore, pruning, upgrades
- [Reference](https://github.com/phellarv/SyncMe/blob/main/docs/reference.md): architecture, storage, database schema, REST API

## Development & Testing

SyncMe-Client uses `pytest` and `pytest-asyncio`.

Run tests:
```bash
uv run --extra dev pytest
# or with active virtual environment:
pytest tests/ -v
```
