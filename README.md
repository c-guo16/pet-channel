# pet-channel

An [OpenClaw](https://openclaw.ai) **channel plugin** that runs a WebSocket
server so desktop / mobile pet clients can talk to AI agents in real time.

- Channel ID: `pet`
- Default WebSocket endpoint: `ws://<host>:8767/ws`
- Supports text + image messages, streaming replies, media/file delivery,
  and JPush push notifications.

## OpenClaw compatibility

This plugin was developed and tested against **OpenClaw `2026.3.7`** (the
version declared by the `clawfile/openclaw` source tree used during plugin
development). OpenClaw's
plugin and channel runtime APIs may change between releases; compatibility with
newer OpenClaw versions is not guaranteed because this plugin is not currently
updated in lockstep with upstream.

## Install & build

```bash
npm install
npm run build   # generates index.esm.js / index.cjs.js / index.d.ts
```

OpenClaw loads the built `index.esm.js` (see `openclaw.plugin.json`).
Build artifacts are **not** committed — always build locally.

## Configuration

### Plugin config (in `openclaw.json`)

```jsonc
{
  "plugins": {
    "entries": {
      "pet-channel": {
        "enabled": true,
        "config": { "port": 8767, "host": "0.0.0.0", "apiToken": "<your-token>" }
      }
    }
  }
}
```

### Secrets (environment variables)

JPush credentials are **never hard-coded**. Provide them via environment
variables — easiest is adding them to `~/.openclaw/.env`, which OpenClaw loads
automatically:

```
PET_JPUSH_APP_KEY=your_jpush_app_key
PET_JPUSH_MASTER_SECRET=your_jpush_master_secret
```

See [`.env.example`](./.env.example). If unset, push delivery is simply
skipped (chat keeps working).

## License

MIT
