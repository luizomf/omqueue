# OMQueue

OMQueue is a durable, per-user, per-host local Job queue and Scheduler for macOS and Linux.

The project is under initial implementation and has no runtime release yet.

Host configuration is available through the TypeScript CLI:

```sh
npm install
npm run build
node dist/src/bin.js config validate ./host.json
node dist/src/bin.js config apply ./host.json
```

See [Host configuration](docs/host-configuration.md) for the strict versioned
shape, defaults, XDG roots, and private-permission rules.
