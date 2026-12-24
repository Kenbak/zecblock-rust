# Wallet server (mainnet primary)

Two wallet servers follow the local Zakura node. The one on `127.0.0.1:9067`
serves the explorer API and the public address; the other stays in sync on
`127.0.0.1:19067`.

- `ztreamer.service` → `/etc/systemd/system/` (binary: `/usr/local/bin/ztreamerd`)
- `ztreamer-wait-for-node` → `/usr/local/libexec/` (install before the unit): holds
  Ztreamer back until the node accepts its RPC cookie, so a node restart cannot
  leave it running with the old one
- `wallet-server-switch` → `/usr/local/sbin/`

Swap them with `wallet-server-switch ztreamer` or `wallet-server-switch lightwalletd`.

The public proxy must pass only `/cash.z.wallet.sdk.rpc.CompactTxStreamer/*`:
Ztreamer serves index replication on the same port.

Keep logging at the default level. Neither server may log addresses,
transaction ids or client IPs.
