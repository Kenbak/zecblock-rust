# Indexer releases without a root login

`.github/workflows/deploy.yml` logs in to the mainnet primary and the passive
standby as `zecblock-deploy`, the same restricted user the explorer's API deploy
uses (created by the explorer's `server/deploy/api-user/apply.sh --deploy-user`).
Its key gets no root shell: every privileged step goes through one root-owned
helper, `/usr/local/sbin/zecblock-indexer-deploy-priv`, which that user may run
through sudo and nothing else.

| Action | Where | What it does as root |
| --- | --- | --- |
| `check` | both | Role check (PostgreSQL primary/standby; standby unit inactive and disabled) and unit layout check. |
| `prepare` | both | Fetches main from GitHub into `/root/cipherscan-rust` and requires it to equal the target commit; copies the staged binary (read as `zecblock-deploy`), requires an x86-64 ELF with the given SHA-256; backs up; resets the checkout; installs the build into a new `/root/cipherscan-rust-main-<sha7>/`. On the standby also points the disabled unit at it. |
| `migrate` | primary | Applies pending migrations as `postgres` from the root checkout at the target commit (`deploy/apply-migrations.sh`). |
| `activate` | primary | Installs the unit file from the checkout and the managed drop-in for the new release, restarts `cipherscan-rust.service`, checks it is active and records `health --json`. |
| `status` | both | Read-only summary; on the primary also the last 3 journal lines and `pg_stat_replication`. |
| `rollback` | both | Restores this release's unit, drop-in and checkout, restarts only if this release restarted, removes a release directory it created. |

Arguments are only a release id (`<run id>-<attempt>`), the 40-hex target
commit, the role (which must equal `ROLE` in `/etc/zecblock/indexer-deploy.env`)
and, for `prepare`, the artifact's SHA-256. The unit, every path and the
repository URL are fixed. The unit runs the release named in
`cipherscan-rust.service.d/zz-zecblock-release.conf`; each release directory is
written once and never rewritten, so a rollback only has to repoint the drop-in.
`migrate`, `activate` and `rollback` act only on the latest transaction `prepare`
started on that host (`.deploy-releases/current`), so the key cannot replay an
older release's backups or the state directories of the earlier root workflow.

What the deploy key can still do: it supplies the binary, and the indexer runs
as root, so a stolen key can still get code running as root by staging a
binary. The checksum it passes only protects the transfer. Closing that needs
either a non-root indexer user or a host-side check of the binary against
GitHub (for example an artifact attestation); neither is part of this change.
The checkout, the unit file and the migrations are out of the key's reach: the
helper fetches them itself and accepts only the current main commit.

## Install (owner, once per host)

From a checkout of the reviewed main commit on the operator machine:

```bash
for h in zcash-mainnet zcash-standby; do
  ssh "$h" 'install -d -m 0700 /root/indexer-priv-install'
  scp deploy/priv/zecblock-indexer-deploy-priv deploy/priv/install.sh "$h:/root/indexer-priv-install/"
done
shasum -a 256 deploy/priv/zecblock-indexer-deploy-priv
ssh zcash-mainnet 'bash /root/indexer-priv-install/install.sh primary --dry-run'
ssh zcash-mainnet 'bash /root/indexer-priv-install/install.sh primary'
ssh zcash-standby 'bash /root/indexer-priv-install/install.sh standby --dry-run'
ssh zcash-standby 'bash /root/indexer-priv-install/install.sh standby'
```

`install.sh` prints the helper's SHA-256 (compare it with the local one), keeps
the running indexer as it is (the new drop-in has the same `ExecStart`, checked
after `daemon-reload`; nothing is restarted) and ends by running `check` as
`zecblock-deploy` through sudo.

Undo on a host:

```bash
rm -f /etc/sudoers.d/zecblock-indexer-deploy /usr/local/sbin/zecblock-indexer-deploy-priv /etc/zecblock/indexer-deploy.env
# Put the moved drop-in back, then drop the managed one:
mv /root/cipherscan-rust/.deploy-releases/pre-priv-install-*/*.conf /etc/systemd/system/cipherscan-rust.service.d/
rm -f /etc/systemd/system/cipherscan-rust.service.d/zz-zecblock-release.conf
systemctl daemon-reload
```

## Manual use

The workflow's calls, by hand as `zecblock-deploy` (useful to dry-run the
grant): `sudo -n /usr/local/sbin/zecblock-indexer-deploy-priv check 0-0 <40 hex> primary`
and `... status 0-0 <40 hex> primary`. Neither changes anything.
