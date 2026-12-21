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
| `activate` | primary | Installs the unit file from the checkout and the managed drop-in for the new release, stops `cipherscan-rust.service`, waits up to 30 s for the writer lock (`/run/cipherscan-indexer.lock`) to be free, starts it, checks it is active and records `health --json`. |
| `status` | both | Read-only summary; on the primary also the last 3 journal lines and `pg_stat_replication`. |
| `rollback` | both | Restores this release's unit, drop-in and checkout, restarts only if this release restarted, removes a release directory it created. |

Arguments are only a release id (`<run id>-<attempt>`), the 40-hex target
commit, the role (which must equal `ROLE` in `/etc/zecblock/indexer-deploy.env`)
and, for `prepare`, the artifact's SHA-256. The unit, every path and the
repository URL are fixed. The unit runs the release named in
`cipherscan-rust.service.d/zz-zecblock-release.conf`; each release directory is
written once and never rewritten, so a rollback only has to repoint the drop-in.
A release id is used once: `prepare` creates `.deploy-releases/<id>/`
atomically and records the target commit, the artifact SHA-256 and the release
directory there before it changes anything. `migrate`, `activate` and
`rollback` act only on the host's latest transaction (`.deploy-releases/current`),
only for its recorded target, and never on a closed one: the next `prepare`
closes its predecessor and a rollback closes its own. A new `prepare` is refused
while the previous transaction is unfinished (changed but neither rolled back,
activated on the primary, nor prepared on the standby). The key therefore cannot
replay an older release's backups or binary, nor the state directories of the
earlier root workflow, and a rollback only ever deletes the release directory
its own `prepare` created.

The helper also:
- re-executes itself under `env -i` (fixed `PATH`, `HOME=/root`, `LC_ALL=C`),
  runs with `bash -p`, and runs git with `GIT_CONFIG_GLOBAL=/dev/null`,
  `GIT_CONFIG_NOSYSTEM=1`, `GIT_TERMINAL_PROMPT=0`;
- requires the checkout, `.git`, `deploy/`, `schema/` and `.deploy-releases/` to be
  root-owned and not group/other-writable, and `.env` to be root 0600;
- never executes `.env`: the database name is parsed from `DATABASE_URL`
  (no password on a command line), and the post-restart health check runs
  through `systemd-run -p EnvironmentFile=` with its stderr kept in the state
  directory;
- reads the staged artifact through `timeout 120` and `head -c` (cap + 1 byte),
  so a FIFO or a link to `/dev/zero` can neither hold the lock nor fill the disk,
  and refuses to prepare with less than 2 GiB free;
- logs every invocation with `logger -t zecblock-indexer-deploy-priv`
  (sudo user, action, release, target, role, artifact SHA-256, refusals).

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

`install.sh` takes exactly `<primary|standby>` and optionally `--dry-run`
(anything else is a usage error). It runs every check before its first change:
deploy user and home, database role and (standby) unit disabled and inactive,
checkout ownership and modes, `/etc/zecblock` ownership, the sudoers line
(`visudo -cf`), the running `ExecStart`, and the content of every drop-in that
sets `ExecStart=`: such a drop-in may hold only comments, blank lines,
`[Service]`, `ExecStart=` and the one `ExecStart` the unit runs now, otherwise
the script refuses. `--dry-run` stops after the checks. Then it installs the
helper, the config (creating `/etc/zecblock` 0700 only if absent; an existing
directory is never re-moded) and the staging directory; writes the managed
drop-in, reloads and verifies that `systemctl show` (without runtime counters
and timestamps) is unchanged; moves the old release drop-ins to
`/root/cipherscan-rust/.deploy-releases/pre-priv-install-<UTC>/`, reloads and
verifies again (on any difference it puts everything back); installs the
sudoers file last; and runs `check` as `zecblock-deploy` through sudo. Nothing
is restarted. It prints the helper's SHA-256; compare it with the local one.

Undo on a host. **Valid only before the first release through the helper**:
after one, the moved drop-in names an older build than the one running, and the
checkout has moved on. After a helper release, undo means removing the sudo
grant (first line) and leaving the managed drop-in in place.

```bash
rm -f /etc/sudoers.d/zecblock-indexer-deploy
rm -f /usr/local/sbin/zecblock-indexer-deploy-priv /etc/zecblock/indexer-deploy.env
# Put the moved drop-in back, then drop the managed one:
mv /root/cipherscan-rust/.deploy-releases/pre-priv-install-*/*.conf /etc/systemd/system/cipherscan-rust.service.d/
rm -f /etc/systemd/system/cipherscan-rust.service.d/zz-zecblock-release.conf
systemctl daemon-reload
systemctl show -p ExecStart -p DropInPaths cipherscan-rust.service   # must name the same build as before
```

`deploy/check-indexer-health.sh` (the optional health timer) now defaults
`INDEXER_BIN` to the binary the unit's `ExecStart` runs, so it follows releases;
`target/release/cipherscan-indexer` is only the fallback. Do not enable
`cipherscan-rust-health.timer` on a passive standby. If it runs there anyway,
it exits 0 without alerting while `cipherscan-rust.service` is inactive and
disabled; an inactive unit that is still enabled (a stopped primary) still alerts.

## Collectors follow the release

Collectors (`cipherscan-*` units under `/opt/cipherscan-*`) must run the live
indexer's build. After the `deploy` job succeeds, the workflow's `collectors` job
puts the same CI binary on every host in `COLLECTOR_HOSTS`: a dry run on all of
them first, then one host at a time, stopping at the first failure. It cannot
roll back or restart the live indexer. If it fails, fix the host and use "Re-run
failed jobs"; hosts that already run the build are left alone.

The root side is `/usr/local/sbin/zecblock-collectors-deploy-priv`, which runs a
root-owned copy of `deploy/deploy-indexer-artifact.py`. Each replaced binary is
kept beside the new one as `cipherscan-indexer.before-<old sha256[:12]>`.

Install once per host, and again when either file changes:

```bash
ssh "$h" 'install -d -m 0700 /root/collectors-priv-install'
scp deploy/priv/zecblock-collectors-deploy-priv deploy/priv/install-collectors.sh \
  deploy/deploy-indexer-artifact.py "$h:/root/collectors-priv-install/"
ssh "$h" 'bash /root/collectors-priv-install/install-collectors.sh --dry-run'
ssh "$h" 'bash /root/collectors-priv-install/install-collectors.sh'
```

A host without the `zecblock-deploy` user also needs `--deploy-key <file>` with
the public half of the workflow's key. Then set two repository secrets:
`COLLECTOR_HOSTS` (one address per line, primary first) and
`COLLECTOR_KNOWN_HOSTS` (their verified host keys). Until `COLLECTOR_HOSTS`
exists the job only prints a warning.

Undo on a host: `rm -f /etc/sudoers.d/zecblock-collectors-deploy /usr/local/sbin/zecblock-collectors-deploy-priv`.

## Stuck transaction

`prepare` refuses to start while the host's previous transaction changed
something and was neither rolled back, activated (primary) nor prepared
(standby), for example after a workflow run was killed before its rollback
step. The refusal prints the command to recover, which is:

```bash
sudo -n /usr/local/sbin/zecblock-indexer-deploy-priv rollback <id> $(cat /root/cipherscan-rust/.deploy-releases/<id>/target) <role>
```

run as `zecblock-deploy` (or as root). If that rollback cannot complete, root
restores the unit file, `cipherscan-rust.service.d/zz-zecblock-release.conf`
and the checkout by hand from the backups in `.deploy-releases/<id>/`
(`unit.previous`, `dropin.previous`, `source.previous`), checks
`systemctl show -p ExecStart cipherscan-rust.service`, and then closes the
transaction with
`touch /root/cipherscan-rust/.deploy-releases/<id>/rollback.done /root/cipherscan-rust/.deploy-releases/<id>/closed`.

## Manual use

The workflow's calls, by hand as `zecblock-deploy` (useful to dry-run the
grant): `sudo -n /usr/local/sbin/zecblock-indexer-deploy-priv check 0-0 <40 hex> primary`
and `... status 0-0 <40 hex> primary`. Neither changes anything.
