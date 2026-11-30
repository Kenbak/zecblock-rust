"""Audit the lockfile; permit listed advisories only while their guard holds."""
import os
import re
import subprocess
from pathlib import Path

# Cargo locks the optional drivers of SQLx even when they are disabled: MySQL
# brings RSA and SQLite brings libsqlite3-sys. This PostgreSQL-only binary
# disables SQLx default features, so neither is built. Never silently carry
# these exceptions into a build that enables one; the graph check below fails.
UNCOMPILED_EXCEPTIONS = {
    "rsa": ["RUSTSEC-2023-0071"],
    "libsqlite3-sys": ["RUSTSEC-2026-0459"],
    # postcard (via zakura-chain's FROST/reddsa crates) locks heapless 0.7 for
    # its optional `heapless` feature, which nothing here enables. The 2026-11-18
    # heapless unsoundness advisories are fixed only in 0.9.4+.
    "heapless": [
        "RUSTSEC-2026-0574", "RUSTSEC-2026-0575", "RUSTSEC-2026-0576",
        "RUSTSEC-2026-0577", "RUSTSEC-2026-0578", "RUSTSEC-2026-0579",
        "RUSTSEC-2026-0580", "RUSTSEC-2026-0581", "RUSTSEC-2026-0582",
    ],
}

# curve25519-dalek 4.x reaches the build through zakura-chain (x25519-dalek 2.0
# and ed25519-zebra 4.2), which require ^4; the fix is only in 5.1.0. In 4.0.0
# through 4.1.3 the affected AVX-512 backend is compiled only when the build
# script detects a nightly rustc (it then emits `cfg(nightly)`). A stable,
# pinned toolchain without backend or nightly cfg overrides is unaffected.
STABLE_TOOLCHAIN_EXCEPTIONS = {
    "curve25519-dalek": (["RUSTSEC-2026-0620"], re.compile(r"4\.(0\.\d+|1\.[0-3])")),
}


def stable_toolchain_problems():
    problems = []
    toolchain = Path("rust-toolchain.toml").read_text()
    channel = re.search(r'^channel\s*=\s*"([^"]+)"', toolchain, re.M)
    if not channel or not re.fullmatch(r"\d+\.\d+(\.\d+)?", channel.group(1)):
        problems.append("rust-toolchain.toml must pin a numbered stable release")
    release = re.search(r"^release: (\S+)", subprocess.check_output(["rustc", "-vV"], text=True), re.M)
    if not release or "-" in release.group(1):
        problems.append("rustc is not a stable release")
    flag_sources = {name: os.environ.get(name, "") for name in
                    ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CARGO_BUILD_RUSTFLAGS")}
    for config in (Path(".cargo/config.toml"), Path(".cargo/config")):
        if config.exists():
            flag_sources[str(config)] = config.read_text()
    for source, flags in flag_sources.items():
        if "nightly" in flags or "curve25519_dalek" in flags:
            problems.append(f"{source} overrides nightly or curve25519-dalek cfg")
    return problems


graph = subprocess.check_output(
    ["cargo", "tree", "--locked", "--target", "all", "--edges", "normal,build",
     "--prefix", "none", "--format", "{p}"], text=True
)
compiled = graph.splitlines()
for crate, advisories in UNCOMPILED_EXCEPTIONS.items():
    if any(line.startswith(f"{crate} v") for line in compiled):
        raise SystemExit(f"{crate} entered the compiled graph; remove it or resolve {', '.join(advisories)}")

for crate, (advisories, versions) in STABLE_TOOLCHAIN_EXCEPTIONS.items():
    locked = {line.split()[1][1:] for line in compiled if line.startswith(f"{crate} v")}
    if not locked:
        continue
    unexpected = sorted(v for v in locked if not versions.fullmatch(v))
    if unexpected:
        raise SystemExit(f"{crate} {', '.join(unexpected)} is outside the reviewed range; re-check {', '.join(advisories)}")
    problems = stable_toolchain_problems()
    if problems:
        raise SystemExit(f"{crate} exception for {', '.join(advisories)} needs a stable build: {'; '.join(problems)}")

exceptions = [*UNCOMPILED_EXCEPTIONS.values(), *(a for a, _ in STABLE_TOOLCHAIN_EXCEPTIONS.values())]
ignored = [arg for advisories in exceptions for advisory in advisories for arg in ("--ignore", advisory)]
subprocess.run(["cargo", "audit", "--deny", "unsound", *ignored], check=True)
