# SigmaOS-dbus Component Wiki

D-Bus-compatible message bus: method-call/signal routing, name ownership, activation, match rules

## Overview

SigmaOS-dbus is a SigmaOS component. **Language:** rust · **Kind:** component

**Provides:** `dbus` `sigmaos-dbus`

**Depends on:** (none)

**License:** GPL-3.0-or-later · **Maturity:** beta

**Test evidence:** Inline unit tests cover bus-name/object-path/interface validation, message routing, service activation

## Engineering principles

SigmaOS components follow fleet-wide rules: single responsibility,
fail-fast errors, secure defaults, SOLID/GRASP, DRY/KISS/YAGNI,
AAA + FIRST testing, SigmaOS identity only, GPL-3.0-or-later, and
`#![forbid(unsafe_code)]` outside kernel/driver modules.

## Development & verification

Run the build/test/lint gates before committing:

```sh
cargo build
cargo test
cargo clippy -- -D warnings
cargo fmt --check
```

See `AGENTS.md` and `COMPONENT.toml` for the full contract and agent rules.

## Roadmap

**Next milestone:** Wire-format codec and unix-socket transport

## See Also

- [Home](Home.md)
- [SigmaOS connector](https://github.com/AaryanSinghChauhan09/SigmaOS) — fleet registry and hub

---

*This page summarizes registry metadata; implementation details are established from the component repository's source, CI, and release evidence.*
