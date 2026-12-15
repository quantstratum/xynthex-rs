<!-- SPDX-License-Identifier: MIT -->

# Global rules for xynthex-rs

Rules for writing Rust in `xynthex-rs`, the official pure-Rust client
library for the Xynthex exchange across REST, WebSocket, FIX 4.4, SBE
Order Entry (FIXP), and SBE Market Data. `make pre-push` enforces what a
tool can check; review enforces the rest.

---

## Language and writing

- Everything in English: code, comments, docs, commit messages, PR
  descriptions, and issue text.
- No em dashes or en dashes in prose, and no hyphen joining two clauses.
  Use a period, a colon, or a semicolon. Hyphens stay valid in code,
  paths, CLI flags, compound words, and Markdown list markers.
- Every file starts with its MIT SPDX line:
  `// SPDX-License-Identifier: MIT` in Rust, `# SPDX-License-Identifier:
  MIT` in TOML, YAML, `.gitignore`, shell, and Makefiles, and
  `<!-- SPDX-License-Identifier: MIT -->` in Markdown.

---

## Panics: only in tests

Panics are allowed ONLY in tests: `#[cfg(test)]` modules and integration
tests under `tests/`. Library code never panics. A malformed frame, a
truncated SBE buffer, an invalid FIX checksum, a hostile peer, or an
unexpected HTTP status is always a typed error (`Error`), never a panic.

Forbidden outside tests:

- `unwrap()`, `expect()`, and `unwrap_unchecked()` on `Option` and
  `Result`.
- `panic!`, `unreachable!`, `todo!`, and `unimplemented!`.
- Runtime `assert!`, `assert_eq!`, `assert_ne!`, and `debug_assert*!`.
  Compile-time `const _: () = { assert!(...); };` checks fail the build,
  not the process, and are allowed.
- Unchecked indexing or slicing: `buf[i]`, `buf[a..b]`, `map[&key]`. Use
  `.get()`, `.get_mut()`, `.split_at_checked()`, `.first()`,
  `chunks_exact`, and pattern matching.
- APIs that panic on a violated precondition: `split_at`,
  `copy_from_slice` on unproven lengths, `Vec::remove` / `insert` out of
  range, and integer `/` or `%` with a divisor that can be zero.
- Arithmetic that can overflow on lengths, offsets, sequence numbers, and
  counts: use `checked_add`, `checked_sub`, `checked_mul`, and
  `checked_div`.
- Truncating `as` casts on values that may be out of range: use
  `TryFrom` / `TryInto` and return a typed error.

How the lint configuration enforces it:

- `[lints.rust]` in `Cargo.toml` sets `unsafe_code = "forbid"` and
  `missing_docs = "deny"`.
- `[lints.clippy]` in `Cargo.toml` denies `unwrap_used`, `expect_used`,
  `indexing_slicing`, `panic`, `todo`, `unimplemented`, `dbg_macro`,
  `print_stdout`, and `print_stderr`.
- `make lint` runs `cargo clippy --all-targets --all-features -- -D
  warnings`.
- `clippy.toml` enables `allow-unwrap-in-tests`, `allow-expect-in-tests`,
  `allow-indexing-slicing-in-tests`, and `allow-panic-in-tests` for
  `#[test]` functions. Test helper modules carry an explicit
  `#[allow(...)]` only under `#[cfg(test)]`.
- Any `#[allow]` or `#[expect]` for `unwrap_used`, `expect_used`,
  `panic`, or `indexing_slicing` on non-test code is a review blocker.

---

## Compiler Attributes

### `#[must_use]`
- Every pure function, constructor, codec encoder/decoder, and value
  conversion carries `#[must_use]`.

### `#[inline]` / `#[cold]`
- `#[inline]`: accessors, newtype conversions, and small wire helpers.
- `#[cold]` / `#[inline(never)]`: error construction paths when needed.

### `#[repr]`
- `#[repr(u8)]` or `#[repr(u16)]` on enums with stable wire codes
  (`ReasonCode`, SBE scope, side, TIF, order type, and FIXP flow type).
- No `#[repr(C)]` wire structs and no transmutes: wire fields are read
  and written explicitly with little-endian or big-endian byte helpers.

### `#[derive]` order
```text
Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default
```
followed by `serde::Serialize`, `serde::Deserialize`, and
`thiserror::Error` last. Derive only what is meaningful for the type.

### `#[non_exhaustive]`
- Public error enums (`Error`) and protocol enums that may grow with
  future exchange schema versions carry `#[non_exhaustive]`.

---

## Type Safety & Numeric Exactness

- Never use `f64` or `f32` for prices, quantities, positions, cash
  amounts, or fees.
- Prices in ticks use `Ticks(u128)`.
- Quantities in lots use `Lots(u64)`.
- Signed positions in lots use `SignedLots(i64)`.
- Cash amounts in quanta use `CashQuanta(i128)`.
- Exact scaled decimal wire values use `Dec128 { lo: u64, hi: i64, scale: u8 }`
  in SBE and exact decimal strings in REST/WS JSON and FIX 4.4.
- Wire numeric IDs (`u64`, `u128`, `i64`, `i128`) in REST and WebSocket
  JSON are serialized as exact decimal strings, never JSON floats.
- No magic numbers: declare named constants for framing headers, SBE
  schema IDs, schema versions, template IDs, block lengths, and limits.

---

## Arithmetic

- All frame lengths, buffer offsets, group counts, and sequence numbers
  use checked arithmetic (`checked_add`, `checked_sub`, `checked_mul`).
- Validate frame and block lengths once at the boundary before decoding
  fields.

---

## Error Handling

- Use `thiserror` with a single `#[non_exhaustive]` public `Error` enum.
- No `anyhow`, no `Box<dyn std::error::Error>` in public signatures, and
  no stringly-typed error paths where a structured variant applies.
- Error messages are lowercase and include the offending value (for
  example: `"invalid sbe schema id: expected 22617, got 99"`).
- Use `.ok_or()` / `.ok_or_else()` to convert `Option` to `Result`.

---

## Unsafe Code

- `#![forbid(unsafe_code)]` is set in `Cargo.toml` and `src/lib.rs`.
- Zero `unsafe` code is permitted anywhere in the repository.

---

## Logging and Output

- Library code never prints to stdout or stderr (`print_stdout`,
  `print_stderr`, `dbg_macro` are denied).
- Never log or expose API tokens, credentials, or secrets in `Debug`
  output or error messages.

---

## Documentation

- `missing_docs = "deny"`: every `pub` item has a `///` doc comment with
  a concise summary and `# Errors` on fallible functions.
- `make doc` builds with `RUSTDOCFLAGS="-D warnings"`.
- Doc examples compile or use `no_run` with `?`, never `.unwrap()`.

---

## Testing

- Place unit tests next to the code in `#[cfg(test)] mod tests` and
  integration or loopback tests under `tests/`.
- Test names describe the behaviour being verified.
- Every codec (REST JSON, WS frames, FIX 4.4 framing/checksum/messages,
  FIXP, SBE-MD, and SBE-OE) has round-trip and malformed-input tests
  verifying exact byte offsets, block lengths, and error handling.
- Loopback mock-server tests verify the async REST client end to end.

---

## Pre-Submission Checklist

All checks in `make pre-push` must pass with zero warnings and zero
failures:

- `make fmt-check` (`cargo fmt --all -- --check`)
- `make lint` (`cargo clippy --all-targets --all-features -- -D warnings`)
- `make doc` (`RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features`)
- `make test` (`cargo test --all-targets --all-features`)
- `make build-release` (`RUSTFLAGS="-D warnings" cargo build --release --all-features`)
- Every file begins with its MIT SPDX header.
- No `unwrap`, `expect`, `panic!`, `todo!`, `unimplemented!`, unchecked
  indexing, or `f64` monetary values outside tests.

---

## DO NOT

- Panic outside tests.
- Add `unsafe` code anywhere.
- Use `f64` or `f32` for prices, quantities, cash, or fees.
- Use `println!`, `eprintln!`, `dbg!`, or `anyhow`.
- Log or print API tokens or credentials.
- Commit secrets, keys, or personal data.
