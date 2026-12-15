# SPDX-License-Identifier: MIT

.PHONY: fmt fmt-check lint doc test build-release pre-push

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

lint:
	cargo clippy --all-targets --all-features -- -D warnings

doc:
	RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

test:
	cargo test --all-targets --all-features

build-release:
	RUSTFLAGS="-D warnings" cargo build --release --all-features

pre-push: fmt-check lint doc test build-release
