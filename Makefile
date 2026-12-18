.PHONY: build test lint format run

build:
	cargo build --release --locked

test:
	cargo test --locked

lint:
	cargo fmt --check
	cargo clippy --all-targets --locked -- -D warnings

format:
	cargo fmt

run:
	cargo run
