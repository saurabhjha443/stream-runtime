# Contributing

Thanks for helping. Bug reports, fixes, tests and documentation are all welcome.

## Before you start

For anything bigger than a small fix, please open an issue first so we can agree on the approach. Report security problems privately, as described in [SECURITY.md](SECURITY.md).

## Working on a change

1. Fork the repository and create a branch from `main`.
2. Make the change and add a test. A bug fix should come with a test that fails without it.
3. Run the same checks as CI:

   ```sh
   cargo fmt --all --check
   cargo clippy --workspace --all-targets --locked -- -D warnings
   RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
   cargo test --workspace --locked
   ```

4. If you touched the buffer in `shared.rs`, also run the model checks:

   ```sh
   RUSTFLAGS="--cfg stream_runtime_loom" cargo test -p stream-runtime --test loom --release
   ```

5. Add a line to `CHANGELOG.md` under "Unreleased" for any change a user would notice.
6. Open a pull request. Keep it focused on one change.

## Rules of the codebase

- The minimum supported Rust version is 1.85. CI checks it.
- `unsafe` code is forbidden, and every public item needs documentation.
- A promise in the crate docs must say where it stops. Do not add a guarantee you cannot test.
- No user code (`Event::size`, `Drop` of events, observer callbacks) may run while the buffer lock is held.

By contributing you agree that your work is licensed under the Apache-2.0 license of this project.
