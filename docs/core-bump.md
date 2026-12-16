# Updating sdk-core

The SDK builds against the Temporal Rust core, vendored as a git submodule at `deps/sdk-core`. `CORE_VERSION` names the release tag the submodule must be on, and `scripts/check-core-version.sh` fails if the two disagree.

We pin release tags only, never a branch. The .NET SDK uses the same C bridge, so the tag it pins (`src/Temporalio/Bridge/sdk-core` in temporalio/sdk-dotnet) is a reasonable default for the next bump.

## Checklist

1. See what changed in the C header and the protos:

   ```sh
   scripts/core-header-diff.sh v1.3.0
   ```

   Read the header diff line by line. A changed struct field or callback signature breaks our bindings silently unless the ABI tests catch it, so note each one.

2. Move the submodule and update `CORE_VERSION`:

   ```sh
   git -C deps/sdk-core fetch --depth 1 origin tag v1.3.0
   git -C deps/sdk-core checkout v1.3.0
   echo v1.3.0 > CORE_VERSION
   scripts/check-core-version.sh
   ```

   If the check reports that `deps/Cargo.toml` drifted, copy sdk-core's `[workspace.*]` tables into it again. Our workspace exists to commit a `Cargo.lock`, and member crates inherit those tables from it. Copy a changed toolchain channel into `deps/rust-toolchain.toml` the same way. Then refresh the lockfile from `deps/`:

   ```sh
   cd deps && cargo update --workspace
   ```

   Review the `Cargo.lock` diff: it should only move the dependencies the new core release asks for.

3. Regenerate the Zig protobuf code:

   ```sh
   scripts/list-protos.sh
   zig build gen-proto
   ```

   `list-protos.sh` refreshes `deps/protos.zig`, the list of .proto files to compile. `gen-proto` rewrites `src/proto/` and the `src/proto.zig` index. Review the diff: renamed or removed fields break SDK code that uses them, and the compiler will point at each one.

   `scripts/check-core-version.sh` also checks `CloudOperationsClient.default_version` in `src/client.zig` against `deps/sdk-core/crates/protos/protos/api_cloud_upstream/VERSION`. If `VERSION` moved, update `CloudOperationsClient.default_version` along with its doc comments, `README.md`, `examples/readme/`, and test references, and add an `**Experimental**:` changelog entry per [docs/releasing.md](releasing.md#deprecated-and-experimental-declarations).

4. Update `src/bridge/` for every header change from step 1. Then refresh the struct layout snapshot, which `zig build test` checks against the header:

   ```sh
   scripts/update-abi-snapshot.sh
   ```

   The `src/bridge_abi.txt` diff shows every struct whose size or field offsets moved. Each one needs a matching change in the code that builds or reads it.

   Re-check that the core still never calls a custom slot supplier's `free` callback (`crates/sdk-core-c-bridge/src/worker.rs`: `Drop for CustomSlotSupplierCallbacks`, and how the core holds the callbacks). `src/bridge/slot_supplier.zig` sets `free` to a function that only counts its calls, because `bridge.Worker` owns and frees the adapter itself; if the core starts calling `free`, ownership must move to it, and the test "a worker whose custom activity supplier grants one slot runs two activities one after the other" in `src/worker.zig`, which expects no call, fails.

5. Run `zig build test` (it rebuilds the core with cargo) and the integration tests against a dev server.

6. Commit the submodule move, `CORE_VERSION`, the regenerated code and the bridge changes together, with the old and new tags in the commit message.

7. After the bump lands on main, publish core bundles for the new release and pin them. Until then, a checkout still builds (cargo builds the core), but a fetched package fails with `no prebuilt core for <target> at sdk-core <new version>`, and release.yml refuses to release.

   1. Dispatch `.github/workflows/core-bundles.yml` on main with `revision` 1, first as a dry run, then with `dry_run` off.
   2. Replace the old `core-<old version>-<target>` entries in `build.zig.zon` with the entries the run's summary lists, one per tier 1 target.
   3. Land the pins, and check that `scripts/release-preflight.sh` no longer reports `core-pins`.

   [releasing.md](releasing.md) describes the workflow and the rest of the release sequence.

Step 4 refers to code that doesn't exist yet. Update this file when the bridge task lands.
