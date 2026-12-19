# Ibex Project Notes

Statically typed DSL for columnar DataFrame/TimeFrame manipulation; transpiles to C++23. Spec: `SPEC.md`. Architecture and layout: read `src/*/CMakeLists.txt` and `include/ibex/`.

## Persistent storage
- `/tmp` is disposable. Keep source changes, experiment worktrees, measurements and durable notes in persistent storage. Use Git branches for experiments.
- Do not commit raw benchmark measurements, run logs, profiles, disassemblies, or result dumps; keep them in persistent ignored storage. Commit reusable harnesses and fixtures; document reproduction separately from run output.
- If generated artifacts were accidentally committed in unpushed work, rewrite the offending commits; do not add a deletion-only cleanup commit.

## Commits
- Commit completed, verified changes without waiting for a separate prompt. Stage only the changes from the task unless the user asks for a broader commit.

## Build
- Clang 20, CMake 3.31+, Ninja. `cmake -B build{-release} -G Ninja -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_BUILD_TYPE={Debug,Release}`
- **Always benchmark `build-release/`, not debug.**
- Fast loop: `cmake --build build --target ibex_tests`, then `ctest -LE slow`. Run full `ctest` before finishing parser/lexer/AST/IR/codegen changes.
- E2E: `scripts/ibex-e2e.sh`. Hooks: `scripts/install-hooks.sh`. Format: `scripts/clang-format.sh`. Lint: `scripts/clang-tidy.sh <files>` (`-p <build-dir>` to override; `CLANG_TIDY_BIN` selects the executable). `scripts/tidy-fix.sh <files>` applies fixes (`TIDY_FIX_BUILD_DIR` for a non-default build dir); review the diff and run tests.
- Parquet: separate rebuild via `scripts/ibex-parquet-build.sh`. Public header/runtime changes: rebuild plugins via `scripts/ibex-plugin-build.sh`.
- Fix warnings as they appear.
- **New syntax:** add an .ibex example, update SPEC.md and docs/index.html (keep in sync, no local paths).
- **I/O plugins:** use `import "csv/json/parquet"` in docs unless demonstrating internals.

## Benchmarking
- **Read [MEASURING.md](MEASURING.md) before perf work.**
- Measure hot paths before/after with `benchmarking/compare_ibex_git.sh`; don't infer perf from output.
- Polars comparison: use both `POLARS_MAX_THREADS=1` and default. Keep README baseline in sync.
- Mutating benches: prepare copies outside the timed section.
- Run user-requested bench commands directly and report failures plainly.
