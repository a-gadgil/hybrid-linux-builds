# hybrid-linux-builds

Artifact-agnostic build repository producing both **static binaries (`dist/`)** and minimal **`FROM scratch` OCI images** from the same source tree.

## Structure
- `src/` — Source code per stack
- `dist/` — Compiled static binaries (gitignored)
- `Makefile` — Reproducible build targets
- `Containerfile` — Minimal OCI wrapper targeting `dist/` artifacts
