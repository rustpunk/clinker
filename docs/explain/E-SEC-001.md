# Error E-SEC-001: Path security violation (escape, symlink, etc.)

## What it means

A configured input, output, schema, or module path failed Clinker's filesystem containment check. Common triggers include:

- A relative path traverses above its base directory with `..` (e.g., `out/pending/../data.csv` or `../../secret.csv`).
- An absolute, root-relative (`\x`), drive-rooted (`C:\x`), drive-relative (`C:x`), or UNC/verbatim path is used when absolute paths are not explicitly opted into.
- A path component resolves through a symlink or Windows junction that escapes the permitted base directory.
- At runtime, opening or staging an output path encounters a symlink/escape or would overwrite an existing file without overwrite authorization.

## Example

```yaml
# Rejected: parent-directory traversal escapes the base directory
nodes:
  - type: source
    name: src
    config:
      name: orders
      type: csv
      path: ../outside/orders.csv
      schema:
        - name: id
          type: int
  - type: sink
    name: out
    input: src
    config:
      name: out
      type: csv
      path: out/orders.csv
```

Corrected:

<!-- explain-test: expect-clean -->
```yaml
nodes:
  - type: source
    name: src
    config:
      name: orders
      type: csv
      path: ./orders.csv
      schema:
        - name: id
          type: int
  - type: sink
    name: out
    input: src
    config:
      name: out
      type: csv
      path: ./out/orders.csv
```

## How to fix

- Keep configured paths relative to the pipeline's base directory and remove `..` segments that escape it.
- Avoid symlinks or junctions that redirect inside a configured base directory to targets outside it.
- If an external path is intentional and trusted, opt in explicitly through the runtime's absolute-path allowance rather than embedding escaping traversals.
- For existing output files rejected by overwrite protection, pass `--force` or configure `if_exists: overwrite` when replacing the file is intended.

## Technical context

`E-SEC-001` is registered as an active `Error` in `crates/clinker-core-types/src/diagnostic.rs`. It is emitted by:

- `crates/clinker-plan/src/security.rs` (`validate_path` and `check_overwrite`) during path containment and overwrite checks.
- `crates/clinker-exec/src/output/open.rs` and `crates/clinker-exec/src/output/staging.rs` when runtime output opening or staging detects a path-security violation.

Note: `explain-examples` only runs in-memory `parse_config` + `CompileContext::default()` without running the filesystem path-validation pass, so the rejected example above omits `expect-code`.

## See also

- [E330](./E330.md) — spill directory filesystem checks
- [E334](./E334.md) — spill and staging directory collision
- [E337](./E337.md) — staging target already exists
