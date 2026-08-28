# Magrathea Object Storage Admin — Visual Token Mapping (scaffolding)

Baseline: `BJL-FE-ADMIN-PANEL-GRAPHICS-001` (EP-7 Admin Panel Graphics Revision)
Owner of restyle implementation: `frontend-ui-coder` (this doc is scaffolding, not implementation)

The admin panel currently consumes the shell theme through `--shell-*` variables
(`packages/product-shell/src/theme.css`) and maps them into `apps/object-storage-admin/src/style.css`
(`--bg-primary`, `--accent`, `--danger`, etc.). The graphics revision adopts the Magrathea
production visual system tokens (`magrathea-tokens.css`, copied locally at
`public/assets/magrathea-tokens.css`) and the forge-icons-v3 glossy icons.

## Current wiring (before restyle)

`theme.css` (product-shell) `:root` defines: `--shell-brand #0f6564`, `--shell-surface-canvas #f4f6f8`,
`--shell-surface #ffffff`, `--shell-text #18212f`, `--shell-text-muted #596779`, `--shell-border #d4dae3`,
`--shell-focus #7357d9`, `--shell-positive #147a55`, `--shell-warning #8a5200`, `--shell-danger #a52c45`,
`--shell-info #16658c`, `--shell-brand-soft #dcefed`, `--shell-on-brand #ffffff`, radii/spaces, plus a
`dark` appearance block.

`apps/object-storage-admin/src/style.css` maps:
```
--bg-primary: var(--shell-surface-canvas);
--bg-secondary: var(--shell-surface-raised);
--bg-card: var(--shell-surface);
--bg-card-hover: var(--shell-brand-soft);
--border-glass: var(--shell-border);
--text-primary: var(--shell-text);
--text-secondary: var(--shell-text-muted);
--text-muted: var(--shell-text-muted);
--accent: var(--shell-brand);
--accent-teal: var(--shell-info);
--danger: var(--shell-danger);
```

Icons are inline SVG paths in `packages/product-shell/src/components/ShellIcon.vue`
(icon ids: overview, activity, layers, checklist, gauge, operations, settings, documentation,
information, warning/error, menu, close, chevron-down, sun, moon, system, check, empty) and the
extension navigation in `packages/object-storage-extension/src/extension.ts` references those ids
(nav groups: activity/layers/settings; pages: overview/activity/gauge/operations/layers/settings/checklist).

## Adopted Magrathea tokens → proposed mapping

| Adopted token (`magrathea-tokens.css`) | Value | Proposed shell/`style.css` target | Current value | Change |
|---|---|---|---|---|
| `--canvas` | `#eef3ef` | `--shell-surface-canvas` | `#f4f6f8` | adopt |
| `--surface` | `#ffffff` | `--shell-surface` / `--shell-surface-raised` | `#ffffff` | keep |
| `--surface-soft` | `#f6f9f7` | `--shell-surface-subtle` | `#eef1f5` | adopt |
| `--ink` | `#10282b` | `--shell-text` | `#18212f` | adopt |
| `--ink-soft` | `#334e50` | `--shell-text-muted` (secondary) | `#596779` | adopt |
| `--ink-muted` | `#5d7272` | `--shell-text-muted` (muted) | `#596779` | adopt |
| `--line` | `#d4dfda` | `--shell-border` | `#d4dae3` | adopt |
| `--line-strong` | `#aebfba` | `--shell-border-strong` | `#aeb8c7` | adopt |
| `--accent` | `#0c776e` | `--shell-brand` | `#0f6564` | adopt |
| `--accent-strong` | `#075f59` | `--shell-brand-hover` / focus | `#173b3f` | adopt |
| `--accent-soft` | `#d9f0eb` | `--shell-brand-soft` | `#dcefed` | adopt |
| `--night` | `#08282d` | new `--shell-night` (dark header) | none | add |
| `--night-deep` | `#041a1f` | new `--shell-night-deep` | none | add |
| `--night-ink` | `#f2faf7` | new `--shell-night-ink` | none | add |
| `--focus-on-light` | `#075f59` | `--shell-focus` (light focus) | `#7357d9` | adopt |
| `--focus-on-dark` | `#ffbd4a` | new `--shell-focus-on-dark` | none | add |
| `--signal` | `#b66c15` | new `--shell-signal` | none | add |
| `--danger` | `#8d3432` | `--shell-danger` | `#a52c45` | adopt |
| `--planned-bg`/`--planned-ink` | `#f6f0e6`/`#674915` | new `--shell-planned-bg`/`--shell-planned-ink` | none | add |
| radii `--radius-small`/`--radius-medium` | `0.25rem`/`0.42rem` | `--shell-radius-sm`/`--shell-radius` | `0.5rem`/`0.75rem` | adopt |
| spaces `--space-1..6` | `0.25..2rem` | `--shell-space-1..6` | same | keep/align |

Notes:
- Keep the dark appearance block in `theme.css`; map adopted tokens into both light and dark
  variants (e.g. `--accent` in dark becomes a lighter teal, `--danger`/`--signal` remain legible).
- Focus contract (REQ-ADMIN-023): `focus-on-light #075f59` on light surfaces, `focus-on-dark #ffbd4a`
  on the night global bar; keep 3px outline + offset.
- The `--shell-*` names are the shell's stable contract; frontend-ui-coder should re-point their
  values to the adopted Magrathea tokens (or define the adopted tokens directly and alias `--shell-*`
  to them) rather than renaming `--shell-*` identifiers, to avoid breaking shared shell components.

## Icon adoption plan (forge-icons-v3, local copies)

Glossy SVG icons copied at `public/assets/forge-icons-v3/icons/{semantic,custom}/`.
Proposed mapping to admin navigation/page icons (semantic intent over exact geometry):

| Admin icon id (current) | forge-icons-v3 candidate | Local path | Intended role |
|---|---|---|---|
| `overview` (dashboard) | `semantic/repository/glossy.svg` or custom `check-status` | `assets/forge-icons-v3/icons/semantic/repository/glossy.svg` | dashboard identity |
| `activity` (health group / backend) | custom `commit` / `check-status` | `assets/forge-icons-v3/icons/custom/commit.svg` | health pulse |
| `layers` (storage group / disk-sets) | custom `collection` / `directory` | `assets/forge-icons-v3/icons/custom/collection.svg` | storage topology |
| `gauge` (backend/devices) | custom `check-status` | `assets/forge-icons-v3/icons/custom/check-status.svg` | device status |
| `operations` (data-hygiene/diagnostics) | custom `refresh` / `commit` | `assets/forge-icons-v3/icons/custom/refresh.svg` | operations |
| `settings` (configuration group) | `semantic/settings/glossy.svg` | `assets/forge-icons-v3/icons/semantic/settings/glossy.svg` | configuration |
| `checklist` (policy-validation) | custom `check-status` | `assets/forge-icons-v3/icons/custom/check-status.svg` | validate |
| `documentation` (docs nav) | custom `file` / `directory` | `assets/forge-icons-v3/icons/custom/file.svg` | docs |
| `users` (planned) | `semantic/users/glossy.svg` | `assets/forge-icons-v3/icons/semantic/users/glossy.svg` | planned members |
| `cli` (planned) | `semantic/cli/glossy.svg` | `assets/forge-icons-v3/icons/semantic/cli/glossy.svg` | planned CLI |
| `codebase` (planned) | `semantic/codebase/glossy.svg` | `assets/forge-icons-v3/icons/semantic/codebase/glossy.svg` | planned codebase |
| forge identity / brand mark | `magrathea-orbit.svg` or custom `forge-orbit` | `assets/magrathea-orbit.svg` / `assets/forge-icons-v3/icons/custom/forge-orbit.svg` | product identity |

Implementation options for frontend-ui-coder (choose one, preserve a11y + existing component
structure per scope):
- Keep `ShellIcon.vue` inline SVG as-is for chrome icons and layer forge-icons-v3 glossy SVGs
  only where the admin panel needs glossy semantics (nav groups, page identities); OR
- Introduce a small local `ShellGlossyIcon.vue` or a sprite referencing `public/assets/...` for
  the adopted icons, keeping existing icon ids as the stable contract.
- The admin panel may need new glossy icons where none exist (e.g. bucket, object, storage-policy,
  disk-set, backend, health) — create them in the same glossy style locally and add to provenance.

## Scaffolded (done here) vs left for frontend-ui-coder

Scaffolded (frontend-scaffolder):
- `public/assets/forge-icons-v3/` — copied icons + `icon-provenance.json` (17 icons, SHAs verified)
- `public/assets/magrathea-orbit.svg` + `magrathea-orbit.provenance.json` — copied artwork
- `public/assets/magrathea-tokens.css` — adopted design tokens (local static resource)
- `public/assets/ASSET-PROVENANCE.md` — provenance doc
- `public/assets/TOKEN-MAPPING.md` — this mapping

Left for frontend-ui-coder (implementation, not scaffolding):
- Wiring the adopted tokens into `theme.css` and `apps/object-storage-admin/src/style.css`
- Applying forge-icons-v3 glossy icons to nav/page components (and any new glossy icons)
- Full visual restyle of the admin panel surfaces (nav, docs-viewer, cards, tables, i18n intact)
- No App.vue / component logic change was made here (scaffolding only).
