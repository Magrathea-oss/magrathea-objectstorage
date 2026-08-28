# Magrathea UI — Local Static Asset Provenance

Baseline: `BJL-FE-ADMIN-PANEL-GRAPHICS-001` (EP-7 Admin Panel Graphics Revision, frontend slice)
Workflow: bdd-java · Agent: frontend-scaffolder (scaffolding only)

This directory is the local static-resource copy of the Magrathea production visual
system for the Object Storage admin panel (`apps/object-storage-admin`). Assets are
copied **locally** into `magrathea-ui` with provenance and are **never** runtime-
referenced from the magrathea-git repository (per AGENTS.md B.6 and repo separation).

## Source

Template: `graphical-web-frontend` V3 (Magrathea forge production visual system)
Source repo: `magrathea/git/graphical-web-frontend`
Source commit: `4804bc421f29df3741e05dfc703977f8f987ec35` (HEAD `5ee5f01` at copy time)
Source `style.css` SHA-256: `fee3d79e0f553409aff47ed7492264e77934928ac41986c41496284512a88d48`
Copy date: 2026-08-27 · Copy agent: frontend-scaffolder

## Asset inventory (local copies)

| Asset | Local path | SHA-256 | Source (magrathea-git) |
|---|---|---|---|
| Icon provenance manifest | `assets/forge-icons-v3/icon-provenance.json` | `0facc9713430de0a015eb6e9ee50322052d8813390c061dc67191b7c144d3fd2` | `public/assets/forge-icons-v3/icon-provenance.json` |
| Semantic icon — repository | `assets/forge-icons-v3/icons/semantic/repository/glossy.svg` | `ba80338476a13f27302bc6d7c999e9de8b13096cd19b06ebe9bc640416d40ca2` | same |
| Semantic icon — codebase | `assets/forge-icons-v3/icons/semantic/codebase/glossy.svg` | `a4087ad78895bd1cf5244a093994774cc71493ff3678d81aba17186991dae8aa` | same |
| Semantic icon — cli | `assets/forge-icons-v3/icons/semantic/cli/glossy.svg` | `83a22baa0e52bcf77953339bc38630146f6c7bfdfa4b788d281d65a62fe2cd32` | same |
| Semantic icon — users | `assets/forge-icons-v3/icons/semantic/users/glossy.svg` | `d9bda765f43987db167e608bff74af92d0ed716ea2d601f1717cd0cb68cada7f` | same |
| Semantic icon — settings | `assets/forge-icons-v3/icons/semantic/settings/glossy.svg` | `15842b9b8dbe0be4a54cb370789904549af03beb77e26048609f2c459c36d67b` | same |
| Custom icon — forge-orbit | `assets/forge-icons-v3/icons/custom/forge-orbit.svg` | `f8e5d708c464361d3fa9b14285c87d6caaa08dc827b1ba0e8885615f1b7709a3` | same |
| Custom icon — code | `assets/forge-icons-v3/icons/custom/code.svg` | `dac70dfb1d9dfc136fd848b9eb6e77655d652780bb71e39f38b1ebb9140e5189` | same |
| Custom icon — branch-ref | `assets/forge-icons-v3/icons/custom/branch-ref.svg` | `e865c57827bfa4c381f914ab90139ea515da1a741b44f68a37cf72d895aa721d` | same |
| Custom icon — commit | `assets/forge-icons-v3/icons/custom/commit.svg` | `4b7b9d9d245ba8294ba36ef1adf26d1a638d284c95aea62d8c48ac47d5a42663` | same |
| Custom icon — pull-request | `assets/forge-icons-v3/icons/custom/pull-request.svg` | `be72616b385d4ce8e75d0161b4f86ebc4fac188fba0979e4e58b6d7ccf76bf5f` | same |
| Custom icon — file | `assets/forge-icons-v3/icons/custom/file.svg` | `03d77952c944e941a8785d0503753cde6c9437597ff14eae73a49f99ab44745f` | same |
| Custom icon — directory | `assets/forge-icons-v3/icons/custom/directory.svg` | `47920b3177d54845790c944dbc0d318bd5085cf71c24986f10548c9391e3573d` | same |
| Custom icon — release | `assets/forge-icons-v3/icons/custom/release.svg` | `6506358385aa04a9c606da7a0b3d54fb1a998a7bc6e5b515426fc3eb152192ac` | same |
| Custom icon — package-artifact | `assets/forge-icons-v3/icons/custom/package-artifact.svg` | `8bf596ccf0d08b341e7e0ebbc25140d653f9b0b59e92dd8ebb9a3e077e887e56` | same |
| Custom icon — check-status | `assets/forge-icons-v3/icons/custom/check-status.svg` | `8145445f6c0f9cb3c4066853a9bf4e77a14e18fa4d184778ec934d85d2355668` | same |
| Custom icon — collection | `assets/forge-icons-v3/icons/custom/collection.svg` | `df6c9fe9948f680028df957fe38285982a1f1a7493d60224f417241cce18a7db` | same |
| Custom icon — refresh | `assets/forge-icons-v3/icons/custom/refresh.svg` | `c16afdaf305690f2c7ccc83b51359e2a5c8d17dd42fdeef0760f253a3897ae01` | same |
| Custom inline icon (non-glossy) — health | `assets/forge-icons-v3/icons/custom/health.svg` | `723ae6ceacf0eea8e119cdac9c0af7007e7ca79edc79a004660a3e7048c559fd` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — storage | `assets/forge-icons-v3/icons/custom/storage.svg` | `6931839685bf16cecbb29d5ec04c4825edd8cbbd66b88998a9209bca58ce5b44` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — object | `assets/forge-icons-v3/icons/custom/object.svg` | `acbe1773be3d947f939bfe3e035df8fabfb651943cc6c14964e5ebd8767d956a` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — backend | `assets/forge-icons-v3/icons/custom/backend.svg` | `79253c940cdf4e6b8100f1d9b3cf628b05200980d5f75c7bf39f1396060a7f39` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — operations | `assets/forge-icons-v3/icons/custom/operations.svg` | `828132d82e82c93da56cb0d7626f97049c461c666d36c595aea942b17bddd9ff` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — storage-policy | `assets/forge-icons-v3/icons/custom/storage-policy.svg` | `a22c5155fc6a92bad0d5b7bb1e1a3664478aaf6516f73e6d428d9faaa30f71ed` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — device | `assets/forge-icons-v3/icons/custom/device.svg` | `c82149c0caa1a73adfddd988532dffbc2256d72e44fb84513cf082fea7f85de9` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — disk-set | `assets/forge-icons-v3/icons/custom/disk-set.svg` | `fff4687511c86e49a52c66f37c13549edb8a630ca3b5b076c2ce82f03e93b3f0` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — bucket | `assets/forge-icons-v3/icons/custom/bucket.svg` | `a334d63fe4d4e309c2cc086c382d07964d9aedebfa6c685fda777361768f1a23` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Custom inline icon (non-glossy) — docs | `assets/forge-icons-v3/icons/custom/docs.svg` | `81f450e551c5649bc9fd32b0c7ce448d97ed8f733dce73e3de9ead88b1ddf780` | created by frontend-ui-coder; corrected to non-glossy (RQR-GFX-003) |
| Orbit artwork (SVG) | `assets/magrathea-orbit.svg` | `c1cfdeb21e057dff9372d10bba63013522d25330dc784cc5649da7c2f10639d9` | `public/magrathea-orbit.svg` |
| Orbit provenance manifest | `assets/magrathea-orbit.provenance.json` | `949679adbb1ab8ac1c2ba9aa789c03060650111339fda9f97fcf57bac10ca53a` | `public/magrathea-orbit.provenance.json` |
| Design tokens (CSS) | `assets/magrathea-tokens.css` | see file (generated scaffolding artifact) | extracted from `style.css` `:root` |

All icon/artwork SHAs above match the source `localSha256`/`sha256` values recorded in the
copied `icon-provenance.json` and `magrathea-orbit.provenance.json` manifests, confirming
byte-for-byte copies. `magrathea-tokens.css` is a scaffolding artifact derived from the
template `style.css` token block; it is not a byte-for-byte copy of any single source file.

## Licensing / authorization

Per the copied `forge-icons-v3/icon-provenance.json`:
- Proposal baseline `BL-REQWEB-FORGE-UX-WIDGETS-ICONS-v1` (`55bffd427e957a7d69a5273f4e853aa5092e438dffbd66fe32857ea2fa919ecb`)
- Production authorization receipt `BL-REQWEB-FORGE-UX-V3-APPROVAL-v1`
  (`ed4c898c59f52e2f86115b5cc700985fd70c80addfdd6269acfe93ba68ec1127`), status `authorized`,
  scope "Magrathea production use".
- Semantic icons (`repository`, `codebase`, `cli`, `users`, `settings`) are original generic
  artwork from the "Semantic Icons" catalog; `trademarkReviewRequired: false`.
- Custom icons (`forge-orbit`, `code`, `branch-ref`, `commit`, `pull-request`, `file`,
  `directory`, `release`, `package-artifact`, `check-status`, `collection`, `refresh`) are
  original Magrathea V3 proposal artwork; `trademarkReviewRequired: false`.
- Admin-specific custom inline icons created by `frontend-ui-coder` for the Object Storage
  admin panel (`health`, `storage`, `object`, `backend`, `operations`, `storage-policy`,
  `device`, `disk-set`, `bucket`, `docs`) are original Magrathea Object Storage admin V3
  artwork, `trademarkReviewRequired: false`, under the same `BL-REQWEB-FORGE-UX-V3-APPROVAL-v1`
  production-authorization scope. They are recorded in `icon-provenance.json` with local
  SHA-256 values.
- 2026-08-28 correction (finding RQR-GFX-003): the admin nav icons were corrected from glossy
  64x64 tiles to non-glossy flat line icons (small inline, ~18px) matching the forge-icons-v3
  template style, per the approved BJL-FE-ADMIN-PANEL-GRAPHICS-001 graphics correction. The
  corrected SVG content carries no glossy tile/gradient/drop-shadow and is recorded with fresh
  SHA-256 values in `icon-provenance.json`.
- Exact public-package SPDX identifier for the icons remains `needs-review` (no third-party
  trademark assets admitted).

Per the copied `magrathea-orbit.provenance.json`: original Magrathea artwork created for
REQ-WEB-020; no third-party source; `trademarkReviewRequired: false`.

## Serving

Copied under `apps/object-storage-admin/public/assets/`, so Vite serves them locally at
`/assets/forge-icons-v3/...`, `/assets/magrathea-orbit.svg`, and `/assets/magrathea-tokens.css`
within the Object Storage admin app. No runtime reference to magrathea-git.

## Regeneration boundary (AGENTS.md B.6)

These are generated/static assets copied from a template repo. They are not source-of-truth
inputs. Re-copy from `magrathea/git/graphical-web-frontend/public` when the template assets
change, and refresh this provenance doc + SHAs. Do not treat them as upstream source.
