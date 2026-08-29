# BDD-Java Baseline Receipt — EP-7 Admin Panel Graphics Revision (Frontend Slice)

- Baseline ID: `BJL-FE-ADMIN-PANEL-GRAPHICS-001`
- Workflow: bdd-java
- Session: 2026-08-27, ObjectStorage, HEAD `52804016` on `main`
- Producer agent: `frontend-scaffolder` / `frontend-ui-coder` (frontend agents from base pi-multiagent skill)
- Status tags: the frontend graphics revision is grounded in `phase-ep7-admin-panel.feature` (REQ-ADMIN-023, frontend e2e validation roles); the revision is a visual/graphics change to the existing admin panel, not new admin API behavior.

## Initial user intent

Revise the graphics of the Object Storage admin panel (`magrathea-ui/apps/object-storage-admin`) adopting
the template already present in magrathea-git — the `graphical-web-frontend` V3 (actively worked on:
widget-rich V3 repository workspace, forge-icons-v3, magrathea-orbit artwork, complete Magrathea
production visual system). For icons, use the user-made semantic icons from forge-icons-v3 (glossy
64x64 SVG: repository, codebase, cli, users, settings) or create new ones in the same glossy style
where the admin panel needs them (e.g. bucket, object, storage-policy, disk-set, backend, health).

## User-approved scope (2026-08-27)

The user confirmed both scope points:
1. **Full restyle of the visual system + iconography**, maintaining the existing Vue component
   structure of the admin panel (nav, docs-viewer, i18n multi-locale). Risk-minimal: maximum graphic
   impact, no re-architecture of components.
2. **Asset copy**: copy forge-icons-v3 + artwork (magrathea-orbit) + design tokens into `magrathea-ui`
   as local static resources (with provenance from icon-provenance.json), NOT referencing the
   magrathea-git repo at runtime. Per AGENTS.md B.6 and repo separation.

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-ADMIN-023` (`Business Need`, `@admin-api`, `@admin-api-contract-required`, frontend e2e roles)
  — the admin panel frontend must present evidence from the Admin Control Plane and support the
  frontend e2e validation modes (keyboard, desktop, tablet, mobile, offline, direct-navigation).
- The graphics revision must preserve the existing admin API contract behavior and the frontend
  presentation requirements in `phase-ep7-admin-panel.feature` (accessibility, responsive, i18n).

## Quality constraints

- The visual system adopted (design tokens: canvas #eef3ef, ink #10282b, accent #0c776e, night
  #08282d, danger/signal/planned, radii/spaces) and the forge-icons-v3 icons must be copied as LOCAL
  static resources in `magrathea-ui` with provenance, not runtime-referenced from magrathea-git.
- Accessibility preserved: keyboard nav, focus-visible, skip-link, aria labels, contrast (the template
  has focus-on-light #075f59, focus-on-dark #ffbd4a, danger/signal colors).
- Responsive: desktop/tablet/mobile modes; i18n multi-locale preserved (en/it/es/de/cn).
- No admin API contract change; no new privileged alternate object API.
- Frontend e2e validation (keyboard, desktop, tablet, mobile, offline, direct-nav) per
  phase-ep7-admin-panel.feature.
- No local Maven/Cucumber run on the dev machine; frontend build/test may run in `magrathea-ui`
  (npm/vitest/playwright are the frontend toolchain, distinct from Maven).

## Exclusions (approved scope)

- No admin API / backend logic change.
- No new Gherkin requirement: the graphics revision is grounded in the existing phase-ep7-admin-panel
  feature (REQ-ADMIN-023); no new feature file needed for the visual-only change.
- No reference to the magrathea-git repo at runtime; assets are copied locally.
- The PARANOID_MODE transform slice is DEFERRED (user: wait); not part of this slice.

## Baseline gate

Before frontend edits, the frontend agent verifies the current `magrathea-ui` state (existing
object-storage-admin app builds; existing e2e tests pass where present). An unrelated red baseline
must be reported, not hidden. The adopted template assets (forge-icons-v3, artwork, design tokens)
are read from magrathea-git graphical-web-frontend and copied into `magrathea-ui`.

## Approved user changes

- Continue with the frontend graphics revision per the confirmed scope (full visual system restyle +
  iconography, maintaining Vue component structure; local asset copy with provenance).

## Graphics correction (2026-08-28, user feedback on the delivered restyle)

The user reviewed the delivered restyle (e38394f7/22da2c6e) and gave corrective feedback:
1. The glossy icons **clash** ("le icone glossy stonano") — the glossy 64x64 semantic tiles do not fit
   the admin UI; the template uses the custom forge-icons-v3 as small inline icons (e.g. collection.svg
   18px), not glossy tiles.
2. The **Magrathea logo was ignored** ("il logo magrathea l'hai ignorato") — magrathea-orbit.svg is
   copied to assets but NOT wired as identity.logoUrl (App.vue sets mark 'OS', no logoUrl).
3. The layout has a **sidebar**, but the Magrathea template has NO sidebar ("il layout magrathea non
   aveva la barra laterale") — the template is a global-bar header layout (brand logo + horizontal nav,
   breadcrumbs context-bar); the current ProductShell has a sidebar/drawer nav.
4. The result is **very different from the magrathea-git template** ("è molto diverso dal template di
   magrathea git").

APPROVED CORRECTIONS (user: "procedi"):
1. **Layout -> global-bar header (no sidebar)**: restructure ProductShell navigation from sidebar/drawer
   to a global-bar header (brand logo + horizontal nav links, breadcrumbs context-bar), matching the
   magrathea-git template layout.
2. **Logo**: wire magrathea-orbit.svg (or forge-orbit.svg) as identity.logoUrl so the Magrathea logo
   appears in the header.
3. **Iconography**: replace the clashing glossy nav icons with the custom forge-icons-v3 as small inline
   icons (coherent with the template), keeping glossy only where semantically appropriate or removing
   them from nav.
This is a structural layout correction (frontend-core-coder for layout, frontend-ui-coder for logo +
iconography), still grounded in phase-ep7-admin-panel.feature (REQ-ADMIN-023), no admin API/backend
logic change, no new Gherkin requirement.

## Usability correction (2026-08-29, user: "sistemala")

A post-delivery usability review found that the first global-bar correction passed containment,
orientation, axe, and overflow checks but remained ergonomically unusable: its sticky 11-link,
three-group mega-menu measured 444px in a 360x800 viewport (55.5%), 279px in a 768x1024 viewport
(27.2%), and 229px in a 1440x900 viewport (25.4%). The actual magrathea-git template uses a
non-sticky approximately 48px global bar with only high-level destinations. The previous
`header < 500px` test threshold documented mechanics, not usability.

APPROVED USABILITY CORRECTIONS (user: "sistemala"):
1. Keep the no-sidebar template boundary, but reduce the global bar to at most five high-level
   destinations and move secondary destinations into a labeled contextual horizontal navigation
   outside the global header.
2. Bound the rendered global header to <=64px at 1440px and <=112px at 360/768px; it must not be a
   persistent sticky mega-menu.
3. Render the breadcrumbs context-bar only when breadcrumbs exist, avoiding the empty dashboard bar.
4. Render `magrathea-orbit.svg` as the unframed template brand artwork (no white tile, border, radius,
   gradient, or shadow).
5. Preserve every contributed destination, keyboard/focus semantics, aria-current for both navigation
   levels, appearance/locale controls, local flat icon assets, offline behavior, and no page-level
   horizontal scrolling.
6. Refresh existing Ability spec REQ-ADMIN-021 before implementation; this is not a new API or Gherkin
   requirement. No admin API/backend behavior changes.

## Template-fidelity and information-architecture correction (2026-08-29)

The user reviewed the compact five-destination version and found that it still diverged from
`magrathea-git`; the labels `Operations`, `Storage`, and `Administration` were ambiguous and appeared
invented to add visual volume rather than to represent the implemented Admin capabilities.

APPROVED CORRECTIONS (user feedback: "diverge ancora ... opzioni ... messe a caso per fare volume"):
1. Match the template's minimal global landmark: visible brand `Magrathea` plus a single global product
   destination `Object Storage`, analogous to the template's single `Catalog` destination.
2. Render a meaningful template context bar (`Location` + Object Storage breadcrumbs) including on the
   dashboard; never render an empty placeholder bar.
3. Remove synthetic global categories. The dashboard becomes the explicit capability catalog and links
   only to implemented routes, grouped by factual purpose: `Runtime evidence`, `Storage configuration`,
   and `Admin tools`.
4. Detail pages show only relevant sibling routes in contextual horizontal navigation: backend/data
   hygiene/observability; policies/devices/disk sets/capacity; validation/S3 diagnostics.
5. Keep the header <=64px at every supported width, the orbit unframed, no sidebar/drawer, and all
   keyboard/offline/direct-navigation/accessibility guarantees. No Admin API/backend behavior change.
