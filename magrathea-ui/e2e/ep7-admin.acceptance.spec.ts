import type { Locator, Page } from '@playwright/test'
import { test, expect } from './fixtures/test'
import { S3_FIXTURE_BASE_URL } from './fixtures/s3'

const mainHeading = (page: Page) => page.locator('main h1')
const initialKeyStatus = Object.freeze({
  provider: 'local-keyring', algorithm: 'AES-256-GCM', envelopeVersion: 'MAGSSE1',
  currentKeyId: '11111111111111111111111111111111', decryptKeyCount: 1,
  rotationGeneration: 0, rotationSupported: true, _links: {},
})
const rotatedKeyStatus = Object.freeze({
  provider: 'local-keyring', algorithm: 'AES-256-GCM', envelopeVersion: 'MAGSSE2',
  currentKeyId: '22222222222222222222222222222222', decryptKeyCount: 2,
  rotationGeneration: 1, rotationSupported: true, _links: {},
})

/** REQ-ADMIN-001, REQ-ADMIN-002: browser-visible health and backend evidence. */
test('REQ-ADMIN-001/002 dashboard and backend status remain truthful', async ({ page }) => {
  await page.goto('/admin')
  await expect(mainHeading(page)).toHaveText('Admin dashboard')
  await expect(page.getByText('Admin API process is live')).toBeVisible()
  await expect(page.getByText('not-ready', { exact: true })).toBeVisible()
  await expect(page.getByText(/storage-device-catalog.*not-configured/)).toBeVisible()
  await expect(page.getByText('ready', { exact: true })).toHaveCount(0)

  await page.goto('/admin/backend-status')
  await expect(mainHeading(page)).toHaveText('Backend status')
  await expect(page.getByText('storage-engine', { exact: true }).first()).toBeVisible()
  await page.getByText('Show the property that selected this backend').click()
  await expect(page.getByText('magrathea.object-store.backend = storage-engine')).toBeVisible()
  await page.getByText('Show catalog availability, counts, and source paths').click()
  for (const source of ['storage-policies', 'storage-devices', 'disk-sets']) {
    await expect(page.getByText(new RegExp(`target/ep7-admin-api/config/${source}`))).toBeVisible()
  }
  await page.getByText('Show configured paths and availability').click()
  await expect(page.getByText(/target\/ep7-admin-api\/storage-engine.*available/)).toBeVisible()
  await expect(page.getByText(/target\/ep7-admin-api\/recovery.*not-configured/)).toBeVisible()
})

/** REQ-ADMIN-032..035: operational priority, task navigation, affordance, and disclosure hierarchy. */
test('REQ-ADMIN-032..035 dashboard prioritizes attention and legitimate Admin Control Plane tasks', async ({ page }) => {
  await page.goto('/admin')
  await expect(page.getByRole('heading', { name: 'Service requires attention' })).toBeVisible()
  await expect(page.getByText('Selected backend: storage-engine')).toBeVisible()
  await expect(page.getByRole('link', { name: /Inspect degraded device node-1-disk-0/ })).toHaveAttribute('href', '/admin/storage-devices/node-1-disk-0')
  // Template fidelity: one global product destination and a meaningful Location context.
  await expect(page.locator('#primary-navigation a')).toHaveText(['Object Storage'])
  await expect(page.locator('.product-shell__nav-section-heading')).toHaveCount(0)
  await expect(page.locator('.product-shell__section-navigation')).toHaveCount(0)
  await expect(page.locator('.product-shell__context-label')).toHaveText('Location')
  await expect(page.getByRole('navigation', { name: 'Breadcrumb' }).locator('[aria-current="page"]')).toHaveText('Object Storage')
  for (const group of ['Runtime evidence', 'Storage configuration', 'Admin tools']) {
    await expect(page.getByRole('heading', { name: group })).toBeVisible()
  }
  for (const destination of ['Backend status', 'Data hygiene', 'Observability', 'Storage policies', 'Storage devices', 'Disk-set topology', 'Bucket capacity', 'Validate policy', 'Access keys & grants', 'Local S3 keys', 'Multipart expiry', 'S3 diagnostics', 'Documentation']) {
    await expect(page.getByRole('link', { name: new RegExp(`^${destination}`) })).toBeVisible()
  }
  await expect(page.getByRole('link', { name: /browse (buckets|objects)|upload object|create bucket/i })).toHaveCount(0)

  await page.goto('/admin/storage-policies')
  await expect(page.getByText('Read-only configuration-as-code', { exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: /create|edit|save|delete/i })).toHaveCount(0)
  await page.goto('/admin/storage-policies/validate')
  await expect(page.getByText('Validation only — non-persistent', { exact: true })).toBeVisible()
  await expect(page.getByRole('button', { name: 'Validate proposal without saving' })).toBeVisible()
  await page.goto('/admin/capacity/archive-2026')
  await expect(page.getByRole('button', { name: 'Update quota' })).toBeVisible()
  await expect(page.getByText('No bucket or object browsing is available.')).toBeVisible()
})

/** REQ-ADMIN-034: collapsed diagnostics never hide critical evidence or disrupt context. */
test('REQ-ADMIN-034 backend disclosure preserves critical conditions, route, heading, and focus', async ({ page }) => {
  await page.goto('/admin/backend-status')
  const critical = page.getByText('Storage root is not-configured.')
  await expect(critical).toBeVisible()
  await expect(page.getByText('recovery storage root', { exact: true })).toBeVisible()
  const disclosure = page.locator('summary', { hasText: 'Show catalog availability, counts, and source paths' })
  await disclosure.focus()
  await disclosure.press('Enter')
  await expect(disclosure).toBeFocused()
  await expect(page).toHaveURL(/\/admin\/backend-status$/)
  await expect(mainHeading(page)).toHaveText('Backend status')
  await expect(critical).toBeVisible()
  await disclosure.press('Enter')
  await expect(disclosure).toBeFocused()
  await expect(critical).toBeVisible()
})

/** REQ-ADMIN-036: pending validation is announced, deduplicated, and explicitly non-persistent. */
test('REQ-ADMIN-036 policy validation exposes pending and success feedback without losing input', async ({ page }) => {
  let release!: () => void
  let validationRequests = 0
  const validationGate = new Promise<void>((resolve) => { release = resolve })
  await page.route('**/admin/storage-policies/validate', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    validationRequests += 1
    await validationGate
    await route.fulfill({ status: 200, contentType: 'application/json', json: { valid: true, errors: [], _links: {} } })
  })
  await page.goto('/admin/storage-policies/validate')
  await page.getByLabel('Storage class ID').fill('ARCHIVE_EC')
  await page.getByRole('button', { name: 'Validate proposal without saving' }).click()
  const pending = page.getByRole('button', { name: 'Validating proposal…' })
  await expect(pending).toBeDisabled()
  await expect(page.getByRole('status')).toContainText('will not be persisted')
  await pending.click({ force: true })
  expect(validationRequests).toBe(1)
  release()
  await expect(page.getByText('Proposal ARCHIVE_EC was not persisted.')).toBeVisible()
  await expect(page.getByLabel('Storage class ID')).toHaveValue('ARCHIVE_EC')
})

test('REQ-ADMIN-036 failed validation preserves input and offers correction or retry', async ({ page }) => {
  await page.route('**/admin/storage-policies/validate', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    await route.fulfill({
      status: 422,
      contentType: 'application/json',
      json: { error: { code: 'invalid-policy', message: 'Parity blocks exceed available failure domains', path: '/admin/storage-policies/validate' } },
    })
  })
  await page.goto('/admin/storage-policies/validate')
  await page.getByLabel('Storage class ID').fill('ARCHIVE_EC')
  await page.getByLabel('Parity blocks').fill('99')
  await page.getByRole('button', { name: 'Validate proposal without saving' }).click()
  await expect(page.getByText('Policy validation could not be completed', { exact: true })).toBeVisible()
  await expect(page.getByText(/Your proposal is preserved.*Correct it or retry.*catalog was not changed/)).toBeVisible()
  await expect(page.getByLabel('Storage class ID')).toHaveValue('ARCHIVE_EC')
  await expect(page.getByLabel('Parity blocks')).toHaveValue('99')
  await expect(page.getByRole('button', { name: 'Validate proposal without saving' })).toBeEnabled()
})

/** REQ-ADMIN-003: the configured storage-class link must use the promised canonical route. */
test('REQ-ADMIN-003 policy catalog links to the canonical read-only detail', async ({ page }) => {
  await page.goto('/admin/storage-policies')
  await expect(page.getByText('Read-only configuration-as-code', { exact: true })).toBeVisible()
  await expect(page.getByText(/Changes require YAML configuration followed by catalog reload or redeployment/)).toBeVisible()
  await expect(page.getByRole('link', { name: /MINIO_STANDARD/ })).toHaveAttribute('href', '/admin/storage-policies/minio-standard')
})

/** REQ-ADMIN-004: policy validation refreshes the catalog and never mutates it. */
test('REQ-ADMIN-004 policy validation is observed as non-persistent', async ({ page }) => {
  const catalogMutationRequests: string[] = []
  page.on('request', (request) => {
    const url = new URL(request.url())
    if (url.pathname !== '/admin/storage-policies/validate' && /^\/admin\/storage-policies(?:\/[^/]+)?$/.test(url.pathname) && ['POST', 'PUT', 'DELETE'].includes(request.method())) {
      catalogMutationRequests.push(`${request.method()} ${url.pathname}`)
    }
  })
  await page.goto('/admin/storage-policies/validate')
  await page.getByLabel('Storage class ID').fill('ARCHIVE_EC')
  await page.getByLabel('Data blocks').fill('8')
  await page.getByLabel('Parity blocks').fill('4')
  await page.getByLabel('Replication factor').fill('1')
  await page.getByRole('button', { name: 'Validate proposal without saving' }).click()
  await expect(page.getByRole('heading', { name: 'Validation report: Valid' })).toBeVisible()
  await expect(page.getByText('Catalog unchanged — the proposal was not persisted.')).toBeVisible()
  await expect(page.getByText('Before: MINIO_STANDARD')).toBeVisible()
  await expect(page.getByText('After refresh: MINIO_STANDARD')).toBeVisible()
  expect(catalogMutationRequests).toEqual([])
})

/** REQ-ADMIN-005: a failed catalog is replaced, not supplemented, and can recover. */
test('REQ-ADMIN-005 policy catalog failure is recoverable without stale rows', async ({ page }) => {
  let attempts = 0
  await page.route('**/admin/storage-policies', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    attempts += 1
    if (attempts === 1) {
      return route.fulfill({
        status: 503, contentType: 'application/json',
        json: { error: { code: 'catalog-unavailable', message: 'storage-policy catalog is unavailable', path: '/admin/storage-policies' } },
      })
    }
    return route.fulfill({ status: 200, contentType: 'application/json', json: {
      count: 1, storagePolicies: [{ storageClassId: 'MINIO_STANDARD', replication: { factor: 1 }, _links: {} }], _links: {},
    } })
  })

  await page.goto('/admin/storage-policies')
  await expect(page.getByText(/storage-policy catalog is unavailable/i)).toBeVisible()
  await expect(page.getByText('MINIO_STANDARD')).toHaveCount(0)
  const retry = page.getByRole('button', { name: 'Try again' })
  await retry.focus()
  await expect(retry).toBeFocused()
  await retry.press('Enter')
  await expect(page.getByRole('link', { name: /MINIO_STANDARD/ })).toBeVisible()
  expect(attempts).toBe(2)
})

/** REQ-ADMIN-006, REQ-ADMIN-007: device and topology details expose no mutation UI. */
test('REQ-ADMIN-006/007 device and topology catalogs provide read-only deep links', async ({ page }) => {
  await page.goto('/admin/storage-devices/node-1-disk-0')
  await expect(page.getByText('/data/node-1/disk-0')).toBeVisible()
  await expect(page.getByText('DEGRADED', { exact: true })).toBeVisible()
  await expect(page.getByText('107,374,182,400 bytes')).toBeVisible()
  await expect(page.getByText('26,843,545,600 bytes')).toBeVisible()
  await expect(page.getByText(/No create, edit, retire, or delete action/)).toBeVisible()

  await page.goto('/admin/disk-sets/rack-a')
  await expect(page.getByText(/Failure domain:/)).toContainText('RACK')
  await expect(page.getByRole('link', { name: 'node-1-disk-0' })).toHaveAttribute('href', '/admin/storage-devices/node-1-disk-0')
  await expect(page.getByRole('link', { name: 'node-2-disk-0' })).toHaveAttribute('href', '/admin/storage-devices/node-2-disk-0')
  await expect(page.getByText(/No disk-set or membership mutation action/)).toBeVisible()
})

/** REQ-ADMIN-008: capacity is accounting-only and uses the selected bucket. */
test('REQ-ADMIN-008 bucket capacity lookup exposes accounting without object browsing', async ({ page }) => {
  await page.goto('/admin/capacity')
  await page.getByLabel('Bucket name').fill('archive-2026')
  await page.getByRole('button', { name: 'Look up capacity' }).click()
  await expect(page).toHaveURL(/\/admin\/capacity\/archive-2026$/)
  await expect(mainHeading(page)).toHaveText('Capacity: archive-2026')
  for (const value of ['7,340,032 bytes', '1,048,576 bytes', '10,737,418,240 bytes']) {
    await expect(page.getByText(value)).toBeVisible()
  }
  await expect(page.getByText('2', { exact: true })).toBeVisible()
  await expect(page.getByText('No bucket or object browsing is available.')).toBeVisible()
  await expect(page.locator('.object-storage-page').getByRole('link', { name: /browse object|object key|upload object/i })).toHaveCount(0)
})

/** REQ-ADMIN-047: quota mutation uses the Admin Control Plane once and renders its authoritative response. */
test('REQ-ADMIN-047 quota update prevents duplicates and replaces accounting with the authoritative response', async ({ page }) => {
  let release!: () => void
  let quotaRequests = 0
  let requestBody: unknown
  const quotaGate = new Promise<void>((resolve) => { release = resolve })
  await page.route('**/admin/buckets/archive-2026/quota', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    quotaRequests += 1
    requestBody = route.request().postDataJSON()
    await quotaGate
    await route.fulfill({ status: 200, contentType: 'application/json', json: {
      bucket: 'archive-2026', usedBytes: 8388608, reservedBytes: 2097152,
      quotaBytes: 21474836480, rejectedReservations: 3, lastRejectedBytes: 4194304,
    } })
  })

  await page.goto('/admin/capacity/archive-2026')
  await page.getByLabel('New quota in bytes').fill('21474836480')
  await page.getByRole('button', { name: 'Update quota' }).click()
  const pending = page.getByRole('button', { name: 'Updating quota…' })
  await expect(pending).toBeDisabled()
  await expect(page.getByRole('status')).toContainText('Admin Control Plane quota update is in progress')
  await pending.click({ force: true })
  expect(quotaRequests).toBe(1)
  expect(requestBody).toEqual({ quotaBytes: 21474836480 })

  release()
  await expect(page.getByText('Quota updated', { exact: true })).toBeVisible()
  await expect(page.getByText('The displayed accounting is the authoritative Admin API response.')).toBeVisible()
  for (const value of ['8,388,608 bytes', '2,097,152 bytes', '21,474,836,480 bytes', '4,194,304 bytes']) {
    await expect(page.getByText(value)).toBeVisible()
  }
  await expect(page.getByText('3', { exact: true })).toBeVisible()
  await expect(page.getByLabel('New quota in bytes')).toHaveValue('21474836480')
  await expect(page.getByText('No bucket or object browsing is available.')).toBeVisible()
})

test('REQ-ADMIN-047 rejected quota update preserves capacity evidence and entered value', async ({ page }) => {
  await page.route('**/admin/buckets/archive-2026/quota', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    await route.fulfill({ status: 403, contentType: 'application/json', json: {
      error: {
        code: 'access-denied',
        message: 'Scope magrathea.admin.write is required',
        path: '/admin/buckets/archive-2026/quota',
      },
    } })
  })

  await page.goto('/admin/capacity/archive-2026')
  await page.getByLabel('New quota in bytes').fill('21474836480')
  await page.getByRole('button', { name: 'Update quota' }).click()

  await expect(page.getByText('Quota update could not be completed', { exact: true })).toBeVisible()
  await expect(page.getByText('Scope magrathea.admin.write is required')).toBeVisible()
  await expect(page.getByText(/The quota was not changed.*entered value is preserved.*Correct it or retry/)).toBeVisible()
  await expect(page.getByText('10,737,418,240 bytes')).toBeVisible()
  await expect(page.getByLabel('New quota in bytes')).toHaveValue('21474836480')
  await expect(page.getByRole('button', { name: 'Update quota' })).toBeEnabled()
})

/** REQ-ADMIN-048: status is a strict metadata allowlist, not a secret-inspection surface. */
test('REQ-ADMIN-048 local key status displays operational metadata without secret material', async ({ page, axe }) => {
  await page.route('**/admin/security/s3-keys', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    await route.fulfill({ status: 200, contentType: 'application/json', json: {
      ...initialKeyStatus,
      rawKeyMaterial: 'MUST-NOT-RENDER',
      keyRingPath: '/run/magrathea/security/s3-keyring.key',
      authorization: 'Bearer MUST-NOT-RENDER',
    } })
  })

  await page.goto('/admin/security/s3-keys')
  await expect(mainHeading(page)).toHaveText('Local S3 key management')
  for (const value of ['local-keyring', 'AES-256-GCM', 'MAGSSE1', initialKeyStatus.currentKeyId]) {
    await expect(page.getByText(value, { exact: true })).toBeVisible()
  }
  await expect(page.getByText(/Rotation generation/)).toBeVisible()
  await expect(page.getByText(/Decrypt-capable keys/)).toBeVisible()
  await expect(page.getByText(/requires.*magrathea\.admin\.write/i)).toBeVisible()
  await expect(page.getByRole('navigation', { name: 'Admin tools navigation' }).getByRole('link')).toHaveText([
    'Validate policy', 'Access keys & grants', 'Local S3 keys', 'Multipart expiry', 'S3 diagnostics',
  ])
  await expect(page.getByRole('navigation', { name: 'Admin tools navigation' }).locator('[aria-current="page"]')).toHaveText('Local S3 keys')
  await expect(page.getByRole('navigation', { name: 'Breadcrumb' }).locator('[aria-current="page"]')).toHaveText('Local S3 key management')
  await expect(page.getByRole('button', { name: 'Rotate local S3 key' })).toBeDisabled()
  await expect(page.getByText(/MUST-NOT-RENDER|s3-keyring\.key|Bearer/)).toHaveCount(0)
  expect((await axe.analyze()).violations).toEqual([])
})

test('REQ-ADMIN-048 confirmed key rotation prevents duplicates and adopts authoritative metadata', async ({ page }) => {
  let release!: () => void
  let rotationRequests = 0
  let requestBody: string | null = 'not-observed'
  const rotationGate = new Promise<void>((resolve) => { release = resolve })
  await page.route('**/admin/security/s3-keys/rotate', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    rotationRequests += 1
    requestBody = route.request().postData()
    await rotationGate
    await route.fulfill({ status: 200, contentType: 'application/json', json: rotatedKeyStatus })
  })
  await page.route('**/admin/security/s3-keys', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    await route.fulfill({ status: 200, contentType: 'application/json', json: initialKeyStatus })
  })

  await page.goto('/admin/security/s3-keys')
  const confirmation = page.getByRole('checkbox', { name: /I understand that rotation retains existing decrypt keys/ })
  await confirmation.check()
  await page.getByRole('button', { name: 'Rotate local S3 key' }).click()
  const pending = page.getByRole('button', { name: 'Rotating local S3 key…' })
  await expect(pending).toBeDisabled()
  await expect(confirmation).toBeDisabled()
  await expect(page.getByRole('status')).toContainText('Admin Control Plane key rotation is in progress')
  await pending.click({ force: true })
  expect(rotationRequests).toBe(1)
  expect(requestBody).toBeNull()

  release()
  await expect(page.getByText('Local S3 key rotated', { exact: true })).toBeVisible()
  await expect(page.getByText(rotatedKeyStatus.currentKeyId, { exact: true })).toBeVisible()
  await expect(page.getByText(initialKeyStatus.currentKeyId, { exact: true })).toHaveCount(0)
  await expect(page.getByText('MAGSSE2', { exact: true })).toBeVisible()
  await expect(page.getByText(/Rotation generation/).locator('..')).toContainText('1')
  await expect(page.getByText(/Decrypt-capable keys/).locator('..')).toContainText('2')
  await expect(confirmation).not.toBeChecked()
})

test('REQ-ADMIN-048 rejected key rotation preserves authorized status and confirmation', async ({ page }) => {
  await page.route('**/admin/security/s3-keys/rotate', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    await route.fulfill({ status: 403, contentType: 'application/json', json: {
      error: {
        code: 'access-denied',
        message: 'Scope magrathea.admin.write is required',
        path: '/admin/security/s3-keys/rotate',
      },
    } })
  })
  await page.route('**/admin/security/s3-keys', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    await route.fulfill({ status: 200, contentType: 'application/json', json: initialKeyStatus })
  })

  await page.goto('/admin/security/s3-keys')
  const confirmation = page.getByRole('checkbox', { name: /I understand that rotation retains existing decrypt keys/ })
  await confirmation.check()
  await page.getByRole('button', { name: 'Rotate local S3 key' }).click()

  await expect(page.getByText('Key rotation could not be completed', { exact: true })).toBeVisible()
  await expect(page.getByText('Scope magrathea.admin.write is required')).toBeVisible()
  await expect(page.getByText(/The local S3 key was not rotated.*write authorization or retry/)).toBeVisible()
  await expect(page.getByText(initialKeyStatus.currentKeyId, { exact: true })).toBeVisible()
  await expect(confirmation).toBeChecked()
  await expect(page.getByRole('button', { name: 'Rotate local S3 key' })).toBeEnabled()
  await expect(page.getByText('Local S3 key rotated', { exact: true })).toHaveCount(0)
})

test('REQ-ADMIN-048 absent key-management provider fails closed without rotate action', async ({ page }) => {
  await page.route('**/admin/security/s3-keys', async (route) => {
    if (route.request().resourceType() === 'document') return route.fallback()
    await route.fulfill({ status: 503, contentType: 'application/json', json: {
      error: {
        code: 's3-key-management-provider-not-configured',
        message: 'Local S3 key-management provider is not configured',
        path: '/admin/security/s3-keys',
      },
    } })
  })

  await page.goto('/admin/security/s3-keys')
  await expect(page.getByText('Local S3 key-management provider is not configured')).toBeVisible()
  await expect(page.getByRole('button', { name: /Rotate local S3 key/ })).toHaveCount(0)
  await expect(page.getByText(/Current key ID|Rotation generation|Decrypt-capable keys/)).toHaveCount(0)
  await expect(page.getByText(/1111111111111111|sample|healthy default/i)).toHaveCount(0)
})

/** REQ-ADMIN-009, REQ-ADMIN-010: unavailable provider panels never display fixture evidence. */
test('REQ-ADMIN-009/010/037 report panels honestly identify unavailable providers', async ({ page }) => {
  for (const route of ['/admin/data-hygiene', '/admin/observability']) {
    await page.goto(route)
    await expect(page.getByRole('heading', { name: 'Provider not configured' })).toHaveCount(3)
    await expect(page.getByText(/Operational impact:/)).toHaveCount(3)
    await expect(page.getByRole('link', { name: 'Open configuration documentation' })).toHaveCount(3)
    await expect(page.getByText(/report provider is not configured/)).toHaveCount(3)
    await expect(page.locator('pre')).toHaveCount(0)
    await expect(page.getByText(/playwright-fixture|sample|healthy default/i)).toHaveCount(0)
    await expect(page.getByRole('button', { name: /run recovery|run scrub|enable metrics/i })).toHaveCount(0)
  }
  await page.goto('/admin/data-hygiene')
  for (const capability of ['recovery', 'scrub']) {
    await expect(page.getByRole('heading', { name: `${capability} evidence unavailable` })).toBeVisible()
    await expect(page.getByText(`The ${capability} operation is not available from this page.`)).toBeVisible()
  }
  await page.goto('/admin/observability')
  await expect(page.getByRole('heading', { name: 'metrics evidence unavailable' })).toBeVisible()
  await expect(page.getByText('Current runtime trends and alert evidence cannot be assessed on this page.')).toBeVisible()
})

/** REQ-ADMIN-011: interception proves destination, method, signer profile, and forbidden-route absence. */
test('REQ-ADMIN-011 HeadObject diagnostic reaches only the configured S3 origin', async ({ page, enableS3HeadObjectFixture }) => {
  await enableS3HeadObjectFixture()
  const observed: Array<{ method: string; url: string; profile?: string }> = []
  page.on('request', (request) => observed.push({
    method: request.method(), url: request.url(), profile: request.headers()['x-playwright-credential-profile'],
  }))

  await page.goto('/admin/s3-diagnostics')
  await page.getByLabel('Credential profile').fill('tenant-a-readonly')
  await page.getByLabel('Bucket').fill('diagnostics-2026')
  await page.getByLabel('Object key').fill('probes/readiness.txt')
  await page.getByRole('button', { name: 'Run HeadObject' }).click()

  await expect(page.getByText('S3 accepted the request')).toBeVisible()
  await expect(page.getByText('200 OK')).toBeVisible()
  await expect(page.getByText('playwright-fixture-request')).toBeVisible()
  await expect(page.getByText('"playwright-fixture-etag"')).toBeVisible()
  await expect(page.getByText('4096')).toBeVisible()
  const diagnostic = observed.find(({ method, url }) => method === 'HEAD' && url.startsWith(S3_FIXTURE_BASE_URL))
  expect(diagnostic).toEqual(expect.objectContaining({
    method: 'HEAD',
    url: `${S3_FIXTURE_BASE_URL}diagnostics-2026/probes/readiness.txt`,
    profile: 'tenant-a-readonly',
  }))
  expect(observed.filter(({ url }) => /\/admin\/(?:objects|buckets\/[^/]+\/objects)|storage-engine/i.test(url))).toEqual([])
})

/** REQ-ADMIN-012, REQ-ADMIN-020: direct URLs, history, breadcrumbs, and persisted locale. */
test('REQ-ADMIN-012/020 deep links survive locale reload and browser history', async ({ page }) => {
  await page.goto('/admin/storage-policies/minio-standard')
  await expect(page.locator('main h2:not(.visually-hidden)').filter({ hasText: 'MINIO_STANDARD' })).toBeVisible()
  const breadcrumb = page.getByRole('navigation', { name: 'Breadcrumb' })
  await expect(breadcrumb.getByRole('link', { name: 'Object Storage' })).toHaveAttribute('href', '/admin')
  await expect(breadcrumb.getByRole('link', { name: 'Storage policies' })).toHaveAttribute('href', '/admin/storage-policies')

  const focusOrder = () => page.locator('a[href], button, input, select, textarea, [tabindex]:not([tabindex="-1"])').evaluateAll((elements) =>
    elements.map((element) => `${element.tagName}:${element.getAttribute('href') || element.getAttribute('type') || element.getAttribute('aria-controls') || ''}`),
  )
  const orderBeforeLocaleChange = await focusOrder()
  const locale = page.locator('.product-shell__locale select')
  await locale.focus()
  await locale.press('ArrowDown')
  await expect(locale).toHaveValue('de')
  await expect(locale).toBeFocused()
  expect(await focusOrder()).toEqual(orderBeforeLocaleChange)
  await expect(page.locator('html')).toHaveAttribute('lang', 'de')
  await page.reload()
  await expect(page).toHaveURL(/\/admin\/storage-policies\/minio-standard$/)
  await expect(page.getByRole('combobox', { name: 'Sprache' })).toHaveValue('de')
  await expect(page.locator('html')).toHaveAttribute('lang', 'de')
  await expect(page.locator('#primary-navigation a[aria-current="page"]')).toHaveText('Object Storage')
  await expect(page.locator('.product-shell__section-navigation a[aria-current="page"]')).toHaveText('Storage policies')

  await breadcrumb.getByRole('link', { name: 'Storage policies' }).click()
  await expect(page).toHaveURL(/\/admin\/storage-policies$/)
  await page.goBack()
  await expect(page).toHaveURL(/\/admin\/storage-policies\/minio-standard$/)
  await page.goForward()
  await expect(page).toHaveURL(/\/admin\/storage-policies$/)
})

/** REQ-ADMIN-013, REQ-ADMIN-021: compact global navigation plus contextual destinations. */
test('REQ-ADMIN-013/021 compact global and contextual navigation is keyboard reachable and viewport-bounded', async ({ page }) => {
  await page.goto('/admin/storage-policies')
  const skip = page.getByRole('link', { name: 'Skip to main content' })
  await page.keyboard.press('Tab')
  await expect(skip).toBeFocused()
  await skip.press('Enter')
  await expect(page.locator('#main-content')).toBeFocused()
  await page.reload()

  const primary = page.locator('#primary-navigation')
  const secondary = page.locator('.product-shell__section-navigation')
  const primaryLinks = primary.locator('a')
  const secondaryLinks = secondary.locator('a')
  await expect(primary).toHaveAttribute('aria-label', 'Primary navigation')
  await expect(primaryLinks).toHaveCount(1)
  await expect(primaryLinks).toHaveText(['Object Storage'])
  await expect(secondary).toHaveAttribute('aria-label', 'Storage configuration navigation')
  await expect(secondaryLinks).toHaveCount(4)
  await expect(secondaryLinks).toHaveText(['Storage policies', 'Storage devices', 'Disk-set topology', 'Bucket capacity'])
  await expect(page.locator('button[aria-controls="primary-navigation"]')).toHaveCount(0)
  await expect(page.locator('.product-shell__sidebar, .product-shell__backdrop')).toHaveCount(0)
  await expect(page.locator('.product-shell__header .product-shell__section-navigation')).toHaveCount(0)

  const layout = await page.evaluate(() => {
    const header = document.querySelector('.product-shell__header')
    const nav = document.querySelector('#primary-navigation')
    const secondaryNav = document.querySelector('.product-shell__section-navigation')
    const logo = document.querySelector('.product-shell__logo')
    const style = (element: Element | null) => element ? getComputedStyle(element) : null
    return {
      width: window.innerWidth,
      headerHeight: header ? Math.round(header.getBoundingClientRect().height) : null,
      headerPosition: style(header)?.position,
      navDisplay: style(nav)?.display,
      navOverflow: style(nav)?.overflowX,
      secondaryDisplay: style(secondaryNav)?.display,
      logoBackground: style(logo)?.backgroundImage,
      logoBorder: style(logo)?.borderStyle,
      logoRadius: style(logo)?.borderRadius,
      logoShadow: style(logo)?.boxShadow,
    }
  })
  expect(layout.headerPosition).toBe('relative')
  expect(layout.navDisplay).toBe('flex')
  expect(['auto', 'scroll']).toContain(layout.navOverflow)
  expect(layout.secondaryDisplay).toBe('block')
  expect(layout.headerHeight).toBeLessThanOrEqual(64)
  expect(layout.logoBackground).toBe('none')
  expect(layout.logoBorder).toBe('none')
  expect(layout.logoRadius).toBe('0px')
  expect(layout.logoShadow).toBe('none')

  await expect(primary.locator('[aria-current="page"]')).toHaveText('Object Storage')
  await expect(secondary.locator('[aria-current="page"]')).toHaveText('Storage policies')
  await expect(page.locator('.product-shell__context-label')).toHaveText('Location')
  await expect(page.getByRole('navigation', { name: 'Breadcrumb' })).toBeVisible()

  const focusInOrder = async (link: Locator) => {
    for (let presses = 0; presses < 20 && !(await link.evaluate((element) => element === document.activeElement)); presses += 1) await page.keyboard.press('Tab')
    await expect(link).toBeFocused()
    const focus = await link.evaluate((element) => {
      const style = getComputedStyle(element)
      return { boxShadow: style.boxShadow, outlineStyle: style.outlineStyle, outlineWidth: style.outlineWidth }
    })
    expect(focus.boxShadow !== 'none' || (focus.outlineStyle !== 'none' && focus.outlineWidth !== '0px')).toBe(true)
  }
  await focusInOrder(primaryLinks.first())
  for (let index = 0; index < 4; index += 1) await focusInOrder(secondaryLinks.nth(index))

  const overflow = await page.evaluate(() => ({ viewport: window.innerWidth, document: document.documentElement.scrollWidth, body: document.body.scrollWidth }))
  expect(overflow.document).toBeLessThanOrEqual(overflow.viewport)
  expect(overflow.body).toBeLessThanOrEqual(overflow.viewport)
})

/** REQ-ADMIN-035: appearance persists while system mode follows a deterministic OS fallback. */
test('REQ-ADMIN-035 appearance persists and system mode follows operating-system changes', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'dark' })
  await page.goto('/admin')
  const appearance = page.getByRole('combobox', { name: 'Appearance' })
  await expect(appearance).toHaveValue('system')
  await expect(page.locator('html')).toHaveAttribute('data-resolved-appearance', 'dark')

  await appearance.selectOption('light')
  await expect(page.locator('html')).toHaveAttribute('data-resolved-appearance', 'light')
  await page.reload()
  await expect(page.getByRole('combobox', { name: 'Appearance' })).toHaveValue('light')
  await expect(page.locator('html')).toHaveAttribute('data-resolved-appearance', 'light')

  await page.getByRole('combobox', { name: 'Appearance' }).selectOption('system')
  await expect(page.locator('html')).toHaveAttribute('data-resolved-appearance', 'dark')
  await page.emulateMedia({ colorScheme: 'light' })
  await expect(page.locator('html')).toHaveAttribute('data-resolved-appearance', 'light')
})

/** REQ-ADMIN-049: template-owned dark surfaces avoid gray copy on near-black. */
test('REQ-ADMIN-049 dark appearance uses the shared high-contrast Magrathea night palette', async ({ page, axe }, testInfo) => {
  await page.emulateMedia({ colorScheme: 'dark', reducedMotion: 'reduce' })
  await page.goto('/admin')
  await page.getByRole('combobox', { name: 'Appearance' }).selectOption('dark')

  const palette = await page.locator('.product-shell').evaluate((shell) => {
    const root = getComputedStyle(shell)
    const header = shell.querySelector<HTMLElement>('.product-shell__header')!
    const navigation = shell.querySelector<HTMLElement>('.product-shell__navigation a')!
    const control = shell.querySelector<HTMLElement>('.product-shell__control')!
    const description = shell.querySelector<HTMLElement>('.product-shell__page-header p:not(.product-shell__eyebrow)')!
    const computed = (element: HTMLElement) => getComputedStyle(element)
    return {
      canvas: root.getPropertyValue('--shell-surface-canvas').trim(),
      surface: root.getPropertyValue('--shell-surface').trim(),
      raised: root.getPropertyValue('--shell-surface-raised').trim(),
      subtle: root.getPropertyValue('--shell-surface-subtle').trim(),
      text: root.getPropertyValue('--shell-text').trim(),
      muted: root.getPropertyValue('--shell-text-muted').trim(),
      headerBackground: computed(header).backgroundColor,
      headerColor: computed(header).color,
      navigationColor: computed(navigation).color,
      controlColor: computed(control).color,
      descriptionColor: computed(description).color,
    }
  })
  expect(palette).toEqual({
    canvas: '#041a1f', surface: '#08282d', raised: '#123a3e', subtle: '#173f43',
    text: '#f2faf7', muted: '#d5e7e3', headerBackground: 'rgb(8, 40, 45)',
    headerColor: 'rgb(242, 250, 247)', navigationColor: 'rgb(242, 250, 247)',
    controlColor: 'rgb(242, 250, 247)', descriptionColor: 'rgb(213, 231, 227)',
  })

  const accessibility = await axe.analyze()
  await testInfo.attach('axe-req-admin-049-dark-palette', {
    body: JSON.stringify(accessibility, null, 2), contentType: 'application/json',
  })
  expect(accessibility.violations.filter(({ id }) => id === 'color-contrast')).toEqual([])
  await page.evaluate(() => window.scrollTo(0, 0))
  await expect(page).toHaveScreenshot('ep7-dark-night-palette.png', { fullPage: true, animations: 'disabled' })
})

/** REQ-ADMIN-017: operating-system accessibility preferences alter the rendered shell at runtime. */
test('REQ-ADMIN-017 forced colors preserve focus and reduced motion disables shell movement', async ({ page }) => {
  await page.emulateMedia({ reducedMotion: 'reduce' })
  await page.goto('/admin/storage-policies')
  const reduced = await page.locator('#primary-navigation').evaluate((element) => Number.parseFloat(getComputedStyle(element).transitionDuration))
  expect(reduced).toBeLessThanOrEqual(0.00001)

  await page.emulateMedia({ forcedColors: 'active', reducedMotion: 'reduce' })
  await page.keyboard.press('Tab')
  const skip = page.getByRole('link', { name: 'Skip to main content' })
  await expect(skip).toBeFocused()
  const forcedFocus = await skip.evaluate((element) => {
    const style = getComputedStyle(element)
    return { outlineStyle: style.outlineStyle, outlineWidth: style.outlineWidth, transitionDuration: style.transitionDuration }
  })
  expect(forcedFocus.outlineStyle).toBe('solid')
  expect(forcedFocus.outlineWidth).toBe('3px')
  expect(Number.parseFloat(forcedFocus.transitionDuration)).toBeLessThanOrEqual(0.00001)

  // Global-bar layout: the horizontal navigation is always visible at every width (no drawer/menu trigger).
  await expect(page.locator('button[aria-controls="primary-navigation"]')).toHaveCount(0)
  await expect(page.getByRole('navigation', { name: 'Primary navigation' })).toBeVisible()
  const navLink = page.locator('#primary-navigation a').first()
  for (let presses = 0; presses < 8 && !(await navLink.evaluate((element) => element === document.activeElement)); presses += 1) {
    await page.keyboard.press('Tab')
  }
  const navFocus = await navLink.evaluate((element) => {
    const style = getComputedStyle(element)
    return { outlineStyle: style.outlineStyle, outlineWidth: style.outlineWidth }
  })
  expect(navFocus.outlineStyle).toBe('solid')
  expect(Number.parseFloat(navFocus.outlineWidth)).toBeGreaterThan(0)
})

/** REQ-ADMIN-035: deterministic visual baselines for hierarchy and key operational states. */
test('REQ-ADMIN-035 redesigned dashboard and operational states match visual baselines', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'light', reducedMotion: 'reduce' })
  await page.goto('/admin')
  await page.evaluate(() => window.scrollTo(0, 0))
  await expect(page).toHaveScreenshot('ep7-dashboard.png', { fullPage: true, animations: 'disabled' })
  await page.goto('/admin/backend-status')
  await page.evaluate(() => window.scrollTo(0, 0))
  await expect(page).toHaveScreenshot('ep7-backend-attention-collapsed.png', { fullPage: true, animations: 'disabled' })
  await page.goto('/admin/data-hygiene')
  await page.evaluate(() => window.scrollTo(0, 0))
  await expect(page).toHaveScreenshot('ep7-unavailable-reports.png', { fullPage: true, animations: 'disabled' })
  await page.goto('/admin/storage-policies/validate')
  await page.getByLabel('Storage class ID').fill('ARCHIVE_EC')
  await page.getByRole('button', { name: 'Validate proposal without saving' }).click()
  await expect(page.getByText('Proposal ARCHIVE_EC was not persisted.')).toBeVisible()
  await page.evaluate(() => window.scrollTo(0, 0))
  await expect(page).toHaveScreenshot('ep7-validation-success.png', { fullPage: true, animations: 'disabled' })
})

/** REQ-ADMIN-013, REQ-ADMIN-017..021: real-browser axe scan in every viewport project. */
test('EP-7 rendered administration has no detectable axe violations', async ({ page, axe }, testInfo) => {
  await page.goto('/admin/storage-policies/minio-standard')
  const result = await axe.analyze()
  await testInfo.attach('axe-ep7-scan', { body: JSON.stringify(result, null, 2), contentType: 'application/json' })
  expect(result.violations).toEqual([])
})

/** REQ-ADMIN-023 (offline browser mode, RQR-GFX-008): the admin panel renders from local assets with
    no runtime external reference. No request reaches any origin other than the local preview server,
    the Magrathea logo and nav icons load locally (HTTP 200), and the shell renders offline. */
test('REQ-ADMIN-023 offline browser mode: shell renders from local assets with no external network', async ({ page }) => {
  const externalRequests: string[] = []
  await page.route('**/*', async (route) => {
    const url = new URL(route.request().url())
    if (url.origin !== 'http://127.0.0.1:4173') {
      externalRequests.push(`${route.request().method()} ${url.origin}${url.pathname}`)
      await route.abort()
      return
    }
    await route.fallback()
  })

  const iconSrcs = new Set<string>()
  for (const route of ['/admin', '/admin/backend-status', '/admin/storage-policies', '/admin/storage-policies/validate']) {
    await page.goto(route)
    await expect(page.getByRole('navigation', { name: 'Primary navigation' })).toBeVisible()
    await expect(page.locator('#primary-navigation a')).toHaveCount(1)
    for (const src of await page.locator('#primary-navigation img.shell-glossy-icon, .product-shell__section-navigation img.shell-glossy-icon').evaluateAll((imgs) =>
      imgs.map((img) => img.getAttribute('src')).filter((src): src is string => !!src),
    )) iconSrcs.add(src)
  }

  await expect(page.getByRole('heading', { name: 'Validate a policy proposal', exact: true, level: 1 })).toBeVisible()
  const logo = page.locator('.product-shell__logo')
  await expect(logo).toBeVisible()
  await expect.poll(async () => logo.evaluate((element) => element.naturalWidth)).toBeGreaterThan(0)
  const logoSrc = await logo.getAttribute('src')
  expect(logoSrc).toBeTruthy()
  const logoResponse = await page.request.get(new URL(logoSrc!, 'http://127.0.0.1:4173').toString())
  expect(logoResponse.status()).toBe(200)

  // The minimal global destination plus factual sibling routes use only the nine icon assets that
  // clarify real destinations; the remaining provenanced catalog assets are not added for volume.
  const uniqueIconSrcs = [...iconSrcs]
  expect(uniqueIconSrcs).toHaveLength(9)
  expect(uniqueIconSrcs.every((src) => src.startsWith('/assets/forge-icons-v3/icons/custom/'))).toBe(true)
  expect(uniqueIconSrcs.every((src) => !/glossy|repository|codebase|\bcli\b|\busers\b|\bsettings\b/i.test(src))).toBe(true)
  for (const src of uniqueIconSrcs) {
    const response = await page.request.get(new URL(src, 'http://127.0.0.1:4173').toString())
    expect(response.status()).toBe(200)
  }
  expect(externalRequests).toEqual([])
})
