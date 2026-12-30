<script setup lang="ts">
import { computed, inject, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { RouterLink, useRoute, useRouter } from 'vue-router'
import { ShellBadge, ShellBanner, ShellCard, ShellDisclosure, ShellPageState } from '@magrathea/product-shell'
import {
  AdminClientError,
  type AccessKeyInventory,
  type AccessKeyPolicyRule,
  type BucketGrantInput,
  type CreatedAccessKey,
  type OperationalReportType,
  type SimpleBucketPermission,
  type StoragePolicyProposal,
} from './adapters/admin-api-client'
import {
  createInMemoryS3HeadSigner,
  getS3Session,
  resolveDefaultS3Endpoint,
  setS3Session,
  subscribeS3Session,
  type S3InMemorySession,
} from './adapters/s3-browser-client'
import { createS3HeadObjectClient } from './adapters/s3-head-object-client'
import { adminApiClientKey, s3HeadObjectClientKey } from './context'
import { storagePolicyDetailRoute } from './storage-policy-routes'

const route = useRoute()
const router = useRouter()
const injectedClient = inject(adminApiClientKey)
const s3Client = inject(s3HeadObjectClientKey, undefined)
if (!injectedClient) throw new Error('Object Storage extension requires an AdminApiClient')
const client = injectedClient

const kind = computed(() => String(route.meta.kind || 'dashboard'))
const loading = ref(false)
const operationLoading = ref(false)
const error = ref<unknown>()
const operationError = ref<unknown>()
const data = ref<any>()
const reports = ref<Record<string, { state: 'ready' | 'unavailable' | 'error'; value?: unknown; message?: string }>>({})
const bucket = ref(String(route.params.bucket || ''))
const quotaBytes = ref<number | undefined>()
const quotaUpdateSucceeded = ref(false)
const rotationConfirmed = ref(false)
const keyRotationSucceeded = ref(false)
const proposal = ref({ storageClassId: '', dataBlocks: 8, parityBlocks: 4, replicationFactor: 1 })
const policyCatalogEvidence = ref<{ before: readonly string[]; after: readonly string[]; unchanged: boolean }>()

// S3 Diagnostics state (supports injected fixture client AND live WebCrypto S3 Data Plane client)
const activeMemorySession = ref<S3InMemorySession | undefined>(getS3Session())
const unsubscribeSession = subscribeS3Session((next) => {
  activeMemorySession.value = next
})
onBeforeUnmount(unsubscribeSession)

const defaultS3Endpoint = typeof window !== 'undefined'
  ? resolveDefaultS3Endpoint(window.location)
  : 'http://127.0.0.1:8080'

const diagnostic = ref({
  credentialProfile: activeMemorySession.value?.principal || 'active-session',
  bucket: '',
  key: '',
  s3Endpoint: activeMemorySession.value?.endpoint || defaultS3Endpoint,
  region: activeMemorySession.value?.region || 'us-east-1',
  accessKey: activeMemorySession.value?.accessKey || '',
  secretKey: activeMemorySession.value?.secretKey || '',
})

// Access keys & simple bucket permissions state
const keyForm = ref<{
  principal: string
  accessKey: string
  grants: Array<{ bucket: string; permission: SimpleBucketPermission; keyPrefix: string }>
}>({
  principal: '',
  accessKey: '',
  grants: [{ bucket: '*', permission: 'READ_WRITE', keyPrefix: '' }],
})
const newlyCreatedKey = ref<CreatedAccessKey | undefined>()
const copiedField = ref('')
const editingGrantsForKey = ref<string | undefined>()
const editingGrantsRows = ref<Array<{ bucket: string; permission: SimpleBucketPermission; keyPrefix: string }>>([])

// Multipart expiry policy state
const expiryUnavailableReason = ref<string | undefined>()
const expiryIdleSecondsInput = ref<number>(86400)
const expiryUpdateSucceeded = ref(false)

const title = computed(() => ({
  dashboard: 'Admin dashboard', backend: 'Backend status', policies: 'Storage policies',
  'policy-detail': data.value?.storageClassId || String(route.params.id), 'policy-validation': 'Validate a policy proposal',
  devices: 'Storage devices', 'device-detail': data.value?.id || String(route.params.id),
  'disk-sets': 'Disk-set topology', 'disk-set-detail': data.value?.name || String(route.params.id),
  capacity: 'Bucket capacity lookup', 'capacity-detail': `Capacity: ${String(route.params.bucket)}`,
  'data-hygiene': 'Data hygiene', observability: 'Observability', diagnostics: 'S3 HeadObject diagnostic',
  'key-management': 'Local S3 key management',
  'access-keys': 'S3 access keys & bucket permissions',
  'expiry-policy': 'Multipart upload expiry policy',
}[kind.value] || 'Object Storage administration'))

const description = computed(() => ({
  policies: 'Read-only catalog supplied by the Admin Control Plane.',
  'policy-detail': 'Configured storage pipeline; mutation is intentionally unavailable.',
  'policy-validation': 'Validate a proposal without changing the YAML-backed catalog.',
  devices: 'Read-only capacity, health, and eligibility evidence.',
  'disk-sets': 'Read-only failure-domain membership and topology.',
  capacity: 'Capacity accounting and quota status only. This is not a bucket or object browser.',
  'data-hygiene': 'Recovery, garbage-collection, and scrub evidence from configured providers only.',
  observability: 'Authorized audit, metric, and trace evidence from configured providers only.',
  diagnostics: 'An ordinary signed request to the separately configured S3 Data Plane.',
  'key-management': 'Metadata-only local S3 encryption-key status and additive rotation.',
  'access-keys': 'Issue scoped S3 credentials, configure per-bucket permissions, or revoke compromised keys.',
  'expiry-policy': 'Inspect and commit cluster-wide idle expiry thresholds for incomplete multipart uploads.',
}[kind.value] || 'Truthful Admin Control Plane evidence.'))

defineExpose({ title, description })

function pageState(): 'offline' | 'unavailable' | 'not-found' | 'error' {
  if (error.value instanceof AdminClientError) {
    if (error.value.kind === 'offline') return 'offline'
    if (error.value.context.status === 404) return 'not-found'
    if (error.value.context.status === 503) return 'unavailable'
  }
  return 'error'
}
function errorMessage(): string { return error.value instanceof Error ? error.value.message : 'The requested evidence could not be loaded.' }
function bytes(value: unknown): string { return typeof value === 'number' ? `${value.toLocaleString()} bytes` : 'Unavailable' }
function humanBytes(value: unknown): string {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) return ''
  if (value === 0) return '0 B'
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB']
  let size = value
  let idx = 0
  while (size >= 1024 && idx < units.length - 1) {
    size /= 1024
    idx += 1
  }
  return `${idx === 0 ? size : size.toFixed(2)} ${units[idx]}`
}
function quotaPercent(used: unknown, quota: unknown): number {
  if (typeof used !== 'number' || typeof quota !== 'number' || quota <= 0) return 0
  return Math.min(100, Math.max(0, Math.round((used / quota) * 1000) / 10))
}
function eligibility(value: unknown): string {
  if (value === true) return 'Eligible'
  if (value === false) return 'Not eligible'
  return 'Unknown — not returned by the Admin API'
}
const catalogLabels: Readonly<Record<string, string>> = Object.freeze({
  policies: 'Policy catalog',
  devices: 'Device catalog',
  diskSets: 'Disk-set catalog',
})

function formatReportValue(val: unknown): string {
  if (val === null || val === undefined || val === '') return 'None'
  if (typeof val === 'boolean') return val ? 'Yes' : 'No'
  if (typeof val === 'number') return val.toLocaleString()
  if (typeof val === 'string') return val
  if (Array.isArray(val)) return `${val.length} entries`
  return JSON.stringify(val)
}

function humanizeReportKey(raw: string): string {
  return raw
    .replace(/^multipartOrphanReconciliation\./, 'orphanCleanup · ')
    .replace(/^expiredMultipartCleanup\./, 'uploadExpiry · ')
    .replace(/([a-z0-9])([A-Z])/g, '$1 $2')
}

function extractReportEntries(reportObj: unknown): Array<{ label: string; value: string }> {
  if (!reportObj || typeof reportObj !== 'object') return []
  const entries: Array<{ label: string; value: string }> = []
  for (const [k, v] of Object.entries(reportObj as Record<string, unknown>)) {
    if (k === '_links') continue
    if (v && typeof v === 'object' && !Array.isArray(v)) {
      for (const [subK, subV] of Object.entries(v as Record<string, unknown>)) {
        if (typeof subV !== 'object' || subV === null) {
          entries.push({ label: humanizeReportKey(`${k}.${subK}`), value: formatReportValue(subV) })
        }
      }
    } else {
      entries.push({ label: humanizeReportKey(k), value: formatReportValue(v) })
    }
    if (entries.length >= 10) break
  }
  return entries
}

function reportBadgeTone(reportObj: unknown): 'positive' | 'warning' | 'info' {
  if (!reportObj || typeof reportObj !== 'object') return 'info'
  const rec = reportObj as Record<string, unknown>
  if (rec.overdue === true || rec.status === 'degraded' || rec.status === 'failed') return 'warning'
  if (rec.available === true || rec.status === 'ok' || rec.status === 'ready') return 'positive'
  return 'info'
}

function reportBadgeLabel(reportObj: unknown): string {
  if (!reportObj || typeof reportObj !== 'object') return 'Reported'
  const rec = reportObj as Record<string, unknown>
  if (typeof rec.status === 'string') return rec.status
  if (rec.overdue === true) return 'Overdue'
  if (rec.available === true) return 'Active'
  return 'Available'
}

function summarizePrincipalRules(rules: readonly AccessKeyPolicyRule[]): Array<{ bucket: string; level: string; prefix: string }> {
  const byBucket = new Map<string, { actions: Set<string>; prefix: string }>()
  for (const rule of rules) {
    if (rule.effect !== 'allow') continue
    if (rule.action === 's3:ListAllMyBuckets' && rule.bucket === '*') continue
    const key = `${rule.bucket}::${rule.keyPrefix || ''}`
    const existing = byBucket.get(key) ?? { actions: new Set<string>(), prefix: rule.keyPrefix || '' }
    existing.actions.add(rule.action)
    byBucket.set(key, existing)
  }
  const out: Array<{ bucket: string; level: string; prefix: string }> = []
  for (const [compound, info] of byBucket.entries()) {
    const bucketName = compound.split('::')[0] || '*'
    let level = 'Read Only'
    if (info.actions.has('*')) level = 'Owner (Full)'
    else if (info.actions.has('s3:PutObject') || info.actions.has('s3:DeleteObject')) level = 'Read & Write'
    out.push({ bucket: bucketName, level, prefix: info.prefix })
  }
  return out
}

async function load(): Promise<void> {
  loading.value = true; error.value = undefined; data.value = undefined; reports.value = {}
  operationLoading.value = false; operationError.value = undefined
  quotaUpdateSucceeded.value = false; keyRotationSucceeded.value = false
  expiryUnavailableReason.value = undefined; expiryUpdateSucceeded.value = false
  if (kind.value === 'capacity-detail') quotaBytes.value = undefined
  if (kind.value === 'key-management') rotationConfirmed.value = false
  if (kind.value === 'diagnostics' && activeMemorySession.value) {
    diagnostic.value.s3Endpoint = activeMemorySession.value.endpoint
    diagnostic.value.region = activeMemorySession.value.region
    diagnostic.value.accessKey = activeMemorySession.value.accessKey
    diagnostic.value.secretKey = activeMemorySession.value.secretKey
    diagnostic.value.credentialProfile = activeMemorySession.value.principal || activeMemorySession.value.accessKey
  }
  try {
    const id = String(route.params.id || '')
    if (kind.value === 'dashboard') {
      const [health, liveness, readiness, backend, devices] = await Promise.all([
        client.getHealth(), client.getLiveness(), client.getReadiness(), client.getBackendStatus(), client.listDevices(),
      ])
      data.value = { health, liveness, readiness, backend: backend || {}, devices: devices || { storageDevices: [] } }
    }
    else if (kind.value === 'backend') data.value = await client.getBackendStatus()
    else if (kind.value === 'policies') data.value = await client.listPolicies()
    else if (kind.value === 'policy-detail') data.value = await client.getPolicy(id)
    else if (kind.value === 'devices') data.value = await client.listDevices()
    else if (kind.value === 'device-detail') data.value = await client.getDevice(id)
    else if (kind.value === 'disk-sets') data.value = await client.listDiskSets()
    else if (kind.value === 'disk-set-detail') data.value = await client.getDiskSet(id)
    else if (kind.value === 'capacity-detail') data.value = await client.getBucketCapacity(String(route.params.bucket))
    else if (kind.value === 'data-hygiene') await loadReports(['recovery', 'garbage-collection', 'scrub'])
    else if (kind.value === 'observability') await loadReports(['audit', 'metrics', 'traces'])
    else if (kind.value === 'key-management') data.value = await client.getS3KeyStatus()
    else if (kind.value === 'access-keys') data.value = await client.listAccessKeys()
    else if (kind.value === 'expiry-policy') {
      try {
        const policy = await client.getExpiryPolicy()
        data.value = policy
        if (typeof policy.idleAgeSeconds === 'number' && policy.idleAgeSeconds > 0) {
          expiryIdleSecondsInput.value = policy.idleAgeSeconds
        }
      } catch (caught) {
        if (caught instanceof AdminClientError && caught.context.status === 503) {
          expiryUnavailableReason.value = caught.message
        } else {
          throw caught
        }
      }
    }
  } catch (caught) { error.value = caught }
  finally { loading.value = false }
}

async function loadReports(types: OperationalReportType[]): Promise<void> {
  await Promise.all(types.map(async (type) => {
    try { reports.value[type] = { state: 'ready', value: await client.getOperationalReport(type) } }
    catch (caught) {
      const unavailable = caught instanceof AdminClientError && caught.context.code === 'report-provider-not-configured'
      reports.value[type] = { state: unavailable ? 'unavailable' : 'error', message: caught instanceof Error ? caught.message : 'Report unavailable' }
    }
  }))
}

async function validatePolicy(): Promise<void> {
  const payload: StoragePolicyProposal = { storageClassId: proposal.value.storageClassId, erasureCoding: { dataBlocks: proposal.value.dataBlocks, parityBlocks: proposal.value.parityBlocks }, replication: { factor: proposal.value.replicationFactor } }
  if (operationLoading.value) return
  operationLoading.value = true; operationError.value = undefined; policyCatalogEvidence.value = undefined; data.value = undefined
  try {
    const before = await policyIds()
    data.value = await client.validatePolicy(payload)
    const after = await policyIds()
    policyCatalogEvidence.value = { before, after, unchanged: JSON.stringify(before) === JSON.stringify(after) }
  } catch (caught) { operationError.value = caught } finally { operationLoading.value = false }
}

async function policyIds(): Promise<readonly string[]> {
  const catalog = await client.listPolicies()
  return [...catalog.storagePolicies.map((policy) => policy.storageClassId)].sort()
}

async function lookupCapacity(): Promise<void> { if (bucket.value.trim()) await router.push(`/admin/capacity/${encodeURIComponent(bucket.value.trim())}`) }

async function updateQuota(): Promise<void> {
  if (operationLoading.value || quotaBytes.value === undefined) return
  const operationRoute = route.fullPath
  const selectedBucket = String(route.params.bucket)
  const submittedQuota = quotaBytes.value
  operationLoading.value = true
  operationError.value = undefined
  quotaUpdateSucceeded.value = false
  try {
    const updated = await client.configureBucketQuota(selectedBucket, submittedQuota)
    if (route.fullPath !== operationRoute) return
    data.value = updated
    quotaBytes.value = updated.quotaBytes
    quotaUpdateSucceeded.value = true
  } catch (caught) {
    if (route.fullPath === operationRoute) operationError.value = caught
  } finally {
    if (route.fullPath === operationRoute) operationLoading.value = false
  }
}

async function rotateS3Key(): Promise<void> {
  if (operationLoading.value || !rotationConfirmed.value || !data.value?.rotationSupported) return
  const operationRoute = route.fullPath
  operationLoading.value = true
  operationError.value = undefined
  keyRotationSucceeded.value = false
  try {
    const updated = await client.rotateS3Key()
    if (route.fullPath !== operationRoute) return
    data.value = updated
    rotationConfirmed.value = false
    keyRotationSucceeded.value = true
  } catch (caught) {
    if (route.fullPath === operationRoute) operationError.value = caught
  } finally {
    if (route.fullPath === operationRoute) operationLoading.value = false
  }
}

function addGrantRow(): void {
  keyForm.value.grants.push({ bucket: '', permission: 'READ_WRITE', keyPrefix: '' })
}

function removeGrantRow(index: number): void {
  if (keyForm.value.grants.length > 1) keyForm.value.grants.splice(index, 1)
}

async function submitCreateAccessKey(): Promise<void> {
  if (operationLoading.value) return
  operationLoading.value = true
  operationError.value = undefined
  newlyCreatedKey.value = undefined
  try {
    const grants: BucketGrantInput[] = keyForm.value.grants.map((g) => ({
      bucket: g.bucket.trim() || '*',
      permission: g.permission,
      keyPrefix: g.keyPrefix.trim(),
    }))
    const created = await client.createAccessKey({
      principal: keyForm.value.principal.trim(),
      ...(keyForm.value.accessKey.trim() ? { accessKey: keyForm.value.accessKey.trim() } : {}),
      grants,
    })
    newlyCreatedKey.value = created
    keyForm.value = {
      principal: '',
      accessKey: '',
      grants: [{ bucket: '*', permission: 'READ_WRITE', keyPrefix: '' }],
    }
    data.value = await client.listAccessKeys()
  } catch (caught) {
    operationError.value = caught
  } finally {
    operationLoading.value = false
  }
}

function openCreatedKeyInWorkspace(created: CreatedAccessKey): void {
  setS3Session({
    endpoint: defaultS3Endpoint,
    region: 'us-east-1',
    accessKey: created.accessKey,
    secretKey: created.secretKey,
    principal: created.principal,
  })
  void router.push('/workspace')
}

async function copySecretText(value: string, label: string): Promise<void> {
  try {
    await navigator.clipboard?.writeText(value)
    copiedField.value = label
    setTimeout(() => {
      if (copiedField.value === label) copiedField.value = ''
    }, 2000)
  } catch {
    copiedField.value = ''
  }
}

function startEditingGrants(item: AccessKeyInventory['accessKeys'][number]): void {
  editingGrantsForKey.value = item.accessKey
  const summarized = summarizePrincipalRules(item.rules)
  editingGrantsRows.value = summarized.length
    ? summarized.map((row) => ({
        bucket: row.bucket,
        permission: row.level.startsWith('Owner') ? 'OWNER' : row.level.includes('Write') ? 'READ_WRITE' : 'READ_ONLY',
        keyPrefix: row.prefix,
      }))
    : [{ bucket: '*', permission: 'READ_WRITE', keyPrefix: '' }]
}

async function saveEditedGrants(accessKey: string): Promise<void> {
  if (operationLoading.value) return
  operationLoading.value = true
  operationError.value = undefined
  try {
    await client.updateAccessKeyGrants(
      accessKey,
      editingGrantsRows.value.map((g) => ({
        bucket: g.bucket.trim() || '*',
        permission: g.permission,
        keyPrefix: g.keyPrefix.trim(),
      })),
    )
    editingGrantsForKey.value = undefined
    data.value = await client.listAccessKeys()
  } catch (caught) {
    operationError.value = caught
  } finally {
    operationLoading.value = false
  }
}

async function handleRevokeKey(accessKey: string): Promise<void> {
  if (operationLoading.value) return
  operationLoading.value = true
  operationError.value = undefined
  try {
    await client.revokeAccessKey(accessKey)
    if (newlyCreatedKey.value?.accessKey === accessKey) newlyCreatedKey.value = undefined
    data.value = await client.listAccessKeys()
  } catch (caught) {
    operationError.value = caught
  } finally {
    operationLoading.value = false
  }
}

async function submitExpiryPolicy(): Promise<void> {
  if (operationLoading.value) return
  operationLoading.value = true
  operationError.value = undefined
  expiryUpdateSucceeded.value = false
  try {
    const currentVersion = typeof data.value?.policyVersion === 'number' ? data.value.policyVersion : 0
    const updated = await client.commitExpiryPolicy(currentVersion + 1, expiryIdleSecondsInput.value)
    data.value = updated
    if (typeof updated.idleAgeSeconds === 'number') expiryIdleSecondsInput.value = updated.idleAgeSeconds
    expiryUpdateSucceeded.value = true
  } catch (caught) {
    operationError.value = caught
  } finally {
    operationLoading.value = false
  }
}

function reportImpact(type: string): string {
  if (type === 'metrics') return 'Current runtime trends and alert evidence cannot be assessed on this page.'
  if (type === 'recovery') return 'Recovery findings cannot be reviewed from the Admin Control Plane.'
  if (type === 'scrub') return 'At-rest integrity findings and the latest scrub outcome cannot be verified here.'
  if (type === 'garbage-collection') return 'Reclamation findings and outcomes cannot be reviewed here.'
  if (type === 'audit') return 'Administrative audit evidence cannot be reviewed here.'
  return 'Provider-backed operational evidence cannot be shown on this page.'
}

function backendAttention(status: any): Array<{ name: string; message: string }> {
  if (!status) return []
  const findings: Array<{ name: string; message: string }> = []
  for (const [name, catalog] of Object.entries(status.catalogs || {}) as Array<[string, any]>) {
    if (catalog.availability !== 'available') findings.push({ name: `${catalogLabels[name] || name}`, message: `Catalog is ${catalog.availability}. ${catalog.error || 'Configuration evidence is unavailable.'}` })
  }
  for (const [name, root] of Object.entries(status.storageRoots || {}) as Array<[string, any]>) {
    if (root.availability !== 'available') findings.push({ name: `${name} storage root`, message: `Storage root is ${root.availability}.` })
  }
  if (status.cluster && status.cluster.degraded === true) {
    findings.push({ name: 'Cluster status', message: 'Cluster reports degraded state; inspect quorum, member health, and repair backlog.' })
  }
  return findings
}

async function runDiagnostic(): Promise<void> {
  if (s3Client) {
    loading.value = true; error.value = undefined
    try {
      data.value = await s3Client.headObject({
        credentialProfile: diagnostic.value.credentialProfile,
        bucket: diagnostic.value.bucket,
        key: diagnostic.value.key,
      })
    } catch (caught) {
      error.value = caught
    } finally {
      loading.value = false
    }
    return
  }

  const ephemeralSession: S3InMemorySession | undefined = activeMemorySession.value
    ?? (diagnostic.value.accessKey.trim() && diagnostic.value.secretKey
      ? {
          endpoint: diagnostic.value.s3Endpoint.trim() || defaultS3Endpoint,
          region: diagnostic.value.region.trim() || 'us-east-1',
          accessKey: diagnostic.value.accessKey.trim(),
          secretKey: diagnostic.value.secretKey,
          principal: diagnostic.value.credentialProfile.trim() || 'diagnostic',
        }
      : undefined)

  if (!ephemeralSession) {
    operationError.value = new Error('Connect an S3 session in User Workspace or enter an in-memory Access Key and Secret Key to sign the HeadObject probe.')
    return
  }

  operationLoading.value = true
  operationError.value = undefined
  try {
    const liveClient = createS3HeadObjectClient({
      s3BaseUrl: diagnostic.value.s3Endpoint.trim() || ephemeralSession.endpoint,
      signRequest: createInMemoryS3HeadSigner(() => ephemeralSession),
      timeoutMs: 15_000,
    })
    data.value = await liveClient.headObject({
      credentialProfile: diagnostic.value.credentialProfile.trim() || ephemeralSession.principal || ephemeralSession.accessKey,
      bucket: diagnostic.value.bucket,
      key: diagnostic.value.key,
    })
  } catch (caught) {
    operationError.value = caught
  } finally {
    operationLoading.value = false
  }
}

onMounted(load)
watch(() => route.fullPath, load)
</script>

<template>
  <section class="object-storage-page" :aria-labelledby="'object-storage-heading'">
    <h2 id="object-storage-heading" class="visually-hidden">{{ title }}</h2>
    <ShellPageState v-if="loading" state="loading" :heading="`Loading ${title}`" />
    <ShellPageState v-else-if="error" :state="pageState()" :message="errorMessage()" @recover="load" />

    <template v-else-if="kind === 'dashboard' && data">
      <section class="priority-summary" :class="{ 'priority-summary--attention': data.readiness.status !== 'ready' }" aria-labelledby="operational-summary">
        <div><p class="section-kicker">Operational summary</p><h3 id="operational-summary">{{ data.readiness.status === 'ready' ? 'Service is ready' : 'Service requires attention' }}</h3><p>Selected backend: <strong>{{ data.backend.selectedBackend || 'Unavailable' }}</strong></p></div>
        <ShellBadge :tone="data.readiness.status === 'ready' ? 'positive' : 'danger'" :label="data.readiness.status" />
      </section>
      <ShellCard v-if="data.readiness.status !== 'ready'" title="Conditions requiring attention" eyebrow="Act first">
        <ul class="attention-list"><li v-for="item in data.readiness.components.filter((component: any) => component.status !== 'ready')" :key="item.name"><strong>{{ item.name }}</strong><span>{{ item.status }}<template v-if="item.reason"> — {{ item.reason }}</template></span></li></ul>
        <div v-if="data.devices.storageDevices.some((device: any) => String(device.health).toUpperCase() !== 'HEALTHY')" class="context-actions">
          <RouterLink v-for="device in data.devices.storageDevices.filter((item: any) => String(item.health).toUpperCase() !== 'HEALTHY')" :key="device.id" class="shell-button shell-button--secondary" :to="`/admin/storage-devices/${encodeURIComponent(device.id)}`">Inspect degraded device {{ device.id }}</RouterLink>
        </div>
      </ShellCard>
      <div class="card-grid supporting-status">
        <ShellCard title="Admin API" eyebrow="Control Plane"><ShellBadge tone="positive" :label="data.health.status" /><p>{{ data.health.message }}</p></ShellCard>
        <ShellCard title="Process" eyebrow="Liveness"><ShellBadge tone="positive" :label="data.liveness.status" /><p>{{ data.liveness.message }}</p></ShellCard>
      </div>
      <section aria-labelledby="capability-catalog">
        <p class="section-kicker">Object Storage administration</p>
        <h3 id="capability-catalog">Available capabilities</h3>
        <div class="capability-catalog">
          <article aria-labelledby="runtime-evidence">
            <h4 id="runtime-evidence">Runtime evidence</h4>
            <p>Inspect current runtime selection and provider-backed operational evidence.</p>
            <ul>
              <li><RouterLink to="/admin/backend-status"><strong>Backend status</strong><span>Selected backend, catalogs, and storage roots.</span></RouterLink></li>
              <li><RouterLink to="/admin/data-hygiene"><strong>Data hygiene</strong><span>Recovery, garbage-collection, and scrub evidence.</span></RouterLink></li>
              <li><RouterLink to="/admin/observability"><strong>Observability</strong><span>Audit, metrics, and trace provider evidence.</span></RouterLink></li>
            </ul>
          </article>
          <article aria-labelledby="storage-configuration">
            <h4 id="storage-configuration">Storage configuration</h4>
            <p>Read the configured storage catalogs and capacity state.</p>
            <ul>
              <li><RouterLink to="/admin/storage-policies"><strong>Storage policies</strong><span>Read-only storage-class catalog.</span></RouterLink></li>
              <li><RouterLink to="/admin/storage-devices"><strong>Storage devices</strong><span>Device health, capacity, and eligibility.</span></RouterLink></li>
              <li><RouterLink to="/admin/disk-sets"><strong>Disk-set topology</strong><span>Failure domains and device membership.</span></RouterLink></li>
              <li><RouterLink to="/admin/capacity"><strong>Bucket capacity</strong><span>Capacity accounting and quota status.</span></RouterLink></li>
            </ul>
          </article>
          <article aria-labelledby="admin-tools">
            <h4 id="admin-tools">Admin tools</h4>
            <p>Run bounded validation, credential administration, and diagnostics without exposing an alternate object API.</p>
            <ul>
              <li><RouterLink to="/admin/storage-policies/validate"><strong>Validate policy</strong><span>Check a proposal without persisting it.</span></RouterLink></li>
              <li><RouterLink to="/admin/security/access-keys"><strong>Access keys &amp; grants</strong><span>Create S3 access keys, assign bucket permissions, or revoke keys.</span></RouterLink></li>
              <li><RouterLink to="/admin/security/s3-keys"><strong>Local S3 keys</strong><span>Inspect metadata and perform additive rotation.</span></RouterLink></li>
              <li><RouterLink to="/admin/expiry-policy"><strong>Multipart expiry</strong><span>Inspect or commit multipart upload idle expiry policy.</span></RouterLink></li>
              <li><RouterLink to="/admin/s3-diagnostics"><strong>S3 diagnostics</strong><span>Run a signed HeadObject against the S3 Data Plane.</span></RouterLink></li>
              <li><RouterLink to="/admin/docs"><strong>Documentation</strong><span>Product, operations, and API guidance.</span></RouterLink></li>
            </ul>
          </article>
        </div>
      </section>
    </template>

    <template v-else-if="kind === 'backend' && data">
      <section class="priority-summary" aria-labelledby="backend-summary"><div><p class="section-kicker">Runtime selection</p><h3 id="backend-summary">{{ data.selectedBackend || 'Backend unavailable' }}</h3><p>Profile <strong>{{ data.selection?.profile || 'Unavailable' }}</strong></p></div><ShellBadge :tone="backendAttention(data).length ? 'danger' : 'positive'" :label="backendAttention(data).length ? 'Attention required' : 'Available'" /></section>
      <ShellBanner v-for="finding in backendAttention(data)" :key="finding.name" tone="danger" :title="finding.name">{{ finding.message }}</ShellBanner>
      <ShellDisclosure title="Selection diagnostics" summary="Show the property that selected this backend">
        <dl class="facts"><dt>Selecting property</dt><dd>{{ data.selection?.property?.name || 'Unavailable' }} = {{ data.selection?.property?.value || 'Unavailable' }}</dd></dl>
      </ShellDisclosure>
      <ShellDisclosure title="Catalog evidence" summary="Show catalog availability, counts, and source paths">
        <div class="card-grid compact"><article v-for="(catalog, name) in data.catalogs" :key="name"><strong>{{ catalogLabels[String(name)] || name }}</strong><dl class="facts"><dt>Catalog count</dt><dd>{{ catalog.itemCount ?? 'Unavailable' }}</dd><dt>Source path</dt><dd>{{ catalog.sourceDirectory || 'Unavailable — not returned by the Admin API' }}</dd></dl><ShellBadge :tone="catalog.availability === 'available' ? 'positive' : 'warning'" :label="catalog.availability || 'Unavailable'" /></article></div>
      </ShellDisclosure>
      <ShellDisclosure title="Storage-root evidence" summary="Show configured paths and availability">
        <ul><li v-for="(root, name) in data.storageRoots" :key="name"><strong>{{ name }}</strong>: {{ root.path }} — {{ root.availability }}</li></ul>
      </ShellDisclosure>
      <ShellDisclosure v-if="data.cluster" title="Cluster topology, workers &amp; JVM runtime" summary="Show quorum, voter membership, replica repair, erasure-coding workers, and JVM memory">
        <dl class="facts">
          <dt>Cluster mode</dt><dd>{{ data.cluster.mode }} ({{ data.cluster.membershipAuthority }})</dd>
          <dt>Quorum</dt><dd>{{ data.cluster.quorum?.available ? 'Available' : 'Unavailable' }} ({{ data.cluster.quorum?.requiredVoters }} of {{ data.cluster.quorum?.configuredVoters }} voters)</dd>
          <dt>Repair backlog</dt><dd>{{ data.cluster.repairs?.backlog ?? 'Unavailable' }} (ensured {{ data.cluster.repairs?.ensured ?? 0 }}, published {{ data.cluster.repairs?.published ?? 0 }})</dd>
          <template v-if="data.cluster.ecWorkers">
            <dt>EC shard healing</dt><dd>scans {{ data.cluster.ecWorkers.ecShardHealing?.scans ?? 0 }} · succeeded {{ data.cluster.ecWorkers.ecShardHealing?.succeeded ?? 0 }} · blocked {{ data.cluster.ecWorkers.ecShardHealing?.blocked ?? 0 }}</dd>
            <dt>EC reads &amp; rebalance</dt><dd>reads {{ data.cluster.ecWorkers.ecReads?.requests ?? 0 }} (reconstructed {{ data.cluster.ecWorkers.ecReads?.reconstructedReads ?? 0 }}) · rebalance committed {{ data.cluster.ecWorkers.ecRebalance?.committed ?? 0 }}</dd>
            <dt>EC cleanup</dt><dd>claims {{ data.cluster.ecWorkers.ecCleanup?.claims ?? 0 }} · deletes {{ data.cluster.ecWorkers.ecCleanup?.deletes ?? 0 }}</dd>
          </template>
          <template v-if="data.cluster.jvmRuntime">
            <dt>JVM heap</dt><dd>{{ bytes(data.cluster.jvmRuntime.heapUsedBytes) }} used / {{ bytes(data.cluster.jvmRuntime.heapCommittedBytes) }} committed</dd>
            <dt>JVM non-heap &amp; direct</dt><dd>{{ bytes(data.cluster.jvmRuntime.nonHeapUsedBytes) }} non-heap · {{ bytes(data.cluster.jvmRuntime.directBufferUsedBytes) }} direct · {{ data.cluster.jvmRuntime.liveThreadCount }} threads</dd>
          </template>
        </dl>
      </ShellDisclosure>
    </template>

    <template v-else-if="kind === 'policies' && data">
      <ShellBanner tone="info" title="Read-only configuration-as-code">Changes require YAML configuration followed by catalog reload or redeployment. No create, edit, save, or delete actions are available.</ShellBanner>
      <ShellPageState v-if="data.storagePolicies.length === 0" state="empty" heading="No storage policies configured" />
      <div v-else class="list-grid"><RouterLink v-for="policy in data.storagePolicies" :key="policy.storageClassId" class="resource-link" :to="storagePolicyDetailRoute(policy.storageClassId)"><strong>{{ policy.storageClassId }}</strong><span>Replication × {{ policy.replication.factor }}</span></RouterLink></div>
    </template>

    <ShellCard v-else-if="kind === 'policy-detail' && data" :title="data.storageClassId" eyebrow="Read-only policy">
      <ShellBanner tone="info" title="Read-only configuration-as-code">Changes require YAML configuration followed by catalog reload or redeployment.</ShellBanner>
      <div class="pipeline"><article v-for="stage in ['dedup','compression','encryption','erasureCoding','replication']" :key="stage"><h3>{{ stage }}</h3><pre>{{ data[stage] ? JSON.stringify(data[stage], null, 2) : 'Not configured' }}</pre></article></div>
    </ShellCard>

    <ShellCard v-else-if="kind === 'policy-validation'" title="Non-persistent validation" eyebrow="Validation only">
      <ShellBanner tone="warning" title="Validation only — non-persistent">This proposal is never written to the storage-policy catalog.</ShellBanner>
      <form class="form-grid" @submit.prevent="validatePolicy"><label>Storage class ID<input v-model="proposal.storageClassId" required></label><label>Data blocks<input v-model.number="proposal.dataBlocks" type="number" min="1" required></label><label>Parity blocks<input v-model.number="proposal.parityBlocks" type="number" min="0" required></label><label>Replication factor<input v-model.number="proposal.replicationFactor" type="number" min="1" required></label><button class="shell-button" type="submit" :disabled="operationLoading">{{ operationLoading ? 'Validating proposal…' : 'Validate proposal without saving' }}</button></form>
      <p v-if="operationLoading" class="operation-progress" role="status">Validation in progress. The proposal will not be persisted.</p>
      <ShellBanner v-else-if="operationError" tone="danger" title="Policy validation could not be completed" aria-live="assertive">{{ operationError instanceof Error ? operationError.message : 'Check the proposal or connection and try again.' }} Your proposal is preserved. Correct it or retry; the catalog was not changed.</ShellBanner>
      <section v-else-if="data" aria-live="polite"><ShellBanner :tone="data.valid ? 'positive' : 'warning'" :title="`Validation ${data.valid ? 'succeeded' : 'found corrections'}`">Proposal {{ proposal.storageClassId }} was not persisted. The storage-policy catalog was not changed by this validation.</ShellBanner><h3>Validation report: {{ data.valid ? 'Valid' : 'Invalid' }}</h3><ul><li v-for="finding in data.errors" :key="finding.field">{{ finding.field }}: {{ finding.message }}</li></ul><div v-if="policyCatalogEvidence" class="catalog-evidence"><h4>Storage-policy catalog refreshed after validation</h4><p>{{ policyCatalogEvidence.unchanged ? 'Catalog unchanged — the proposal was not persisted.' : 'Catalog changed outside this validation request; review the refreshed catalog.' }}</p><p>Before: {{ policyCatalogEvidence.before.join(', ') || 'No policies' }}</p><p>After refresh: {{ policyCatalogEvidence.after.join(', ') || 'No policies' }}</p></div></section>
    </ShellCard>

    <template v-else-if="kind === 'devices' && data"><ShellBanner tone="info" title="Read-only configuration-as-code">Device catalog mutation is unavailable.</ShellBanner><ShellPageState v-if="!data.storageDevices.length" state="empty" heading="No devices configured" /><div v-else class="list-grid"><RouterLink v-for="device in data.storageDevices" :key="device.id" class="resource-link" :to="`/admin/storage-devices/${encodeURIComponent(device.id)}`"><strong>{{ device.id }}</strong><span>{{ device.health }} · {{ bytes(device.availableCapacityBytes) }} available</span></RouterLink></div></template>
    <ShellCard v-else-if="kind === 'device-detail' && data" :title="data.id" eyebrow="Read-only device"><ShellBanner tone="info" title="Read-only configuration-as-code">No create, edit, retire, or delete action is available.</ShellBanner><dl class="facts"><dt>Path</dt><dd>{{ data.storagePath }}</dd><dt>Health</dt><dd>{{ data.health }}</dd><dt>Total capacity</dt><dd>{{ bytes(data.totalCapacityBytes) }}</dd><dt>Available capacity</dt><dd>{{ bytes(data.availableCapacityBytes) }}</dd><dt>Read eligibility</dt><dd>{{ eligibility(data.readEligible) }}</dd><dt>Write eligibility</dt><dd>{{ eligibility(data.writeEligible) }}</dd></dl></ShellCard>

    <template v-else-if="kind === 'disk-sets' && data"><ShellBanner tone="info" title="Read-only topology">Disk-set and membership mutation is unavailable.</ShellBanner><ShellPageState v-if="!data.diskSets.length" state="empty" heading="No disk sets configured" /><div v-else class="list-grid"><RouterLink v-for="set in data.diskSets" :key="set.name" class="resource-link" :to="`/admin/disk-sets/${encodeURIComponent(set.name)}`"><strong>{{ set.name }}</strong><span>{{ set.failureDomain }} · {{ set.size }} devices</span></RouterLink></div></template>
    <ShellCard v-else-if="kind === 'disk-set-detail' && data" :title="data.name" eyebrow="Read-only topology"><p>Failure domain: <strong>{{ data.failureDomain }}</strong></p><h3>Members</h3><ul><li v-for="device in data.devices" :key="device"><RouterLink :to="`/admin/storage-devices/${encodeURIComponent(device)}`">{{ device }}</RouterLink></li></ul><p>No disk-set or membership mutation action is available.</p></ShellCard>

    <ShellCard v-else-if="kind === 'capacity'" title="Find bucket capacity" eyebrow="Accounting only"><p>This lookup does not list buckets, objects, or object keys.</p><form class="inline-form" @submit.prevent="lookupCapacity"><label>Bucket name<input v-model="bucket" required></label><button class="shell-button" type="submit">Look up capacity</button></form></ShellCard>
    <ShellCard v-else-if="kind === 'capacity-detail' && data" :title="data.bucket" eyebrow="Capacity and quota status">
      <div v-if="typeof data.quotaBytes === 'number' && data.quotaBytes > 0" class="quota-meter">
        <div class="quota-meter__head">
          <strong>{{ humanBytes(data.usedBytes) }} used of {{ humanBytes(data.quotaBytes) }}</strong>
          <span>{{ quotaPercent(data.usedBytes, data.quotaBytes) }}%</span>
        </div>
        <div class="quota-meter__track" role="progressbar" :aria-valuenow="quotaPercent(data.usedBytes, data.quotaBytes)" aria-valuemin="0" aria-valuemax="100">
          <div class="quota-meter__fill" :style="{ width: `${quotaPercent(data.usedBytes, data.quotaBytes)}%` }"></div>
        </div>
      </div>
      <dl class="facts">
        <dt>Used</dt><dd><span>{{ bytes(data.usedBytes) }}</span><small v-if="humanBytes(data.usedBytes)" class="human-unit"> · {{ humanBytes(data.usedBytes) }}</small></dd>
        <dt>Reserved</dt><dd><span>{{ bytes(data.reservedBytes) }}</span><small v-if="humanBytes(data.reservedBytes)" class="human-unit"> · {{ humanBytes(data.reservedBytes) }}</small></dd>
        <dt>Quota</dt><dd><span>{{ bytes(data.quotaBytes) }}</span><small v-if="humanBytes(data.quotaBytes)" class="human-unit"> · {{ humanBytes(data.quotaBytes) }}</small></dd>
        <dt>Rejected reservations</dt><dd>{{ data.rejectedReservations }}</dd>
        <dt>Last rejected</dt><dd><span>{{ bytes(data.lastRejectedBytes) }}</span><small v-if="humanBytes(data.lastRejectedBytes)" class="human-unit"> · {{ humanBytes(data.lastRejectedBytes) }}</small></dd>
      </dl>
      <form class="inline-form" @submit.prevent="updateQuota"><label>New quota in bytes<input v-model.number="quotaBytes" type="number" min="0" step="1" required :disabled="operationLoading"></label><button class="shell-button" type="submit" :disabled="operationLoading">{{ operationLoading ? 'Updating quota…' : 'Update quota' }}</button></form>
      <p v-if="operationLoading" class="operation-progress" role="status">Admin Control Plane quota update is in progress. Duplicate submission is disabled.</p>
      <ShellBanner v-else-if="operationError" tone="danger" title="Quota update could not be completed" aria-live="assertive">{{ operationError instanceof Error ? operationError.message : 'The Admin API rejected the quota update.' }} The quota was not changed. Your entered value is preserved. Correct it or retry.</ShellBanner>
      <ShellBanner v-else-if="quotaUpdateSucceeded" tone="positive" title="Quota updated" aria-live="polite">The displayed accounting is the authoritative Admin API response.</ShellBanner>
      <p>No bucket or object browsing is available.</p>
    </ShellCard>

    <div v-else-if="kind === 'data-hygiene' || kind === 'observability'" class="card-grid">
      <ShellCard v-for="(report, name) in reports" :key="name" :title="String(name)" eyebrow="Provider evidence">
        <template v-if="report.state !== 'ready'">
          <ShellBadge tone="warning" label="Not configured" />
          <h2 class="report-state-heading">Provider not configured</h2>
          <h3>{{ String(name) }} evidence unavailable</h3>
          <p>{{ report.message }}</p>
          <p><strong>Operational impact:</strong> {{ reportImpact(String(name)) }}</p>
          <div class="context-actions"><button class="shell-button shell-button--secondary" type="button" @click="load">Retry evidence</button><RouterLink class="text-link" to="/admin/docs">Open configuration documentation</RouterLink></div>
          <p class="unsupported-note">The {{ String(name) }} operation is not available from this page.</p>
        </template>
        <template v-else>
          <div class="report-header-row">
            <ShellBadge :tone="reportBadgeTone(report.value)" :label="reportBadgeLabel(report.value)" />
            <span class="unsupported-note">Read-only snapshot</span>
          </div>
          <dl class="facts report-facts">
            <template v-for="entry in extractReportEntries(report.value)" :key="entry.label">
              <dt>{{ entry.label }}</dt>
              <dd>{{ entry.value }}</dd>
            </template>
          </dl>
          <ShellDisclosure title="Raw JSON payload" summary="Inspect sanitized provider JSON">
            <pre>{{ JSON.stringify(report.value, null, 2) }}</pre>
          </ShellDisclosure>
        </template>
      </ShellCard>
    </div>

    <template v-else-if="kind === 'access-keys' && data">
      <ShellBanner v-if="!data.durableMutationSupported" tone="warning" title="Static properties mode">
        Durable S3 credential and policy files are not configured on this instance. Existing static principals are listed read-only.
      </ShellBanner>

      <ShellCard v-if="newlyCreatedKey" title="New S3 access key created — save secret now" eyebrow="One-time secret disclosure">
        <ShellBanner tone="positive" title="Credentials ready for immediate use">
          The Secret Access Key is shown only once and is never returned again by the Admin API or stored in browser storage.
        </ShellBanner>
        <dl class="facts secret-facts">
          <dt>Principal</dt><dd><strong>{{ newlyCreatedKey.principal }}</strong></dd>
          <dt>Access Key ID</dt>
          <dd class="copy-row">
            <code>{{ newlyCreatedKey.accessKey }}</code>
            <button class="shell-button shell-button--secondary" type="button" @click="copySecretText(newlyCreatedKey.accessKey, 'accessKey')">
              {{ copiedField === 'accessKey' ? 'Copied' : 'Copy ID' }}
            </button>
          </dd>
          <dt>Secret Access Key</dt>
          <dd class="copy-row">
            <code>{{ newlyCreatedKey.secretKey }}</code>
            <button class="shell-button shell-button--secondary" type="button" @click="copySecretText(newlyCreatedKey.secretKey, 'secretKey')">
              {{ copiedField === 'secretKey' ? 'Copied' : 'Copy Secret' }}
            </button>
          </dd>
        </dl>
        <div class="context-actions">
          <button class="shell-button" type="button" @click="openCreatedKeyInWorkspace(newlyCreatedKey)">
            Open in User Workspace →
          </button>
          <button class="shell-button shell-button--secondary" type="button" @click="newlyCreatedKey = undefined">
            Dismiss secret banner
          </button>
        </div>
      </ShellCard>

      <ShellCard v-if="data.durableMutationSupported" title="Create scoped S3 access key" eyebrow="Simple permissions wizard">
        <p class="unsupported-note">Grant least-privilege bucket access in one step without editing raw IAM JSON policies.</p>
        <form class="stack-form" @submit.prevent="submitCreateAccessKey">
          <div class="form-grid">
            <label>Principal / Application name<input v-model="keyForm.principal" placeholder="e.g. macbook-backup or team-drive" required :disabled="operationLoading"></label>
            <label>Custom Access Key ID (optional)<input v-model="keyForm.accessKey" placeholder="Auto-generate AKIA…" :disabled="operationLoading"></label>
          </div>
          <div class="grants-list">
            <div v-for="(grant, idx) in keyForm.grants" :key="idx" class="grant-row">
              <label><span>Bucket (<code>*</code> for all)</span><input v-model="grant.bucket" placeholder="e.g. workspace or *" required :disabled="operationLoading"></label>
              <label>Permission level
                <select v-model="grant.permission" :disabled="operationLoading">
                  <option value="READ_ONLY">Read Only (list, download, versions)</option>
                  <option value="READ_WRITE">Read &amp; Write (upload, tag, delete)</option>
                  <option value="OWNER">Owner (create/configure bucket &amp; objects)</option>
                </select>
              </label>
              <label>Key prefix (optional)<input v-model="grant.keyPrefix" placeholder="e.g. projects/2026/" :disabled="operationLoading"></label>
              <button v-if="keyForm.grants.length > 1" class="shell-button shell-button--secondary" type="button" @click="removeGrantRow(idx)">Remove</button>
            </div>
          </div>
          <div class="context-actions">
            <button class="shell-button shell-button--secondary" type="button" :disabled="operationLoading" @click="addGrantRow">+ Add bucket grant</button>
            <button class="shell-button" type="submit" :disabled="operationLoading">{{ operationLoading ? 'Creating key…' : 'Create S3 access key' }}</button>
          </div>
        </form>
        <ShellBanner v-if="operationError" tone="danger" title="Access key operation failed" aria-live="assertive">
          {{ operationError instanceof Error ? operationError.message : 'Could not update S3 access control.' }}
        </ShellBanner>
      </ShellCard>

      <ShellCard title="Configured S3 access keys" eyebrow="Credential inventory">
        <p v-if="!data.accessKeys.length" class="unsupported-note">No S3 access keys configured yet.</p>
        <div v-else class="key-inventory">
          <article v-for="item in data.accessKeys" :key="item.accessKey" class="key-item">
            <div class="key-item__header">
              <div>
                <strong>{{ item.principal }}</strong>
                <code class="key-code">{{ item.accessKey }}</code>
              </div>
              <ShellBadge :tone="item.revoked ? 'danger' : 'positive'" :label="item.revoked ? 'Revoked' : 'Active'" />
            </div>
            <ul v-if="summarizePrincipalRules(item.rules).length" class="grant-pills">
              <li v-for="(g, gIdx) in summarizePrincipalRules(item.rules)" :key="gIdx">
                <strong>{{ g.level }}</strong> on <code>{{ g.bucket }}{{ g.prefix ? `/${g.prefix}` : '' }}</code>
              </li>
            </ul>
            <p v-else class="unsupported-note">No explicit allow rules attached to principal <code>{{ item.principal }}</code>.</p>

            <div v-if="editingGrantsForKey === item.accessKey" class="grants-editor">
              <div v-for="(row, rIdx) in editingGrantsRows" :key="rIdx" class="grant-row">
                <label>Bucket<input v-model="row.bucket" required></label>
                <label>Permission
                  <select v-model="row.permission">
                    <option value="READ_ONLY">Read Only</option>
                    <option value="READ_WRITE">Read &amp; Write</option>
                    <option value="OWNER">Owner</option>
                  </select>
                </label>
                <label>Prefix<input v-model="row.keyPrefix"></label>
              </div>
              <div class="context-actions">
                <button class="shell-button shell-button--secondary" type="button" @click="editingGrantsRows.push({ bucket: '*', permission: 'READ_WRITE', keyPrefix: '' })">+ Add grant</button>
                <button class="shell-button" type="button" :disabled="operationLoading" @click="saveEditedGrants(item.accessKey)">Save grants</button>
                <button class="shell-button shell-button--secondary" type="button" @click="editingGrantsForKey = undefined">Cancel</button>
              </div>
            </div>

            <div v-else-if="item.mutable && !item.revoked" class="context-actions">
              <button class="shell-button shell-button--secondary" type="button" :disabled="operationLoading" @click="startEditingGrants(item)">Edit bucket grants</button>
              <button class="shell-button shell-button--secondary" type="button" :disabled="operationLoading" @click="handleRevokeKey(item.accessKey)">Revoke key</button>
            </div>
          </article>
        </div>
      </ShellCard>
    </template>

    <template v-else-if="kind === 'expiry-policy'">
      <ShellCard v-if="expiryUnavailableReason" title="Cluster multipart expiry policy not active on standalone node" eyebrow="Topology boundary">
        <ShellBadge tone="warning" label="Single-node / local profile" />
        <p>{{ expiryUnavailableReason }}</p>
        <p class="unsupported-note">
          Replicated multipart upload idle-expiry policies are committed through Ratis consensus when running under the <code>storage-engine-cluster</code> profile.
        </p>
      </ShellCard>
      <ShellCard v-else-if="data" title="Incomplete multipart upload idle expiry" eyebrow="Cluster policy">
        <dl class="facts">
          <dt>Maximum idle age</dt><dd>{{ (data.idleAgeSeconds ?? expiryIdleSecondsInput).toLocaleString() }} seconds ({{ Math.round(((data.idleAgeSeconds ?? expiryIdleSecondsInput) || 0) / 3600 * 10) / 10 }} hours)</dd>
          <dt>Committed policy version</dt><dd>v{{ data.policyVersion ?? 0 }}</dd>
        </dl>
        <form class="inline-form" @submit.prevent="submitExpiryPolicy">
          <label>Max idle age (seconds)<input v-model.number="expiryIdleSecondsInput" type="number" min="60" step="60" required :disabled="operationLoading"></label>
          <button class="shell-button" type="submit" :disabled="operationLoading">{{ operationLoading ? 'Committing policy…' : 'Commit expiry policy' }}</button>
        </form>
        <div class="context-actions">
          <button class="shell-button shell-button--secondary" type="button" @click="expiryIdleSecondsInput = 3600">1 hour (3,600s)</button>
          <button class="shell-button shell-button--secondary" type="button" @click="expiryIdleSecondsInput = 86400">24 hours (86,400s)</button>
          <button class="shell-button shell-button--secondary" type="button" @click="expiryIdleSecondsInput = 604800">7 days (604,800s)</button>
        </div>
        <ShellBanner v-if="operationError" tone="danger" title="Expiry policy update failed" aria-live="assertive">{{ operationError instanceof Error ? operationError.message : 'Unable to commit expiry policy.' }}</ShellBanner>
        <ShellBanner v-else-if="expiryUpdateSucceeded" tone="positive" title="Multipart expiry policy committed">Authoritative policy version v{{ data.policyVersion }} is active.</ShellBanner>
      </ShellCard>
    </template>

    <template v-else-if="kind === 'key-management' && data">
      <ShellBanner tone="warning" title="Additive local rotation">Rotation creates a new current key and retains existing decrypt keys. Back up the durable key ring before rotating. Status requires Admin read authorization; rotation requires scope magrathea.admin.write.</ShellBanner>
      <ShellCard title="Local S3 encryption key" eyebrow="Metadata-only status">
        <dl class="facts"><dt>Provider</dt><dd>{{ data.provider }}</dd><dt>Algorithm</dt><dd>{{ data.algorithm }}</dd><dt>Envelope version</dt><dd>{{ data.envelopeVersion }}</dd><dt>Current key ID</dt><dd>{{ data.currentKeyId }}</dd><dt>Decrypt-capable keys</dt><dd>{{ data.decryptKeyCount }}</dd><dt>Rotation generation</dt><dd>{{ data.rotationGeneration }}</dd><dt>Rotation support</dt><dd>{{ data.rotationSupported ? 'Supported' : 'Not supported' }}</dd></dl>
        <form class="rotation-form" @submit.prevent="rotateS3Key">
          <label class="confirmation-control"><input v-model="rotationConfirmed" type="checkbox" :disabled="operationLoading || !data.rotationSupported">I understand that rotation retains existing decrypt keys and requires a durable key-ring backup.</label>
          <button class="shell-button" type="submit" :disabled="operationLoading || !rotationConfirmed || !data.rotationSupported">{{ operationLoading ? 'Rotating local S3 key…' : 'Rotate local S3 key' }}</button>
        </form>
        <p v-if="operationLoading" class="operation-progress" role="status">Admin Control Plane key rotation is in progress. Duplicate submission is disabled.</p>
        <ShellBanner v-else-if="operationError" tone="danger" title="Key rotation could not be completed" aria-live="assertive">{{ operationError instanceof Error ? operationError.message : 'The Admin API rejected key rotation.' }} The local S3 key was not rotated. Admin write authorization or retry is required.</ShellBanner>
        <ShellBanner v-else-if="keyRotationSucceeded" tone="positive" title="Local S3 key rotated" aria-live="polite">The displayed metadata is the authoritative Admin API response. Existing decrypt keys remain retained.</ShellBanner>
        <p class="unsupported-note">Raw key material, the key-ring path, credentials, authorization headers, and signed values are never displayed.</p>
      </ShellCard>
    </template>

    <ShellCard v-else-if="kind === 'diagnostics'" title="Signed HeadObject" eyebrow="S3 Data Plane">
      <ShellBanner tone="info" title="Separate S3 client">This diagnostic never calls Admin or private storage-engine object endpoints and grants only the selected credential profile's privileges. Credentials and signed headers are never displayed.</ShellBanner>
      <ShellBanner v-if="!s3Client && activeMemorySession" tone="positive" title="Connected to active in-memory S3 session">
        Using active in-memory credentials for principal <strong>{{ activeMemorySession.principal || activeMemorySession.accessKey }}</strong> against <code>{{ activeMemorySession.endpoint }}</code>.
      </ShellBanner>
      <form class="form-grid" @submit.prevent="runDiagnostic">
        <template v-if="!s3Client">
          <label>S3 Data Plane URL<input v-model="diagnostic.s3Endpoint" type="url" required autocomplete="off"></label>
          <label v-if="!activeMemorySession">Access Key ID<input v-model="diagnostic.accessKey" required autocomplete="off"></label>
          <label v-if="!activeMemorySession">Secret Access Key (in-memory only)<input v-model="diagnostic.secretKey" type="password" required autocomplete="off"></label>
        </template>
        <label>Credential profile<input v-model="diagnostic.credentialProfile" required autocomplete="off"></label>
        <label>Bucket<input v-model="diagnostic.bucket" required></label>
        <label>Object key<input v-model="diagnostic.key" required></label>
        <button class="shell-button" type="submit" :disabled="operationLoading">{{ operationLoading ? 'Running HeadObject…' : 'Run HeadObject' }}</button>
      </form>
      <ShellBanner v-if="operationError" tone="danger" title="S3 HeadObject diagnostic failed" aria-live="assertive">
        {{ operationError instanceof Error ? operationError.message : 'Unable to execute S3 HeadObject.' }}
      </ShellBanner>
      <dl v-if="data" class="facts" aria-live="polite"><dt>Request method</dt><dd>{{ data.request?.method || 'HEAD' }}</dd><dt>Safe S3 target</dt><dd>{{ data.request?.target || 'Not returned by client' }}</dd><dt>Outcome</dt><dd>{{ data.ok ? 'S3 accepted the request' : 'S3 rejected the request' }}</dd><dt>Status</dt><dd>{{ data.status }} {{ data.statusText }}</dd><dt>S3 request ID</dt><dd>{{ data.requestId || 'Not returned' }}</dd><dt>ETag</dt><dd>{{ data.eTag || 'Not returned' }}</dd><dt>Content length</dt><dd>{{ data.contentLength ?? 'Not returned' }}</dd><dt>S3 error code</dt><dd>{{ data.errorCode || 'Not returned' }}</dd></dl>
    </ShellCard>
  </section>
</template>

<style scoped>
.object-storage-page { display: grid; gap: var(--shell-space-5); }
.visually-hidden { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; border: 0; }
.card-grid, .list-grid, .pipeline { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 16rem), 1fr)); gap: var(--shell-space-4); }
.capability-catalog { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 19rem), 1fr)); gap: var(--shell-space-5); margin-top: var(--shell-space-4); }
.capability-catalog article { min-width: 0; padding-top: var(--shell-space-3); border-top: 3px solid var(--shell-brand); }
.capability-catalog h4 { margin: 0; font-size: var(--shell-text-md); }.capability-catalog article > p { min-height: 3em; color: var(--shell-text-muted); }
.capability-catalog ul { display: grid; gap: 0; padding: 0; margin: 0; border-bottom: 1px solid var(--shell-border); list-style: none; }
.capability-catalog a { min-height: 2.75rem; padding: 0.55rem 0; display: flex; align-items: center; color: var(--shell-text); border-top: 1px solid var(--shell-border); text-decoration: none; }
.capability-catalog a:hover, .capability-catalog a:focus-visible { color: var(--shell-brand-strong); background: var(--shell-brand-soft); outline-offset: 2px; }.capability-catalog a span { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; border: 0; }
.priority-summary { display: flex; align-items: center; justify-content: space-between; gap: var(--shell-space-4); padding: clamp(var(--shell-space-4), 4vw, var(--shell-space-6)); background: var(--shell-surface-raised); border: 1px solid var(--shell-border); border-left: 0.35rem solid var(--shell-positive); border-radius: var(--shell-radius-md); }
.priority-summary--attention { border-left-color: var(--shell-danger); }
.priority-summary h3, #quick-tasks { margin: 0; font-size: clamp(1.25rem, 3vw, 1.75rem); }.priority-summary p { margin-bottom: 0; }
.section-kicker { margin: 0 0 var(--shell-space-1); color: var(--shell-text-muted); font-size: var(--shell-text-xs); font-weight: 800; letter-spacing: .08em; text-transform: uppercase; }
.attention-list { display: grid; gap: var(--shell-space-3); padding: 0; list-style: none; }.attention-list li { display: grid; gap: var(--shell-space-1); padding-left: var(--shell-space-3); border-left: 3px solid var(--shell-danger); }
.context-actions { display: flex; flex-wrap: wrap; align-items: center; gap: var(--shell-space-3); margin-top: var(--shell-space-4); }.text-link { color: var(--shell-link, var(--shell-brand)); font-weight: 700; text-underline-offset: .2em; }.unsupported-note { color: var(--shell-text-muted); font-size: var(--shell-text-sm); }.operation-progress { padding: var(--shell-space-3); border-left: 3px solid var(--shell-info); }
.card-grid.compact article { padding: var(--shell-space-4); background: var(--shell-surface-canvas); border-radius: var(--shell-radius-sm); overflow-wrap: anywhere; }
.resource-link { display: grid; gap: var(--shell-space-2); min-height: 5rem; padding: var(--shell-space-4); color: var(--shell-text); background: var(--shell-surface-raised); border: 1px solid var(--shell-border); border-radius: var(--shell-radius-md); text-decoration: none; }
.resource-link:hover, .resource-link:focus-visible { border-color: var(--shell-brand); }
.resource-link span { color: var(--shell-text-muted); }
.facts { display: grid; grid-template-columns: minmax(8rem, 0.5fr) minmax(0, 1fr); gap: var(--shell-space-2) var(--shell-space-4); }
.facts dt { font-weight: 700; overflow-wrap: anywhere; }.facts dd { margin: 0; overflow-wrap: anywhere; }
.human-unit { color: var(--shell-text-muted); font-weight: 600; }
.quota-meter { display: grid; gap: var(--shell-space-2); margin-bottom: var(--shell-space-4); padding: var(--shell-space-3); background: var(--shell-surface-canvas); border: 1px solid var(--shell-border); border-radius: var(--shell-radius-sm); }
.quota-meter__head { display: flex; align-items: center; justify-content: space-between; gap: var(--shell-space-2); font-size: var(--shell-text-sm); }
.quota-meter__track { height: 0.6rem; border-radius: 999px; background: var(--shell-surface-raised); overflow: hidden; }
.quota-meter__fill { height: 100%; border-radius: 999px; background: var(--shell-brand); transition: width 160ms ease; }
.report-header-row { display: flex; align-items: center; justify-content: space-between; gap: var(--shell-space-3); margin-bottom: var(--shell-space-3); }
.report-facts { margin-block: var(--shell-space-3); padding: var(--shell-space-3); background: var(--shell-surface-canvas); border-radius: var(--shell-radius-sm); }
.form-grid, .inline-form { display: flex; flex-wrap: wrap; align-items: end; gap: var(--shell-space-4); margin-block: var(--shell-space-4); }
.form-grid label, .inline-form label { display: grid; flex: 1 1 12rem; gap: var(--shell-space-2); font-weight: 700; }
.stack-form { display: grid; gap: var(--shell-space-4); }
.grants-list, .grants-editor { display: grid; gap: var(--shell-space-3); padding: var(--shell-space-3); background: var(--shell-surface-canvas); border: 1px solid var(--shell-border); border-radius: var(--shell-radius-sm); }
.grant-row { display: flex; flex-wrap: wrap; align-items: end; gap: var(--shell-space-3); }
.grant-row label { display: grid; flex: 1 1 10rem; gap: var(--shell-space-1); font-weight: 700; font-size: var(--shell-text-sm); }
.key-inventory { display: grid; gap: var(--shell-space-3); }
.key-item { padding: var(--shell-space-4); background: var(--shell-surface-canvas); border: 1px solid var(--shell-border); border-radius: var(--shell-radius-sm); display: grid; gap: var(--shell-space-3); }
.key-item__header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: var(--shell-space-2); }
.key-code { margin-left: var(--shell-space-2); padding: 0.15rem 0.45rem; background: var(--shell-surface-raised); border: 1px solid var(--shell-border); border-radius: var(--shell-radius-sm); font-size: var(--shell-text-xs); }
.grant-pills { display: flex; flex-wrap: wrap; gap: var(--shell-space-2); padding: 0; margin: 0; list-style: none; }
.grant-pills li { padding: 0.25rem 0.6rem; background: var(--shell-surface-raised); border: 1px solid var(--shell-border); border-radius: 999px; font-size: var(--shell-text-xs); }
.copy-row { display: flex; flex-wrap: wrap; align-items: center; gap: var(--shell-space-2); }
.secret-facts code { padding: 0.25rem 0.5rem; background: var(--shell-surface-canvas); border: 1px solid var(--shell-border); border-radius: var(--shell-radius-sm); font-weight: 700; }
.rotation-form { display: grid; justify-items: start; gap: var(--shell-space-4); margin-block: var(--shell-space-5); }
.confirmation-control { display: flex; align-items: flex-start; gap: var(--shell-space-3); font-weight: 700; }
.confirmation-control input { flex: 0 0 auto; min-height: auto; width: auto; margin-top: .2rem; }
input, select { min-height: 2.75rem; width: 100%; padding: var(--shell-space-3); color: var(--shell-text); background: var(--shell-surface); border: 1px solid var(--shell-border); border-radius: var(--shell-radius-sm); }
pre { max-width: 100%; overflow: auto; white-space: pre-wrap; overflow-wrap: anywhere; }
@media (max-width: 30rem) { .facts { grid-template-columns: 1fr; }.facts dd { margin-bottom: var(--shell-space-3); } }
</style>
