<script setup lang="ts">
import { computed, inject, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { RouterLink, useRoute, useRouter } from 'vue-router'
import { ShellBadge, ShellBanner, ShellCard } from '@magrathea/product-shell'
import {
  adminApiClientKey,
  clearS3Session,
  createS3WorkspaceClient,
  encodeQrSvg,
  getS3Session,
  resolveDefaultS3Endpoint,
  setS3Session,
  subscribeS3Session,
  type AccessKeyInventory,
  type AccessKeyPolicyRule,
  type AdminApiClient,
  type BucketCapacity,
  type CreatedAccessKey,
  type S3BucketEncryptionConfig,
  type S3BucketLifecycleConfig,
  type S3BucketObjectLockConfig,
  type S3BucketSummary,
  type S3DownloadedObject,
  type S3InMemorySession,
  type S3ObjectSummary,
  type S3ObjectVersionEntry,
  type SimpleBucketPermission,
  type StorageDevice,
  type StoragePolicy,
  type UploadProgress,
  type UserInventory,
} from '@magrathea/object-storage-extension'
import {
  bytesToBestUnit,
  describeFileKind,
  extractDroppedFiles,
  formatHumanBytes,
  formatHumanTimestamp,
  parseDelimitedTable,
  shortVersionId,
  unitValueToBytes,
  type ByteUnit,
  type DroppedFileEntry,
} from './workspace-formatters'
import TablesLakehousePanel from './TablesLakehousePanel.vue'
import MagratheaDrivePanel from './MagratheaDrivePanel.vue'

type ConsoleSection = 'overview' | 'buckets' | 'files' | 'tables' | 'drive' | 'users' | 'devices'

interface BucketProtectionProfile {
  versioning: 'Enabled' | 'Suspended' | 'Unversioned'
  encryption: S3BucketEncryptionConfig
  objectLock: S3BucketObjectLockConfig
  lifecycle: S3BucketLifecycleConfig
  capacity?: BucketCapacity
}

const route = useRoute()
const router = useRouter()
const adminClient = inject<AdminApiClient | undefined>(adminApiClientKey, undefined)

const defaultEndpoint = typeof window !== 'undefined'
  ? resolveDefaultS3Endpoint(window.location)
  : 'http://127.0.0.1:8080'

const session = ref<S3InMemorySession | undefined>(getS3Session())
const unsubscribe = subscribeS3Session((next) => {
  session.value = next
})
onBeforeUnmount(() => {
  unsubscribe()
  revokePreviewUrl()
})

// Navigation & responsive sidebar state
const mobileNavOpen = ref(false)
const currentBucket = computed(() => (typeof route.params.bucket === 'string' ? route.params.bucket : ''))
const currentPrefix = computed(() => (typeof route.query.prefix === 'string' ? route.query.prefix : ''))
const activeSection = computed<ConsoleSection>(() => {
  if (currentBucket.value) return 'files'
  const q = typeof route.query.section === 'string' ? route.query.section : 'overview'
  if (['overview', 'buckets', 'files', 'tables', 'drive', 'users', 'devices'].includes(q)) return q as ConsoleSection
  return 'overview'
})

function navigateSection(sec: ConsoleSection, targetBucket?: string): void {
  mobileNavOpen.value = false
  if (sec === 'files') {
    const b = targetBucket || currentBucket.value || buckets.value[0]?.name
    if (b) {
      void router.push(`/workspace/buckets/${encodeURIComponent(b)}`)
      return
    }
    void router.push({ path: '/workspace', query: { section: 'buckets' } })
    return
  }
  void router.push({ path: '/workspace', query: sec === 'overview' ? {} : { section: sec } })
}

// Sign-In state
const loginMode = ref<'human' | 'access-key'>('human')
const showAdvancedEndpoint = ref(false)
const quickConnectAvailable = ref(false)
const quickConnectPrincipal = ref('homelab-admin')
const humanLoginForm = ref({
  username: '',
  password: '',
  endpoint: session.value?.endpoint || defaultEndpoint,
})
const keyLoginForm = ref({
  endpoint: session.value?.endpoint || defaultEndpoint,
  region: session.value?.region || 'us-east-1',
  accessKey: '',
  secretKey: '',
  principal: '',
})

const loading = ref(false)
const busy = ref(false)
const statusBanner = ref<{ tone: 'positive' | 'warning' | 'danger' | 'info'; title: string; detail: string } | undefined>()

// Telemetry & Catalog state (from Admin Control Plane when available)
const storageDevices = ref<readonly StorageDevice[]>([])
const storagePolicies = ref<readonly StoragePolicy[]>([])
const userInventory = ref<UserInventory | undefined>()
const keyInventory = ref<AccessKeyInventory | undefined>()
const backendEngineName = ref('storage-engine')

// Buckets & Protection state
const buckets = ref<readonly S3BucketSummary[]>([])
const bucketProfiles = ref<Record<string, BucketProtectionProfile>>({})

const newBucketForm = ref({
  name: '',
  storageClass: 'STANDARD',
  quotaEnabled: true,
  quotaAmount: 50,
  quotaUnit: 'GiB' as ByteUnit,
  enableVersioning: true,
  enableEncryption: true,
  enableObjectLock: false,
  lockMode: 'GOVERNANCE' as 'GOVERNANCE' | 'COMPLIANCE',
  lockDays: 30,
  enableLifecycle: true,
  noncurrentDays: 30,
  abortMultipartDays: 1,
})

// Bucket Settings Editor Drawer state
const configuringBucket = ref<string | undefined>()
const bucketSettingsForm = ref({
  quotaEnabled: false,
  quotaAmount: 50,
  quotaUnit: 'GiB' as ByteUnit,
  versioning: 'Enabled' as 'Enabled' | 'Suspended',
  encryptionEnabled: false,
  objectLockEnabled: false,
  lockMode: 'GOVERNANCE' as 'GOVERNANCE' | 'COMPLIANCE',
  lockDays: 30,
  lifecycleEnabled: false,
  noncurrentDays: 30,
  abortMultipartDays: 1,
  cleanExpiredDeleteMarkers: true,
})

// File Manager state
const folders = ref<readonly string[]>([])
const objects = ref<readonly S3ObjectSummary[]>([])
const allPrefixVersions = ref<readonly S3ObjectVersionEntry[]>([])
const showDeletedTimeline = ref(false)
const newFolderName = ref('')
const dragActive = ref(false)
const uploadStorageClass = ref('STANDARD')
const multipartThresholdMiB = ref(8)
const uploadQueueStatus = ref<{
  currentFile: string
  fileIndex: number
  totalFiles: number
  progress: UploadProgress
} | undefined>()

const fileSearchQuery = ref('')
const fileSortBy = ref<'name' | 'size' | 'modified'>('name')
const fileViewMode = ref<'table' | 'grid'>('table')
const selectedKeys = ref<string[]>([])

// Rename / Move modal state
const renameTarget = ref<{ kind: 'file' | 'folder'; source: string; destination: string } | undefined>()

// Inspector / Preview / Legal Hold & Tags state
const inspectedKey = ref<string | undefined>()
const inspectedDownload = ref<S3DownloadedObject | undefined>()
const inspectedMediaUrl = ref<string | undefined>()
const inspectedTags = ref<Array<{ key: string; value: string }>>([])
const inspectedLegalHold = ref<'ON' | 'OFF'>('OFF')

// Share Link + QR Code state
const shareTargetKey = ref<string | undefined>()
const shareForm = ref<{
  method: 'GET' | 'PUT'
  expiresSeconds: number
  capEnabled: boolean
  capAmount: number
  capUnit: ByteUnit
}>({
  method: 'GET',
  expiresSeconds: 86400,
  capEnabled: false,
  capAmount: 250,
  capUnit: 'MiB',
})
const generatedShareUrl = ref('')
const shareCopied = ref(false)

// Version History & Rewind state
const historyTargetKey = ref<string | undefined>()
const keyVersionHistory = ref<readonly S3ObjectVersionEntry[]>([])

// Users & Access Keys management state
const usersSubTab = ref<'human' | 'service-keys'>('human')
const newUserForm = ref<{
  username: string
  password: string
  bucket: string
  permission: SimpleBucketPermission
  keyPrefix: string
}>({
  username: '',
  password: '',
  bucket: '*',
  permission: 'READ_WRITE',
  keyPrefix: '',
})
const resettingPasswordUser = ref<string | undefined>()
const resetPasswordValue = ref('')

const newKeyForm = ref<{
  principal: string
  bucket: string
  permission: SimpleBucketPermission
  keyPrefix: string
}>({
  principal: '',
  bucket: '*',
  permission: 'READ_WRITE',
  keyPrefix: '',
})
const newlyCreatedServiceKey = ref<CreatedAccessKey | undefined>()

// Connect Devices state
const assistantBucket = ref('')
const assistantProtocol = ref<'smb' | 'webdav' | 'timemachine' | 's3' | 'sync'>('webdav')

const s3Client = computed(() => (session.value ? createS3WorkspaceClient(session.value) : undefined))

const hostOnly = computed(() => {
  try {
    return new URL(session.value?.endpoint || defaultEndpoint).hostname
  } catch {
    return '127.0.0.1'
  }
})

// Aggregated Disk Pool Metrics
const diskPoolStats = computed(() => {
  let total = 0
  let available = 0
  let healthy = 0
  for (const d of storageDevices.value) {
    total += Number(d.totalCapacityBytes || 0)
    available += Number(d.availableCapacityBytes || 0)
    if (String(d.health).toUpperCase() === 'HEALTHY') healthy += 1
  }
  const used = Math.max(0, total - available)
  const percent = total > 0 ? Math.min(100, Math.round((used / total) * 1000) / 10) : 0
  return { total, available, used, percent, count: storageDevices.value.length, healthy }
})

const bucketProtectionCounts = computed(() => {
  let versioned = 0
  let worm = 0
  let encrypted = 0
  for (const b of buckets.value) {
    const p = bucketProfiles.value[b.name]
    if (p?.versioning === 'Enabled') versioned += 1
    if (p?.objectLock?.enabled) worm += 1
    if (p?.encryption?.enabled) encrypted += 1
  }
  return { versioned, worm, encrypted }
})

const prefixBreadcrumbs = computed(() => {
  if (!currentPrefix.value) return []
  const parts = currentPrefix.value.split('/').filter(Boolean)
  return parts.map((segment, index) => ({
    label: segment,
    prefix: `${parts.slice(0, index + 1).join('/')}/`,
  }))
})

const filteredFolders = computed(() => {
  const q = fileSearchQuery.value.trim().toLowerCase()
  if (!q) return folders.value
  return folders.value.filter((f) => shortName(f).toLowerCase().includes(q))
})

const filteredAndSortedObjects = computed(() => {
  const q = fileSearchQuery.value.trim().toLowerCase()
  const base = q
    ? objects.value.filter((o) => shortName(o.key).toLowerCase().includes(q))
    : [...objects.value]
  if (fileSortBy.value === 'size') {
    return [...base].sort((a, b) => b.size - a.size)
  }
  if (fileSortBy.value === 'modified') {
    return [...base].sort((a, b) => (b.lastModified || '').localeCompare(a.lastModified || ''))
  }
  return [...base].sort((a, b) => shortName(a.key).localeCompare(shortName(b.key)))
})

const allVisibleSelectableKeys = computed(() => filteredAndSortedObjects.value.map((o) => o.key))
const allVisibleSelected = computed(() =>
  allVisibleSelectableKeys.value.length > 0
  && allVisibleSelectableKeys.value.every((k) => selectedKeys.value.includes(k)),
)

const deletedKeysInCurrentPrefix = computed(() => {
  const latestDeletes = new Map<string, S3ObjectVersionEntry>()
  for (const entry of allPrefixVersions.value) {
    if (!entry.isLatest || !entry.isDeleteMarker) continue
    const rel = entry.key.slice(currentPrefix.value.length)
    if (!rel || rel.includes('/')) continue
    latestDeletes.set(entry.key, entry)
  }
  return [...latestDeletes.values()]
})

const inspectedCsvTable = computed(() => {
  if (!inspectedKey.value || !inspectedDownload.value?.textPreview) return undefined
  const kind = describeFileKind(inspectedKey.value, inspectedDownload.value.contentType)
  if (kind.category !== 'table') return undefined
  const delim = inspectedKey.value.toLowerCase().endsWith('.tsv') ? '\t' : ','
  const table = parseDelimitedTable(inspectedDownload.value.textPreview, delim)
  return table.headers.length > 0 ? table : undefined
})

const shareQrSvg = computed(() => {
  if (!generatedShareUrl.value) return ''
  try {
    return encodeQrSvg(generatedShareUrl.value)
  } catch {
    return ''
  }
})

function revokePreviewUrl(): void {
  if (inspectedMediaUrl.value) {
    URL.revokeObjectURL(inspectedMediaUrl.value)
    inspectedMediaUrl.value = undefined
  }
}

function shortName(fullKey: string): string {
  if (currentPrefix.value && fullKey.startsWith(currentPrefix.value)) {
    return fullKey.slice(currentPrefix.value.length)
  }
  return fullKey
}

function quotaPercent(cap?: BucketCapacity): number {
  if (!cap || !cap.quotaBytes || cap.quotaBytes <= 0) return 0
  return Math.min(100, Math.max(0, Math.round((cap.usedBytes / cap.quotaBytes) * 1000) / 10))
}

function describeStoragePolicy(policy: StoragePolicy): string {
  const traits: string[] = []
  if (policy.compression) traits.push(`${policy.compression.algorithm} L${policy.compression.level}`)
  if (policy.dedup) traits.push('Dedup')
  if (policy.encryption) traits.push(policy.encryption.algorithm)
  if (policy.erasureCoding) {
    traits.push(`EC ${policy.erasureCoding.dataBlocks}+${policy.erasureCoding.parityBlocks}`)
  } else {
    traits.push(`Replica ×${policy.replication.factor}`)
  }
  return `${policy.storageClassId} (${traits.join(' · ')})`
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
    if (info.actions.has('*')) level = 'Owner'
    else if (info.actions.has('s3:PutObject') || info.actions.has('s3:DeleteObject')) level = 'Read & Write'
    out.push({ bucket: bucketName, level, prefix: info.prefix })
  }
  return out
}

function setError(title: string, err: unknown): void {
  statusBanner.value = {
    tone: 'danger',
    title,
    detail: err instanceof Error ? err.message : 'The server rejected or could not complete the operation.',
  }
}

async function probeLoginCapabilities(): Promise<void> {
  if (!adminClient) return
  try {
    const inv = await adminClient.listUsers()
    userInventory.value = inv
    quickConnectAvailable.value = Boolean(inv.quickConnectAvailable)
    if (inv.quickConnectPrincipal) quickConnectPrincipal.value = inv.quickConnectPrincipal
  } catch {
    quickConnectAvailable.value = false
  }
}

async function handleQuickConnect(): Promise<void> {
  if (!adminClient || busy.value) return
  busy.value = true
  statusBanner.value = undefined
  try {
    const auth = await adminClient.authenticateSession({ quickConnect: true })
    setS3Session({
      endpoint: humanLoginForm.value.endpoint || defaultEndpoint,
      region: auth.region || 'us-east-1',
      accessKey: auth.accessKey,
      secretKey: auth.secretKey,
      principal: auth.principal,
      accountType: auth.accountType,
    })
    statusBanner.value = {
      tone: 'positive',
      title: `Signed in as ${auth.principal}`,
      detail: 'Tab session active — survives browser refresh (F5) and clears automatically when closing the tab.',
    }
    await loadConsoleData()
  } catch (err) {
    setError('Quick-Connect sign-in failed', err)
  } finally {
    busy.value = false
  }
}

async function handleHumanLogin(): Promise<void> {
  if (busy.value) return
  busy.value = true
  statusBanner.value = undefined
  try {
    if (adminClient) {
      const auth = await adminClient.authenticateSession({
        username: humanLoginForm.value.username.trim(),
        password: humanLoginForm.value.password,
      })
      humanLoginForm.value.password = ''
      setS3Session({
        endpoint: humanLoginForm.value.endpoint || defaultEndpoint,
        region: auth.region || 'us-east-1',
        accessKey: auth.accessKey,
        secretKey: auth.secretKey,
        principal: auth.principal,
        accountType: auth.accountType,
      })
    } else {
      setS3Session({
        endpoint: humanLoginForm.value.endpoint || defaultEndpoint,
        region: 'us-east-1',
        accessKey: humanLoginForm.value.username.trim(),
        secretKey: humanLoginForm.value.password,
        principal: humanLoginForm.value.username.trim(),
        accountType: 'HUMAN',
      })
      humanLoginForm.value.password = ''
    }
    await loadConsoleData()
  } catch (err) {
    setError('Sign-in failed', err)
  } finally {
    busy.value = false
  }
}

async function handleKeyLogin(): Promise<void> {
  if (busy.value) return
  busy.value = true
  statusBanner.value = undefined
  try {
    setS3Session({
      endpoint: keyLoginForm.value.endpoint || defaultEndpoint,
      region: keyLoginForm.value.region || 'us-east-1',
      accessKey: keyLoginForm.value.accessKey.trim(),
      secretKey: keyLoginForm.value.secretKey,
      principal: keyLoginForm.value.principal.trim() || keyLoginForm.value.accessKey.trim(),
      accountType: 'SERVICE_KEY',
    })
    keyLoginForm.value.secretKey = ''
    await loadConsoleData()
  } catch (err) {
    setError('Unable to initialize S3 key session', err)
  } finally {
    busy.value = false
  }
}

function signOutConsole(): void {
  clearS3Session()
  buckets.value = []
  bucketProfiles.value = {}
  folders.value = []
  objects.value = []
  selectedKeys.value = []
  inspectedKey.value = undefined
  shareTargetKey.value = undefined
  historyTargetKey.value = undefined
  configuringBucket.value = undefined
  statusBanner.value = {
    tone: 'info',
    title: 'Signed out',
    detail: 'Tab session credentials have been cleared.',
  }
  void router.push('/workspace')
}

async function loadAdminTelemetry(): Promise<void> {
  if (!adminClient) return
  await Promise.all([
    adminClient.listDevices().then((res) => { storageDevices.value = res.storageDevices || [] }).catch(() => {}),
    adminClient.listPolicies().then((res) => {
      storagePolicies.value = res.storagePolicies || []
      if (storagePolicies.value.length > 0 && !storagePolicies.value.some((p) => p.storageClassId === newBucketForm.value.storageClass)) {
        newBucketForm.value.storageClass = storagePolicies.value[0]!.storageClassId
      }
    }).catch(() => {}),
    adminClient.listUsers().then((res) => {
      userInventory.value = res
      quickConnectAvailable.value = Boolean(res.quickConnectAvailable)
    }).catch(() => {}),
    adminClient.listAccessKeys().then((res) => { keyInventory.value = res }).catch(() => {}),
    adminClient.getBackendStatus().then((res) => {
      if (res?.selectedBackend) backendEngineName.value = res.selectedBackend
    }).catch(() => {}),
  ])
}

async function loadBucketProtectionProfile(bucketName: string): Promise<BucketProtectionProfile> {
  if (!s3Client.value) {
    return {
      versioning: 'Unversioned',
      encryption: { enabled: false, algorithm: 'NONE' },
      objectLock: { enabled: false, mode: 'GOVERNANCE', days: 30 },
      lifecycle: { enabled: false },
    }
  }
  const [versioning, encryption, objectLock, lifecycle, capacity] = await Promise.all([
    s3Client.value.getBucketVersioning(bucketName).catch(() => 'Unversioned' as const),
    s3Client.value.getBucketEncryption(bucketName).catch(() => ({ enabled: false, algorithm: 'NONE' })),
    s3Client.value.getBucketObjectLock(bucketName).catch(() => ({ enabled: false, mode: 'GOVERNANCE' as const, days: 30 })),
    s3Client.value.getBucketLifecycle(bucketName).catch(() => ({ enabled: false })),
    adminClient ? adminClient.getBucketCapacity(bucketName).catch(() => undefined) : Promise.resolve(undefined),
  ])
  return { versioning, encryption, objectLock, lifecycle, capacity }
}

async function loadBucketsAndProfiles(): Promise<void> {
  if (!s3Client.value) return
  const list = await s3Client.value.listBuckets()
  buckets.value = list
  if (!assistantBucket.value && list.length > 0) {
    assistantBucket.value = list[0]!.name
  }
  const nextProfiles: Record<string, BucketProtectionProfile> = {}
  await Promise.all(list.map(async (b) => {
    nextProfiles[b.name] = await loadBucketProtectionProfile(b.name)
  }))
  bucketProfiles.value = nextProfiles
}

async function loadCurrentBucketFiles(): Promise<void> {
  if (!s3Client.value || !currentBucket.value) return
  selectedKeys.value = []
  const [listing, profile] = await Promise.all([
    s3Client.value.listObjectsV2(currentBucket.value, {
      prefix: currentPrefix.value,
      delimiter: '/',
    }),
    loadBucketProtectionProfile(currentBucket.value),
  ])
  folders.value = listing.folders
  objects.value = listing.objects
  bucketProfiles.value = { ...bucketProfiles.value, [currentBucket.value]: profile }
  if (showDeletedTimeline.value) {
    allPrefixVersions.value = await s3Client.value.listObjectVersions(currentBucket.value, {
      prefix: currentPrefix.value,
    })
  } else {
    allPrefixVersions.value = []
  }
}

async function loadConsoleData(): Promise<void> {
  if (!s3Client.value) {
    await probeLoginCapabilities()
    return
  }
  loading.value = true
  try {
    await Promise.all([
      loadAdminTelemetry(),
      loadBucketsAndProfiles(),
    ])
    if (currentBucket.value) {
      await loadCurrentBucketFiles()
    }
  } catch (err) {
    setError('Failed to load storage resources', err)
  } finally {
    loading.value = false
  }
}

// ── Bucket Creation & Protection Configuration ───────────────────
async function handleCreateBucket(): Promise<void> {
  if (!s3Client.value || busy.value || !newBucketForm.value.name.trim()) return
  busy.value = true
  statusBanner.value = undefined
  const name = newBucketForm.value.name.trim().toLowerCase()
  try {
    await s3Client.value.createBucket(name)
    if (newBucketForm.value.enableVersioning || newBucketForm.value.enableObjectLock) {
      await s3Client.value.putBucketVersioning(name, 'Enabled')
    }
    if (newBucketForm.value.enableEncryption) {
      await s3Client.value.putBucketEncryption(name, 'AES256')
    }
    if (newBucketForm.value.enableObjectLock) {
      await s3Client.value.putBucketObjectLock(name, {
        enabled: true,
        mode: newBucketForm.value.lockMode,
        days: newBucketForm.value.lockDays,
      })
    }
    if (newBucketForm.value.enableLifecycle) {
      await s3Client.value.putBucketLifecycle(name, {
        enabled: true,
        noncurrentVersionDays: newBucketForm.value.noncurrentDays,
        abortMultipartDays: newBucketForm.value.abortMultipartDays,
        cleanExpiredDeleteMarkers: true,
      })
    }
    if (newBucketForm.value.quotaEnabled && adminClient) {
      const qBytes = unitValueToBytes(newBucketForm.value.quotaAmount, newBucketForm.value.quotaUnit)
      if (qBytes > 0) {
        await adminClient.configureBucketQuota(name, qBytes).catch(() => undefined)
      }
    }
    newBucketForm.value.name = ''
    const summaryParts: string[] = []
    if (newBucketForm.value.enableVersioning || newBucketForm.value.enableObjectLock) summaryParts.push('Versioning ON')
    if (newBucketForm.value.enableEncryption) summaryParts.push('SSE-S3 AES-256')
    if (newBucketForm.value.enableObjectLock) summaryParts.push(`WORM ${newBucketForm.value.lockMode} (${newBucketForm.value.lockDays}d)`)
    if (newBucketForm.value.quotaEnabled) summaryParts.push(`Quota ${newBucketForm.value.quotaAmount} ${newBucketForm.value.quotaUnit}`)
    statusBanner.value = {
      tone: 'positive',
      title: `Storage space "${name}" created`,
      detail: summaryParts.join(' · ') || 'Ready across S3, WebDAV, Time Machine, and Magrathea Drive.',
    }
    await loadBucketsAndProfiles()
  } catch (err) {
    setError(`Could not create bucket "${name}"`, err)
  } finally {
    busy.value = false
  }
}

function openBucketSettings(bucketName: string): void {
  const p = bucketProfiles.value[bucketName]
  const qBytes = p?.capacity?.quotaBytes ?? 0
  const best = bytesToBestUnit(qBytes)
  bucketSettingsForm.value = {
    quotaEnabled: qBytes > 0,
    quotaAmount: best.amount,
    quotaUnit: best.unit,
    versioning: p?.versioning === 'Enabled' ? 'Enabled' : 'Suspended',
    encryptionEnabled: Boolean(p?.encryption?.enabled),
    objectLockEnabled: Boolean(p?.objectLock?.enabled),
    lockMode: p?.objectLock?.mode || 'GOVERNANCE',
    lockDays: p?.objectLock?.days || 30,
    lifecycleEnabled: Boolean(p?.lifecycle?.enabled),
    noncurrentDays: p?.lifecycle?.noncurrentVersionDays || 30,
    abortMultipartDays: p?.lifecycle?.abortMultipartDays || 1,
    cleanExpiredDeleteMarkers: p?.lifecycle?.cleanExpiredDeleteMarkers ?? true,
  }
  configuringBucket.value = bucketName
}

async function saveBucketSettings(): Promise<void> {
  const b = configuringBucket.value
  if (!s3Client.value || !b || busy.value) return
  busy.value = true
  statusBanner.value = undefined
  try {
    const targetVer = bucketSettingsForm.value.objectLockEnabled ? 'Enabled' : bucketSettingsForm.value.versioning
    await s3Client.value.putBucketVersioning(b, targetVer)

    if (bucketSettingsForm.value.encryptionEnabled) {
      await s3Client.value.putBucketEncryption(b, 'AES256')
    } else {
      await s3Client.value.deleteBucketEncryption(b).catch(() => undefined)
    }

    await s3Client.value.putBucketObjectLock(b, {
      enabled: bucketSettingsForm.value.objectLockEnabled,
      mode: bucketSettingsForm.value.lockMode,
      days: bucketSettingsForm.value.lockDays,
    })

    if (bucketSettingsForm.value.lifecycleEnabled) {
      await s3Client.value.putBucketLifecycle(b, {
        enabled: true,
        noncurrentVersionDays: bucketSettingsForm.value.noncurrentDays,
        abortMultipartDays: bucketSettingsForm.value.abortMultipartDays,
        cleanExpiredDeleteMarkers: bucketSettingsForm.value.cleanExpiredDeleteMarkers,
      })
    } else {
      await s3Client.value.deleteBucketLifecycle(b).catch(() => undefined)
    }

    if (adminClient) {
      const qBytes = bucketSettingsForm.value.quotaEnabled
        ? unitValueToBytes(bucketSettingsForm.value.quotaAmount, bucketSettingsForm.value.quotaUnit)
        : 0
      await adminClient.configureBucketQuota(b, qBytes).catch(() => undefined)
    }

    bucketProfiles.value = {
      ...bucketProfiles.value,
      [b]: await loadBucketProtectionProfile(b),
    }
    configuringBucket.value = undefined
    statusBanner.value = {
      tone: 'positive',
      title: `Updated settings for "${b}"`,
      detail: 'Quota, encryption, versioning, WORM lock, and lifecycle rules saved.',
    }
  } catch (err) {
    setError(`Could not update settings for "${b}"`, err)
  } finally {
    busy.value = false
  }
}

async function handleDeleteBucket(name: string): Promise<void> {
  if (!s3Client.value || busy.value) return
  busy.value = true
  try {
    await s3Client.value.deleteBucket(name)
    statusBanner.value = { tone: 'info', title: `Bucket "${name}" deleted`, detail: 'Removed from namespace.' }
    await loadBucketsAndProfiles()
  } catch (err) {
    setError(`Cannot delete bucket "${name}"`, err)
  } finally {
    busy.value = false
  }
}

// ── File Manager Operations ──────────────────────────────────────
function openFolder(prefix: string): void {
  inspectedKey.value = undefined
  shareTargetKey.value = undefined
  historyTargetKey.value = undefined
  selectedKeys.value = []
  void router.push({
    path: `/workspace/buckets/${encodeURIComponent(currentBucket.value)}`,
    query: prefix ? { prefix } : {},
  })
}

async function handleCreateFolder(): Promise<void> {
  if (!s3Client.value || !currentBucket.value || !newFolderName.value.trim() || busy.value) return
  busy.value = true
  const clean = newFolderName.value.trim().replace(/^\/+|\/+$/g, '')
  const fullPrefix = `${currentPrefix.value}${clean}/`
  try {
    await s3Client.value.createFolder(currentBucket.value, fullPrefix)
    newFolderName.value = ''
    statusBanner.value = {
      tone: 'positive',
      title: `Folder "${clean}/" created`,
      detail: `Available immediately across S3, WebDAV, Time Machine, and Drive in ${currentBucket.value}.`,
    }
    await loadCurrentBucketFiles()
  } catch (err) {
    setError('Could not create folder', err)
  } finally {
    busy.value = false
  }
}

async function uploadEntries(entries: readonly DroppedFileEntry[]): Promise<void> {
  if (!s3Client.value || !currentBucket.value || !entries.length || busy.value) return
  busy.value = true
  statusBanner.value = undefined
  const thresholdBytes = multipartThresholdMiB.value * 1024 * 1024
  try {
    for (let idx = 0; idx < entries.length; idx += 1) {
      const entry = entries[idx]!
      const cleanRel = entry.relativePath.replace(/^\/+/, '')
      const key = `${currentPrefix.value}${cleanRel}`
      uploadQueueStatus.value = {
        currentFile: cleanRel,
        fileIndex: idx + 1,
        totalFiles: entries.length,
        progress: { uploadedBytes: 0, totalBytes: entry.file.size, mode: entry.file.size > thresholdBytes ? 'multipart' : 'single' },
      }
      await s3Client.value.uploadObject({
        bucket: currentBucket.value,
        key,
        file: entry.file,
        storageClass: uploadStorageClass.value,
        multipartThresholdBytes: thresholdBytes,
        onProgress: (p) => {
          uploadQueueStatus.value = {
            currentFile: cleanRel,
            fileIndex: idx + 1,
            totalFiles: entries.length,
            progress: p,
          }
        },
      })
    }
    statusBanner.value = {
      tone: 'positive',
      title: `Uploaded ${entries.length} ${entries.length === 1 ? 'file' : 'files'}`,
      detail: `Stored in ${currentBucket.value}/${currentPrefix.value} with automatic MIME detection.`,
    }
    await loadCurrentBucketFiles()
  } catch (err) {
    setError('Upload failed', err)
  } finally {
    uploadQueueStatus.value = undefined
    busy.value = false
  }
}

function onFileInputChange(event: Event): void {
  const input = event.target as HTMLInputElement
  if (input.files && input.files.length > 0) {
    const list: DroppedFileEntry[] = [...input.files].map((file) => ({
      relativePath: (file as File & { webkitRelativePath?: string }).webkitRelativePath || file.name,
      file,
    }))
    void uploadEntries(list)
    input.value = ''
  }
}

async function onDropFiles(event: DragEvent): Promise<void> {
  dragActive.value = false
  const entries = await extractDroppedFiles(event.dataTransfer)
  if (entries.length > 0) {
    await uploadEntries(entries)
  }
}

function toggleSelectAll(): void {
  if (allVisibleSelected.value) {
    selectedKeys.value = []
  } else {
    selectedKeys.value = [...allVisibleSelectableKeys.value]
  }
}

function toggleSelectKey(key: string): void {
  if (selectedKeys.value.includes(key)) {
    selectedKeys.value = selectedKeys.value.filter((k) => k !== key)
  } else {
    selectedKeys.value = [...selectedKeys.value, key]
  }
}

async function bulkDeleteSelected(): Promise<void> {
  if (!s3Client.value || !currentBucket.value || !selectedKeys.value.length || busy.value) return
  busy.value = true
  const targets = [...selectedKeys.value]
  try {
    for (const key of targets) {
      await s3Client.value.deleteObject(currentBucket.value, key)
    }
    selectedKeys.value = []
    statusBanner.value = {
      tone: 'info',
      title: `Deleted ${targets.length} items`,
      detail: bucketProfiles.value[currentBucket.value]?.versioning === 'Enabled'
        ? 'Protected by Versioning — enable "Show deleted files" anytime to restore.'
        : 'Removed from bucket.',
    }
    await loadCurrentBucketFiles()
  } catch (err) {
    setError('Bulk delete failed', err)
  } finally {
    busy.value = false
  }
}

async function bulkDownloadSelected(): Promise<void> {
  for (const key of selectedKeys.value) {
    await triggerDownload(key)
  }
}

function openRenameModal(kind: 'file' | 'folder', source: string): void {
  renameTarget.value = {
    kind,
    source,
    destination: source,
  }
}

async function submitRenameOrMove(): Promise<void> {
  const target = renameTarget.value
  if (!s3Client.value || !currentBucket.value || !target || busy.value) return
  const dest = target.destination.trim().replace(/^\/+/, '')
  if (!dest || dest === target.source) {
    renameTarget.value = undefined
    return
  }
  busy.value = true
  try {
    if (target.kind === 'folder') {
      const moved = await s3Client.value.movePrefix(currentBucket.value, target.source, dest)
      statusBanner.value = {
        tone: 'positive',
        title: 'Folder moved / renamed',
        detail: `Moved ${moved} entries to "${dest.replace(/\/+$/, '')}/" on the server with zero re-upload.`,
      }
    } else {
      await s3Client.value.moveObject(currentBucket.value, target.source, dest)
      statusBanner.value = {
        tone: 'positive',
        title: 'File moved / renamed',
        detail: `"${target.source}" → "${dest}" completed server-side.`,
      }
    }
    renameTarget.value = undefined
    await loadCurrentBucketFiles()
  } catch (err) {
    setError('Move / rename failed', err)
  } finally {
    busy.value = false
  }
}

async function inspectObject(key: string): Promise<void> {
  if (!s3Client.value || !currentBucket.value) return
  busy.value = true
  revokePreviewUrl()
  shareTargetKey.value = undefined
  historyTargetKey.value = undefined
  try {
    const wormEnabled = Boolean(bucketProfiles.value[currentBucket.value]?.objectLock?.enabled)
    const downloaded = await s3Client.value.downloadObject(currentBucket.value, key)
    const [tags, hold] = await Promise.all([
      s3Client.value.getObjectTagging(currentBucket.value, key).catch(() => []),
      wormEnabled
        ? s3Client.value.getObjectLegalHold(currentBucket.value, key, downloaded.versionId).catch(() => 'OFF' as const)
        : Promise.resolve('OFF' as const),
    ])
    inspectedKey.value = key
    inspectedDownload.value = downloaded
    inspectedTags.value = tags.map((t) => ({ key: t.key, value: t.value }))
    inspectedLegalHold.value = hold
    const kind = describeFileKind(key, downloaded.contentType)
    if (['image', 'media', 'pdf'].includes(kind.category)) {
      inspectedMediaUrl.value = URL.createObjectURL(downloaded.blob)
    }
  } catch (err) {
    setError(`Could not inspect "${key}"`, err)
  } finally {
    busy.value = false
  }
}

async function toggleInspectedLegalHold(): Promise<void> {
  if (!s3Client.value || !currentBucket.value || !inspectedKey.value || busy.value) return
  if (!bucketProfiles.value[currentBucket.value]?.objectLock?.enabled) {
    setError('WORM Object Lock required', new Error('Enable WORM Object Lock on this bucket before applying regulatory S3 Legal Hold.'))
    return
  }
  busy.value = true
  const next = inspectedLegalHold.value === 'ON' ? 'OFF' : 'ON'
  try {
    await s3Client.value.putObjectLegalHold(
      currentBucket.value,
      inspectedKey.value,
      next,
      inspectedDownload.value?.versionId,
    )
    inspectedLegalHold.value = next
    statusBanner.value = {
      tone: 'positive',
      title: `WORM Legal Hold turned ${next}`,
      detail: next === 'ON'
        ? `"${shortName(inspectedKey.value)}" is locked against deletion until Legal Hold is turned OFF.`
        : `Legal Hold released on "${shortName(inspectedKey.value)}".`,
    }
  } catch (err) {
    setError('Could not change Legal Hold', err)
  } finally {
    busy.value = false
  }
}

async function saveObjectTags(): Promise<void> {
  if (!s3Client.value || !currentBucket.value || !inspectedKey.value || busy.value) return
  busy.value = true
  try {
    await s3Client.value.putObjectTagging(currentBucket.value, inspectedKey.value, inspectedTags.value)
    statusBanner.value = {
      tone: 'positive',
      title: 'Tags saved',
      detail: `Updated custom tags on "${shortName(inspectedKey.value)}".`,
    }
  } catch (err) {
    setError('Could not save tags', err)
  } finally {
    busy.value = false
  }
}

async function triggerDownload(key: string, versionId?: string): Promise<void> {
  if (!s3Client.value || !currentBucket.value) return
  try {
    const dl = await s3Client.value.downloadObject(currentBucket.value, key, versionId)
    const url = URL.createObjectURL(dl.blob)
    const anchor = document.createElement('a')
    anchor.href = url
    anchor.download = shortName(key) || 'download'
    document.body.appendChild(anchor)
    anchor.click()
    anchor.remove()
    setTimeout(() => URL.revokeObjectURL(url), 1500)
  } catch (err) {
    setError(`Download failed for "${key}"`, err)
  }
}

async function handleDeleteObject(key: string): Promise<void> {
  if (!s3Client.value || !currentBucket.value || busy.value) return
  busy.value = true
  try {
    await s3Client.value.deleteObject(currentBucket.value, key)
    if (inspectedKey.value === key) inspectedKey.value = undefined
    statusBanner.value = {
      tone: 'info',
      title: `Deleted "${shortName(key)}"`,
      detail: bucketProfiles.value[currentBucket.value]?.versioning === 'Enabled'
        ? 'Reversible delete marker created — toggle "Show deleted files" to restore in 1 click.'
        : 'Removed from bucket.',
    }
    await loadCurrentBucketFiles()
  } catch (err) {
    setError(`Could not delete "${key}"`, err)
  } finally {
    busy.value = false
  }
}

// ── Share Link + QR Code ─────────────────────────────────────────
async function openShareDialog(key: string): Promise<void> {
  shareTargetKey.value = key
  inspectedKey.value = undefined
  historyTargetKey.value = undefined
  shareCopied.value = false
  await regenerateShareLink()
}

async function regenerateShareLink(): Promise<void> {
  if (!s3Client.value || !currentBucket.value || !shareTargetKey.value) return
  try {
    const maxCapBytes = shareForm.value.method === 'PUT' && shareForm.value.capEnabled
      ? unitValueToBytes(shareForm.value.capAmount, shareForm.value.capUnit)
      : undefined
    generatedShareUrl.value = await s3Client.value.createPresignedUrl({
      method: shareForm.value.method,
      bucket: currentBucket.value,
      key: shareTargetKey.value,
      expiresSeconds: Number(shareForm.value.expiresSeconds),
      maxContentLengthBytes: maxCapBytes && maxCapBytes > 0 ? maxCapBytes : undefined,
    })
  } catch (err) {
    setError('Could not generate Share Link', err)
  }
}

async function copyText(text: string): Promise<void> {
  try {
    await navigator.clipboard.writeText(text)
    shareCopied.value = true
    setTimeout(() => { shareCopied.value = false }, 2000)
  } catch {
    shareCopied.value = false
  }
}

// ── Version History & 1-Click Rewind ─────────────────────────────
async function openVersionHistory(key: string): Promise<void> {
  if (!s3Client.value || !currentBucket.value) return
  busy.value = true
  inspectedKey.value = undefined
  shareTargetKey.value = undefined
  try {
    historyTargetKey.value = key
    keyVersionHistory.value = await s3Client.value.listObjectVersions(currentBucket.value, { exactKey: key })
  } catch (err) {
    setError(`Could not load versions for "${key}"`, err)
  } finally {
    busy.value = false
  }
}

async function handleRewindVersion(entry: S3ObjectVersionEntry): Promise<void> {
  if (!s3Client.value || !currentBucket.value || busy.value) return
  busy.value = true
  try {
    await s3Client.value.rewindObjectVersion(currentBucket.value, entry.key, entry)
    statusBanner.value = {
      tone: 'positive',
      title: entry.isDeleteMarker
        ? `Restored deleted file "${shortName(entry.key)}"`
        : `Rewound "${shortName(entry.key)}" to version ${shortVersionId(entry.versionId)}`,
      detail: 'Completed immediately on the server without re-uploading bytes.',
    }
    if (historyTargetKey.value === entry.key) {
      keyVersionHistory.value = await s3Client.value.listObjectVersions(currentBucket.value, { exactKey: entry.key })
    }
    await loadCurrentBucketFiles()
  } catch (err) {
    setError('Version rewind failed', err)
  } finally {
    busy.value = false
  }
}

// ── Human Users & Service Access Keys Management ─────────────────
async function submitCreateHumanUser(): Promise<void> {
  if (!adminClient || busy.value) return
  busy.value = true
  statusBanner.value = undefined
  try {
    const created = await adminClient.createUser({
      username: newUserForm.value.username.trim(),
      password: newUserForm.value.password,
      grants: [{
        bucket: newUserForm.value.bucket.trim() || '*',
        permission: newUserForm.value.permission,
        keyPrefix: newUserForm.value.keyPrefix.trim(),
      }],
    })
    newUserForm.value.username = ''
    newUserForm.value.password = ''
    statusBanner.value = {
      tone: 'positive',
      title: `User "${created.username}" created`,
      detail: 'Can sign into this Web Console, mount WebDAV drives, and connect Time Machine or Magrathea Drive with their password.',
    }
    await loadAdminTelemetry()
  } catch (err) {
    setError('Could not create user', err)
  } finally {
    busy.value = false
  }
}

async function submitResetUserPassword(username: string): Promise<void> {
  if (!adminClient || busy.value || !resetPasswordValue.value) return
  busy.value = true
  try {
    await adminClient.updateUserPassword(username, resetPasswordValue.value)
    resettingPasswordUser.value = undefined
    resetPasswordValue.value = ''
    statusBanner.value = {
      tone: 'positive',
      title: `Password updated for "${username}"`,
      detail: 'Active immediately across Web Console, WebDAV, Time Machine, and Magrathea Drive.',
    }
    await loadAdminTelemetry()
  } catch (err) {
    setError('Password update failed', err)
  } finally {
    busy.value = false
  }
}

async function handleRevokeHumanUser(username: string): Promise<void> {
  if (!adminClient || busy.value) return
  busy.value = true
  try {
    await adminClient.revokeUser(username)
    statusBanner.value = { tone: 'info', title: `Disabled user "${username}"`, detail: 'All future logins are blocked.' }
    await loadAdminTelemetry()
  } catch (err) {
    setError('Could not disable user', err)
  } finally {
    busy.value = false
  }
}

async function submitCreateServiceKey(): Promise<void> {
  if (!adminClient || busy.value) return
  busy.value = true
  try {
    newlyCreatedServiceKey.value = await adminClient.createAccessKey({
      principal: newKeyForm.value.principal.trim(),
      grants: [{
        bucket: newKeyForm.value.bucket.trim() || '*',
        permission: newKeyForm.value.permission,
        keyPrefix: newKeyForm.value.keyPrefix.trim(),
      }],
    })
    newKeyForm.value.principal = ''
    await loadAdminTelemetry()
  } catch (err) {
    setError('Could not create S3 access key', err)
  } finally {
    busy.value = false
  }
}

async function handleRevokeServiceKey(accessKey: string): Promise<void> {
  if (!adminClient || busy.value) return
  busy.value = true
  try {
    await adminClient.revokeAccessKey(accessKey)
    await loadAdminTelemetry()
  } catch (err) {
    setError('Could not revoke access key', err)
  } finally {
    busy.value = false
  }
}

function openConnectForBucket(bucketName: string): void {
  assistantBucket.value = bucketName
  navigateSection('devices')
}

watch([currentBucket, currentPrefix, showDeletedTimeline], () => {
  if (session.value && currentBucket.value) {
    void loadCurrentBucketFiles()
  }
})

watch(() => [
  shareForm.value.method,
  shareForm.value.expiresSeconds,
  shareForm.value.capEnabled,
  shareForm.value.capAmount,
  shareForm.value.capUnit,
], () => {
  if (shareTargetKey.value) void regenerateShareLink()
})

onMounted(() => {
  void loadConsoleData()
})
</script>

<template>
  <div class="console-root">
    <!-- ================================================================ -->
    <!-- UNIFIED SIGN-IN SCREEN (when not authenticated)                  -->
    <!-- ================================================================ -->
    <div v-if="!session" class="login-stage">
      <div class="login-box">
        <div class="login-header">
          <span class="eyebrow-tag">Magrathea Object Storage</span>
          <h2>Sign in to Storage Console</h2>
          <p class="muted-note">
            Manage storage pools, versioned buckets, WORM backups, shared files, users, and
            network drive mounts from one unified interface.
          </p>
        </div>

        <ShellBanner
          v-if="statusBanner"
          :tone="statusBanner.tone"
          :title="statusBanner.title"
        >
          {{ statusBanner.detail }}
        </ShellBanner>

        <!-- 1-Click Homelab Quick-Connect -->
        <div v-if="quickConnectAvailable" class="quick-connect-card">
          <div>
            <span class="eyebrow-tag">Standalone LAN / Homelab Node</span>
            <strong>1-Click Administrator Quick-Connect</strong>
            <p class="muted-note">
              Sign in directly using the local bootstrap account (<code>{{ quickConnectPrincipal }}</code>).
            </p>
          </div>
          <button
            class="shell-button"
            type="button"
            :disabled="busy"
            @click="handleQuickConnect"
          >
            {{ busy ? 'Signing in…' : `Quick Connect (${quickConnectPrincipal}) →` }}
          </button>
        </div>

        <div class="login-tabs" role="tablist" aria-label="Sign-in method">
          <button
            type="button"
            role="tab"
            class="login-tab"
            :class="{ 'login-tab--active': loginMode === 'human' }"
            :aria-selected="loginMode === 'human'"
            @click="loginMode = 'human'"
          >
            👤 User &amp; Password
          </button>
          <button
            type="button"
            role="tab"
            class="login-tab"
            :class="{ 'login-tab--active': loginMode === 'access-key' }"
            :aria-selected="loginMode === 'access-key'"
            @click="loginMode = 'access-key'"
          >
            🔑 S3 Access Key
          </button>
        </div>

        <form v-if="loginMode === 'human'" class="stack-form" @submit.prevent="handleHumanLogin">
          <label>
            <span>Username</span>
            <input v-model="humanLoginForm.username" placeholder="e.g. mario or homelab-admin" required autocomplete="username" />
          </label>
          <label>
            <span>Password</span>
            <input v-model="humanLoginForm.password" type="password" placeholder="Enter your password" required autocomplete="current-password" />
          </label>

          <button
            type="button"
            class="text-toggle-btn"
            @click="showAdvancedEndpoint = !showAdvancedEndpoint"
          >
            {{ showAdvancedEndpoint ? '▾ Hide S3 Data Plane URL' : '▸ Custom S3 Data Plane URL' }} ({{ humanLoginForm.endpoint }})
          </button>
          <label v-if="showAdvancedEndpoint">
            <span>S3 Data Plane URL</span>
            <input v-model="humanLoginForm.endpoint" type="url" required />
          </label>

          <button class="shell-button login-submit" type="submit" :disabled="busy">
            {{ busy ? 'Signing in…' : 'Sign in to Console' }}
          </button>
        </form>

        <form v-else class="stack-form" @submit.prevent="handleKeyLogin">
          <div class="form-grid-2">
            <label>
              <span>Access Key ID</span>
              <input v-model="keyLoginForm.accessKey" placeholder="AKIA…" required autocomplete="off" />
            </label>
            <label>
              <span>Secret Access Key</span>
              <input v-model="keyLoginForm.secretKey" type="password" placeholder="Secret key" required autocomplete="off" />
            </label>
          </div>
          <div class="form-grid-2">
            <label>
              <span>S3 Data Plane URL</span>
              <input v-model="keyLoginForm.endpoint" type="url" required />
            </label>
            <label>
              <span>Region</span>
              <input v-model="keyLoginForm.region" required />
            </label>
          </div>
          <button class="shell-button login-submit" type="submit" :disabled="busy">
            {{ busy ? 'Connecting…' : 'Connect with S3 Key' }}
          </button>
        </form>

        <p class="login-footnote">
          <strong>Refresh-safe tab session:</strong> stays active across <code>F5</code> reloads in this tab and clears automatically when the tab closes (zero secrets in <code>localStorage</code>).
        </p>
      </div>
    </div>

    <!-- ================================================================ -->
    <!-- AUTHENTICATED CONSOLE WITH PERSISTENT LEFT SIDEBAR               -->
    <!-- ================================================================ -->
    <div v-else class="console-shell">
      <div class="console-mobile-bar">
        <button
          type="button"
          class="shell-button shell-button--secondary"
          @click="mobileNavOpen = !mobileNavOpen"
        >
          ☰ Menu
        </button>
        <span class="console-mobile-title">
          {{ currentBucket ? `Bucket: ${currentBucket}` : activeSection.toUpperCase() }}
        </span>
        <button type="button" class="shell-button shell-button--secondary" @click="signOutConsole">
          Sign out
        </button>
      </div>

      <!-- LEFT SIDEBAR -->
      <aside class="console-sidebar" :class="{ 'console-sidebar--open': mobileNavOpen }" aria-label="Storage Console navigation">
        <div class="sidebar-user-card">
          <div class="sidebar-user-meta">
            <span class="sidebar-avatar" aria-hidden="true">{{ session.accountType === 'HUMAN' ? '👤' : '🔑' }}</span>
            <div class="sidebar-user-text">
              <strong>{{ session.principal || session.accessKey }}</strong>
              <small>{{ session.accountType === 'HUMAN' ? 'User Account' : 'S3 Access Key' }}</small>
            </div>
          </div>
          <button class="sidebar-signout-btn" type="button" title="Sign out" @click="signOutConsole">
            Sign out
          </button>
        </div>

        <nav class="sidebar-nav" aria-label="Console sections">
          <span class="sidebar-group-label">Storage Workspace</span>
          <button
            type="button"
            class="sidebar-link"
            :class="{ 'is-active': activeSection === 'overview' }"
            @click="navigateSection('overview')"
          >
            <span aria-hidden="true">◈</span>
            <span>Overview</span>
          </button>

          <button
            type="button"
            class="sidebar-link"
            :class="{ 'is-active': activeSection === 'buckets' }"
            @click="navigateSection('buckets')"
          >
            <span aria-hidden="true">🗄</span>
            <span>Buckets &amp; Protection</span>
            <span class="sidebar-count">{{ buckets.length }}</span>
          </button>

          <button
            type="button"
            class="sidebar-link"
            :class="{ 'is-active': activeSection === 'files' }"
            @click="navigateSection('files')"
          >
            <span aria-hidden="true">📁</span>
            <span>File Manager</span>
          </button>

          <button
            type="button"
            class="sidebar-link"
            :class="{ 'is-active': activeSection === 'tables' }"
            @click="navigateSection('tables')"
          >
            <span aria-hidden="true">📊</span>
            <span>Tables &amp; Lakehouse</span>
          </button>

          <button
            type="button"
            class="sidebar-link"
            :class="{ 'is-active': activeSection === 'drive' }"
            @click="navigateSection('drive')"
          >
            <span aria-hidden="true">⇄</span>
            <span>Magrathea Drive</span>
          </button>

          <ul v-if="buckets.length" class="sidebar-bucket-tree">
            <li v-for="b in buckets" :key="b.name">
              <button
                type="button"
                class="sidebar-sublink"
                :class="{ 'is-active': currentBucket === b.name }"
                @click="navigateSection('files', b.name)"
              >
                <span>{{ b.name }}</span>
                <small v-if="bucketProfiles[b.name]?.objectLock?.enabled">🔒</small>
              </button>
            </li>
          </ul>

          <span class="sidebar-group-label">Access &amp; Clients</span>
          <button
            type="button"
            class="sidebar-link"
            :class="{ 'is-active': activeSection === 'users' }"
            @click="navigateSection('users')"
          >
            <span aria-hidden="true">👥</span>
            <span>Users &amp; Access Keys</span>
          </button>

          <button
            type="button"
            class="sidebar-link"
            :class="{ 'is-active': activeSection === 'devices' }"
            @click="navigateSection('devices')"
          >
            <span aria-hidden="true">🔌</span>
            <span>Connect Devices</span>
          </button>

          <span class="sidebar-group-label">System &amp; Help</span>
          <RouterLink class="sidebar-link" to="/admin/docs">
            <span aria-hidden="true">📖</span>
            <span>User Manual</span>
          </RouterLink>
          <RouterLink class="sidebar-link" to="/admin">
            <span aria-hidden="true">⚙</span>
            <span>Node Diagnostics</span>
          </RouterLink>
        </nav>
      </aside>

      <!-- MAIN CONSOLE CONTENT -->
      <div class="console-main">
        <ShellBanner
          v-if="statusBanner"
          :tone="statusBanner.tone"
          :title="statusBanner.title"
        >
          {{ statusBanner.detail }}
        </ShellBanner>

        <!-- ============================================================ -->
        <!-- SECTION 1: OVERVIEW DASHBOARD                                -->
        <!-- ============================================================ -->
        <template v-if="activeSection === 'overview'">
          <div class="kpi-grid">
            <article class="kpi-card">
              <span class="eyebrow-tag">Storage Pool</span>
              <strong class="kpi-value">
                {{ diskPoolStats.total > 0 ? formatHumanBytes(diskPoolStats.available) : `${buckets.length} Spaces` }}
              </strong>
              <span class="kpi-sub">
                <template v-if="diskPoolStats.total > 0">
                  free of {{ formatHumanBytes(diskPoolStats.total) }} ({{ diskPoolStats.percent }}% used)
                </template>
                <template v-else>Engine: {{ backendEngineName }}</template>
              </span>
              <div v-if="diskPoolStats.total > 0" class="meter-track">
                <div class="meter-fill" :style="{ width: `${diskPoolStats.percent}%` }"></div>
              </div>
            </article>

            <article class="kpi-card">
              <span class="eyebrow-tag">Buckets &amp; Protection</span>
              <strong class="kpi-value">{{ buckets.length }} Buckets</strong>
              <span class="kpi-sub">
                {{ bucketProtectionCounts.versioned }} Versioned · {{ bucketProtectionCounts.worm }} WORM · {{ bucketProtectionCounts.encrypted }} Encrypted
              </span>
            </article>

            <article class="kpi-card">
              <span class="eyebrow-tag">Multi-Protocol Ingress (4 Active · SMB Planned)</span>
              <strong class="kpi-value">S3 · WebDAV · TM · Drive</strong>
              <div class="proto-badges">
                <ShellBadge tone="positive" label="S3 :8080" />
                <ShellBadge tone="positive" label="WebDAV /webdav" />
                <ShellBadge tone="neutral" label="SMB :445 (Planned)" />
                <ShellBadge tone="positive" label="Time Machine" />
                <ShellBadge tone="positive" label="Drive /sync/v1" />
              </div>
            </article>

            <article class="kpi-card">
              <span class="eyebrow-tag">Identity &amp; Access</span>
              <strong class="kpi-value">
                {{ (userInventory?.users.length ?? 0) }} Users · {{ (keyInventory?.accessKeys.length ?? 0) }} Keys
              </strong>
              <span class="kpi-sub">Signed in as <code>{{ session.principal || session.accessKey }}</code></span>
            </article>
          </div>

          <!-- Attached Storage Disks -->
          <ShellCard v-if="storageDevices.length" title="Storage Pool &amp; Disk Health" eyebrow="Physical &amp; virtual media">
            <div class="disk-grid">
              <article v-for="disk in storageDevices" :key="disk.id" class="disk-card">
                <div class="row-between">
                  <strong>{{ disk.id }}</strong>
                  <ShellBadge
                    :tone="String(disk.health).toUpperCase() === 'HEALTHY' ? 'positive' : 'warning'"
                    :label="disk.health"
                  />
                </div>
                <code class="disk-path">{{ disk.storagePath }}</code>
                <div class="row-between muted-small">
                  <span>Used {{ formatHumanBytes(Math.max(0, disk.totalCapacityBytes - disk.availableCapacityBytes)) }}</span>
                  <span>{{ formatHumanBytes(disk.availableCapacityBytes) }} free / {{ formatHumanBytes(disk.totalCapacityBytes) }}</span>
                </div>
                <div class="meter-track">
                  <div
                    class="meter-fill"
                    :style="{ width: `${disk.totalCapacityBytes > 0 ? Math.round(((disk.totalCapacityBytes - disk.availableCapacityBytes) / disk.totalCapacityBytes) * 100) : 0}%` }"
                  ></div>
                </div>
              </article>
            </div>
          </ShellCard>

          <!-- Buckets Summary Table -->
          <ShellCard title="Storage Spaces (Buckets)" eyebrow="1:1 unified namespace">
            <div class="toolbar-between">
              <p class="muted-note">Every space below is addressable immediately over browser, S3, WebDAV, SMB / CIFS (Samba 4.25.4 smbd + vfs_magrathea), Time Machine, and Magrathea Drive.</p>
              <div class="btn-row">
                <button class="shell-button" type="button" @click="navigateSection('buckets')">
                  + Create Storage Space
                </button>
                <button class="shell-button shell-button--secondary" type="button" @click="loadConsoleData">
                  Refresh
                </button>
              </div>
            </div>

            <p v-if="!buckets.length" class="empty-hint">
              No buckets yet. Click <strong>+ Create Storage Space</strong> to provision your first shared folder or backup target.
            </p>
            <div v-else class="table-wrap">
              <table class="console-table">
                <thead>
                  <tr>
                    <th scope="col">Bucket</th>
                    <th scope="col">Protection &amp; Lifecycle</th>
                    <th scope="col">Space Usage &amp; Quota</th>
                    <th scope="col">Created</th>
                    <th scope="col">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="b in buckets" :key="b.name">
                    <td>
                      <strong class="bucket-title-cell">🗄 {{ b.name }}</strong>
                    </td>
                    <td>
                      <div class="pill-row">
                        <ShellBadge
                          :tone="bucketProfiles[b.name]?.versioning === 'Enabled' ? 'positive' : 'neutral'"
                          :label="bucketProfiles[b.name]?.versioning === 'Enabled' ? 'Versioning' : 'Unversioned'"
                        />
                        <ShellBadge
                          v-if="bucketProfiles[b.name]?.encryption?.enabled"
                          tone="positive"
                          :label="bucketProfiles[b.name]?.encryption?.algorithm || 'AES-256'"
                        />
                        <ShellBadge
                          v-if="bucketProfiles[b.name]?.objectLock?.enabled"
                          tone="warning"
                          :label="`WORM ${bucketProfiles[b.name]?.objectLock?.days}d`"
                        />
                        <ShellBadge
                          v-if="bucketProfiles[b.name]?.lifecycle?.enabled"
                          tone="info"
                          label="Lifecycle"
                        />
                      </div>
                    </td>
                    <td>
                      <div v-if="bucketProfiles[b.name]?.capacity?.quotaBytes" class="quota-cell">
                        <div class="row-between muted-small">
                          <span>{{ formatHumanBytes(bucketProfiles[b.name]?.capacity?.usedBytes) }}</span>
                          <span>{{ formatHumanBytes(bucketProfiles[b.name]?.capacity?.quotaBytes) }}</span>
                        </div>
                        <div class="meter-track">
                          <div class="meter-fill" :style="{ width: `${quotaPercent(bucketProfiles[b.name]?.capacity)}%` }"></div>
                        </div>
                      </div>
                      <span v-else class="muted-small">
                        {{ formatHumanBytes(bucketProfiles[b.name]?.capacity?.usedBytes || 0) }} · No quota cap
                      </span>
                    </td>
                    <td class="muted-small">{{ formatHumanTimestamp(b.creationDate) }}</td>
                    <td>
                      <div class="btn-row">
                        <button class="shell-button" type="button" @click="navigateSection('files', b.name)">
                          Open files →
                        </button>
                        <button
                          class="shell-button shell-button--secondary"
                          type="button"
                          @click="navigateSection('buckets'); openBucketSettings(b.name)"
                        >
                          Configure
                        </button>
                        <button
                          class="shell-button shell-button--secondary"
                          type="button"
                          @click="openConnectForBucket(b.name)"
                        >
                          Mount
                        </button>
                      </div>
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
          </ShellCard>
        </template>

        <!-- ============================================================ -->
        <!-- SECTION 2: BUCKETS, QUOTAS, WORM & LIFECYCLE                 -->
        <!-- ============================================================ -->
        <template v-else-if="activeSection === 'buckets'">
          <!-- Configure Existing Bucket Drawer -->
          <ShellCard
            v-if="configuringBucket"
            :title="`Configure Bucket — ${configuringBucket}`"
            eyebrow="Quota, Encryption, Anti-Ransomware WORM & Lifecycle"
          >
            <form class="stack-form" @submit.prevent="saveBucketSettings">
              <div class="settings-grid">
                <!-- Space Quota -->
                <div class="setting-box">
                  <label class="toggle-line">
                    <input v-model="bucketSettingsForm.quotaEnabled" type="checkbox" />
                    <strong>Enforce Space Quota</strong>
                  </label>
                  <p class="muted-small">Caps total capacity so backups or shares never fill the disk pool.</p>
                  <div v-if="bucketSettingsForm.quotaEnabled" class="unit-input-row">
                    <input v-model.number="bucketSettingsForm.quotaAmount" type="number" min="1" step="1" aria-label="Quota amount" />
                    <select v-model="bucketSettingsForm.quotaUnit" aria-label="Quota unit">
                      <option value="MiB">MiB</option>
                      <option value="GiB">GiB</option>
                      <option value="TiB">TiB</option>
                    </select>
                  </div>
                  <div v-if="bucketSettingsForm.quotaEnabled" class="chip-row">
                    <button type="button" class="mini-chip" @click="bucketSettingsForm.quotaAmount = 10; bucketSettingsForm.quotaUnit = 'GiB'">10 GiB</button>
                    <button type="button" class="mini-chip" @click="bucketSettingsForm.quotaAmount = 50; bucketSettingsForm.quotaUnit = 'GiB'">50 GiB</button>
                    <button type="button" class="mini-chip" @click="bucketSettingsForm.quotaAmount = 250; bucketSettingsForm.quotaUnit = 'GiB'">250 GiB</button>
                    <button type="button" class="mini-chip" @click="bucketSettingsForm.quotaAmount = 1; bucketSettingsForm.quotaUnit = 'TiB'">1 TiB</button>
                  </div>
                </div>

                <!-- Versioning & Encryption -->
                <div class="setting-box">
                  <label class="toggle-line">
                    <input
                      v-model="bucketSettingsForm.versioning"
                      type="checkbox"
                      true-value="Enabled"
                      false-value="Suspended"
                      :disabled="bucketSettingsForm.objectLockEnabled"
                    />
                    <strong>Object Versioning (Time-Travel Rewind)</strong>
                  </label>
                  <p class="muted-small">Keeps previous file editions on overwrite and protects against accidental deletes.</p>

                  <label class="toggle-line" style="margin-top: 0.65rem;">
                    <input v-model="bucketSettingsForm.encryptionEnabled" type="checkbox" />
                    <strong>Default Encryption (SSE-S3 AES-256)</strong>
                  </label>
                  <p class="muted-small">Encrypts every new file automatically at rest in 64 KiB streaming frames.</p>
                </div>

                <!-- Anti-Ransomware WORM Object Lock -->
                <div class="setting-box">
                  <label class="toggle-line">
                    <input v-model="bucketSettingsForm.objectLockEnabled" type="checkbox" />
                    <strong>Anti-Ransomware Object Lock (WORM)</strong>
                  </label>
                  <p class="muted-small">Prevents object versions from being overwritten or erased during the retention window.</p>
                  <div v-if="bucketSettingsForm.objectLockEnabled" class="unit-input-row">
                    <select v-model="bucketSettingsForm.lockMode" aria-label="Object Lock mode">
                      <option value="GOVERNANCE">Governance mode</option>
                      <option value="COMPLIANCE">Compliance mode (strict)</option>
                    </select>
                    <input v-model.number="bucketSettingsForm.lockDays" type="number" min="1" max="3650" aria-label="Retention days" />
                    <span class="muted-small">days</span>
                  </div>
                </div>

                <!-- Automatic Lifecycle Cleanup -->
                <div class="setting-box">
                  <label class="toggle-line">
                    <input v-model="bucketSettingsForm.lifecycleEnabled" type="checkbox" />
                    <strong>Automatic Lifecycle Cleanup</strong>
                  </label>
                  <p class="muted-small">Automatically prunes old non-current versions and abandoned multipart uploads.</p>
                  <div v-if="bucketSettingsForm.lifecycleEnabled" class="form-grid-2">
                    <label class="muted-small">
                      <span>Keep historical versions (days)</span>
                      <input v-model.number="bucketSettingsForm.noncurrentDays" type="number" min="1" />
                    </label>
                    <label class="muted-small">
                      <span>Abort stale uploads (days)</span>
                      <input v-model.number="bucketSettingsForm.abortMultipartDays" type="number" min="1" />
                    </label>
                  </div>
                </div>
              </div>

              <div class="btn-row">
                <button class="shell-button" type="submit" :disabled="busy">
                  {{ busy ? 'Saving settings…' : 'Save Bucket Settings' }}
                </button>
                <button class="shell-button shell-button--secondary" type="button" @click="configuringBucket = undefined">
                  Cancel
                </button>
              </div>
            </form>
          </ShellCard>

          <!-- Create New Bucket Wizard -->
          <ShellCard title="Create Storage Space (Bucket)" eyebrow="Provision space & protection policies">
            <form class="stack-form" @submit.prevent="handleCreateBucket">
              <div class="form-grid-3">
                <label>
                  <span>Bucket name</span>
                  <input v-model="newBucketForm.name" placeholder="e.g. team-files or macbook-backup" required pattern="[a-z0-9.\-]{3,63}" />
                </label>

                <label>
                  <span>Storage Class / Policy</span>
                  <select v-model="newBucketForm.storageClass">
                    <option v-if="!storagePolicies.length" value="STANDARD">STANDARD (Default NVMe)</option>
                    <option v-for="pol in storagePolicies" :key="pol.storageClassId" :value="pol.storageClassId">
                      {{ describeStoragePolicy(pol) }}
                    </option>
                  </select>
                </label>

                <div>
                  <div class="row-between">
                    <span class="field-label">Space Quota</span>
                    <label class="inline-check">
                      <input v-model="newBucketForm.quotaEnabled" type="checkbox" />
                      <span>Cap size</span>
                    </label>
                  </div>
                  <div v-if="newBucketForm.quotaEnabled" class="unit-input-row">
                    <input v-model.number="newBucketForm.quotaAmount" type="number" min="1" required aria-label="New bucket quota amount" />
                    <select v-model="newBucketForm.quotaUnit" aria-label="New bucket quota unit">
                      <option value="MiB">MiB</option>
                      <option value="GiB">GiB</option>
                      <option value="TiB">TiB</option>
                    </select>
                  </div>
                  <p v-else class="muted-small" style="margin-top: 0.6rem;">Unlimited (uses available pool space)</p>
                </div>
              </div>

              <div class="protection-toggles-strip">
                <label class="toggle-pill">
                  <input v-model="newBucketForm.enableVersioning" type="checkbox" :disabled="newBucketForm.enableObjectLock" />
                  <span><strong>Versioning</strong> (1-Click Rewind)</span>
                </label>
                <label class="toggle-pill">
                  <input v-model="newBucketForm.enableEncryption" type="checkbox" />
                  <span><strong>SSE-S3 AES-256</strong> Encryption</span>
                </label>
                <label class="toggle-pill">
                  <input v-model="newBucketForm.enableObjectLock" type="checkbox" />
                  <span><strong>WORM Object Lock</strong> ({{ newBucketForm.lockDays }}d)</span>
                </label>
                <label class="toggle-pill">
                  <input v-model="newBucketForm.enableLifecycle" type="checkbox" />
                  <span><strong>Lifecycle</strong> ({{ newBucketForm.noncurrentDays }}d history)</span>
                </label>
              </div>

              <div class="btn-row">
                <button class="shell-button" type="submit" :disabled="busy || !newBucketForm.name.trim()">
                  {{ busy ? 'Creating space…' : '+ Create Storage Space' }}
                </button>
              </div>
            </form>
          </ShellCard>

          <!-- Bucket Cards Grid -->
          <div class="bucket-cards-grid">
            <article v-for="b in buckets" :key="b.name" class="bucket-card">
              <div class="row-between">
                <div>
                  <strong class="bucket-card__name">🗄 {{ b.name }}</strong>
                  <small class="block-muted">Created {{ formatHumanTimestamp(b.creationDate) }}</small>
                </div>
                <ShellBadge
                  :tone="bucketProfiles[b.name]?.versioning === 'Enabled' ? 'positive' : 'neutral'"
                  :label="bucketProfiles[b.name]?.versioning === 'Enabled' ? 'Versioning ON' : 'Unversioned'"
                />
              </div>

              <div class="pill-row">
                <ShellBadge
                  v-if="bucketProfiles[b.name]?.encryption?.enabled"
                  tone="positive"
                  label="SSE-S3 AES-256"
                />
                <ShellBadge
                  v-if="bucketProfiles[b.name]?.objectLock?.enabled"
                  tone="warning"
                  :label="`WORM ${bucketProfiles[b.name]?.objectLock?.mode} · ${bucketProfiles[b.name]?.objectLock?.days}d`"
                />
                <ShellBadge
                  v-if="bucketProfiles[b.name]?.lifecycle?.enabled"
                  tone="info"
                  :label="`Lifecycle ${bucketProfiles[b.name]?.lifecycle?.noncurrentVersionDays || 30}d`"
                />
              </div>

              <div v-if="bucketProfiles[b.name]?.capacity?.quotaBytes" class="quota-box">
                <div class="row-between muted-small">
                  <span>{{ formatHumanBytes(bucketProfiles[b.name]?.capacity?.usedBytes) }} used</span>
                  <span>Quota: {{ formatHumanBytes(bucketProfiles[b.name]?.capacity?.quotaBytes) }} ({{ quotaPercent(bucketProfiles[b.name]?.capacity) }}%)</span>
                </div>
                <div class="meter-track">
                  <div class="meter-fill" :style="{ width: `${quotaPercent(bucketProfiles[b.name]?.capacity)}%` }"></div>
                </div>
              </div>
              <p v-else class="muted-small">
                Used: {{ formatHumanBytes(bucketProfiles[b.name]?.capacity?.usedBytes || 0) }} · Unlimited quota
              </p>

              <div class="btn-row">
                <button class="shell-button" type="button" @click="navigateSection('files', b.name)">
                  Open files →
                </button>
                <button class="shell-button shell-button--secondary" type="button" @click="openBucketSettings(b.name)">
                  Configure
                </button>
                <button class="shell-button shell-button--secondary" type="button" @click="openConnectForBucket(b.name)">
                  Connect device
                </button>
                <button class="shell-button shell-button--secondary" type="button" :disabled="busy" @click="handleDeleteBucket(b.name)">
                  Delete
                </button>
              </div>
            </article>
          </div>
        </template>

        <!-- ============================================================ -->
        <!-- SECTION 3: MATURE FILE MANAGER (/workspace/buckets/:bucket)  -->
        <!-- ============================================================ -->
        <template v-else-if="activeSection === 'files'">
          <ShellCard :title="`Files — ${currentBucket}`" eyebrow="Unified Multi-Protocol File Manager">
            <!-- Breadcrumbs & Bucket Quick Controls -->
            <div class="toolbar-between">
              <nav class="folder-breadcrumbs" aria-label="Folder path">
                <button class="crumb-btn" type="button" @click="openFolder('')">🗄 {{ currentBucket }}</button>
                <template v-for="crumb in prefixBreadcrumbs" :key="crumb.prefix">
                  <span aria-hidden="true">/</span>
                  <button class="crumb-btn" type="button" @click="openFolder(crumb.prefix)">{{ crumb.label }}</button>
                </template>
              </nav>

              <div class="pill-row">
                <ShellBadge
                  :tone="bucketProfiles[currentBucket]?.versioning === 'Enabled' ? 'positive' : 'neutral'"
                  :label="bucketProfiles[currentBucket]?.versioning === 'Enabled' ? 'Versioning ON' : 'Unversioned'"
                />
                <ShellBadge v-if="bucketProfiles[currentBucket]?.encryption?.enabled" tone="positive" label="AES-256" />
                <ShellBadge
                  v-if="bucketProfiles[currentBucket]?.objectLock?.enabled"
                  tone="warning"
                  :label="`WORM ${bucketProfiles[currentBucket]?.objectLock?.days}d`"
                />
                <ShellBadge
                  v-if="bucketProfiles[currentBucket]?.capacity?.quotaBytes"
                  tone="info"
                  :label="`${formatHumanBytes(bucketProfiles[currentBucket]?.capacity?.usedBytes)} / ${formatHumanBytes(bucketProfiles[currentBucket]?.capacity?.quotaBytes)}`"
                />
                <button
                  class="shell-button shell-button--secondary"
                  type="button"
                  @click="navigateSection('buckets'); openBucketSettings(currentBucket)"
                >
                  Bucket Settings
                </button>
                <button class="shell-button shell-button--secondary" type="button" @click="openConnectForBucket(currentBucket)">
                  Connect device
                </button>
              </div>
            </div>

            <!-- Drag & Drop Zone (Files + Recursive Folders) -->
            <div
              class="dropzone"
              :class="{ 'dropzone--active': dragActive }"
              @dragover.prevent="dragActive = true"
              @dragleave.prevent="dragActive = false"
              @drop.prevent="onDropFiles"
            >
              <div class="upload-bar">
                <label class="shell-button file-btn">
                  <span>Upload files</span>
                  <input type="file" multiple @change="onFileInputChange" />
                </label>

                <label class="shell-button shell-button--secondary file-btn">
                  <span>Upload folder</span>
                  <input type="file" webkitdirectory directory multiple @change="onFileInputChange" />
                </label>

                <form class="new-folder-form" @submit.prevent="handleCreateFolder">
                  <input v-model="newFolderName" placeholder="New folder name…" aria-label="New folder name" />
                  <button class="shell-button shell-button--secondary" type="submit" :disabled="!newFolderName.trim() || busy">
                    + New folder
                  </button>
                </form>

                <label class="compact-select">
                  <span>Auto-multipart:</span>
                  <select v-model.number="multipartThresholdMiB">
                    <option :value="5">5 MiB</option>
                    <option :value="8">8 MiB</option>
                    <option :value="64">64 MiB</option>
                  </select>
                </label>
              </div>
              <p class="drop-hint">
                Drag &amp; drop files or entire folders here. MIME types are detected automatically; large files stream via resumable Multipart Upload.
              </p>

              <!-- Live Upload Queue Progress Bar -->
              <div v-if="uploadQueueStatus" class="upload-progress-box" role="status">
                <div class="row-between">
                  <strong>
                    Uploading ({{ uploadQueueStatus.fileIndex }}/{{ uploadQueueStatus.totalFiles }}):
                    <code>{{ uploadQueueStatus.currentFile }}</code>
                  </strong>
                  <span>
                    {{ formatHumanBytes(uploadQueueStatus.progress.uploadedBytes) }} / {{ formatHumanBytes(uploadQueueStatus.progress.totalBytes) }}
                    <template v-if="uploadQueueStatus.progress.mode === 'multipart'">
                      · Multipart {{ uploadQueueStatus.progress.partNumber || 1 }}/{{ uploadQueueStatus.progress.totalParts || 1 }}
                    </template>
                  </span>
                </div>
                <div class="meter-track">
                  <div
                    class="meter-fill"
                    :style="{ width: `${uploadQueueStatus.progress.totalBytes > 0 ? Math.round((uploadQueueStatus.progress.uploadedBytes / uploadQueueStatus.progress.totalBytes) * 100) : 100}%` }"
                  ></div>
                </div>
              </div>
            </div>

            <!-- Search, Sort, View Switcher & Time-Travel Toggle -->
            <div class="filter-toolbar">
              <input
                v-model="fileSearchQuery"
                type="search"
                class="search-input"
                placeholder="Search files &amp; folders in current path…"
                aria-label="Search files and folders"
              />

              <div class="filter-controls">
                <label class="compact-select">
                  <span>Sort:</span>
                  <select v-model="fileSortBy" aria-label="Sort files">
                    <option value="name">Name (A → Z)</option>
                    <option value="size">Size (Largest)</option>
                    <option value="modified">Last modified</option>
                  </select>
                </label>

                <div class="view-toggle" role="group" aria-label="File view mode">
                  <button
                    type="button"
                    class="view-toggle-btn"
                    :class="{ 'is-active': fileViewMode === 'table' }"
                    @click="fileViewMode = 'table'"
                  >
                    ☰ List
                  </button>
                  <button
                    type="button"
                    class="view-toggle-btn"
                    :class="{ 'is-active': fileViewMode === 'grid' }"
                    @click="fileViewMode = 'grid'"
                  >
                    ⊞ Grid
                  </button>
                </div>

                <label class="inline-check">
                  <input v-model="showDeletedTimeline" type="checkbox" />
                  <span>Show deleted files</span>
                </label>

                <button class="shell-button shell-button--secondary" type="button" @click="loadCurrentBucketFiles">
                  Refresh
                </button>
              </div>
            </div>

            <!-- Multi-Select Bulk Action Bar -->
            <div v-if="selectedKeys.length > 0" class="bulk-bar">
              <strong>{{ selectedKeys.length }} {{ selectedKeys.length === 1 ? 'file' : 'files' }} selected</strong>
              <div class="btn-row">
                <button class="shell-button shell-button--secondary" type="button" :disabled="busy" @click="bulkDownloadSelected">
                  Download selected
                </button>
                <button class="shell-button shell-button--secondary" type="button" :disabled="busy" @click="bulkDeleteSelected">
                  Delete selected
                </button>
                <button class="shell-button shell-button--secondary" type="button" @click="selectedKeys = []">
                  Clear
                </button>
              </div>
            </div>

            <!-- Rename / Move Inline Dialog -->
            <div v-if="renameTarget" class="rename-dialog">
              <strong>
                Rename or Move {{ renameTarget.kind === 'folder' ? 'Folder' : 'File' }}:
                <code>{{ renameTarget.source }}</code>
              </strong>
              <form class="rename-form" @submit.prevent="submitRenameOrMove">
                <input v-model="renameTarget.destination" required aria-label="New destination path" />
                <button class="shell-button" type="submit" :disabled="busy">Apply Move</button>
                <button class="shell-button shell-button--secondary" type="button" @click="renameTarget = undefined">Cancel</button>
              </form>
            </div>

            <p
              v-if="!loading && !filteredFolders.length && !filteredAndSortedObjects.length && !deletedKeysInCurrentPrefix.length"
              class="empty-hint"
            >
              No matching files or folders in this location.
            </p>

            <!-- LIST / TABLE VIEW -->
            <div
              v-else-if="fileViewMode === 'table'"
              class="table-wrap"
            >
              <table class="console-table">
                <thead>
                  <tr>
                    <th scope="col" class="check-col">
                      <input
                        type="checkbox"
                        :checked="allVisibleSelected"
                        aria-label="Select all visible files"
                        @change="toggleSelectAll"
                      />
                    </th>
                    <th scope="col">Name</th>
                    <th scope="col">Type</th>
                    <th scope="col">Size</th>
                    <th scope="col">Last Modified</th>
                    <th scope="col">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  <!-- Folders -->
                  <tr v-for="folder in filteredFolders" :key="folder">
                    <td class="check-col"></td>
                    <td>
                      <button class="name-link-btn" type="button" @click="openFolder(folder)">
                        📁 {{ shortName(folder) }}
                      </button>
                    </td>
                    <td><span class="kind-pill">Folder</span></td>
                    <td class="muted-small">—</td>
                    <td class="muted-small">—</td>
                    <td>
                      <div class="btn-row">
                        <button class="shell-button shell-button--secondary" type="button" @click="openFolder(folder)">Open</button>
                        <button class="shell-button shell-button--secondary" type="button" @click="openRenameModal('folder', folder)">Rename / Move</button>
                      </div>
                    </td>
                  </tr>

                  <!-- Files -->
                  <tr v-for="obj in filteredAndSortedObjects" :key="obj.key">
                    <td class="check-col">
                      <input
                        type="checkbox"
                        :checked="selectedKeys.includes(obj.key)"
                        :aria-label="`Select ${shortName(obj.key)}`"
                        @change="toggleSelectKey(obj.key)"
                      />
                    </td>
                    <td>
                      <button class="name-link-btn" type="button" @click="inspectObject(obj.key)">
                        {{ describeFileKind(obj.key).icon }} {{ shortName(obj.key) }}
                      </button>
                    </td>
                    <td>
                      <span class="kind-pill">{{ describeFileKind(obj.key).badge }}</span>
                    </td>
                    <td>{{ formatHumanBytes(obj.size) }}</td>
                    <td class="muted-small">{{ formatHumanTimestamp(obj.lastModified) }}</td>
                    <td>
                      <div class="btn-row">
                        <button class="shell-button shell-button--secondary" type="button" @click="inspectObject(obj.key)">Preview &amp; Tags</button>
                        <button class="shell-button shell-button--secondary" type="button" @click="openShareDialog(obj.key)">Share Link</button>
                        <button class="shell-button shell-button--secondary" type="button" @click="openVersionHistory(obj.key)">Versions</button>
                        <button class="shell-button shell-button--secondary" type="button" @click="openRenameModal('file', obj.key)">Rename</button>
                        <button class="shell-button shell-button--secondary" type="button" @click="handleDeleteObject(obj.key)">Delete</button>
                      </div>
                    </td>
                  </tr>

                  <!-- Deleted Objects (Time-Travel) -->
                  <tr v-for="del in deletedKeysInCurrentPrefix" :key="`del-${del.versionId}`" class="deleted-row">
                    <td class="check-col"></td>
                    <td>🗑 {{ shortName(del.key) }} <ShellBadge tone="warning" label="Deleted" /></td>
                    <td><span class="kind-pill">Delete Marker</span></td>
                    <td class="muted-small">—</td>
                    <td class="muted-small">{{ formatHumanTimestamp(del.lastModified) }}</td>
                    <td>
                      <div class="btn-row">
                        <button class="shell-button" type="button" @click="handleRewindVersion(del)">Restore file</button>
                        <button class="shell-button shell-button--secondary" type="button" @click="openVersionHistory(del.key)">History</button>
                      </div>
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>

            <!-- GRID / CARD VIEW -->
            <div v-else class="file-grid">
              <article v-for="folder in filteredFolders" :key="folder" class="file-tile" @click="openFolder(folder)">
                <div class="file-tile__icon">📁</div>
                <strong class="file-tile__name">{{ shortName(folder) }}</strong>
                <span class="kind-pill">Folder</span>
              </article>

              <article v-for="obj in filteredAndSortedObjects" :key="obj.key" class="file-tile">
                <div class="row-between">
                  <span class="file-tile__icon">{{ describeFileKind(obj.key).icon }}</span>
                  <input
                    type="checkbox"
                    :checked="selectedKeys.includes(obj.key)"
                    :aria-label="`Select ${shortName(obj.key)}`"
                    @change="toggleSelectKey(obj.key)"
                  />
                </div>
                <strong class="file-tile__name">{{ shortName(obj.key) }}</strong>
                <div class="row-between muted-small">
                  <span class="kind-pill">{{ describeFileKind(obj.key).badge }}</span>
                  <span>{{ formatHumanBytes(obj.size) }}</span>
                </div>
                <small class="muted-small">{{ formatHumanTimestamp(obj.lastModified) }}</small>
                <div class="btn-row">
                  <button class="shell-button shell-button--secondary" type="button" @click="inspectObject(obj.key)">Preview</button>
                  <button class="shell-button shell-button--secondary" type="button" @click="openShareDialog(obj.key)">Share</button>
                  <button class="shell-button shell-button--secondary" type="button" @click="openVersionHistory(obj.key)">Versions</button>
                </div>
              </article>
            </div>
          </ShellCard>

          <!-- RICH OBJECT INSPECTOR (CSV Table / Markdown / Image / PDF / Legal Hold / Tags) -->
          <ShellCard
            v-if="inspectedKey && inspectedDownload"
            :title="`Inspector — ${shortName(inspectedKey)}`"
            eyebrow="Inline Preview, WORM Legal Hold & Custom Tags"
          >
            <div class="inspector-meta-grid">
              <div><span class="meta-kicker">Content-Type</span><strong>{{ inspectedDownload.contentType }}</strong></div>
              <div><span class="meta-kicker">Size</span><strong>{{ formatHumanBytes(inspectedDownload.contentLength) }}</strong></div>
              <div><span class="meta-kicker">Version</span><strong :title="inspectedDownload.versionId">{{ shortVersionId(inspectedDownload.versionId) }}</strong></div>
              <div>
                <span class="meta-kicker">WORM Legal Hold</span>
                <div v-if="currentBucket && bucketProfiles[currentBucket]?.objectLock?.enabled" class="btn-row">
                  <ShellBadge :tone="inspectedLegalHold === 'ON' ? 'warning' : 'neutral'" :label="inspectedLegalHold === 'ON' ? 'Locked (ON)' : 'Unlocked (OFF)'" />
                  <button class="mini-chip" type="button" :disabled="busy" @click="toggleInspectedLegalHold">
                    {{ inspectedLegalHold === 'ON' ? 'Release Hold' : 'Enable Hold' }}
                  </button>
                </div>
                <div v-else class="btn-row">
                  <ShellBadge tone="neutral" label="Requires Bucket WORM Lock" />
                </div>
              </div>
            </div>

            <!-- Interactive CSV / TSV Table Preview -->
            <div v-if="inspectedCsvTable" class="table-wrap preview-box">
              <table class="console-table">
                <thead>
                  <tr>
                    <th v-for="(h, hi) in inspectedCsvTable.headers" :key="hi" scope="col">{{ h }}</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="(row, ri) in inspectedCsvTable.rows" :key="ri">
                    <td v-for="(cell, ci) in row" :key="ci">{{ cell }}</td>
                  </tr>
                </tbody>
              </table>
            </div>

            <!-- Image Preview -->
            <div v-else-if="inspectedMediaUrl && describeFileKind(inspectedKey, inspectedDownload.contentType).category === 'image'" class="preview-image-box">
              <img :src="inspectedMediaUrl" :alt="`Preview of ${shortName(inspectedKey)}`" />
            </div>

            <!-- PDF / Media Preview -->
            <iframe
              v-else-if="inspectedMediaUrl && describeFileKind(inspectedKey, inspectedDownload.contentType).category === 'pdf'"
              :src="inspectedMediaUrl"
              class="preview-iframe"
              :title="`PDF preview of ${shortName(inspectedKey)}`"
            ></iframe>

            <!-- Text / Markdown / JSON / Code Preview -->
            <pre v-else-if="inspectedDownload.textPreview !== undefined" class="preview-code">{{ inspectedDownload.textPreview }}</pre>

            <!-- Custom Object Tags -->
            <div class="tags-editor">
              <strong>Custom Object Tags</strong>
              <div v-for="(tag, idx) in inspectedTags" :key="idx" class="tag-edit-row">
                <input v-model="tag.key" placeholder="Tag key (e.g. department)" aria-label="Tag key" />
                <input v-model="tag.value" placeholder="Tag value (e.g. design-studio)" aria-label="Tag value" />
                <button class="shell-button shell-button--secondary" type="button" @click="inspectedTags.splice(idx, 1)">Remove</button>
              </div>
              <div class="btn-row">
                <button class="shell-button shell-button--secondary" type="button" @click="inspectedTags.push({ key: '', value: '' })">+ Add tag</button>
                <button class="shell-button" type="button" :disabled="busy" @click="saveObjectTags">Save tags</button>
                <button class="shell-button shell-button--secondary" type="button" @click="triggerDownload(inspectedKey!)">Download file</button>
                <button class="shell-button shell-button--secondary" type="button" @click="inspectedKey = undefined">Close</button>
              </div>
            </div>
          </ShellCard>

          <!-- SHARE LINK + SCANNABLE QR CODE -->
          <ShellCard
            v-if="shareTargetKey"
            :title="`Share Link & QR Code — ${shortName(shareTargetKey)}`"
            eyebrow="Account-free temporary external link"
          >
            <div class="share-split">
              <div class="stack-form">
                <div class="form-grid-2">
                  <label>
                    <span>Permission</span>
                    <select v-model="shareForm.method">
                      <option value="GET">Download file (GET)</option>
                      <option value="PUT">Receive single-file upload drop (PUT)</option>
                    </select>
                  </label>
                  <label>
                    <span>Expires in</span>
                    <select v-model.number="shareForm.expiresSeconds">
                      <option :value="900">15 minutes</option>
                      <option :value="3600">1 hour</option>
                      <option :value="86400">24 hours</option>
                      <option :value="604800">7 days (maximum)</option>
                    </select>
                  </label>
                </div>

                <div v-if="shareForm.method === 'PUT'" class="setting-box">
                  <label class="toggle-line">
                    <input v-model="shareForm.capEnabled" type="checkbox" />
                    <strong>Enforce maximum upload size</strong>
                  </label>
                  <div v-if="shareForm.capEnabled" class="unit-input-row">
                    <input v-model.number="shareForm.capAmount" type="number" min="1" aria-label="Max upload size" />
                    <select v-model="shareForm.capUnit" aria-label="Max upload unit">
                      <option value="MiB">MiB</option>
                      <option value="GiB">GiB</option>
                    </select>
                  </div>
                </div>

                <div class="share-url-row">
                  <input :value="generatedShareUrl" readonly aria-label="Generated signed share URL" />
                  <button class="shell-button" type="button" @click="copyText(generatedShareUrl)">
                    {{ shareCopied ? 'Copied!' : 'Copy link' }}
                  </button>
                </div>

                <pre class="preview-code">{{ shareForm.method === 'GET' ? `curl -fL "${generatedShareUrl}" -o "${shortName(shareTargetKey)}"` : `curl -X PUT --upload-file "./${shortName(shareTargetKey)}" "${generatedShareUrl}"` }}</pre>

                <div class="btn-row">
                  <button class="shell-button shell-button--secondary" type="button" @click="shareTargetKey = undefined">
                    Close Share panel
                  </button>
                </div>
              </div>

              <!-- Offline SVG QR Code -->
              <div v-if="shareQrSvg" class="qr-card">
                <div class="qr-svg-box" v-html="shareQrSvg"></div>
                <small class="muted-small">Scan with phone or tablet camera on your LAN</small>
              </div>
            </div>
          </ShellCard>

          <!-- VERSION TIMELINE & 1-CLICK REWIND -->
          <ShellCard
            v-if="historyTargetKey"
            :title="`Version Timeline & Rewind — ${shortName(historyTargetKey)}`"
            eyebrow="Immutable version history"
          >
            <div class="table-wrap">
              <table class="console-table">
                <thead>
                  <tr>
                    <th scope="col">Version</th>
                    <th scope="col">State</th>
                    <th scope="col">Size</th>
                    <th scope="col">Saved At</th>
                    <th scope="col">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="ver in keyVersionHistory" :key="`${ver.versionId}-${ver.isDeleteMarker}`">
                    <td><code :title="ver.versionId">{{ shortVersionId(ver.versionId) }}</code></td>
                    <td>
                      <ShellBadge v-if="ver.isLatest && !ver.isDeleteMarker" tone="positive" label="Latest live" />
                      <ShellBadge v-else-if="ver.isDeleteMarker" tone="warning" label="Delete marker" />
                      <ShellBadge v-else tone="info" label="Historical" />
                    </td>
                    <td>{{ ver.isDeleteMarker ? '—' : formatHumanBytes(ver.size) }}</td>
                    <td class="muted-small">{{ formatHumanTimestamp(ver.lastModified) }}</td>
                    <td>
                      <div class="btn-row">
                        <button
                          v-if="!ver.isDeleteMarker"
                          class="shell-button shell-button--secondary"
                          type="button"
                          @click="triggerDownload(ver.key, ver.versionId)"
                        >
                          Download
                        </button>
                        <button
                          v-if="!ver.isLatest || ver.isDeleteMarker"
                          class="shell-button"
                          type="button"
                          :disabled="busy"
                          @click="handleRewindVersion(ver)"
                        >
                          {{ ver.isDeleteMarker ? 'Remove delete marker' : 'Rewind to this version' }}
                        </button>
                      </div>
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
            <div class="btn-row" style="margin-top: 0.85rem;">
              <button class="shell-button shell-button--secondary" type="button" @click="historyTargetKey = undefined">
                Close timeline
              </button>
            </div>
          </ShellCard>
        </template>

        <!-- ============================================================ -->
        <!-- SECTION 4: USERS & ACCESS KEYS                               -->
        <!-- ============================================================ -->
        <template v-else-if="activeSection === 'users'">
          <div class="login-tabs" role="tablist" aria-label="Identity type">
            <button
              type="button"
              role="tab"
              class="login-tab"
              :class="{ 'login-tab--active': usersSubTab === 'human' }"
              :aria-selected="usersSubTab === 'human'"
              @click="usersSubTab = 'human'"
            >
              👤 Human Users (Web UI · WebDAV · Time Machine · Drive)
            </button>
            <button
              type="button"
              role="tab"
              class="login-tab"
              :class="{ 'login-tab--active': usersSubTab === 'service-keys' }"
              :aria-selected="usersSubTab === 'service-keys'"
              @click="usersSubTab = 'service-keys'"
            >
              🔑 App &amp; Backup Access Keys (AKIA…)
            </button>
          </div>

          <!-- HUMAN USERS -->
          <template v-if="usersSubTab === 'human'">
            <ShellCard title="Create User Account" eyebrow="Unified login for Web Console, WebDAV, Time Machine &amp; Drive">
              <form class="stack-form" @submit.prevent="submitCreateHumanUser">
                <div class="form-grid-2">
                  <label>
                    <span>Username</span>
                    <input v-model="newUserForm.username" placeholder="e.g. mario or studio-member" required />
                  </label>
                  <label>
                    <span>Password (min. 8 characters)</span>
                    <input v-model="newUserForm.password" type="password" minlength="8" placeholder="Set user password" required />
                  </label>
                </div>
                <div class="form-grid-3">
                  <label>
                    <span>Allowed Bucket (<code>*</code> for all)</span>
                    <input v-model="newUserForm.bucket" placeholder="e.g. team-files or *" required />
                  </label>
                  <label>
                    <span>Role / Permission</span>
                    <select v-model="newUserForm.permission">
                      <option value="READ_ONLY">Read Only (browse &amp; download)</option>
                      <option value="READ_WRITE">Read &amp; Write (upload, edit, delete)</option>
                      <option value="OWNER">Owner / Admin (create &amp; configure buckets)</option>
                    </select>
                  </label>
                  <label>
                    <span>Folder Prefix (optional)</span>
                    <input v-model="newUserForm.keyPrefix" placeholder="e.g. projects/" />
                  </label>
                </div>
                <div class="btn-row">
                  <button class="shell-button" type="submit" :disabled="busy">
                    {{ busy ? 'Creating user…' : '+ Create User Account' }}
                  </button>
                </div>
              </form>
            </ShellCard>

            <ShellCard title="User Accounts" eyebrow="Active people & administrator accounts">
              <p v-if="!userInventory?.users.length" class="empty-hint">No user accounts found.</p>
              <div v-else class="user-list">
                <article v-for="u in userInventory.users" :key="u.username" class="user-row-card">
                  <div class="row-between">
                    <div>
                      <strong>👤 {{ u.username }}</strong>
                      <div class="pill-row" style="margin-top: 0.35rem;">
                        <span
                          v-for="(g, gi) in summarizePrincipalRules(u.rules)"
                          :key="gi"
                          class="kind-pill"
                        >
                          {{ g.level }} on {{ g.bucket }}{{ g.prefix ? `/${g.prefix}` : '' }}
                        </span>
                      </div>
                    </div>
                    <div class="btn-row">
                      <ShellBadge :tone="u.revoked ? 'danger' : 'positive'" :label="u.revoked ? 'Disabled' : 'Active'" />
                      <button
                        v-if="u.mutable && !u.revoked"
                        class="shell-button shell-button--secondary"
                        type="button"
                        @click="resettingPasswordUser = u.username; resetPasswordValue = ''"
                      >
                        Reset password
                      </button>
                      <button
                        v-if="u.mutable && !u.revoked && u.username !== session.accessKey"
                        class="shell-button shell-button--secondary"
                        type="button"
                        @click="handleRevokeHumanUser(u.username)"
                      >
                        Disable
                      </button>
                    </div>
                  </div>

                  <form
                    v-if="resettingPasswordUser === u.username"
                    class="rename-form"
                    @submit.prevent="submitResetUserPassword(u.username)"
                  >
                    <input v-model="resetPasswordValue" type="password" minlength="8" placeholder="New password (min. 8 chars)" required />
                    <button class="shell-button" type="submit" :disabled="busy">Save password</button>
                    <button class="shell-button shell-button--secondary" type="button" @click="resettingPasswordUser = undefined">Cancel</button>
                  </form>
                </article>
              </div>
            </ShellCard>
          </template>

          <!-- SERVICE ACCESS KEYS -->
          <template v-else>
            <ShellCard v-if="newlyCreatedServiceKey" title="New S3 Service Key Created — Save Secret Now" eyebrow="One-time secret disclosure">
              <p class="muted-note">Copy this Secret Access Key for your backup tool or CLI; it is never shown again.</p>
              <div class="inspector-meta-grid">
                <div><span class="meta-kicker">Application</span><strong>{{ newlyCreatedServiceKey.principal }}</strong></div>
                <div><span class="meta-kicker">Access Key ID</span><code>{{ newlyCreatedServiceKey.accessKey }}</code></div>
                <div><span class="meta-kicker">Secret Access Key</span><code>{{ newlyCreatedServiceKey.secretKey }}</code></div>
              </div>
              <div class="btn-row">
                <button class="shell-button shell-button--secondary" type="button" @click="newlyCreatedServiceKey = undefined">
                  Dismiss banner
                </button>
              </div>
            </ShellCard>

            <ShellCard title="Issue App / Backup S3 Access Key" eyebrow="For rclone, restic, AWS CLI & scripts">
              <form class="stack-form" @submit.prevent="submitCreateServiceKey">
                <div class="form-grid-3">
                  <label>
                    <span>Application / Backup Name</span>
                    <input v-model="newKeyForm.principal" placeholder="e.g. restic-nightly or nas-sync" required />
                  </label>
                  <label>
                    <span>Target Bucket (<code>*</code> for all)</span>
                    <input v-model="newKeyForm.bucket" placeholder="e.g. macbook-backup" required />
                  </label>
                  <label>
                    <span>Permission</span>
                    <select v-model="newKeyForm.permission">
                      <option value="READ_ONLY">Read Only</option>
                      <option value="READ_WRITE">Read &amp; Write</option>
                      <option value="OWNER">Owner</option>
                    </select>
                  </label>
                </div>
                <div class="btn-row">
                  <button class="shell-button" type="submit" :disabled="busy">+ Issue S3 Access Key</button>
                </div>
              </form>
            </ShellCard>

            <ShellCard title="Issued S3 Access Keys" eyebrow="Technical credentials">
              <div class="user-list">
                <article
                  v-for="k in (keyInventory?.accessKeys || []).filter((item) => item.accountType !== 'HUMAN')"
                  :key="k.accessKey"
                  class="user-row-card"
                >
                  <div class="row-between">
                    <div>
                      <strong>🔑 {{ k.principal }}</strong> · <code>{{ k.accessKey }}</code>
                      <div class="pill-row" style="margin-top: 0.35rem;">
                        <span v-for="(g, gi) in summarizePrincipalRules(k.rules)" :key="gi" class="kind-pill">
                          {{ g.level }} on {{ g.bucket }}
                        </span>
                      </div>
                    </div>
                    <div class="btn-row">
                      <ShellBadge :tone="k.revoked ? 'danger' : 'positive'" :label="k.revoked ? 'Revoked' : 'Active'" />
                      <button
                        v-if="k.mutable && !k.revoked"
                        class="shell-button shell-button--secondary"
                        type="button"
                        @click="handleRevokeServiceKey(k.accessKey)"
                      >
                        Revoke
                      </button>
                    </div>
                  </div>
                </article>
              </div>
            </ShellCard>
          </template>
        </template>

        <!-- ============================================================ -->
        <!-- SECTION 5: CONNECT DEVICES & BACKUPS                         -->
        <!-- ============================================================ -->
        <template v-else-if="activeSection === 'devices'">
          <ShellCard title="Connect Computers, Phones &amp; Backups" eyebrow="1:1 Multi-Protocol Mount Assistant">
            <div class="form-grid-2" style="margin-bottom: 1rem;">
              <label>
                <span>Select Storage Space (Bucket)</span>
                <select v-model="assistantBucket">
                  <option v-if="!buckets.length" value="team-files">team-files</option>
                  <option v-for="b in buckets" :key="b.name" :value="b.name">{{ b.name }}</option>
                </select>
              </label>
              <div>
                <span class="field-label">Active Sign-In Account</span>
                <p class="muted-small" style="margin-top: 0.55rem;">
                  Username: <code>{{ session.accessKey }}</code> (same password for Web UI, WebDAV, Time Machine, and Drive)
                </p>
              </div>
            </div>

            <div class="login-tabs" role="tablist" aria-label="Connection protocol">
              <button type="button" class="login-tab" :class="{ 'login-tab--active': assistantProtocol === 'smb' }" @click="assistantProtocol = 'smb'">SMB3 Share (Active)</button>
              <button type="button" class="login-tab" :class="{ 'login-tab--active': assistantProtocol === 'webdav' }" @click="assistantProtocol = 'webdav'">WebDAV HTTP Drive</button>
              <button type="button" class="login-tab" :class="{ 'login-tab--active': assistantProtocol === 'timemachine' }" @click="assistantProtocol = 'timemachine'">macOS Time Machine</button>
              <button type="button" class="login-tab" :class="{ 'login-tab--active': assistantProtocol === 's3' }" @click="assistantProtocol = 's3'">S3 CLI &amp; rclone</button>
              <button type="button" class="login-tab" :class="{ 'login-tab--active': assistantProtocol === 'sync' }" @click="assistantProtocol = 'sync'">Magrathea Drive</button>
            </div>

            <pre v-if="assistantProtocol === 'smb'" class="preview-code"># STATUS: Active (SB-35 closed) — Samba 4.25.4 smbd + loadable vfs_magrathea (magrathea.so, VFS ABI v53).
# Launch gateway via deploy/samba/run-smbd-gateway.sh (connects to SambaVfsBinarySocketServer).
# macOS Finder (Cmd + K)
smb://{{ hostOnly }}/{{ assistantBucket || 'team-files' }}

# Windows File Explorer (Map Network Drive)
\\{{ hostOnly }}\{{ assistantBucket || 'team-files' }}

# Linux CIFS Mount (username: {{ session.accessKey }})
sudo mount -t cifs //{{ hostOnly }}/{{ assistantBucket || 'team-files' }} /mnt/magrathea -o username={{ session.accessKey }},vers=3.0</pre>

            <pre v-else-if="assistantProtocol === 'webdav'" class="preview-code"># macOS Finder (Cmd + K) or Windows Explorer (Map Network Drive)
http://{{ hostOnly }}:8080/webdav/{{ assistantBucket || 'team-files' }}/

# Linux davfs2 / GNOME Files (username: {{ session.accessKey }})
dav://{{ hostOnly }}:8080/webdav/{{ assistantBucket || 'team-files' }}/</pre>

            <pre v-else-if="assistantProtocol === 'timemachine'" class="preview-code"># 1. Cap backup space on "{{ assistantBucket || 'macbook-backup' }}" in Buckets & Protection (e.g. 250 GiB)
# 2. Connect in Finder (Cmd + K):
smb://{{ hostOnly }}/{{ assistantBucket || 'macbook-backup' }}

# 3. Open macOS System Settings -> General -> Time Machine -> Add Backup Disk</pre>

            <pre v-else-if="assistantProtocol === 's3'" class="preview-code"># AWS CLI v2
aws --endpoint-url {{ session.endpoint }} s3 ls s3://{{ assistantBucket || 'team-files' }}/

# rclone sync
rclone sync ./Documents magrathea:{{ assistantBucket || 'team-files' }}/Documents</pre>

            <pre v-else class="preview-code"># Active Magrathea Drive Desktop &amp; CLI (Files On-Demand + &lt; 1s real-time push sync)
magrathea --endpoint {{ session.endpoint }} sync pull {{ assistantBucket || 'team-files' }} ~/Magrathea/{{ assistantBucket || 'team-files' }} --on-demand
magrathea --endpoint {{ session.endpoint }} sync push ~/Magrathea/{{ assistantBucket || 'team-files' }} {{ assistantBucket || 'team-files' }}</pre>
          </ShellCard>
        </template>

        <!-- ============================================================ -->
        <!-- SECTION 6: S3 TABLES & APACHE ICEBERG LAKEHOUSE (KA-3)       -->
        <!-- ============================================================ -->
        <template v-if="activeSection === 'tables'">
          <TablesLakehousePanel
            :endpoint="session.endpoint"
            :access-key="session.accessKey"
            :secret-key="session.secretKey"
          />
        </template>

        <!-- ============================================================ -->
        <!-- SECTION 7: MAGRATHEA DRIVE SYNC & FILES ON-DEMAND (KA-5)     -->
        <!-- ============================================================ -->
        <template v-if="activeSection === 'drive'">
          <MagratheaDrivePanel
            :endpoint="session.endpoint"
            :buckets="buckets"
            :access-key="session.accessKey"
            :secret-key="session.secretKey"
          />
        </template>
      </div>
    </div>
  </div>
</template>

<style scoped>
.console-root {
  display: grid;
  gap: var(--shell-space-4);
}

/* Sign-In Stage */
.login-stage {
  display: flex;
  justify-content: center;
  padding: clamp(0.5rem, 2vw, 1.5rem) 0;
}
.login-box {
  width: min(100%, 36rem);
  padding: clamp(1.25rem, 3vw, 2rem);
  background: var(--shell-surface-raised);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-md);
  display: grid;
  gap: var(--shell-space-4);
}
.login-header h2 {
  margin: 0.25rem 0 0.4rem;
  font-size: 1.5rem;
}
.quick-connect-card {
  padding: 0.95rem 1.1rem;
  background: color-mix(in srgb, var(--shell-positive) 13%, var(--shell-surface));
  border: 1px solid var(--shell-positive);
  border-radius: var(--shell-radius-sm);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: var(--shell-space-3);
}
.login-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
  border-bottom: 1px solid var(--shell-border);
  padding-bottom: 0.55rem;
}
.login-tab {
  min-height: 2.4rem;
  padding: 0.4rem 0.85rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  color: var(--shell-text-muted);
  font-weight: 700;
  font-size: var(--shell-text-sm);
  cursor: pointer;
}
.login-tab--active {
  background: var(--shell-brand);
  border-color: var(--shell-brand);
  color: var(--shell-on-brand, #ffffff);
}
.text-toggle-btn {
  justify-self: start;
  padding: 0;
  border: none;
  background: none;
  color: var(--shell-brand);
  font-size: var(--shell-text-xs);
  font-weight: 700;
  cursor: pointer;
}
.login-submit {
  width: 100%;
  justify-content: center;
}
.login-footnote {
  margin: 0;
  font-size: var(--shell-text-xs);
  color: var(--shell-text-muted);
}

/* Console 2-Column Shell with Persistent Left Sidebar */
.console-shell {
  display: grid;
  grid-template-columns: 15.75rem minmax(0, 1fr);
  gap: var(--shell-space-5);
  align-items: start;
}
.console-mobile-bar {
  display: none;
  align-items: center;
  justify-content: space-between;
  gap: var(--shell-space-2);
  padding: 0.55rem 0.75rem;
  background: var(--shell-surface-raised);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
}
.console-mobile-title {
  font-weight: 800;
  font-size: var(--shell-text-sm);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.console-sidebar {
  position: sticky;
  top: 1rem;
  padding: 0.9rem;
  background: var(--shell-surface-raised);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-md);
  display: grid;
  gap: var(--shell-space-4);
}
.sidebar-user-card {
  padding-bottom: 0.8rem;
  border-bottom: 1px solid var(--shell-border);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
}
.sidebar-user-meta {
  display: flex;
  align-items: center;
  gap: 0.55rem;
  min-width: 0;
}
.sidebar-avatar {
  width: 2rem;
  height: 2rem;
  display: grid;
  place-items: center;
  border-radius: 999px;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  font-size: 0.95rem;
}
.sidebar-user-text {
  display: grid;
  min-width: 0;
}
.sidebar-user-text strong {
  font-size: var(--shell-text-sm);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.sidebar-user-text small {
  font-size: 0.72rem;
  color: var(--shell-text-muted);
}
.sidebar-signout-btn {
  padding: 0.25rem 0.55rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  color: var(--shell-text-muted);
  font-size: 0.74rem;
  font-weight: 700;
  cursor: pointer;
}
.sidebar-signout-btn:hover {
  border-color: var(--shell-danger);
  color: var(--shell-text);
}
.sidebar-nav {
  display: grid;
  gap: 0.2rem;
}
.sidebar-group-label {
  margin: 0.55rem 0 0.2rem;
  padding: 0 0.45rem;
  font-size: 0.68rem;
  font-weight: 800;
  letter-spacing: 0.07em;
  text-transform: uppercase;
  color: var(--shell-text-muted);
}
.sidebar-group-label:first-child {
  margin-top: 0;
}
.sidebar-link {
  width: 100%;
  min-height: 2.35rem;
  padding: 0.42rem 0.65rem;
  display: flex;
  align-items: center;
  gap: 0.55rem;
  border: none;
  border-radius: var(--shell-radius-sm);
  background: transparent;
  color: var(--shell-text);
  font-size: var(--shell-text-sm);
  font-weight: 700;
  text-align: left;
  text-decoration: none;
  cursor: pointer;
}
.sidebar-link:hover {
  background: var(--shell-surface-canvas);
}
.sidebar-link.is-active {
  background: var(--shell-brand);
  color: var(--shell-on-brand, #ffffff);
}
.sidebar-count {
  margin-left: auto;
  padding: 0.08rem 0.45rem;
  border-radius: 999px;
  background: var(--shell-surface-canvas);
  color: var(--shell-text);
  font-size: 0.72rem;
}
.sidebar-bucket-tree {
  list-style: none;
  margin: 0.1rem 0 0.35rem 1.15rem;
  padding: 0 0 0 0.55rem;
  border-left: 1px solid var(--shell-border);
  display: grid;
  gap: 0.1rem;
}
.sidebar-sublink {
  width: 100%;
  padding: 0.28rem 0.5rem;
  display: flex;
  align-items: center;
  justify-content: space-between;
  border: none;
  border-radius: 4px;
  background: transparent;
  color: var(--shell-text-muted);
  font-size: 0.78rem;
  font-weight: 650;
  text-align: left;
  cursor: pointer;
}
.sidebar-sublink:hover {
  color: var(--shell-text);
  background: var(--shell-surface-canvas);
}
.sidebar-sublink.is-active {
  color: var(--shell-brand);
  background: var(--shell-surface-canvas);
  font-weight: 800;
}

.console-main {
  min-width: 0;
  display: grid;
  gap: var(--shell-space-4);
}

/* KPI & Overview Cards */
.kpi-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 13.5rem), 1fr));
  gap: var(--shell-space-3);
}
.kpi-card {
  padding: 1rem 1.1rem;
  background: var(--shell-surface-raised);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-md);
  display: grid;
  gap: 0.35rem;
}
.kpi-value {
  font-size: 1.35rem;
  font-weight: 850;
}
.kpi-sub {
  font-size: 0.8rem;
  color: var(--shell-text-muted);
}
.proto-badges,
.pill-row,
.btn-row,
.chip-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.42rem;
}
.meter-track {
  height: 0.5rem;
  border-radius: 999px;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  overflow: hidden;
}
.meter-fill {
  height: 100%;
  background: var(--shell-brand);
  border-radius: 999px;
}
.disk-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 16rem), 1fr));
  gap: var(--shell-space-3);
}
.disk-card {
  padding: 0.9rem;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  display: grid;
  gap: 0.45rem;
}
.disk-path {
  font-size: 0.76rem;
  color: var(--shell-text-muted);
}

/* Forms & Bucket Protection Controls */
.stack-form {
  display: grid;
  gap: var(--shell-space-3);
}
.form-grid-2 {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 13rem), 1fr));
  gap: var(--shell-space-3);
}
.form-grid-3 {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 12rem), 1fr));
  gap: var(--shell-space-3);
}
label {
  display: grid;
  gap: 0.3rem;
  font-weight: 700;
  font-size: var(--shell-text-sm);
}
.field-label {
  font-weight: 700;
  font-size: var(--shell-text-sm);
}
input:not([type="checkbox"]),
select {
  min-height: 2.55rem;
  width: 100%;
  box-sizing: border-box;
  padding: 0.48rem 0.7rem;
  color: var(--shell-text);
  background: var(--shell-surface);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
}
.unit-input-row {
  display: flex;
  align-items: center;
  gap: 0.45rem;
}
.unit-input-row select {
  width: auto;
  min-width: 5.5rem;
}
.protection-toggles-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 0.55rem;
}
.toggle-pill {
  padding: 0.48rem 0.75rem;
  display: inline-flex;
  align-items: center;
  gap: 0.45rem;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  font-weight: 600;
  cursor: pointer;
}
.settings-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 16rem), 1fr));
  gap: var(--shell-space-3);
}
.setting-box {
  padding: 0.9rem;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  display: grid;
  gap: 0.45rem;
  align-content: start;
}
.toggle-line,
.inline-check {
  display: inline-flex;
  align-items: center;
  gap: 0.45rem;
  cursor: pointer;
}
.mini-chip {
  padding: 0.22rem 0.55rem;
  border: 1px solid var(--shell-border);
  border-radius: 999px;
  background: var(--shell-surface);
  color: var(--shell-text);
  font-size: 0.75rem;
  font-weight: 700;
  cursor: pointer;
}
.mini-chip:hover {
  border-color: var(--shell-brand);
}

.bucket-cards-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 19rem), 1fr));
  gap: var(--shell-space-4);
}
.bucket-card {
  padding: 1.1rem;
  background: var(--shell-surface-raised);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-md);
  display: grid;
  gap: 0.75rem;
}
.bucket-card__name {
  font-size: 1.08rem;
}
.quota-box {
  display: grid;
  gap: 0.3rem;
}
.quota-cell {
  min-width: 10rem;
  display: grid;
  gap: 0.25rem;
}

/* File Manager */
.toolbar-between,
.row-between {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.6rem;
}
.folder-breadcrumbs {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.35rem;
}
.crumb-btn {
  padding: 0.28rem 0.55rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface-canvas);
  color: var(--shell-text);
  font-weight: 750;
  cursor: pointer;
}
.dropzone {
  margin-top: 0.75rem;
  padding: 0.9rem;
  border: 2px dashed var(--shell-border);
  border-radius: var(--shell-radius-md);
  background: var(--shell-surface-canvas);
  display: grid;
  gap: 0.55rem;
}
.dropzone--active {
  border-color: var(--shell-brand);
}
.upload-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.55rem;
}
.file-btn {
  position: relative;
  overflow: hidden;
  cursor: pointer;
}
.file-btn input[type="file"] {
  position: absolute;
  inset: 0;
  opacity: 0;
  cursor: pointer;
}
.new-folder-form {
  display: flex;
  align-items: center;
  gap: 0.4rem;
}
.new-folder-form input {
  width: 11.5rem;
}
.compact-select {
  display: inline-flex;
  align-items: center;
  gap: 0.35rem;
  font-size: var(--shell-text-xs);
}
.compact-select select {
  width: auto;
  min-height: 2.25rem;
  padding: 0.25rem 0.55rem;
}
.drop-hint {
  margin: 0;
  font-size: 0.8rem;
  color: var(--shell-text-muted);
}
.upload-progress-box {
  padding: 0.65rem 0.8rem;
  background: var(--shell-surface);
  border: 1px solid var(--shell-brand);
  border-radius: var(--shell-radius-sm);
  display: grid;
  gap: 0.35rem;
  font-size: var(--shell-text-xs);
}
.filter-toolbar {
  margin-top: 0.85rem;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.6rem;
}
.search-input {
  flex: 1 1 14rem;
  max-width: 22rem;
}
.filter-controls {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.55rem;
}
.view-toggle {
  display: inline-flex;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  overflow: hidden;
}
.view-toggle-btn {
  padding: 0.35rem 0.65rem;
  border: none;
  background: var(--shell-surface);
  color: var(--shell-text-muted);
  font-size: var(--shell-text-xs);
  font-weight: 750;
  cursor: pointer;
}
.view-toggle-btn.is-active {
  background: var(--shell-brand);
  color: var(--shell-on-brand, #ffffff);
}
.bulk-bar,
.rename-dialog {
  margin-top: 0.75rem;
  padding: 0.7rem 0.9rem;
  background: color-mix(in srgb, var(--shell-brand) 14%, var(--shell-surface));
  border: 1px solid var(--shell-brand);
  border-radius: var(--shell-radius-sm);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.6rem;
}
.rename-form {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.45rem;
  flex: 1 1 18rem;
}
.rename-form input {
  flex: 1 1 12rem;
}

.table-wrap {
  margin-top: 0.8rem;
  overflow-x: auto;
}
.console-table {
  width: 100%;
  border-collapse: collapse;
  text-align: left;
  font-size: var(--shell-text-sm);
}
.console-table th,
.console-table td {
  padding: 0.62rem 0.55rem;
  border-bottom: 1px solid var(--shell-border);
  vertical-align: middle;
}
.console-table th {
  font-size: 0.74rem;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--shell-text-muted);
}
.check-col {
  width: 2rem;
}
.name-link-btn {
  padding: 0;
  border: none;
  background: none;
  color: var(--shell-text);
  font-weight: 750;
  text-align: left;
  cursor: pointer;
}
.name-link-btn:hover {
  color: var(--shell-brand);
  text-decoration: underline;
}
.kind-pill {
  display: inline-block;
  padding: 0.15rem 0.5rem;
  border-radius: 999px;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  font-size: 0.73rem;
  font-weight: 700;
  color: var(--shell-text-muted);
}
.deleted-row {
  opacity: 0.84;
}

.file-grid {
  margin-top: 0.85rem;
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(min(100%, 13rem), 1fr));
  gap: 0.75rem;
}
.file-tile {
  padding: 0.85rem;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  display: grid;
  gap: 0.45rem;
}
.file-tile__icon {
  font-size: 1.5rem;
}
.file-tile__name {
  overflow-wrap: anywhere;
  font-size: 0.9rem;
}

/* Inspector & Share + QR */
.inspector-meta-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 11rem), 1fr));
  gap: 0.75rem;
  margin-bottom: 0.85rem;
}
.meta-kicker {
  display: block;
  font-size: 0.7rem;
  font-weight: 800;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  color: var(--shell-text-muted);
}
.preview-box {
  margin: 0.75rem 0;
  max-height: 18rem;
  overflow: auto;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
}
.preview-image-box {
  margin: 0.75rem 0;
  padding: 0.75rem;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  text-align: center;
}
.preview-image-box img {
  max-width: 100%;
  max-height: 20rem;
  border-radius: 4px;
}
.preview-iframe {
  width: 100%;
  height: 22rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
}
.preview-code {
  margin: 0.65rem 0;
  padding: 0.8rem 0.95rem;
  max-height: 16rem;
  overflow: auto;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  font-size: 0.81rem;
  line-height: 1.5;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
.tags-editor {
  margin-top: 0.85rem;
  display: grid;
  gap: 0.55rem;
}
.tag-edit-row,
.share-url-row {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
}
.tag-edit-row input,
.share-url-row input {
  flex: 1 1 12rem;
}
.share-split {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 11.5rem;
  gap: var(--shell-space-4);
  align-items: start;
}
.qr-card {
  padding: 0.75rem;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  display: grid;
  gap: 0.4rem;
  text-align: center;
}
.qr-svg-box :deep(svg) {
  display: block;
  width: 100%;
  height: auto;
  border-radius: 4px;
}

/* Users List */
.user-list {
  display: grid;
  gap: 0.65rem;
}
.user-row-card {
  padding: 0.85rem 1rem;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  display: grid;
  gap: 0.6rem;
}

.eyebrow-tag {
  font-size: 0.7rem;
  font-weight: 800;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: var(--shell-brand);
}
.muted-note,
.empty-hint {
  margin: 0;
  color: var(--shell-text-muted);
  font-size: var(--shell-text-sm);
}
.muted-small,
.block-muted {
  color: var(--shell-text-muted);
  font-size: 0.78rem;
}
.block-muted {
  display: block;
}

@media (max-width: 60rem) {
  .console-mobile-bar {
    display: flex;
  }
  .console-shell {
    grid-template-columns: 1fr;
  }
  .console-sidebar {
    display: none;
    position: static;
  }
  .console-sidebar--open {
    display: grid;
  }
  .share-split {
    grid-template-columns: 1fr;
  }
  .qr-card {
    max-width: 12rem;
  }
}
</style>
