<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { ShellBadge, ShellBanner, ShellCard } from '@magrathea/product-shell'

const props = defineProps<{
  endpoint: string
  accessKey?: string
  secretKey?: string
}>()

interface MaintenancePolicy {
  snapshotExpirationEnabled: boolean
  maxSnapshotAgeHours: number
  minSnapshotsToKeep: number
  orphanFileCleanupEnabled: boolean
  orphanMinAgeHours: number
}

interface TableBucketItem {
  name: string
  arn: string
  warehouseS3Bucket: string
  createdAt: string
  maintenancePolicy: MaintenancePolicy
}

interface NamespaceItem {
  namespace: string[]
  canonicalName: string
  properties: Record<string, string>
  createdAt?: string
}

interface IcebergField {
  id: number
  name: string
  required: boolean
  type: string
  doc?: string
}

interface IcebergPartitionField {
  'source-id': number
  'field-id': number
  name: string
  transform: string
}

interface IcebergSnapshot {
  'snapshot-id': number
  'parent-snapshot-id'?: number
  'sequence-number': number
  'timestamp-ms': number
  'manifest-list': string
  summary: Record<string, string>
}

interface TableDetail {
  name: string
  namespace: string[]
  tableARN: string
  versionToken: string
  metadataLocation: string
  warehouseLocation: string
  currentSnapshotId: number | null
  lastUpdatedMillis: number
  icebergCatalogUri: string
  metadata: {
    'format-version': number
    'table-uuid': string
    schemas: Array<{ 'schema-id': number; fields: IcebergField[] }>
    'current-schema-id': number
    'partition-specs': Array<{ 'spec-id': number; fields: IcebergPartitionField[] }>
    'default-spec-id': number
    snapshots: IcebergSnapshot[]
    properties: Record<string, string>
  }
}

interface PreviewPayload {
  resolvedSnapshotId: number | null
  snapshotTimestampMillis: number | null
  columns: string[]
  rows: Array<Record<string, unknown>>
  dataFilesScanned: number
  rangeBytesRead: number
}

type EngineTab = 'duckdb' | 'pyiceberg' | 'polars' | 'spark' | 'trino'

const busy = ref(false)
const banner = ref<{ tone: 'positive' | 'warning' | 'danger' | 'info'; title: string; detail: string }>()

const tableBuckets = ref<TableBucketItem[]>([])
const selectedBucketName = ref('')
const namespaces = ref<NamespaceItem[]>([])
const selectedNamespace = ref('')
const tables = ref<TableDetail[]>([])
const selectedTable = ref<TableDetail | undefined>()

const previewSnapshotId = ref<number | undefined>()
const previewData = ref<PreviewPayload | undefined>()
const engineDrawerOpen = ref(false)
const activeEngine = ref<EngineTab>('duckdb')
const copiedEngine = ref(false)

// Creation forms
const newBucketName = ref('')
const newNamespaceName = ref('')
const newTableName = ref('')
const newTableFields = ref<Array<{ name: string; type: string; required: boolean; partitionTransform: string }>>([
  { name: 'event_id', type: 'long', required: true, partitionTransform: '' },
  { name: 'event_ts', type: 'long', required: true, partitionTransform: '' },
  { name: 'region', type: 'string', required: true, partitionTransform: 'identity' },
  { name: 'payload', type: 'string', required: false, partitionTransform: '' },
])

// Maintenance editor
const maintForm = ref<MaintenancePolicy>({
  snapshotExpirationEnabled: true,
  maxSnapshotAgeHours: 120,
  minSnapshotsToKeep: 3,
  orphanFileCleanupEnabled: true,
  orphanMinAgeHours: 24,
})

const cleanEndpoint = computed(() => (props.endpoint || 'http://127.0.0.1:8080').replace(/\/+$/, ''))
const icebergRestUri = computed(() => `${cleanEndpoint.value}/iceberg/v1`)
const selectedBucket = computed(() => tableBuckets.value.find((b) => b.name === selectedBucketName.value))

const currentSchemaFields = computed<IcebergField[]>(() => {
  const meta = selectedTable.value?.metadata
  if (!meta?.schemas?.length) return []
  const found = meta.schemas.find((s) => s['schema-id'] === meta['current-schema-id'])
  return found?.fields || meta.schemas[meta.schemas.length - 1]?.fields || []
})

const currentPartitionFields = computed<IcebergPartitionField[]>(() => {
  const meta = selectedTable.value?.metadata
  if (!meta?.['partition-specs']?.length) return []
  const found = meta['partition-specs'].find((s) => s['spec-id'] === meta['default-spec-id'])
  return found?.fields || []
})

const orderedSnapshots = computed<IcebergSnapshot[]>(() => {
  const snaps = selectedTable.value?.metadata?.snapshots || []
  return [...snaps].sort((a, b) => b['timestamp-ms'] - a['timestamp-ms'])
})

const engineSnippet = computed(() => {
  const wh = selectedBucketName.value || 'analytics-lake'
  const ns = selectedNamespace.value || 'sales'
  const tbl = selectedTable.value?.name || 'events'
  const ak = props.accessKey || 'YOUR_ACCESS_KEY'
  const sk = props.secretKey || 'YOUR_SECRET_KEY'
  const ep = cleanEndpoint.value
  const hostPort = ep.replace(/^https?:\/\//, '')
  const useSsl = ep.startsWith('https://') ? 'true' : 'false'

  switch (activeEngine.value) {
    case 'duckdb':
      return `INSTALL iceberg;
LOAD iceberg;
CREATE SECRET magrathea_s3 (
  TYPE S3,
  KEY_ID '${ak}',
  SECRET '${sk}',
  ENDPOINT '${hostPort}',
  URL_STYLE 'path',
  USE_SSL ${useSsl}
);
ATTACH '${wh}' AS lake (
  TYPE ICEBERG,
  ENDPOINT '${icebergRestUri.value}',
  AUTHORIZATION_TYPE 'none'
);
SELECT * FROM lake.${ns}.${tbl} LIMIT 50;`
    case 'pyiceberg':
      return `from pyiceberg.catalog.rest import RestCatalog

catalog = RestCatalog(
    name="magrathea",
    uri="${icebergRestUri.value}",
    warehouse="${wh}",
    **{
        "s3.endpoint": "${ep}",
        "s3.access-key-id": "${ak}",
        "s3.secret-access-key": "${sk}",
        "s3.path-style-access": "true",
    },
)
table = catalog.load_table("${ns}.${tbl}")
df = table.scan(selected_fields=("${currentSchemaFields.value[0]?.name || 'event_id'}",)).to_arrow()`
    case 'polars':
      return `import polars as pl
from pyiceberg.catalog.rest import RestCatalog

catalog = RestCatalog(
    name="magrathea",
    uri="${icebergRestUri.value}",
    warehouse="${wh}",
    **{"s3.endpoint": "${ep}", "s3.access-key-id": "${ak}", "s3.secret-access-key": "${sk}"},
)
lf = pl.scan_iceberg(catalog.load_table("${ns}.${tbl}"))
print(lf.limit(25).collect())`
    case 'spark':
      return `spark-sql \\
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,org.apache.iceberg:iceberg-aws-bundle:1.7.1 \\
  --conf spark.sql.catalog.magrathea=org.apache.iceberg.spark.SparkCatalog \\
  --conf spark.sql.catalog.magrathea.type=rest \\
  --conf spark.sql.catalog.magrathea.uri=${icebergRestUri.value} \\
  --conf spark.sql.catalog.magrathea.warehouse=${wh} \\
  --conf spark.sql.catalog.magrathea.s3.endpoint=${ep} \\
  --conf spark.sql.catalog.magrathea.s3.path-style-access=true \\
  -e "SELECT * FROM magrathea.${ns}.${tbl} VERSION AS OF ${selectedTable.value?.currentSnapshotId || '<snapshot_id>'};"`
    case 'trino':
    default:
      return `# etc/catalog/magrathea.properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=${icebergRestUri.value}
iceberg.rest-catalog.warehouse=${wh}
fs.native-s3.enabled=true
s3.endpoint=${ep}
s3.path-style-access=true
s3.aws-access-key=${ak}
s3.aws-secret-key=${sk}

-- Query with Snapshot Time-Travel:
SELECT * FROM magrathea.${ns}.${tbl} FOR VERSION AS OF ${selectedTable.value?.currentSnapshotId || 1};`
  }
})

function buildHeaders(): Record<string, string> {
  const h: Record<string, string> = { 'Content-Type': 'application/json' }
  if (props.accessKey && props.secretKey) {
    h.Authorization = `Bearer ${props.accessKey}:${props.secretKey}`
  }
  return h
}

async function apiFetch<T>(
  path: string,
  init?: { method?: string; body?: string; headers?: Record<string, string> },
): Promise<T> {
  const resp = await fetch(`${cleanEndpoint.value}${path}`, {
    ...init,
    headers: { ...buildHeaders(), ...(init?.headers || {}) },
  })
  if (resp.status === 204) return undefined as T
  const body = await resp.json().catch(() => ({}))
  if (!resp.ok) {
    throw new Error(body?.error?.message || body?.message || `HTTP ${resp.status}`)
  }
  return body as T
}

async function loadTableBuckets(): Promise<void> {
  busy.value = true
  try {
    const res = await apiFetch<{ tableBuckets: TableBucketItem[] }>('/tables')
    tableBuckets.value = res.tableBuckets || []
    if (!selectedBucketName.value && tableBuckets.value.length > 0) {
      selectedBucketName.value = tableBuckets.value[0].name
    } else if (selectedBucketName.value && !tableBuckets.value.some((b) => b.name === selectedBucketName.value)) {
      selectedBucketName.value = tableBuckets.value[0]?.name || ''
    }
    syncMaintenanceForm()
    if (selectedBucketName.value) {
      await loadNamespaces(selectedBucketName.value)
    } else {
      namespaces.value = []
      tables.value = []
      selectedTable.value = undefined
    }
  } catch (err) {
    banner.value = {
      tone: 'warning',
      title: 'Could not reach S3 Tables / Iceberg REST Catalog',
      detail: err instanceof Error ? err.message : String(err),
    }
  } finally {
    busy.value = false
  }
}

function syncMaintenanceForm(): void {
  if (selectedBucket.value?.maintenancePolicy) {
    maintForm.value = { ...selectedBucket.value.maintenancePolicy }
  }
}

async function loadNamespaces(bucketName: string): Promise<void> {
  if (!bucketName) return
  const res = await apiFetch<{ namespaces: NamespaceItem[] }>(`/tables/${encodeURIComponent(bucketName)}/namespaces`)
  namespaces.value = res.namespaces || []
  if (!selectedNamespace.value || !namespaces.value.some((n) => n.canonicalName === selectedNamespace.value)) {
    selectedNamespace.value = namespaces.value[0]?.canonicalName || ''
  }
  if (selectedNamespace.value) {
    await loadTables(bucketName, selectedNamespace.value)
  } else {
    tables.value = []
    selectedTable.value = undefined
  }
}

async function loadTables(bucketName: string, nsCanonical: string): Promise<void> {
  if (!bucketName || !nsCanonical) return
  const res = await apiFetch<{ tables: TableDetail[] }>(
    `/tables/${encodeURIComponent(bucketName)}/namespaces/${encodeURIComponent(nsCanonical)}/tables`,
  )
  tables.value = res.tables || []
  if (selectedTable.value) {
    selectedTable.value = tables.value.find((t) => t.name === selectedTable.value?.name) || tables.value[0]
  } else {
    selectedTable.value = tables.value[0]
  }
  if (selectedTable.value) {
    await loadPreview(selectedTable.value, undefined)
  } else {
    previewData.value = undefined
  }
}

async function loadPreview(tbl: TableDetail, snapshotId?: number): Promise<void> {
  previewSnapshotId.value = snapshotId
  const ns = tbl.namespace.join('.')
  const qs = snapshotId ? `?snapshotId=${encodeURIComponent(String(snapshotId))}&limit=25` : '?limit=25'
  try {
    previewData.value = await apiFetch<PreviewPayload>(
      `/tables/${encodeURIComponent(selectedBucketName.value)}/namespaces/${encodeURIComponent(ns)}/tables/${encodeURIComponent(tbl.name)}/preview${qs}`,
    )
  } catch {
    previewData.value = undefined
  }
}

async function handleCreateBucket(): Promise<void> {
  const name = newBucketName.value.trim().toLowerCase()
  if (!name) return
  busy.value = true
  try {
    await apiFetch('/tables', { method: 'PUT', body: JSON.stringify({ name }) })
    newBucketName.value = ''
    selectedBucketName.value = name
    banner.value = { tone: 'positive', title: 'Table Bucket provisioned', detail: `Created warehouse '${name}' with Iceberg REST v1 catalog.` }
    await loadTableBuckets()
  } catch (err) {
    banner.value = { tone: 'danger', title: 'Failed to create Table Bucket', detail: err instanceof Error ? err.message : String(err) }
  } finally {
    busy.value = false
  }
}

async function handleSaveMaintenance(): Promise<void> {
  if (!selectedBucketName.value) return
  busy.value = true
  try {
    await apiFetch(`/tables/${encodeURIComponent(selectedBucketName.value)}/maintenance`, {
      method: 'PUT',
      body: JSON.stringify(maintForm.value),
    })
    banner.value = {
      tone: 'positive',
      title: 'Maintenance policy updated',
      detail: `Snapshot expiration and orphan-file cleanup thresholds saved for '${selectedBucketName.value}'.`,
    }
    await loadTableBuckets()
  } catch (err) {
    banner.value = { tone: 'danger', title: 'Maintenance update failed', detail: err instanceof Error ? err.message : String(err) }
  } finally {
    busy.value = false
  }
}

async function handleCreateNamespace(): Promise<void> {
  if (!selectedBucketName.value || !newNamespaceName.value.trim()) return
  const ns = newNamespaceName.value.trim()
  busy.value = true
  try {
    await apiFetch(`/tables/${encodeURIComponent(selectedBucketName.value)}/namespaces`, {
      method: 'PUT',
      body: JSON.stringify({ namespace: ns.split('.').map((s) => s.trim()).filter(Boolean) }),
    })
    newNamespaceName.value = ''
    selectedNamespace.value = ns
    banner.value = { tone: 'positive', title: 'Namespace created', detail: `Namespace '${ns}' is ready for Iceberg v2 tables.` }
    await loadNamespaces(selectedBucketName.value)
  } catch (err) {
    banner.value = { tone: 'danger', title: 'Namespace creation failed', detail: err instanceof Error ? err.message : String(err) }
  } finally {
    busy.value = false
  }
}

function addColumnField(): void {
  newTableFields.value.push({ name: '', type: 'string', required: false, partitionTransform: '' })
}

function removeColumnField(index: number): void {
  if (newTableFields.value.length > 1) {
    newTableFields.value.splice(index, 1)
  }
}

async function handleCreateTable(): Promise<void> {
  if (!selectedBucketName.value || !selectedNamespace.value || !newTableName.value.trim()) return
  const cleanFields = newTableFields.value.filter((f) => f.name.trim())
  if (!cleanFields.length) return

  const schemaFields = cleanFields.map((f, idx) => ({
    id: idx + 1,
    name: f.name.trim(),
    type: f.type,
    required: f.required,
  }))
  const partFields = cleanFields
    .map((f, idx) => ({ sourceId: idx + 1, name: f.name.trim(), transform: f.partitionTransform.trim() }))
    .filter((p) => p.transform.length > 0)
    .map((p, pIdx) => ({
      'source-id': p.sourceId,
      'field-id': 1000 + pIdx,
      name: p.transform === 'identity' ? p.name : `${p.name}_${p.transform}`,
      transform: p.transform,
    }))

  busy.value = true
  try {
    const tblName = newTableName.value.trim()
    await apiFetch(
      `/tables/${encodeURIComponent(selectedBucketName.value)}/namespaces/${encodeURIComponent(selectedNamespace.value)}/tables`,
      {
        method: 'PUT',
        body: JSON.stringify({
          name: tblName,
          format: 'ICEBERG',
          metadata: {
            iceberg: {
              schema: { 'schema-id': 0, fields: schemaFields },
              partitionSpec: { 'spec-id': 0, fields: partFields },
            },
          },
        }),
      },
    )
    newTableName.value = ''
    banner.value = {
      tone: 'positive',
      title: 'Apache Iceberg v2 table created',
      detail: `Committed metadata.json for '${selectedNamespace.value}.${tblName}' in '${selectedBucketName.value}'.`,
    }
    await loadTables(selectedBucketName.value, selectedNamespace.value)
  } catch (err) {
    banner.value = { tone: 'danger', title: 'Table creation failed', detail: err instanceof Error ? err.message : String(err) }
  } finally {
    busy.value = false
  }
}

async function copyEngineSnippet(): Promise<void> {
  if (typeof navigator !== 'undefined' && navigator.clipboard) {
    await navigator.clipboard.writeText(engineSnippet.value)
    copiedEngine.value = true
    setTimeout(() => {
      copiedEngine.value = false
    }, 2000)
  }
}

function formatTs(epochMs: number | null | undefined): string {
  if (!epochMs || epochMs <= 0) return '—'
  return new Date(epochMs).toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC')
}

watch(selectedBucketName, (next) => {
  syncMaintenanceForm()
  if (next) void loadNamespaces(next)
})

watch(selectedNamespace, (next) => {
  if (selectedBucketName.value && next) void loadTables(selectedBucketName.value, next)
})

onMounted(() => {
  void loadTableBuckets()
})
</script>

<template>
  <div class="lakehouse-grid">
    <ShellBanner v-if="banner" :tone="banner.tone" :title="banner.title">
      {{ banner.detail }}
    </ShellBanner>

    <!-- Top Lakehouse Header & Connect Engine Drawer Trigger -->
    <ShellCard title="S3 Tables &amp; Apache Iceberg Lakehouse" eyebrow="MIT built-in REST Catalog v1 · Zero external Postgres / HMS">
      <div class="lake-toolbar">
        <div>
          <p class="lake-lead">
            Manage transactional <strong>Apache Iceberg v2</strong> tables with atomic compare-and-swap commits, Parquet footer/column
            <code>Range GET</code> pushdown, and zero-jitter snapshot expiration.
          </p>
          <div class="lake-badges">
            <ShellBadge tone="positive" :label="`Iceberg REST: ${icebergRestUri}`" />
            <ShellBadge tone="info" label="AWS s3tables API: /tables" />
            <ShellBadge tone="positive" label="Format v2 · Parquet PAR1" />
          </div>
        </div>
        <div class="lake-actions">
          <button class="shell-button" type="button" @click="engineDrawerOpen = !engineDrawerOpen">
            {{ engineDrawerOpen ? 'Hide Connect Engine Drawer' : '⚡ Connect SQL / Python Engine' }}
          </button>
          <button class="shell-button shell-button--secondary" type="button" :disabled="busy" @click="loadTableBuckets">
            Refresh Catalog
          </button>
        </div>
      </div>

      <!-- Connect Engine Drawer -->
      <div v-if="engineDrawerOpen" class="engine-drawer">
        <div class="engine-tabs" role="tablist" aria-label="Analytical query engines">
          <button
            v-for="eng in (['duckdb', 'pyiceberg', 'polars', 'spark', 'trino'] as EngineTab[])"
            :key="eng"
            type="button"
            class="engine-tab"
            :class="{ 'engine-tab--active': activeEngine === eng }"
            @click="activeEngine = eng"
          >
            {{ eng === 'duckdb' ? 'DuckDB' : eng === 'pyiceberg' ? 'PyIceberg' : eng === 'polars' ? 'Polars' : eng === 'spark' ? 'Apache Spark' : 'Trino' }}
          </button>
          <button class="shell-button shell-button--secondary engine-copy" type="button" @click="copyEngineSnippet">
            {{ copiedEngine ? '✓ Copied' : 'Copy snippet' }}
          </button>
        </div>
        <pre class="engine-code">{{ engineSnippet }}</pre>
      </div>
    </ShellCard>

    <!-- 2-Column Catalog Browser: Table Buckets & Namespaces -->
    <div class="lake-two-col">
      <ShellCard title="1. Table Buckets (Warehouses)" eyebrow="Isolated Lakehouse roots">
        <form class="inline-create" @submit.prevent="handleCreateBucket">
          <input
            v-model="newBucketName"
            placeholder="e.g. analytics-lake"
            pattern="[a-z0-9][a-z0-9-]{1,61}[a-z0-9]"
            aria-label="New Table Bucket name"
            required
          />
          <button class="shell-button" type="submit" :disabled="busy">+ Create Table Bucket</button>
        </form>

        <p v-if="!tableBuckets.length" class="muted-empty">
          No Table Buckets yet. Create one above or enable S3 Metadata Tables on any general-purpose bucket.
        </p>
        <ul v-else class="selector-list">
          <li v-for="tb in tableBuckets" :key="tb.name">
            <button
              type="button"
              class="selector-btn"
              :class="{ 'is-selected': selectedBucketName === tb.name }"
              @click="selectedBucketName = tb.name"
            >
              <div>
                <strong>🏛 {{ tb.name }}</strong>
                <small class="block-code">Warehouse: s3://{{ tb.warehouseS3Bucket }}</small>
              </div>
              <ShellBadge
                :tone="tb.maintenancePolicy.snapshotExpirationEnabled ? 'positive' : 'neutral'"
                :label="`Keep ≥${tb.maintenancePolicy.minSnapshotsToKeep} snaps`"
              />
            </button>
          </li>
        </ul>

        <!-- Maintenance Policy Controls -->
        <form v-if="selectedBucket" class="maint-box" @submit.prevent="handleSaveMaintenance">
          <strong>Calendar Hygiene Policy ({{ selectedBucket.name }})</strong>
          <div class="maint-grid">
            <label class="checkbox-row">
              <input v-model="maintForm.snapshotExpirationEnabled" type="checkbox" />
              <span>Expire old snapshots</span>
            </label>
            <label>
              <span>Max age (hours)</span>
              <input v-model.number="maintForm.maxSnapshotAgeHours" type="number" min="1" />
            </label>
            <label>
              <span>Min snapshots kept</span>
              <input v-model.number="maintForm.minSnapshotsToKeep" type="number" min="1" />
            </label>
            <label class="checkbox-row">
              <input v-model="maintForm.orphanFileCleanupEnabled" type="checkbox" />
              <span>Clean orphan files</span>
            </label>
            <label>
              <span>Orphan fence (hours)</span>
              <input v-model.number="maintForm.orphanMinAgeHours" type="number" min="1" />
            </label>
          </div>
          <button class="shell-button shell-button--secondary" type="submit" :disabled="busy">
            Save Maintenance Policy
          </button>
        </form>
      </ShellCard>

      <ShellCard title="2. Namespaces &amp; Tables" eyebrow="Logical databases">
        <form class="inline-create" @submit.prevent="handleCreateNamespace">
          <input
            v-model="newNamespaceName"
            placeholder="Namespace (e.g. sales or raw.telemetry)"
            aria-label="New Namespace"
            :disabled="!selectedBucketName"
            required
          />
          <button class="shell-button" type="submit" :disabled="busy || !selectedBucketName">+ Namespace</button>
        </form>

        <div v-if="namespaces.length" class="ns-pills">
          <button
            v-for="ns in namespaces"
            :key="ns.canonicalName"
            type="button"
            class="ns-pill"
            :class="{ 'ns-pill--active': selectedNamespace === ns.canonicalName }"
            @click="selectedNamespace = ns.canonicalName"
          >
            📂 {{ ns.canonicalName }}
          </button>
        </div>
        <p v-else class="muted-empty">Select a Table Bucket and create a Namespace to organize Iceberg tables.</p>

        <div v-if="selectedNamespace" class="tables-section">
          <span class="sub-eyebrow">Iceberg v2 Tables in {{ selectedNamespace }}</span>
          <p v-if="!tables.length" class="muted-empty">No tables in this namespace yet.</p>
          <ul v-else class="selector-list">
            <li v-for="t in tables" :key="t.name">
              <button
                type="button"
                class="selector-btn"
                :class="{ 'is-selected': selectedTable?.name === t.name }"
                @click="selectedTable = t; loadPreview(t, undefined)"
              >
                <div>
                  <strong>📊 {{ t.name }}</strong>
                  <small class="block-code">{{ t.metadata?.schemas?.[0]?.fields?.length || 0 }} cols · {{ t.metadata?.snapshots?.length || 0 }} snapshots</small>
                </div>
                <ShellBadge tone="info" :label="t.currentSnapshotId ? `Snap #${String(t.currentSnapshotId).slice(-6)}` : 'Empty'" />
              </button>
            </li>
          </ul>
        </div>
      </ShellCard>
    </div>

    <!-- Selected Iceberg Table Inspector: Columns, Partitions, Snapshot Timeline & Time-Travel -->
    <ShellCard
      v-if="selectedTable"
      :title="`Table Inspector: ${selectedTable.namespace.join('.')}.${selectedTable.name}`"
      eyebrow="Apache Iceberg Spec v2 · Schema, Partitions &amp; Snapshot Time-Travel"
    >
      <div class="meta-kv-row">
        <div><span>Table UUID</span><code>{{ selectedTable.metadata['table-uuid'] }}</code></div>
        <div><span>Version Token (CAS)</span><code>{{ selectedTable.versionToken }}</code></div>
        <div><span>Metadata Location</span><code>{{ selectedTable.metadataLocation }}</code></div>
      </div>

      <div class="lake-two-col" style="margin-top: 1rem;">
        <div>
          <h4>Schema Columns (schema-id {{ selectedTable.metadata['current-schema-id'] }})</h4>
          <table class="mini-table">
            <thead>
              <tr><th>ID</th><th>Column</th><th>Type</th><th>Req</th></tr>
            </thead>
            <tbody>
              <tr v-for="col in currentSchemaFields" :key="col.id">
                <td>{{ col.id }}</td>
                <td><strong>{{ col.name }}</strong></td>
                <td><code>{{ col.type }}</code></td>
                <td>{{ col.required ? 'Yes' : 'No' }}</td>
              </tr>
            </tbody>
          </table>

          <h4 style="margin-top: 1rem;">Partition Transforms</h4>
          <p v-if="!currentPartitionFields.length" class="muted-empty">Unpartitioned table (spec-id 0).</p>
          <div v-else class="ns-pills">
            <ShellBadge
              v-for="pf in currentPartitionFields"
              :key="pf['field-id']"
              tone="info"
              :label="`${pf.name}: ${pf.transform} (col #${pf['source-id']})`"
            />
          </div>
        </div>

        <div>
          <h4>Snapshot Timeline &amp; Time-Travel</h4>
          <p v-if="!orderedSnapshots.length" class="muted-empty">
            No data snapshots committed yet. Connect DuckDB, PyIceberg, Spark, or Trino above to INSERT rows.
          </p>
          <ul v-else class="snapshot-timeline">
            <li v-for="snap in orderedSnapshots" :key="snap['snapshot-id']" class="snapshot-card">
              <div class="lake-toolbar">
                <div>
                  <strong>Snapshot #{{ snap['snapshot-id'] }}</strong>
                  <ShellBadge
                    v-if="snap['snapshot-id'] === selectedTable.currentSnapshotId"
                    tone="positive"
                    label="HEAD (main)"
                  />
                  <small class="block-code">
                    Seq {{ snap['sequence-number'] }} · {{ snap.summary?.operation || 'append' }} ·
                    {{ snap.summary?.['added-records'] || '0' }} records · {{ formatTs(snap['timestamp-ms']) }}
                  </small>
                </div>
                <button
                  type="button"
                  class="shell-button shell-button--secondary"
                  @click="loadPreview(selectedTable, snap['snapshot-id'])"
                >
                  {{ previewSnapshotId === snap['snapshot-id'] ? 'Viewing Snapshot' : 'Time-Travel →' }}
                </button>
              </div>
            </li>
          </ul>
        </div>
      </div>

      <!-- Column-Projected Range GET Data Preview -->
      <div v-if="previewData && previewData.rows.length" class="preview-panel">
        <div class="lake-toolbar">
          <strong>
            Parquet Columnar Preview — Snapshot #{{ previewData.resolvedSnapshotId }}
          </strong>
          <ShellBadge
            tone="positive"
            :label="`${previewData.dataFilesScanned} Parquet file(s) · ${previewData.rangeBytesRead} bytes via Range GET`"
          />
        </div>
        <div class="table-scroll">
          <table class="mini-table">
            <thead>
              <tr>
                <th v-for="c in previewData.columns" :key="c">{{ c }}</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="(r, ri) in previewData.rows" :key="ri">
                <td v-for="c in previewData.columns" :key="c"><code>{{ r[c] }}</code></td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </ShellCard>

    <!-- Create New Iceberg Table Visual Builder -->
    <ShellCard
      v-if="selectedBucketName && selectedNamespace"
      :title="`Create Iceberg v2 Table in ${selectedBucketName} / ${selectedNamespace}`"
      eyebrow="Visual Schema &amp; Partition Designer"
    >
      <form class="create-table-form" @submit.prevent="handleCreateTable">
        <div class="inline-create">
          <input v-model="newTableName" placeholder="Table name (e.g. orders or sensor_events)" required />
          <button class="shell-button shell-button--secondary" type="button" @click="addColumnField">+ Add Column</button>
          <button class="shell-button" type="submit" :disabled="busy">Create Iceberg Table</button>
        </div>
        <div class="schema-rows">
          <div v-for="(field, idx) in newTableFields" :key="idx" class="schema-row">
            <input v-model="field.name" placeholder="Column name" required />
            <select v-model="field.type" aria-label="Column type">
              <option value="long">long (INT64)</option>
              <option value="string">string (UTF8)</option>
              <option value="boolean">boolean</option>
              <option value="double">double</option>
              <option value="timestamp">timestamp</option>
            </select>
            <select v-model="field.partitionTransform" aria-label="Partition transform">
              <option value="">No partition</option>
              <option value="identity">Partition: identity</option>
              <option value="day">Partition: day</option>
              <option value="hour">Partition: hour</option>
              <option value="bucket[16]">Partition: bucket[16]</option>
              <option value="truncate[8]">Partition: truncate[8]</option>
            </select>
            <label class="checkbox-row">
              <input v-model="field.required" type="checkbox" />
              <span>Required</span>
            </label>
            <button
              v-if="newTableFields.length > 1"
              type="button"
              class="shell-button shell-button--secondary"
              @click="removeColumnField(idx)"
            >
              ✕
            </button>
          </div>
        </div>
      </form>
    </ShellCard>
  </div>
</template>

<style scoped>
.lakehouse-grid {
  display: grid;
  gap: var(--shell-space-4);
}
.lake-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
}
.lake-lead {
  margin: 0 0 0.5rem;
  font-size: var(--shell-text-sm);
  color: var(--shell-text-muted);
}
.lake-badges, .lake-actions, .ns-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
  align-items: center;
}
.engine-drawer {
  margin-top: 1rem;
  padding: 0.9rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
}
.engine-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 0.4rem;
  margin-bottom: 0.65rem;
  align-items: center;
}
.engine-tab {
  padding: 0.35rem 0.75rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface-raised);
  color: var(--shell-text-muted);
  font-weight: 700;
  font-size: 0.8rem;
  cursor: pointer;
}
.engine-tab--active {
  background: var(--shell-brand);
  border-color: var(--shell-brand);
  color: #fff;
}
.engine-copy {
  margin-left: auto;
}
.engine-code {
  margin: 0;
  padding: 0.8rem;
  overflow-x: auto;
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  font-size: 0.78rem;
  line-height: 1.45;
}
.lake-two-col {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(20rem, 1fr));
  gap: var(--shell-space-4);
}
.inline-create {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem;
  margin-bottom: 0.8rem;
}
.inline-create input {
  flex: 1 1 12rem;
  min-height: 2.3rem;
  padding: 0.35rem 0.65rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  color: var(--shell-text);
}
.selector-list, .snapshot-timeline {
  list-style: none;
  margin: 0;
  padding: 0;
  display: grid;
  gap: 0.45rem;
}
.selector-btn {
  width: 100%;
  text-align: left;
  padding: 0.65rem 0.8rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  color: var(--shell-text);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  cursor: pointer;
}
.selector-btn.is-selected {
  border-color: var(--shell-brand);
  background: color-mix(in srgb, var(--shell-brand) 12%, var(--shell-surface));
}
.block-code {
  display: block;
  font-family: monospace;
  font-size: 0.74rem;
  color: var(--shell-text-muted);
  margin-top: 0.15rem;
}
.maint-box {
  margin-top: 1rem;
  padding-top: 0.85rem;
  border-top: 1px solid var(--shell-border);
  display: grid;
  gap: 0.65rem;
  font-size: 0.82rem;
}
.maint-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(9rem, 1fr));
  gap: 0.5rem;
  align-items: end;
}
.maint-grid input[type='number'] {
  width: 100%;
  padding: 0.3rem 0.5rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  color: var(--shell-text);
}
.checkbox-row {
  display: inline-flex;
  align-items: center;
  gap: 0.4rem;
}
.ns-pill {
  padding: 0.35rem 0.7rem;
  border: 1px solid var(--shell-border);
  border-radius: 999px;
  background: var(--shell-surface);
  color: var(--shell-text);
  font-weight: 700;
  font-size: 0.78rem;
  cursor: pointer;
}
.ns-pill--active {
  border-color: var(--shell-brand);
  background: var(--shell-brand);
  color: #fff;
}
.tables-section {
  margin-top: 0.9rem;
}
.sub-eyebrow {
  display: block;
  font-size: 0.72rem;
  font-weight: 800;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: var(--shell-text-muted);
  margin-bottom: 0.45rem;
}
.meta-kv-row {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(15rem, 1fr));
  gap: 0.65rem;
  padding: 0.7rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  font-size: 0.8rem;
}
.meta-kv-row span {
  display: block;
  font-size: 0.7rem;
  font-weight: 700;
  text-transform: uppercase;
  color: var(--shell-text-muted);
}
.meta-kv-row code {
  word-break: break-all;
}
.mini-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 0.8rem;
}
.mini-table th, .mini-table td {
  padding: 0.4rem 0.55rem;
  border-bottom: 1px solid var(--shell-border);
  text-align: left;
}
.snapshot-card {
  padding: 0.6rem 0.75rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
}
.preview-panel {
  margin-top: 1rem;
  padding-top: 0.9rem;
  border-top: 1px solid var(--shell-border);
  display: grid;
  gap: 0.6rem;
}
.table-scroll {
  overflow-x: auto;
}
.schema-rows {
  display: grid;
  gap: 0.45rem;
}
.schema-row {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
  align-items: center;
}
.schema-row input[type='text'], .schema-row input:not([type]), .schema-row select {
  padding: 0.35rem 0.55rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  color: var(--shell-text);
}
.muted-empty {
  margin: 0.4rem 0;
  font-size: 0.82rem;
  color: var(--shell-text-muted);
}
</style>
