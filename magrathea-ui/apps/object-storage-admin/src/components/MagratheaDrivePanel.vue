<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { ShellBadge, ShellBanner, ShellCard } from '@magrathea/product-shell'

const props = defineProps<{
  endpoint: string
  buckets: ReadonlyArray<{ name: string }>
  accessKey?: string
  secretKey?: string
}>()

interface SyncDeltaItem {
  cursor: number
  bucket: string
  key: string
  changeType: string
  sizeBytes: number
  etag: string
  occurredAt: string
}

interface SyncVersionItem {
  versionId: string
  latest: boolean
  deleteMarker: boolean
  sizeBytes: number
  etag: string
  lastModified: string
}

const busy = ref(false)
const banner = ref<{ tone: 'positive' | 'warning' | 'danger' | 'info'; title: string; detail: string }>()

const selectedBucket = ref('')
const selectivePrefix = ref('')
const syncToken = ref('')
const protocolActive = ref(false)
const latestCursor = ref(0)
const streamConnected = ref(false)
const deltaEvents = ref<SyncDeltaItem[]>([])

// Upload / Conflict-Safe Push form
const pushKey = ref('Documents/roadmap-notes.md')
const pushContent = ref('# Magrathea Drive\nReal-time < 1s delta-cursor sync across S3, SMB, WebDAV, Time Machine & Drive.\n')
const pushIfMatch = ref('')

// Files On-Demand Range Hydration form
const hydrateKey = ref('Documents/roadmap-notes.md')
const rangeStart = ref(0)
const rangeEnd = ref(63)
const hydratedStatus = ref('')
const hydratedRangeHeader = ref('')
const hydratedPreview = ref('')

// Zero-Copy Move form
const moveSourceKey = ref('Documents/roadmap-notes.md')
const moveTargetKey = ref('Archive/roadmap-notes.md')

// Version Rewind inspector
const rewindKey = ref('Documents/roadmap-notes.md')
const versions = ref<SyncVersionItem[]>([])

let streamAbort: AbortController | undefined

const cleanEndpoint = computed(() => (props.endpoint || 'http://127.0.0.1:8080').replace(/\/+$/, ''))

const cliCommandsSnippet = computed(() => {
  const b = selectedBucket.value || 'team-files'
  const ep = cleanEndpoint.value
  const pref = selectivePrefix.value ? ` --prefix ${selectivePrefix.value}` : ''
  return `# 1. Pull selective folder as 0-byte Files On-Demand placeholders (.magrathea-stub.json)
magrathea --endpoint ${ep} sync pull ${b} ~/Magrathea/${b}${pref} --on-demand

# 2. Hydrate a placeholder (or partial byte window) on demand via HTTP 206 Range GET
magrathea --endpoint ${ep} sync hydrate ${b} "${hydrateKey.value || 'Documents/report.parquet'}" ~/Magrathea/${b}/report.slice --range ${rangeStart.value}-${rangeEnd.value}

# 3. Push local folder edits with If-Match conflict protection (.conflict-local safety)
magrathea --endpoint ${ep} sync push ~/Magrathea/${b} ${b}

# 4. Zero-copy server-side folder rename & 1-click Version Rewind
magrathea --endpoint ${ep} sync move ${b} "${moveSourceKey.value}" "${moveTargetKey.value}"
magrathea --endpoint ${ep} sync rewind ${b} "${rewindKey.value}" <versionId>`
})

function buildAuthHeaders(): Record<string, string> {
  const headers: Record<string, string> = {}
  if (syncToken.value) {
    headers['Authorization'] = `Bearer ${syncToken.value}`
  } else if (props.accessKey && props.secretKey) {
    headers['Authorization'] = `Basic ${btoa(`${props.accessKey}:${props.secretKey}`)}`
  }
  return headers
}

async function ensureSyncStatusAndToken(): Promise<void> {
  try {
    const statusRes = await fetch(`${cleanEndpoint.value}/sync/v1/status`)
    if (statusRes.ok) {
      const data = await statusRes.json()
      protocolActive.value = String(data.status || '').toUpperCase() === 'ACTIVE'
      if (typeof data.latestCursor === 'number') {
        latestCursor.value = data.latestCursor
      }
    }
    if (!syncToken.value && props.accessKey && props.secretKey) {
      const tokRes = await fetch(`${cleanEndpoint.value}/sync/v1/auth/token`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username: props.accessKey, secret: props.secretKey }),
      })
      if (tokRes.ok) {
        const tokData = await tokRes.json()
        if (tokData.token) syncToken.value = tokData.token
      }
    }
  } catch {
    protocolActive.value = false
  }
}

async function refreshDeltaChanges(): Promise<void> {
  if (!selectedBucket.value) return
  try {
    const params = new URLSearchParams({ since: '0', limit: '50' })
    if (selectivePrefix.value.trim()) params.set('prefix', selectivePrefix.value.trim())
    const res = await fetch(
      `${cleanEndpoint.value}/sync/v1/${encodeURIComponent(selectedBucket.value)}/changes?${params.toString()}`,
      { headers: buildAuthHeaders() },
    )
    if (!res.ok) return
    const payload = await res.json()
    if (typeof payload.latestCursor === 'number') {
      latestCursor.value = payload.latestCursor
    }
    if (Array.isArray(payload.events)) {
      deltaEvents.value = [...payload.events].reverse()
    }
  } catch (err) {
    banner.value = {
      tone: 'warning',
      title: 'Unable to query /sync/v1 delta feed',
      detail: err instanceof Error ? err.message : String(err),
    }
  }
}

async function toggleLiveStream(): Promise<void> {
  if (streamConnected.value) {
    streamAbort?.abort()
    streamAbort = undefined
    streamConnected.value = false
    return
  }
  if (!selectedBucket.value) return
  const ctrl = new AbortController()
  streamAbort = ctrl
  streamConnected.value = true
  try {
    const params = new URLSearchParams({ since: String(latestCursor.value) })
    if (selectivePrefix.value.trim()) params.set('prefix', selectivePrefix.value.trim())
    const res = await fetch(
      `${cleanEndpoint.value}/sync/v1/${encodeURIComponent(selectedBucket.value)}/stream?${params.toString()}`,
      { headers: buildAuthHeaders(), signal: ctrl.signal },
    )
    if (!res.ok || !res.body) {
      streamConnected.value = false
      return
    }
    const reader = res.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    while (streamConnected.value) {
      const { value, done } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      const frames = buffer.split('\n\n')
      buffer = frames.pop() || ''
      for (const frame of frames) {
        const dataLine = frame.split('\n').find((l) => l.startsWith('data:'))
        if (!dataLine) continue
        try {
          const parsed = JSON.parse(dataLine.slice(5).trim()) as SyncDeltaItem
          if (parsed && typeof parsed.cursor === 'number') {
            latestCursor.value = Math.max(latestCursor.value, parsed.cursor)
            deltaEvents.value = [parsed, ...deltaEvents.value.filter((e) => e.cursor !== parsed.cursor)].slice(0, 50)
          }
        } catch {
          // heartbeat frame
        }
      }
    }
  } catch {
    // aborted or disconnected
  } finally {
    streamConnected.value = false
  }
}

async function submitConflictSafePush(): Promise<void> {
  if (!selectedBucket.value || !pushKey.value.trim()) return
  busy.value = true
  banner.value = undefined
  try {
    const headers: Record<string, string> = {
      ...buildAuthHeaders(),
      'Content-Type': 'text/plain; charset=utf-8',
    }
    if (pushIfMatch.value.trim()) {
      headers['If-Match'] = pushIfMatch.value.trim()
    }
    const encodedKey = pushKey.value
      .split('/')
      .map((s) => encodeURIComponent(s))
      .join('/')
    const res = await fetch(
      `${cleanEndpoint.value}/sync/v1/${encodeURIComponent(selectedBucket.value)}/files/${encodedKey}`,
      { method: 'PUT', headers, body: pushContent.value },
    )
    const body = await res.json().catch(() => ({}))
    if (res.status === 412) {
      banner.value = {
        tone: 'warning',
        title: 'Conflict Detected (HTTP 412 Precondition Failed)',
        detail: 'Remote ETag changed since last sync. Desktop/CLI engine preserves local edits as .conflict-local without data loss.',
      }
      return
    }
    if (!res.ok) {
      throw new Error(body.message || `HTTP ${res.status}`)
    }
    hydrateKey.value = pushKey.value
    rewindKey.value = pushKey.value
    moveSourceKey.value = pushKey.value
    banner.value = {
      tone: 'positive',
      title: `Synced ${pushKey.value}`,
      detail: `Cursor #${body.cursor ?? latestCursor.value} · ETag ${body.etag ?? ''} · Version ${body.versionId || 'unversioned'}`,
    }
    await refreshDeltaChanges()
  } catch (err) {
    banner.value = {
      tone: 'danger',
      title: 'Drive push failed',
      detail: err instanceof Error ? err.message : String(err),
    }
  } finally {
    busy.value = false
  }
}

async function runOnDemandHydration(): Promise<void> {
  if (!selectedBucket.value || !hydrateKey.value.trim()) return
  busy.value = true
  banner.value = undefined
  try {
    const encodedKey = hydrateKey.value
      .split('/')
      .map((s) => encodeURIComponent(s))
      .join('/')
    const res = await fetch(
      `${cleanEndpoint.value}/sync/v1/${encodeURIComponent(selectedBucket.value)}/files/${encodedKey}`,
      {
        headers: {
          ...buildAuthHeaders(),
          Range: `bytes=${Math.max(0, rangeStart.value)}-${Math.max(rangeStart.value, rangeEnd.value)}`,
        },
      },
    )
    hydratedStatus.value = `${res.status} ${res.statusText}`
    hydratedRangeHeader.value = res.headers.get('Content-Range') || ''
    hydratedPreview.value = await res.text()
  } catch (err) {
    banner.value = {
      tone: 'danger',
      title: 'Files On-Demand hydration failed',
      detail: err instanceof Error ? err.message : String(err),
    }
  } finally {
    busy.value = false
  }
}

async function submitZeroCopyMove(): Promise<void> {
  if (!selectedBucket.value || !moveSourceKey.value.trim() || !moveTargetKey.value.trim()) return
  busy.value = true
  banner.value = undefined
  try {
    const res = await fetch(
      `${cleanEndpoint.value}/sync/v1/${encodeURIComponent(selectedBucket.value)}/move`,
      {
        method: 'POST',
        headers: { ...buildAuthHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify({ sourceKey: moveSourceKey.value.trim(), targetKey: moveTargetKey.value.trim() }),
      },
    )
    const payload = await res.json().catch(() => ({}))
    if (!res.ok) {
      throw new Error(payload.message || `HTTP ${res.status}`)
    }
    hydrateKey.value = moveTargetKey.value.trim()
    rewindKey.value = moveTargetKey.value.trim()
    banner.value = {
      tone: 'positive',
      title: 'Zero-Copy Move Completed',
      detail: `Moved ${payload.movedCount ?? 1} item(s) (${moveSourceKey.value} → ${moveTargetKey.value}) without rewriting payload blocks.`,
    }
    await refreshDeltaChanges()
  } catch (err) {
    banner.value = {
      tone: 'danger',
      title: 'Zero-copy move failed',
      detail: err instanceof Error ? err.message : String(err),
    }
  } finally {
    busy.value = false
  }
}

async function loadVersionTimeline(): Promise<void> {
  if (!selectedBucket.value || !rewindKey.value.trim()) return
  busy.value = true
  try {
    const encodedKey = rewindKey.value
      .split('/')
      .map((s) => encodeURIComponent(s))
      .join('/')
    const res = await fetch(
      `${cleanEndpoint.value}/sync/v1/${encodeURIComponent(selectedBucket.value)}/versions/${encodedKey}`,
      { headers: buildAuthHeaders() },
    )
    if (!res.ok) return
    const data = await res.json()
    versions.value = Array.isArray(data.versions) ? data.versions : []
  } finally {
    busy.value = false
  }
}

async function rewindToVersion(versionId: string): Promise<void> {
  if (!selectedBucket.value || !rewindKey.value.trim() || !versionId) return
  busy.value = true
  banner.value = undefined
  try {
    const encodedKey = rewindKey.value
      .split('/')
      .map((s) => encodeURIComponent(s))
      .join('/')
    const res = await fetch(
      `${cleanEndpoint.value}/sync/v1/${encodeURIComponent(selectedBucket.value)}/rewind/${encodedKey}?versionId=${encodeURIComponent(versionId)}`,
      { method: 'POST', headers: buildAuthHeaders() },
    )
    const data = await res.json().catch(() => ({}))
    if (!res.ok) {
      throw new Error(data.message || `HTTP ${res.status}`)
    }
    banner.value = {
      tone: 'positive',
      title: `Rewound ${rewindKey.value}`,
      detail: `Restored version ${versionId} as new head version ${data.newVersionId || ''} (cursor #${data.cursor ?? ''}).`,
    }
    await loadVersionTimeline()
    await refreshDeltaChanges()
  } catch (err) {
    banner.value = {
      tone: 'danger',
      title: 'Version rewind failed',
      detail: err instanceof Error ? err.message : String(err),
    }
  } finally {
    busy.value = false
  }
}

watch(
  () => props.buckets,
  (list) => {
    if (!selectedBucket.value && list.length > 0) {
      selectedBucket.value = list[0].name
    }
  },
  { immediate: true },
)

watch(selectedBucket, () => {
  if (streamConnected.value) {
    streamAbort?.abort()
    streamConnected.value = false
  }
  void refreshDeltaChanges()
})

onMounted(async () => {
  await ensureSyncStatusAndToken()
  await refreshDeltaChanges()
})

onBeforeUnmount(() => {
  streamAbort?.abort()
})
</script>

<template>
  <div class="drive-panel">
    <ShellBanner v-if="banner" :tone="banner.tone" :title="banner.title">
      {{ banner.detail }}
    </ShellBanner>

    <ShellCard title="Magrathea Drive — Real-Time Sync &amp; Files On-Demand" eyebrow="5th Active Protocol (/sync/v1)">
      <div class="drive-toolbar">
        <div class="drive-selectors">
          <label>
            <span>Target Bucket</span>
            <select v-model="selectedBucket" aria-label="Target sync bucket">
              <option v-if="!buckets.length" value="">No buckets available</option>
              <option v-for="b in buckets" :key="b.name" :value="b.name">{{ b.name }}</option>
            </select>
          </label>
          <label>
            <span>Selective Folder Prefix (optional)</span>
            <input v-model="selectivePrefix" placeholder="e.g. Documents/ or Projects/" />
          </label>
        </div>

        <div class="drive-badges">
          <ShellBadge :tone="protocolActive ? 'positive' : 'neutral'" :label="protocolActive ? 'Protocol: ACTIVE' : 'Protocol: Standby'" />
          <ShellBadge tone="info" :label="`Cursor #${latestCursor}`" />
          <button type="button" class="shell-button" :disabled="!selectedBucket" @click="toggleLiveStream">
            {{ streamConnected ? 'Stop Live Push Stream' : 'Connect Live Push Stream (< 1s)' }}
          </button>
          <button type="button" class="shell-button shell-button--secondary" :disabled="!selectedBucket" @click="refreshDeltaChanges">
            Refresh Delta Feed
          </button>
        </div>
      </div>

      <p class="drive-note">
        Changes written through <strong>S3</strong>, <strong>SMB3</strong>, <strong>WebDAV</strong>, <strong>Apple Time Machine</strong>, or <strong>Magrathea Drive</strong>
        converge on the untouched reactive application core and emit monotonic delta-cursor events in under 1 second.
      </p>

      <div v-if="deltaEvents.length" class="delta-table-wrap">
        <table class="drive-table">
          <thead>
            <tr>
              <th scope="col">Cursor</th>
              <th scope="col">Event</th>
              <th scope="col">Path</th>
              <th scope="col">Size</th>
              <th scope="col">ETag</th>
              <th scope="col">Timestamp</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="ev in deltaEvents" :key="ev.cursor">
              <td><code>#{{ ev.cursor }}</code></td>
              <td>
                <ShellBadge
                  :tone="ev.changeType === 'DELETE' ? 'warning' : ev.changeType === 'REWIND' ? 'info' : 'positive'"
                  :label="ev.changeType"
                />
              </td>
              <td><code>{{ ev.key }}</code></td>
              <td>{{ ev.sizeBytes }} B</td>
              <td><code>{{ ev.etag || '—' }}</code></td>
              <td class="muted">{{ ev.occurredAt }}</td>
            </tr>
          </tbody>
        </table>
      </div>
      <p v-else class="muted">No delta events recorded for this bucket/prefix yet. Upload or modify a file via any protocol to observe real-time push notifications.</p>
    </ShellCard>

    <div class="drive-grid-2">
      <!-- Conflict-Safe Sync Write -->
      <ShellCard title="Conflict-Safe File Push (If-Match)" eyebrow="Optimistic concurrency">
        <form class="drive-form" @submit.prevent="submitConflictSafePush">
          <label>
            <span>File Path in Bucket</span>
            <input v-model="pushKey" required placeholder="Documents/notes.md" />
          </label>
          <label>
            <span>Expected Remote ETag (<code>If-Match</code>, optional)</span>
            <input v-model="pushIfMatch" placeholder="Leave blank or paste previous ETag to guard against conflicts" />
          </label>
          <label>
            <span>Content</span>
            <textarea v-model="pushContent" rows="4"></textarea>
          </label>
          <div>
            <button type="submit" class="shell-button" :disabled="busy || !selectedBucket">
              Push via /sync/v1
            </button>
          </div>
        </form>
      </ShellCard>

      <!-- Files On-Demand Partial Hydration -->
      <ShellCard title="Files On-Demand Hydration (HTTP 206 Range)" eyebrow="Stripe-targeted byte-window fetch">
        <form class="drive-form" @submit.prevent="runOnDemandHydration">
          <label>
            <span>Placeholder File Key</span>
            <input v-model="hydrateKey" required placeholder="Documents/notes.md" />
          </label>
          <div class="range-inputs">
            <label>
              <span>Start Byte</span>
              <input v-model.number="rangeStart" type="number" min="0" />
            </label>
            <label>
              <span>End Byte (inclusive)</span>
              <input v-model.number="rangeEnd" type="number" min="0" />
            </label>
          </div>
          <div>
            <button type="submit" class="shell-button" :disabled="busy || !selectedBucket">
              Hydrate Byte Window
            </button>
          </div>
        </form>
        <div v-if="hydratedStatus" class="hydration-result">
          <div class="hydration-meta">
            <ShellBadge tone="positive" :label="hydratedStatus" />
            <code v-if="hydratedRangeHeader">{{ hydratedRangeHeader }}</code>
          </div>
          <pre class="code-box">{{ hydratedPreview }}</pre>
        </div>
      </ShellCard>

      <!-- Zero-Copy Move -->
      <ShellCard title="Zero-Copy File &amp; Folder Move" eyebrow="O(1) server-side metadata pointer rename">
        <form class="drive-form" @submit.prevent="submitZeroCopyMove">
          <label>
            <span>Source Key or Folder Prefix (end with <code>/</code> for folder)</span>
            <input v-model="moveSourceKey" required placeholder="Documents/draft.md or Drafts/" />
          </label>
          <label>
            <span>Destination Key or Folder Prefix</span>
            <input v-model="moveTargetKey" required placeholder="Archive/draft.md or Published/" />
          </label>
          <div>
            <button type="submit" class="shell-button" :disabled="busy || !selectedBucket">
              Execute Zero-Copy Move
            </button>
          </div>
        </form>
      </ShellCard>

      <!-- Version Rewind -->
      <ShellCard title="1-Click Version Rewind" eyebrow="Ransomware &amp; overwrite recovery">
        <div class="drive-form">
          <div class="rewind-row">
            <input v-model="rewindKey" placeholder="Documents/notes.md" aria-label="Versioned file key" />
            <button type="button" class="shell-button shell-button--secondary" :disabled="busy || !selectedBucket" @click="loadVersionTimeline">
              Inspect Versions
            </button>
          </div>
          <div v-if="versions.length" class="version-list">
            <div v-for="v in versions" :key="v.versionId" class="version-item">
              <div>
                <code>{{ v.versionId }}</code>
                <ShellBadge v-if="v.latest" tone="positive" label="Latest" />
                <ShellBadge v-if="v.deleteMarker" tone="warning" label="Delete Marker" />
                <span class="muted"> · {{ v.sizeBytes }} B · {{ v.lastModified }}</span>
              </div>
              <button
                v-if="!v.deleteMarker"
                type="button"
                class="shell-button shell-button--secondary"
                :disabled="busy"
                @click="rewindToVersion(v.versionId)"
              >
                Rewind here
              </button>
            </div>
          </div>
          <p v-else class="muted">Enable versioning on the bucket and click <strong>Inspect Versions</strong> to restore any historical state.</p>
        </div>
      </ShellCard>
    </div>

    <ShellCard title="Desktop &amp; CLI Sync Engine (magrathea sync)" eyebrow="Single-binary native client commands">
      <pre class="code-box">{{ cliCommandsSnippet }}</pre>
    </ShellCard>
  </div>
</template>

<style scoped>
.drive-panel {
  display: grid;
  gap: var(--shell-space-4);
}
.drive-toolbar {
  display: flex;
  flex-wrap: wrap;
  gap: 1rem;
  justify-content: space-between;
  align-items: flex-end;
  margin-bottom: 0.75rem;
}
.drive-selectors {
  display: flex;
  flex-wrap: wrap;
  gap: 0.75rem;
  flex: 1 1 24rem;
}
.drive-selectors label,
.drive-form label {
  display: grid;
  gap: 0.3rem;
  font-size: 0.85rem;
}
.drive-selectors input,
.drive-selectors select,
.drive-form input,
.drive-form textarea,
.rewind-row input {
  padding: 0.45rem 0.65rem;
  border-radius: var(--shell-radius-sm);
  border: 1px solid var(--shell-border);
  background: var(--shell-surface);
  color: inherit;
  font: inherit;
}
.drive-badges {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem;
  align-items: center;
}
.drive-note {
  font-size: 0.88rem;
  opacity: 0.88;
  margin: 0 0 0.75rem;
}
.drive-grid-2 {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(20rem, 1fr));
  gap: var(--shell-space-4);
}
.drive-form {
  display: grid;
  gap: 0.75rem;
}
.range-inputs {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 0.65rem;
}
.delta-table-wrap {
  overflow-x: auto;
}
.drive-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 0.84rem;
}
.drive-table th,
.drive-table td {
  text-align: left;
  padding: 0.45rem 0.6rem;
  border-bottom: 1px solid var(--shell-border);
}
.hydration-result {
  margin-top: 0.75rem;
  display: grid;
  gap: 0.45rem;
}
.hydration-meta {
  display: flex;
  gap: 0.5rem;
  align-items: center;
  flex-wrap: wrap;
}
.code-box {
  margin: 0;
  padding: 0.75rem;
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  border: 1px solid var(--shell-border);
  overflow-x: auto;
  font-size: 0.8rem;
  line-height: 1.45;
}
.rewind-row {
  display: flex;
  gap: 0.5rem;
}
.rewind-row input {
  flex: 1;
}
.version-list {
  display: grid;
  gap: 0.5rem;
}
.version-item {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 0.5rem;
  padding: 0.45rem 0.6rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
}
.muted {
  font-size: 0.83rem;
  opacity: 0.78;
}
</style>
