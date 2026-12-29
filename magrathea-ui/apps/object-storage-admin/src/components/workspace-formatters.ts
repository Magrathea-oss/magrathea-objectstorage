export type ByteUnit = 'MiB' | 'GiB' | 'TiB'

const UNIT_MULTIPLIERS: Readonly<Record<ByteUnit, number>> = Object.freeze({
  MiB: 1024 * 1024,
  GiB: 1024 * 1024 * 1024,
  TiB: 1024 * 1024 * 1024 * 1024,
})

export function formatHumanBytes(bytes: number | undefined | null): string {
  if (bytes === undefined || bytes === null || !Number.isFinite(bytes) || bytes < 0) return '0 B'
  if (bytes === 0) return '0 B'
  if (bytes < 1024) return `${Math.round(bytes)} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`
  if (bytes < 1024 * 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`
  return `${(bytes / (1024 * 1024 * 1024 * 1024)).toFixed(2)} TiB`
}

export function unitValueToBytes(amount: number | string, unit: ByteUnit): number {
  const num = typeof amount === 'number' ? amount : Number(String(amount).trim())
  if (!Number.isFinite(num) || num <= 0) return 0
  return Math.round(num * UNIT_MULTIPLIERS[unit])
}

export function bytesToBestUnit(bytes: number): { readonly amount: number; readonly unit: ByteUnit } {
  if (!Number.isFinite(bytes) || bytes <= 0) return { amount: 50, unit: 'GiB' }
  if (bytes >= UNIT_MULTIPLIERS.TiB && bytes % (UNIT_MULTIPLIERS.TiB / 4) === 0) {
    return { amount: Math.round((bytes / UNIT_MULTIPLIERS.TiB) * 100) / 100, unit: 'TiB' }
  }
  if (bytes >= UNIT_MULTIPLIERS.GiB) {
    return { amount: Math.round((bytes / UNIT_MULTIPLIERS.GiB) * 100) / 100, unit: 'GiB' }
  }
  return { amount: Math.max(1, Math.round((bytes / UNIT_MULTIPLIERS.MiB) * 100) / 100), unit: 'MiB' }
}

export function formatHumanTimestamp(iso: string | undefined): string {
  if (!iso || !iso.trim()) return 'Just now'
  const parsed = new Date(iso)
  if (Number.isNaN(parsed.getTime())) return iso
  const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
  const day = String(parsed.getDate()).padStart(2, '0')
  const mon = months[parsed.getMonth()] || 'Jan'
  const yr = parsed.getFullYear()
  const hh = String(parsed.getHours()).padStart(2, '0')
  const mm = String(parsed.getMinutes()).padStart(2, '0')
  return `${day} ${mon} ${yr}, ${hh}:${mm}`
}

export function shortVersionId(versionId: string | undefined): string {
  if (!versionId || versionId === 'null') return 'unversioned'
  return versionId.length > 12 ? `${versionId.slice(0, 8)}…${versionId.slice(-4)}` : versionId
}

export interface FileKindDescriptor {
  readonly badge: string
  readonly icon: string
  readonly category: 'image' | 'table' | 'markdown' | 'code' | 'pdf' | 'media' | 'archive' | 'file'
}

export function describeFileKind(key: string, contentType?: string): FileKindDescriptor {
  const lower = key.toLowerCase()
  const mime = (contentType || '').toLowerCase()
  if (mime.startsWith('image/') || /\.(?:png|jpe?g|webp|gif|svg|ico)$/.test(lower)) {
    return { badge: 'Image', icon: '🖼', category: 'image' }
  }
  if (mime.includes('csv') || mime.includes('tab-separated') || /\.(?:csv|tsv)$/.test(lower)) {
    return { badge: 'CSV Table', icon: '📊', category: 'table' }
  }
  if (mime.includes('markdown') || /\.(?:md|markdown|adoc)$/.test(lower)) {
    return { badge: 'Markdown', icon: '📝', category: 'markdown' }
  }
  if (mime === 'application/pdf' || lower.endsWith('.pdf')) {
    return { badge: 'PDF', icon: '📕', category: 'pdf' }
  }
  if (mime.startsWith('video/') || mime.startsWith('audio/') || /\.(?:mp4|webm|mov|mp3|wav|ogg)$/.test(lower)) {
    return { badge: 'Media', icon: '🎬', category: 'media' }
  }
  if (/\.(?:zip|tar|gz|tgz|7z|rar|sparsebundle)$/.test(lower)) {
    return { badge: 'Archive', icon: '📦', category: 'archive' }
  }
  if (/\.(?:json|ya?ml|xml|ts|js|py|sh|sql|html|css|properties|toml)$/.test(lower)) {
    return { badge: 'Code / Config', icon: '🧩', category: 'code' }
  }
  if (mime.startsWith('text/') || /\.(?:txt|log)$/.test(lower)) {
    return { badge: 'Text', icon: '📄', category: 'code' }
  }
  return { badge: 'File', icon: '📄', category: 'file' }
}

export function parseDelimitedTable(text: string, delimiter = ','): {
  readonly headers: readonly string[]
  readonly rows: readonly (readonly string[])[]
} {
  const lines = text
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.length > 0)
    .slice(0, 60)
  if (!lines.length) return { headers: [], rows: [] }

  const splitRow = (line: string): string[] => {
    const cells: string[] = []
    let current = ''
    let quoted = false
    for (let i = 0; i < line.length; i += 1) {
      const ch = line[i]!
      if (ch === '"') {
        if (quoted && line[i + 1] === '"') {
          current += '"'
          i += 1
        } else {
          quoted = !quoted
        }
      } else if (ch === delimiter && !quoted) {
        cells.push(current.trim())
        current = ''
      } else {
        current += ch
      }
    }
    cells.push(current.trim())
    return cells
  }

  const parsed = lines.map(splitRow)
  return {
    headers: parsed[0] || [],
    rows: parsed.slice(1),
  }
}

export interface DroppedFileEntry {
  readonly relativePath: string
  readonly file: File
}

interface WebkitEntryLike {
  readonly isFile: boolean
  readonly isDirectory: boolean
  readonly name: string
  file?: (success: (f: File) => void, error?: (err: unknown) => void) => void
  createReader?: () => {
    readEntries: (success: (entries: WebkitEntryLike[]) => void, error?: (err: unknown) => void) => void
  }
}

async function readWebkitEntry(entry: WebkitEntryLike, parentPath = ''): Promise<DroppedFileEntry[]> {
  const currentPath = parentPath ? `${parentPath}/${entry.name}` : entry.name
  if (entry.isFile && entry.file) {
    const file = await new Promise<File>((resolve, reject) => {
      entry.file!(resolve, reject)
    })
    return [{ relativePath: currentPath, file }]
  }
  if (entry.isDirectory && entry.createReader) {
    const reader = entry.createReader()
    const allChildren: WebkitEntryLike[] = []
    // readEntries returns batches until empty array
    for (;;) {
      const batch = await new Promise<WebkitEntryLike[]>((resolve, reject) => {
        reader.readEntries(resolve, reject)
      })
      if (!batch.length) break
      allChildren.push(...batch)
    }
    const nested = await Promise.all(allChildren.map((child) => readWebkitEntry(child, currentPath)))
    return nested.flat()
  }
  return []
}

export async function extractDroppedFiles(dataTransfer: DataTransfer | null): Promise<DroppedFileEntry[]> {
  if (!dataTransfer) return []
  const items = dataTransfer.items ? [...dataTransfer.items] : []
  const webkitEntries = items
    .map((item) => (item as unknown as { webkitGetAsEntry?: () => WebkitEntryLike | null }).webkitGetAsEntry?.())
    .filter((entry): entry is WebkitEntryLike => Boolean(entry))

  if (webkitEntries.length > 0) {
    const collected = await Promise.all(webkitEntries.map((entry) => readWebkitEntry(entry, '')))
    const flat = collected.flat()
    if (flat.length > 0) return flat
  }

  const files = dataTransfer.files ? [...dataTransfer.files] : []
  return files.map((file) => ({
    relativePath: (file as File & { webkitRelativePath?: string }).webkitRelativePath || file.name,
    file,
  }))
}
