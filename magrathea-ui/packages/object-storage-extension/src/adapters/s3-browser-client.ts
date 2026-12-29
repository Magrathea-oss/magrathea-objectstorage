import type { S3HeadObjectSigner } from './s3-head-object-client'

export interface S3InMemorySession {
  readonly endpoint: string
  readonly region: string
  readonly accessKey: string
  readonly secretKey: string
  readonly principal?: string
  readonly accountType?: 'HUMAN' | 'SERVICE_KEY'
}

export interface S3BucketObjectLockConfig {
  readonly enabled: boolean
  readonly mode: 'GOVERNANCE' | 'COMPLIANCE'
  readonly days: number
}

export interface S3BucketEncryptionConfig {
  readonly enabled: boolean
  readonly algorithm: string
  readonly kmsKeyId?: string
}

export interface S3BucketLifecycleConfig {
  readonly enabled: boolean
  readonly noncurrentVersionDays?: number
  readonly abortMultipartDays?: number
  readonly cleanExpiredDeleteMarkers?: boolean
  readonly expireCurrentDays?: number
}

export interface S3BucketSummary {
  readonly name: string
  readonly creationDate: string
}

export interface S3ObjectSummary {
  readonly key: string
  readonly size: number
  readonly lastModified: string
  readonly eTag: string
  readonly storageClass: string
}

export interface S3ListObjectsResult {
  readonly bucket: string
  readonly prefix: string
  readonly folders: readonly string[]
  readonly objects: readonly S3ObjectSummary[]
  readonly isTruncated: boolean
  readonly nextContinuationToken?: string
}

export interface S3ObjectVersionEntry {
  readonly key: string
  readonly versionId: string
  readonly isLatest: boolean
  readonly isDeleteMarker: boolean
  readonly lastModified: string
  readonly size: number
  readonly eTag: string
}

export interface S3DownloadedObject {
  readonly blob: Blob
  readonly contentType: string
  readonly contentLength: number
  readonly eTag?: string
  readonly lastModified?: string
  readonly versionId?: string
  readonly textPreview?: string
}

export interface S3ObjectTag {
  readonly key: string
  readonly value: string
}

export interface PresignedUrlInput {
  readonly method: 'GET' | 'PUT'
  readonly bucket: string
  readonly key: string
  readonly expiresSeconds: number
  readonly versionId?: string
  readonly maxContentLengthBytes?: number
  readonly now?: Date
}

export interface UploadProgress {
  readonly uploadedBytes: number
  readonly totalBytes: number
  readonly mode: 'single' | 'multipart'
  readonly partNumber?: number
  readonly totalParts?: number
}

export class S3BrowserError extends Error {
  readonly name = 'S3BrowserError'

  constructor(
    message: string,
    readonly status: number,
    readonly code?: string,
    readonly requestId?: string,
  ) {
    super(message)
  }
}

type SessionListener = (session: S3InMemorySession | undefined) => void

const TAB_SESSION_STORAGE_KEY = 'magrathea.console.tab-session.v1'
let currentSession: S3InMemorySession | undefined
let hydratedFromTab = false
const listeners = new Set<SessionListener>()

function readTabSession(): S3InMemorySession | undefined {
  try {
    const raw = globalThis.sessionStorage?.getItem(TAB_SESSION_STORAGE_KEY)
    if (!raw) return undefined
    const parsed = JSON.parse(raw) as Partial<S3InMemorySession>
    if (!parsed.endpoint || !parsed.accessKey || !parsed.secretKey) return undefined
    return Object.freeze({
      endpoint: normalizeS3Endpoint(parsed.endpoint),
      region: (parsed.region || 'us-east-1').trim() || 'us-east-1',
      accessKey: parsed.accessKey.trim(),
      secretKey: parsed.secretKey,
      ...(parsed.principal?.trim() ? { principal: parsed.principal.trim() } : {}),
      ...(parsed.accountType ? { accountType: parsed.accountType } : {}),
    })
  } catch {
    return undefined
  }
}

function writeTabSession(session: S3InMemorySession | undefined): void {
  try {
    if (!session) {
      globalThis.sessionStorage?.removeItem(TAB_SESSION_STORAGE_KEY)
    } else {
      globalThis.sessionStorage?.setItem(TAB_SESSION_STORAGE_KEY, JSON.stringify(session))
    }
  } catch {
    // Tab sessionStorage is optional (e.g., unit tests or strict privacy mode).
  }
}

const MIME_BY_EXT: Readonly<Record<string, string>> = Object.freeze({
  md: 'text/markdown',
  markdown: 'text/markdown',
  adoc: 'text/asciidoc',
  txt: 'text/plain',
  log: 'text/plain',
  csv: 'text/csv',
  tsv: 'text/tab-separated-values',
  json: 'application/json',
  xml: 'application/xml',
  yaml: 'application/yaml',
  yml: 'application/yaml',
  html: 'text/html',
  htm: 'text/html',
  css: 'text/css',
  js: 'text/javascript',
  mjs: 'text/javascript',
  ts: 'text/typescript',
  py: 'text/x-python',
  sh: 'application/x-sh',
  sql: 'application/sql',
  pdf: 'application/pdf',
  png: 'image/png',
  jpg: 'image/jpeg',
  jpeg: 'image/jpeg',
  webp: 'image/webp',
  gif: 'image/gif',
  svg: 'image/svg+xml',
  ico: 'image/x-icon',
  mp4: 'video/mp4',
  webm: 'video/webm',
  mov: 'video/quicktime',
  mp3: 'audio/mpeg',
  wav: 'audio/wav',
  ogg: 'audio/ogg',
  zip: 'application/zip',
  gz: 'application/gzip',
  tgz: 'application/gzip',
  tar: 'application/x-tar',
})

export function inferMimeType(key: string, provided?: string): string {
  if (provided && provided !== 'application/octet-stream') return provided
  const clean = key.split('?')[0]?.toLowerCase() ?? ''
  const dot = clean.lastIndexOf('.')
  if (dot >= 0 && dot < clean.length - 1) {
    const ext = clean.slice(dot + 1)
    if (MIME_BY_EXT[ext]) return MIME_BY_EXT[ext]!
  }
  return provided || 'application/octet-stream'
}

/**
 * Resolves a sensible default S3 Data Plane base URL (`:8080` on the current host)
 * when `<meta name="magrathea-s3-diagnostics-base-url">` is blank.
 */
export function resolveDefaultS3Endpoint(location?: Pick<Location, 'protocol' | 'hostname'>): string {
  const protocol = location?.protocol === 'https:' ? 'https:' : 'http:'
  const host = location?.hostname || '127.0.0.1'
  const formattedHost = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host
  return `${protocol}//${formattedHost}:8080`
}

export function normalizeS3Endpoint(raw: string): string {
  const trimmed = raw.trim()
  if (!trimmed) throw new TypeError('S3 endpoint URL is required')
  const parsed = new URL(trimmed)
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new TypeError('S3 endpoint must use HTTP or HTTPS')
  }
  if (parsed.username || parsed.password || parsed.search || parsed.hash) {
    throw new TypeError('S3 endpoint must not contain credentials, query, or hash')
  }
  return parsed.origin + parsed.pathname.replace(/\/+$/, '')
}

/** Returns active tab session reference (survives F5 refresh via tab sessionStorage; never written to localStorage/disk). */
export function getS3Session(): S3InMemorySession | undefined {
  if (!hydratedFromTab) {
    hydratedFromTab = true
    if (!currentSession) {
      currentSession = readTabSession()
    }
  }
  return currentSession
}

export function setS3Session(next: S3InMemorySession): S3InMemorySession {
  hydratedFromTab = true
  const normalized: S3InMemorySession = Object.freeze({
    endpoint: normalizeS3Endpoint(next.endpoint),
    region: next.region.trim() || 'us-east-1',
    accessKey: next.accessKey.trim(),
    secretKey: next.secretKey,
    ...(next.principal?.trim() ? { principal: next.principal.trim() } : {}),
    ...(next.accountType ? { accountType: next.accountType } : {}),
  })
  if (!normalized.accessKey || !normalized.secretKey) {
    throw new TypeError('Access key and secret key are required')
  }
  currentSession = normalized
  writeTabSession(normalized)
  for (const listener of listeners) listener(currentSession)
  return normalized
}

export function clearS3Session(): void {
  hydratedFromTab = true
  currentSession = undefined
  writeTabSession(undefined)
  for (const listener of listeners) listener(undefined)
}

export function subscribeS3Session(listener: SessionListener): () => void {
  listeners.add(listener)
  return () => {
    listeners.delete(listener)
  }
}

const encoder = new TextEncoder()

function toHex(bytes: ArrayBuffer | Uint8Array): string {
  const view = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes)
  let out = ''
  for (let i = 0; i < view.length; i += 1) {
    out += view[i]!.toString(16).padStart(2, '0')
  }
  return out
}

async function sha256Hex(data: Uint8Array | string): Promise<string> {
  const bytes = typeof data === 'string' ? encoder.encode(data) : data
  const copy = new Uint8Array(bytes.byteLength)
  copy.set(bytes)
  const digest = await globalThis.crypto.subtle.digest('SHA-256', copy)
  return toHex(digest)
}

async function hmacSha256(key: ArrayBuffer | Uint8Array, message: string): Promise<ArrayBuffer> {
  const keyBytes = key instanceof Uint8Array ? key : new Uint8Array(key)
  const copy = new Uint8Array(keyBytes.byteLength)
  copy.set(keyBytes)
  const cryptoKey = await globalThis.crypto.subtle.importKey(
    'raw',
    copy,
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign'],
  )
  return globalThis.crypto.subtle.sign('HMAC', cryptoKey, encoder.encode(message))
}

async function deriveSigningKey(secretKey: string, shortDate: string, region: string): Promise<ArrayBuffer> {
  const kDate = await hmacSha256(encoder.encode(`AWS4${secretKey}`), shortDate)
  const kRegion = await hmacSha256(kDate, region)
  const kService = await hmacSha256(kRegion, 's3')
  return hmacSha256(kService, 'aws4_request')
}

export function formatAmzDate(date: Date = new Date()): { readonly amzDate: string; readonly shortDate: string } {
  const iso = date.toISOString().replace(/[-:]/g, '').replace(/\.\d{3}Z$/, 'Z')
  return { amzDate: iso, shortDate: iso.slice(0, 8) }
}

function awsUriEncode(value: string): string {
  let out = ''
  for (const byte of encoder.encode(value)) {
    const ch = String.fromCharCode(byte)
    if (
      (byte >= 0x41 && byte <= 0x5a)
      || (byte >= 0x61 && byte <= 0x7a)
      || (byte >= 0x30 && byte <= 0x39)
      || ch === '-'
      || ch === '_'
      || ch === '.'
      || ch === '~'
    ) {
      out += ch
    } else {
      out += `%${byte.toString(16).toUpperCase().padStart(2, '0')}`
    }
  }
  return out
}

export function encodeS3KeyPath(key: string): string {
  return key.split('/').map((segment) => awsUriEncode(segment)).join('/')
}

function canonicalQueryFromUrl(url: URL, excludeSignature = false): string {
  const pairs: string[] = []
  url.searchParams.forEach((val, key) => {
    if (excludeSignature && key === 'X-Amz-Signature') return
    pairs.push(`${awsUriEncode(key)}=${awsUriEncode(val)}`)
  })
  return pairs.sort().join('&')
}

export async function signS3Headers(options: {
  readonly method: string
  readonly url: URL
  readonly session: S3InMemorySession
  readonly extraHeaders?: Readonly<Record<string, string>>
  readonly payloadHash?: string
  readonly now?: Date
}): Promise<Headers> {
  const { amzDate, shortDate } = formatAmzDate(options.now)
  const payloadHash = options.payloadHash ?? 'UNSIGNED-PAYLOAD'
  const headerMap = new Map<string, string>()
  headerMap.set('host', options.url.host)
  headerMap.set('x-amz-content-sha256', payloadHash)
  headerMap.set('x-amz-date', amzDate)

  const outgoing = new Headers()
  outgoing.set('x-amz-content-sha256', payloadHash)
  outgoing.set('x-amz-date', amzDate)

  if (options.extraHeaders) {
    for (const [rawName, rawValue] of Object.entries(options.extraHeaders)) {
      const lower = rawName.toLowerCase()
      const normalized = rawValue.trim().replace(/\s+/g, ' ')
      outgoing.set(rawName, rawValue)
      if (lower === 'content-type' || lower.startsWith('x-amz-')) {
        headerMap.set(lower, normalized)
      }
    }
  }

  const signedHeaderNames = [...headerMap.keys()].sort()
  const canonicalHeaders = signedHeaderNames.map((name) => `${name}:${headerMap.get(name)}\n`).join('')
  const signedHeaders = signedHeaderNames.join(';')
  const canonicalRequest = [
    options.method.toUpperCase(),
    options.url.pathname || '/',
    canonicalQueryFromUrl(options.url),
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join('\n')

  const scope = `${shortDate}/${options.session.region}/s3/aws4_request`
  const stringToSign = [
    'AWS4-HMAC-SHA256',
    amzDate,
    scope,
    await sha256Hex(canonicalRequest),
  ].join('\n')

  const signingKey = await deriveSigningKey(options.session.secretKey, shortDate, options.session.region)
  const signature = toHex(await hmacSha256(signingKey, stringToSign))
  outgoing.set(
    'Authorization',
    `AWS4-HMAC-SHA256 Credential=${options.session.accessKey}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`,
  )
  return outgoing
}

/** Generates a real SigV4 Query-String Presigned URL (`GET` or `PUT`) entirely in browser memory. */
export async function createPresignedS3Url(
  session: S3InMemorySession,
  input: PresignedUrlInput,
): Promise<string> {
  if (!Number.isSafeInteger(input.expiresSeconds) || input.expiresSeconds < 1 || input.expiresSeconds > 604_800) {
    throw new RangeError('Presigned URL expiry must be between 1 and 604800 seconds')
  }
  const { amzDate, shortDate } = formatAmzDate(input.now)
  const scope = `${shortDate}/${session.region}/s3/aws4_request`
  const base = normalizeS3Endpoint(session.endpoint)
  const path = `/${awsUriEncode(input.bucket)}/${encodeS3KeyPath(input.key)}`
  const url = new URL(`${base}${path}`)
  if (input.versionId) url.searchParams.set('versionId', input.versionId)
  url.searchParams.set('X-Amz-Algorithm', 'AWS4-HMAC-SHA256')
  url.searchParams.set('X-Amz-Credential', `${session.accessKey}/${scope}`)
  url.searchParams.set('X-Amz-Date', amzDate)
  url.searchParams.set('X-Amz-Expires', String(input.expiresSeconds))
  url.searchParams.set('X-Amz-SignedHeaders', 'host')
  if (input.maxContentLengthBytes !== undefined && input.maxContentLengthBytes > 0) {
    url.searchParams.set('X-Magrathea-Max-Content-Length', String(Math.floor(input.maxContentLengthBytes)))
  }

  const canonicalQuery = canonicalQueryFromUrl(url, true)
  const canonicalRequest = [
    input.method,
    url.pathname,
    canonicalQuery,
    `host:${url.host}\n`,
    'host',
    'UNSIGNED-PAYLOAD',
  ].join('\n')
  const stringToSign = [
    'AWS4-HMAC-SHA256',
    amzDate,
    scope,
    await sha256Hex(canonicalRequest),
  ].join('\n')
  const signingKey = await deriveSigningKey(session.secretKey, shortDate, session.region)
  const signature = toHex(await hmacSha256(signingKey, stringToSign))
  return `${url.origin}${url.pathname}?${canonicalQuery}&X-Amz-Signature=${signature}`
}

/** Adapts the active in-memory S3 session to the bounded `S3HeadObjectSigner` diagnostic port. */
export function createInMemoryS3HeadSigner(getSession: () => S3InMemorySession | undefined = getS3Session): S3HeadObjectSigner {
  return async (request: Request) => {
    const session = getSession()
    if (!session) {
      throw new Error('No active in-memory S3 session is connected')
    }
    const url = new URL(request.url)
    const signedHeaders = await signS3Headers({
      method: request.method,
      url,
      session,
      payloadHash: await sha256Hex(''),
    })
    const merged = new Headers(request.headers)
    signedHeaders.forEach((val, key) => merged.set(key, val))
    return new Request(request, { headers: merged })
  }
}

function xmlText(parent: Element | Document, tag: string): string {
  const match = parent.getElementsByTagName(tag)[0]
  return match?.textContent?.trim() ?? ''
}

function parseXml(xml: string): Document {
  return new DOMParser().parseFromString(xml, 'application/xml')
}

function escapeXml(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;')
}

async function parseErrorAndThrow(response: Response): Promise<never> {
  const requestId = response.headers.get('x-amz-request-id') ?? undefined
  let code = response.headers.get('x-amz-error-code') ?? undefined
  let message = `S3 returned HTTP ${response.status}`
  try {
    const body = await response.text()
    if (body.includes('<Error>')) {
      const doc = parseXml(body)
      code = xmlText(doc, 'Code') || xmlText(doc, 'code') || code
      message = xmlText(doc, 'Message') || xmlText(doc, 'message') || message
    }
  } catch {
    // Retain status fallback when response has no XML body (e.g. HEAD).
  }
  throw new S3BrowserError(code ? `${code}: ${message}` : message, response.status, code, requestId)
}

export interface S3WorkspaceClient {
  listBuckets(): Promise<readonly S3BucketSummary[]>
  createBucket(bucket: string): Promise<void>
  deleteBucket(bucket: string): Promise<void>
  getBucketVersioning(bucket: string): Promise<'Enabled' | 'Suspended' | 'Unversioned'>
  putBucketVersioning(bucket: string, status: 'Enabled' | 'Suspended'): Promise<void>
  getBucketObjectLock(bucket: string): Promise<S3BucketObjectLockConfig>
  putBucketObjectLock(bucket: string, config: S3BucketObjectLockConfig): Promise<void>
  getBucketEncryption(bucket: string): Promise<S3BucketEncryptionConfig>
  putBucketEncryption(bucket: string, algorithm: 'AES256' | 'aws:kms', kmsKeyId?: string): Promise<void>
  deleteBucketEncryption(bucket: string): Promise<void>
  getBucketLifecycle(bucket: string): Promise<S3BucketLifecycleConfig>
  putBucketLifecycle(bucket: string, config: S3BucketLifecycleConfig): Promise<void>
  deleteBucketLifecycle(bucket: string): Promise<void>
  listObjectsV2(bucket: string, options?: {
    readonly prefix?: string
    readonly delimiter?: string
    readonly continuationToken?: string
    readonly maxKeys?: number
  }): Promise<S3ListObjectsResult>
  listObjectVersions(bucket: string, options?: {
    readonly prefix?: string
    readonly exactKey?: string
  }): Promise<readonly S3ObjectVersionEntry[]>
  createFolder(bucket: string, folderKey: string): Promise<void>
  uploadObject(options: {
    readonly bucket: string
    readonly key: string
    readonly file: Blob
    readonly contentType?: string
    readonly storageClass?: string
    readonly multipartThresholdBytes?: number
    readonly partSizeBytes?: number
    readonly onProgress?: (progress: UploadProgress) => void
  }): Promise<{ readonly eTag?: string; readonly versionId?: string; readonly mode: 'single' | 'multipart' }>
  downloadObject(bucket: string, key: string, versionId?: string): Promise<S3DownloadedObject>
  copyObject(sourceBucket: string, sourceKey: string, destBucket: string, destKey: string, versionId?: string): Promise<void>
  moveObject(bucket: string, sourceKey: string, destKey: string): Promise<void>
  movePrefix(bucket: string, oldPrefix: string, newPrefix: string): Promise<number>
  rewindObjectVersion(bucket: string, key: string, entry: Pick<S3ObjectVersionEntry, 'versionId' | 'isDeleteMarker'>): Promise<void>
  deleteObject(bucket: string, key: string, versionId?: string): Promise<void>
  getObjectTagging(bucket: string, key: string, versionId?: string): Promise<readonly S3ObjectTag[]>
  putObjectTagging(bucket: string, key: string, tags: readonly S3ObjectTag[]): Promise<void>
  getObjectLegalHold(bucket: string, key: string, versionId?: string): Promise<'ON' | 'OFF'>
  putObjectLegalHold(bucket: string, key: string, status: 'ON' | 'OFF', versionId?: string): Promise<void>
  createPresignedUrl(input: PresignedUrlInput): Promise<string>
}

export function createS3WorkspaceClient(
  session: S3InMemorySession,
  fetchImpl: typeof globalThis.fetch = globalThis.fetch,
): S3WorkspaceClient {
  const base = normalizeS3Endpoint(session.endpoint)

  async function send(
    method: string,
    path: string,
    options: {
      readonly query?: Readonly<Record<string, string | undefined>>
      readonly headers?: Readonly<Record<string, string>>
      readonly body?: BodyInit | Uint8Array | string
      readonly payloadHash?: string
    } = {},
  ): Promise<Response> {
    const url = new URL(`${base}${path}`)
    if (options.query) {
      for (const [k, v] of Object.entries(options.query)) {
        if (v !== undefined) url.searchParams.set(k, v)
      }
    }
    let payloadHash = options.payloadHash
    if (!payloadHash) {
      if (options.body === undefined) payloadHash = await sha256Hex('')
      else if (typeof options.body === 'string' || options.body instanceof Uint8Array) {
        payloadHash = await sha256Hex(options.body)
      } else {
        payloadHash = 'UNSIGNED-PAYLOAD'
      }
    }
    const headers = await signS3Headers({
      method,
      url,
      session,
      extraHeaders: options.headers,
      payloadHash,
    })
    let fetchBody: BodyInit | undefined
    if (options.body instanceof Uint8Array) {
      const copy = new Uint8Array(options.body.byteLength)
      copy.set(options.body)
      fetchBody = new Blob([copy])
    } else {
      fetchBody = options.body
    }
    const response = await fetchImpl(url, {
      method,
      headers,
      body: fetchBody,
    })
    if (!response.ok) await parseErrorAndThrow(response)
    return response
  }

  const client: S3WorkspaceClient = {
    async listBuckets(): Promise<readonly S3BucketSummary[]> {
      const res = await send('GET', '/')
      const doc = parseXml(await res.text())
      const nodes = [...doc.getElementsByTagName('Bucket')]
      return nodes.map((node) => ({
        name: xmlText(node, 'Name'),
        creationDate: xmlText(node, 'CreationDate'),
      })).filter((b) => b.name.length > 0)
    },

    async createBucket(bucket: string): Promise<void> {
      await send('PUT', `/${awsUriEncode(bucket.trim())}`)
    },

    async deleteBucket(bucket: string): Promise<void> {
      await send('DELETE', `/${awsUriEncode(bucket.trim())}`)
    },

    async getBucketVersioning(bucket: string): Promise<'Enabled' | 'Suspended' | 'Unversioned'> {
      const res = await send('GET', `/${awsUriEncode(bucket)}`, { query: { versioning: '' } })
      const doc = parseXml(await res.text())
      const status = xmlText(doc, 'Status')
      if (status === 'Enabled' || status === 'Suspended') return status
      return 'Unversioned'
    },

    async putBucketVersioning(bucket: string, status: 'Enabled' | 'Suspended'): Promise<void> {
      const xml = `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>${status}</Status></VersioningConfiguration>`
      await send('PUT', `/${awsUriEncode(bucket)}`, {
        query: { versioning: '' },
        headers: { 'Content-Type': 'application/xml' },
        body: xml,
      })
    },

    async getBucketObjectLock(bucket: string): Promise<S3BucketObjectLockConfig> {
      try {
        const res = await send('GET', `/${awsUriEncode(bucket)}`, { query: { 'object-lock': '' } })
        const doc = parseXml(await res.text())
        const enabled = xmlText(doc, 'ObjectLockEnabled') === 'Enabled'
        const modeRaw = xmlText(doc, 'Mode').toUpperCase()
        const mode: 'GOVERNANCE' | 'COMPLIANCE' = modeRaw === 'COMPLIANCE' ? 'COMPLIANCE' : 'GOVERNANCE'
        const days = Number(xmlText(doc, 'Days') || '0') || Number(xmlText(doc, 'Years') || '0') * 365 || 30
        return { enabled, mode, days }
      } catch (err) {
        if (err instanceof S3BrowserError && err.status === 404) {
          return { enabled: false, mode: 'GOVERNANCE', days: 30 }
        }
        throw err
      }
    },

    async putBucketObjectLock(bucket: string, config: S3BucketObjectLockConfig): Promise<void> {
      const xml = config.enabled
        ? `<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>${config.mode}</Mode><Days>${Math.max(1, Math.floor(config.days || 30))}</Days></DefaultRetention></Rule></ObjectLockConfiguration>`
        : '<ObjectLockConfiguration><ObjectLockEnabled>Disabled</ObjectLockEnabled></ObjectLockConfiguration>'
      await send('PUT', `/${awsUriEncode(bucket)}`, {
        query: { 'object-lock': '' },
        headers: { 'Content-Type': 'application/xml' },
        body: xml,
      })
    },

    async getBucketEncryption(bucket: string): Promise<S3BucketEncryptionConfig> {
      try {
        const res = await send('GET', `/${awsUriEncode(bucket)}`, { query: { encryption: '' } })
        const doc = parseXml(await res.text())
        const algo = xmlText(doc, 'SSEAlgorithm') || xmlText(doc, 'Algorithm') || 'AES256'
        const kms = xmlText(doc, 'KMSMasterKeyID') || xmlText(doc, 'KMSKeyId') || undefined
        return { enabled: true, algorithm: algo, kmsKeyId: kms }
      } catch (err) {
        if (err instanceof S3BrowserError && err.status === 404) {
          return { enabled: false, algorithm: 'NONE' }
        }
        throw err
      }
    },

    async putBucketEncryption(bucket: string, algorithm: 'AES256' | 'aws:kms', kmsKeyId?: string): Promise<void> {
      const kmsTag = kmsKeyId ? `<KMSMasterKeyID>${escapeXml(kmsKeyId)}</KMSMasterKeyID>` : ''
      const xml = `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>${algorithm}</SSEAlgorithm>${kmsTag}</ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`
      await send('PUT', `/${awsUriEncode(bucket)}`, {
        query: { encryption: '' },
        headers: { 'Content-Type': 'application/xml' },
        body: xml,
      })
    },

    async deleteBucketEncryption(bucket: string): Promise<void> {
      await send('DELETE', `/${awsUriEncode(bucket)}`, { query: { encryption: '' } })
    },

    async getBucketLifecycle(bucket: string): Promise<S3BucketLifecycleConfig> {
      try {
        const res = await send('GET', `/${awsUriEncode(bucket)}`, { query: { lifecycle: '' } })
        const doc = parseXml(await res.text())
        const rules = [...doc.getElementsByTagName('Rule')].filter((r) => xmlText(r, 'Status') === 'Enabled')
        if (!rules.length) return { enabled: false }
        let noncurrentVersionDays: number | undefined
        let abortMultipartDays: number | undefined
        let cleanExpiredDeleteMarkers = false
        let expireCurrentDays: number | undefined
        for (const r of rules) {
          const nc = Number(xmlText(r, 'NoncurrentDays') || '0')
          if (nc > 0) noncurrentVersionDays = nc
          const mp = Number(xmlText(r, 'DaysAfterInitiation') || '0')
          if (mp > 0) abortMultipartDays = mp
          if (xmlText(r, 'ExpiredObjectDeleteMarker') === 'true') cleanExpiredDeleteMarkers = true
          const expNode = r.getElementsByTagName('Expiration')[0]
          if (expNode) {
            const d = Number(xmlText(expNode, 'Days') || '0')
            if (d > 0) expireCurrentDays = d
          }
        }
        return {
          enabled: true,
          noncurrentVersionDays,
          abortMultipartDays,
          cleanExpiredDeleteMarkers,
          expireCurrentDays,
        }
      } catch (err) {
        if (err instanceof S3BrowserError && err.status === 404) {
          return { enabled: false }
        }
        throw err
      }
    },

    async putBucketLifecycle(bucket: string, config: S3BucketLifecycleConfig): Promise<void> {
      if (!config.enabled) {
        await send('DELETE', `/${awsUriEncode(bucket)}`, { query: { lifecycle: '' } }).catch(() => undefined)
        return
      }
      const parts: string[] = ['<ID>console-lifecycle-policy</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter>']
      if (config.expireCurrentDays && config.expireCurrentDays > 0) {
        parts.push(`<Expiration><Days>${Math.floor(config.expireCurrentDays)}</Days></Expiration>`)
      } else if (config.cleanExpiredDeleteMarkers) {
        parts.push('<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>')
      }
      if (config.noncurrentVersionDays && config.noncurrentVersionDays > 0) {
        parts.push(`<NoncurrentVersionExpiration><NoncurrentDays>${Math.floor(config.noncurrentVersionDays)}</NoncurrentDays></NoncurrentVersionExpiration>`)
      }
      if (config.abortMultipartDays && config.abortMultipartDays > 0) {
        parts.push(`<AbortIncompleteMultipartUpload><DaysAfterInitiation>${Math.floor(config.abortMultipartDays)}</DaysAfterInitiation></AbortIncompleteMultipartUpload>`)
      }
      const xml = `<LifecycleConfiguration><Rule>${parts.join('')}</Rule></LifecycleConfiguration>`
      await send('PUT', `/${awsUriEncode(bucket)}`, {
        query: { lifecycle: '' },
        headers: { 'Content-Type': 'application/xml' },
        body: xml,
      })
    },

    async deleteBucketLifecycle(bucket: string): Promise<void> {
      await send('DELETE', `/${awsUriEncode(bucket)}`, { query: { lifecycle: '' } })
    },

    async listObjectsV2(bucket, options = {}): Promise<S3ListObjectsResult> {
      const res = await send('GET', `/${awsUriEncode(bucket)}`, {
        query: {
          'list-type': '2',
          prefix: options.prefix ?? '',
          delimiter: options.delimiter ?? '/',
          'max-keys': String(options.maxKeys ?? 500),
          ...(options.continuationToken ? { 'continuation-token': options.continuationToken } : {}),
        },
      })
      const doc = parseXml(await res.text())
      const currentPfx = options.prefix ?? ''
      const folderSet = new Set(
        [...doc.getElementsByTagName('CommonPrefixes')]
          .map((node) => xmlText(node, 'Prefix'))
          .filter(Boolean),
      )
      const objects: S3ObjectSummary[] = []
      for (const node of [...doc.getElementsByTagName('Contents')]) {
        const key = xmlText(node, 'Key')
        const size = Number(xmlText(node, 'Size') || '0')
        if (!key || key === currentPfx) continue
        if (key.endsWith('/') && size === 0) {
          folderSet.add(key)
          continue
        }
        objects.push({
          key,
          size,
          lastModified: xmlText(node, 'LastModified'),
          eTag: xmlText(node, 'ETag'),
          storageClass: xmlText(node, 'StorageClass') || 'STANDARD',
        })
      }
      const folders = [...folderSet].sort()
      return {
        bucket,
        prefix: options.prefix ?? '',
        folders,
        objects,
        isTruncated: xmlText(doc, 'IsTruncated') === 'true',
        nextContinuationToken: xmlText(doc, 'NextContinuationToken') || undefined,
      }
    },

    async listObjectVersions(bucket, options = {}): Promise<readonly S3ObjectVersionEntry[]> {
      const prefix = options.exactKey ?? options.prefix ?? ''
      const res = await send('GET', `/${awsUriEncode(bucket)}`, {
        query: { versions: '', ...(prefix ? { prefix } : {}) },
      })
      const doc = parseXml(await res.text())
      const entries: S3ObjectVersionEntry[] = []
      for (const node of [...doc.getElementsByTagName('Version')]) {
        const key = xmlText(node, 'Key')
        if (options.exactKey && key !== options.exactKey) continue
        entries.push({
          key,
          versionId: xmlText(node, 'VersionId') || 'null',
          isLatest: xmlText(node, 'IsLatest') === 'true',
          isDeleteMarker: false,
          lastModified: xmlText(node, 'LastModified'),
          size: Number(xmlText(node, 'Size') || '0'),
          eTag: xmlText(node, 'ETag'),
        })
      }
      for (const node of [...doc.getElementsByTagName('DeleteMarker')]) {
        const key = xmlText(node, 'Key')
        if (options.exactKey && key !== options.exactKey) continue
        entries.push({
          key,
          versionId: xmlText(node, 'VersionId') || 'null',
          isLatest: xmlText(node, 'IsLatest') === 'true',
          isDeleteMarker: true,
          lastModified: xmlText(node, 'LastModified'),
          size: 0,
          eTag: '',
        })
      }
      return entries.sort((a, b) => b.lastModified.localeCompare(a.lastModified))
    },

    async createFolder(bucket: string, folderKey: string): Promise<void> {
      const normalized = `${folderKey.replace(/^\/+|\/+$/g, '')}/`
      await send('PUT', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(normalized)}`, {
        headers: { 'Content-Type': 'application/x-directory' },
        body: '',
      })
    },

    async uploadObject(options) {
      const threshold = options.multipartThresholdBytes ?? 8 * 1024 * 1024
      const partSize = Math.max(5 * 1024 * 1024, options.partSizeBytes ?? 8 * 1024 * 1024)
      const contentType = inferMimeType(options.key, options.contentType || options.file.type)
      const storageHeaders: Record<string, string> = { 'Content-Type': contentType }
      if (options.storageClass && options.storageClass.trim() && options.storageClass !== 'STANDARD') {
        storageHeaders['x-amz-storage-class'] = options.storageClass.trim()
      }
      const path = `/${awsUriEncode(options.bucket)}/${encodeS3KeyPath(options.key)}`

      if (options.file.size <= threshold) {
        const bytes = new Uint8Array(await options.file.arrayBuffer())
        const res = await send('PUT', path, {
          headers: storageHeaders,
          body: bytes,
        })
        options.onProgress?.({ uploadedBytes: options.file.size, totalBytes: options.file.size, mode: 'single' })
        return {
          eTag: res.headers.get('etag') ?? undefined,
          versionId: res.headers.get('x-amz-version-id') ?? undefined,
          mode: 'single' as const,
        }
      }

      const initRes = await send('POST', path, {
        query: { uploads: '' },
        headers: storageHeaders,
      })
      const uploadId = xmlText(parseXml(await initRes.text()), 'UploadId')
      if (!uploadId) throw new Error('Multipart upload initiation did not return an UploadId')

      const totalParts = Math.ceil(options.file.size / partSize)
      const completedParts: Array<{ partNumber: number; eTag: string }> = []
      try {
        for (let index = 0; index < totalParts; index += 1) {
          const partNumber = index + 1
          const start = index * partSize
          const end = Math.min(options.file.size, start + partSize)
          const slice = options.file.slice(start, end)
          const partRes = await send('PUT', path, {
            query: { partNumber: String(partNumber), uploadId },
            body: slice,
            payloadHash: 'UNSIGNED-PAYLOAD',
          })
          const eTag = partRes.headers.get('etag') ?? ''
          completedParts.push({ partNumber, eTag })
          options.onProgress?.({
            uploadedBytes: end,
            totalBytes: options.file.size,
            mode: 'multipart',
            partNumber,
            totalParts,
          })
        }
        const partsXml = completedParts
          .map((p) => `<Part><PartNumber>${p.partNumber}</PartNumber><ETag>${escapeXml(p.eTag)}</ETag></Part>`)
          .join('')
        const completeRes = await send('POST', path, {
          query: { uploadId },
          headers: { 'Content-Type': 'application/xml' },
          body: `<CompleteMultipartUpload>${partsXml}</CompleteMultipartUpload>`,
        })
        return {
          eTag: completeRes.headers.get('etag') ?? undefined,
          versionId: completeRes.headers.get('x-amz-version-id') ?? undefined,
          mode: 'multipart' as const,
        }
      } catch (err) {
        await send('DELETE', path, { query: { uploadId } }).catch(() => undefined)
        throw err
      }
    },

    async downloadObject(bucket: string, key: string, versionId?: string): Promise<S3DownloadedObject> {
      const res = await send('GET', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
        query: versionId ? { versionId } : undefined,
      })
      const blob = await res.blob()
      const rawType = res.headers.get('content-type') || blob.type || 'application/octet-stream'
      const contentType = inferMimeType(key, rawType)
      const isTextLike = /^(?:text\/|application\/(?:json|xml|javascript|yaml|x-yaml|sql))/.test(contentType)
        || /\.(?:txt|md|adoc|json|ya?ml|xml|csv|tsv|log|properties|sh|py|ts|js|vue|html|css|sql)$/i.test(key)
      let textPreview: string | undefined
      if (isTextLike && blob.size <= 512 * 1024) {
        textPreview = await blob.text()
      }
      return {
        blob,
        contentType,
        contentLength: blob.size,
        eTag: res.headers.get('etag') ?? undefined,
        lastModified: res.headers.get('last-modified') ?? undefined,
        versionId: res.headers.get('x-amz-version-id') ?? undefined,
        textPreview,
      }
    },

    async copyObject(sourceBucket: string, sourceKey: string, destBucket: string, destKey: string, versionId?: string): Promise<void> {
      const baseSource = `/${awsUriEncode(sourceBucket)}/${encodeS3KeyPath(sourceKey)}`
      const copySource = versionId ? `${baseSource}?versionId=${awsUriEncode(versionId)}` : baseSource
      await send('PUT', `/${awsUriEncode(destBucket)}/${encodeS3KeyPath(destKey)}`, {
        headers: { 'x-amz-copy-source': copySource },
      })
    },

    async moveObject(bucket: string, sourceKey: string, destKey: string): Promise<void> {
      const cleanDest = destKey.replace(/^\/+/, '')
      if (!cleanDest || cleanDest === sourceKey) return
      const copySource = `/${awsUriEncode(bucket)}/${encodeS3KeyPath(sourceKey)}`
      await send('PUT', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(cleanDest)}`, {
        headers: { 'x-amz-copy-source': copySource },
      })
      await send('DELETE', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(sourceKey)}`)
    },

    async movePrefix(bucket: string, oldPrefix: string, newPrefix: string): Promise<number> {
      const srcPfx = `${oldPrefix.replace(/^\/+|\/+$/g, '')}/`
      const dstPfx = `${newPrefix.replace(/^\/+|\/+$/g, '')}/`
      if (srcPfx === dstPfx) return 0

      let moved = 0
      let token: string | undefined
      do {
        const res = await send('GET', `/${awsUriEncode(bucket)}`, {
          query: {
            'list-type': '2',
            prefix: srcPfx,
            'max-keys': '500',
            ...(token ? { 'continuation-token': token } : {}),
          },
        })
        const doc = parseXml(await res.text())
        const keys = [...doc.getElementsByTagName('Contents')]
          .map((n) => xmlText(n, 'Key'))
          .filter((k) => k.startsWith(srcPfx))

        for (const key of keys) {
          const destKey = dstPfx + key.slice(srcPfx.length)
          const copySource = `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`
          await send('PUT', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(destKey)}`, {
            headers: { 'x-amz-copy-source': copySource },
          })
          await send('DELETE', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`)
          moved += 1
        }
        const truncated = xmlText(doc, 'IsTruncated') === 'true'
        token = truncated ? xmlText(doc, 'NextContinuationToken') || undefined : undefined
      } while (token)

      if (moved === 0) {
        await send('PUT', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(dstPfx)}`, {
          headers: { 'Content-Type': 'application/x-directory' },
          body: '',
        })
        await send('DELETE', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(srcPfx)}`).catch(() => undefined)
        moved = 1
      }
      return moved
    },

    async rewindObjectVersion(bucket, key, entry): Promise<void> {
      if (entry.isDeleteMarker) {
        await send('DELETE', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
          query: { versionId: entry.versionId },
        })
        return
      }
      const copySource = `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}?versionId=${awsUriEncode(entry.versionId)}`
      await send('PUT', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
        headers: { 'x-amz-copy-source': copySource },
      })
    },

    async deleteObject(bucket: string, key: string, versionId?: string): Promise<void> {
      await send('DELETE', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
        query: versionId ? { versionId } : undefined,
      })
    },

    async getObjectTagging(bucket: string, key: string, versionId?: string): Promise<readonly S3ObjectTag[]> {
      const res = await send('GET', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
        query: { tagging: '', ...(versionId ? { versionId } : {}) },
      })
      const doc = parseXml(await res.text())
      return [...doc.getElementsByTagName('Tag')].map((tag) => ({
        key: xmlText(tag, 'Key'),
        value: xmlText(tag, 'Value'),
      })).filter((t) => t.key.length > 0)
    },

    async putObjectTagging(bucket: string, key: string, tags: readonly S3ObjectTag[]): Promise<void> {
      const tagsXml = tags
        .filter((t) => t.key.trim().length > 0)
        .map((t) => `<Tag><Key>${escapeXml(t.key.trim())}</Key><Value>${escapeXml(t.value.trim())}</Value></Tag>`)
        .join('')
      await send('PUT', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
        query: { tagging: '' },
        headers: { 'Content-Type': 'application/xml' },
        body: `<Tagging><TagSet>${tagsXml}</TagSet></Tagging>`,
      })
    },

    async getObjectLegalHold(bucket: string, key: string, versionId?: string): Promise<'ON' | 'OFF'> {
      try {
        const res = await send('GET', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
          query: { 'legal-hold': '', ...(versionId ? { versionId } : {}) },
        })
        const doc = parseXml(await res.text())
        return xmlText(doc, 'Status') === 'ON' ? 'ON' : 'OFF'
      } catch (err) {
        if (err instanceof S3BrowserError && err.status === 404) return 'OFF'
        throw err
      }
    },

    async putObjectLegalHold(bucket: string, key: string, status: 'ON' | 'OFF', versionId?: string): Promise<void> {
      const xml = `<LegalHold><Status>${status}</Status></LegalHold>`
      await send('PUT', `/${awsUriEncode(bucket)}/${encodeS3KeyPath(key)}`, {
        query: { 'legal-hold': '', ...(versionId ? { versionId } : {}) },
        headers: { 'Content-Type': 'application/xml' },
        body: xml,
      })
    },

    createPresignedUrl(input: PresignedUrlInput): Promise<string> {
      return createPresignedS3Url(session, input)
    },
  }
  return Object.freeze(client)
}
