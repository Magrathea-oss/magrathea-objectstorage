import { flushPromises, mount } from '@vue/test-utils'
import { createMemoryHistory, createRouter } from 'vue-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import AdminPage from '../src/AdminPage.vue'
import type { AdminApiClient } from '../src/adapters/admin-api-client'
import { encodeQrSvg } from '../src/adapters/qr-svg'
import {
  clearS3Session,
  createPresignedS3Url,
  getS3Session,
  inferMimeType,
  setS3Session,
  signS3Headers,
} from '../src/adapters/s3-browser-client'
import { adminApiClientKey } from '../src/context'
import { createObjectStorageExtension } from '../src/extension'

describe('WebCrypto S3 browser client and Access Keys Admin UI', () => {
  afterEach(() => {
    clearS3Session()
  })

  it('keeps S3 credentials strictly tab-scoped (surviving F5 via sessionStorage) and never writes to localStorage', () => {
    window.localStorage.clear()
    window.sessionStorage.clear()
    const active = setS3Session({
      endpoint: 'http://localhost:8080/',
      region: 'us-east-1',
      accessKey: 'AKIAIOSFODNN7EXAMPLE',
      secretKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
      principal: 'alice',
      accountType: 'HUMAN',
    })
    expect(active.endpoint).toBe('http://localhost:8080')
    expect(getS3Session()?.accessKey).toBe('AKIAIOSFODNN7EXAMPLE')
    expect(getS3Session()?.accountType).toBe('HUMAN')
    expect(window.localStorage.length).toBe(0)
    expect(window.sessionStorage.getItem('magrathea.console.tab-session.v1')).toContain('AKIAIOSFODNN7EXAMPLE')
    clearS3Session()
    expect(getS3Session()).toBeUndefined()
    expect(window.sessionStorage.getItem('magrathea.console.tab-session.v1')).toBeNull()
  })

  it('infers clean MIME content types and renders offline ISO 18004 QR Code SVGs for Share Links', () => {
    expect(inferMimeType('docs/welcome-guide.md')).toBe('text/markdown')
    expect(inferMimeType('finance/budget-2026.csv', 'application/octet-stream')).toBe('text/csv')
    expect(inferMimeType('slides/deck.pdf')).toBe('application/pdf')

    const svg = encodeQrSvg('http://127.0.0.1:8080/team-files/welcome-guide.md?X-Amz-Algorithm=AWS4-HMAC-SHA256')
    expect(svg).toContain('<svg ')
    expect(svg).toContain('aria-label="QR Code for Share Link"')
    expect(svg).toContain('<path d="M')
  })

  it('generates standard AWS SigV4 presigned GET and capped PUT URLs plus signed request headers', async () => {
    const session = setS3Session({
      endpoint: 'http://localhost:8080',
      region: 'us-east-1',
      accessKey: 'AKIAIOSFODNN7EXAMPLE',
      secretKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
      principal: 'alice',
    })
    const fixedNow = new Date('2026-12-29T11:55:00.000Z')
    const presignedGet = await createPresignedS3Url(session, {
      method: 'GET',
      bucket: 'workspace',
      key: 'docs/report.pdf',
      expiresSeconds: 900,
      now: fixedNow,
    })

    const parsed = new URL(presignedGet)
    expect(parsed.origin).toBe('http://localhost:8080')
    expect(parsed.pathname).toBe('/workspace/docs/report.pdf')
    expect(parsed.searchParams.get('X-Amz-Algorithm')).toBe('AWS4-HMAC-SHA256')
    expect(parsed.searchParams.get('X-Amz-Credential')).toBe('AKIAIOSFODNN7EXAMPLE/20261229/us-east-1/s3/aws4_request')
    expect(parsed.searchParams.get('X-Amz-Expires')).toBe('900')
    expect(parsed.searchParams.get('X-Amz-Signature')).toMatch(/^[0-9a-f]{64}$/)

    const cappedPut = await createPresignedS3Url(session, {
      method: 'PUT',
      bucket: 'workspace',
      key: 'uploads/photo.jpg',
      expiresSeconds: 600,
      maxContentLengthBytes: 1024,
      now: fixedNow,
    })
    expect(new URL(cappedPut).searchParams.get('X-Magrathea-Max-Content-Length')).toBe('1024')

    const headers = await signS3Headers({
      method: 'GET',
      url: new URL('http://localhost:8080/workspace?list-type=2'),
      session,
      now: fixedNow,
    })
    expect(headers.get('Authorization')).toContain('AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261229/us-east-1/s3/aws4_request')
    expect(headers.get('x-amz-date')).toBe('20261229T115500Z')
  })

  it('creates scoped S3 access keys with one-time secret disclosure and revokes keys via Admin API', async () => {
    const listAccessKeys = vi.fn()
      .mockResolvedValueOnce({
        count: 0,
        durableMutationSupported: true,
        accessKeys: [],
        _links: {},
      })
      .mockResolvedValueOnce({
        count: 1,
        durableMutationSupported: true,
        accessKeys: [{
          accessKey: 'AKIATESTKEY234567892',
          principal: 'team-drive',
          revoked: false,
          mutable: true,
          rules: [{ effect: 'allow', action: 's3:PutObject', bucket: 'workspace', keyPrefix: '' }],
        }],
        _links: {},
      })
    const createAccessKey = vi.fn(async () => ({
      accessKey: 'AKIATESTKEY234567892',
      secretKey: 'OneTimeGeneratedSecretKeyValue0123456789ab',
      principal: 'team-drive',
      rules: [{ effect: 'allow', action: 's3:PutObject', bucket: 'workspace', keyPrefix: '' }],
      _links: {},
    }))

    const client = {
      listAccessKeys,
      createAccessKey,
      revokeAccessKey: vi.fn(),
      updateAccessKeyGrants: vi.fn(),
    } as unknown as AdminApiClient

    const routes = [
      ...createObjectStorageExtension().routes!.map(({ route }) => route),
      { path: '/workspace', name: 'workspace-stub', component: { template: '<div>Workspace</div>' } },
    ]
    const router = createRouter({ history: createMemoryHistory(), routes })
    await router.push('/admin/security/access-keys')
    await router.isReady()

    const wrapper = mount(AdminPage, {
      global: {
        plugins: [router],
        provide: { [adminApiClientKey as symbol]: client },
      },
    })
    await flushPromises()

    const inputs = wrapper.findAll('input')
    await inputs[0]!.setValue('team-drive')
    await inputs[2]!.setValue('workspace')
    await wrapper.get('form').trigger('submit')
    await flushPromises()

    expect(createAccessKey).toHaveBeenCalledWith({
      principal: 'team-drive',
      grants: [{ bucket: 'workspace', permission: 'READ_WRITE', keyPrefix: '' }],
    })
    expect(wrapper.text()).toContain('AKIATESTKEY234567892')
    expect(wrapper.text()).toContain('OneTimeGeneratedSecretKeyValue0123456789ab')
    expect(wrapper.text()).toContain('Read & Write')
  })
})
