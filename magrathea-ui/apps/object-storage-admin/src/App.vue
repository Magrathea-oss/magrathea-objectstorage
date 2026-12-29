<script setup>
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ProductShell, ShellBadge, createExtensionComposer, defaultProductIdentity } from '@magrathea/product-shell'
import {
  createObjectStorageExtension,
  getS3Session,
  objectStorageEnglishMessages,
  subscribeS3Session,
} from '@magrathea/object-storage-extension'
import { shellLabels, supportedLocales } from './app-localization.js'
import { adminDocumentTitleForRoute } from './browser-adapters'

const props = defineProps({
  initialLocale: { type: String, default: 'en' },
  initialAppearance: { type: String, default: 'system' },
  localePreference: { type: Object, default: undefined },
  appearancePreference: { type: Object, default: undefined },
  extensionComposer: { type: Object, default: undefined },
  onLocaleApplied: { type: Function, default: undefined },
  onAppearanceApplied: { type: Function, default: undefined },
  onPageTitleChange: { type: Function, default: undefined },
  onEnglishFallback: { type: Function, default: undefined },
})
const route = useRoute()
const router = useRouter()
const extension = createObjectStorageExtension()
const composer = props.extensionComposer || createExtensionComposer([extension])
const composition = ref(composer.snapshot())
const selectedLocale = ref(supportedLocales.some(({ locale }) => locale === props.initialLocale) ? props.initialLocale : 'en')
const selectedAppearance = ref(['system', 'light', 'dark'].includes(props.initialAppearance) ? props.initialAppearance : 'system')
const extensionReady = computed(() => composition.value.extensionLoadStates.length === 0)

const activeS3Session = ref(getS3Session())
const stopSessionWatch = subscribeS3Session((next) => {
  activeS3Session.value = next
})
onBeforeUnmount(stopSessionWatch)

const isWorkspaceSurface = computed(() => route.path === '/workspace' || route.path.startsWith('/workspace/'))

const glossyIconCatalog = Object.freeze({
  object: '/assets/forge-icons-v3/icons/custom/object.svg',
  backend: '/assets/forge-icons-v3/icons/custom/backend.svg',
  operations: '/assets/forge-icons-v3/icons/custom/operations.svg',
  health: '/assets/forge-icons-v3/icons/custom/health.svg',
  'storage-policy': '/assets/forge-icons-v3/icons/custom/storage-policy.svg',
  device: '/assets/forge-icons-v3/icons/custom/device.svg',
  'disk-set': '/assets/forge-icons-v3/icons/custom/disk-set.svg',
  bucket: '/assets/forge-icons-v3/icons/custom/bucket.svg',
  storage: '/assets/forge-icons-v3/icons/custom/storage.svg',
  settings: '/assets/forge-icons-v3/icons/custom/check-status.svg',
  docs: '/assets/forge-icons-v3/icons/custom/docs.svg',
  refresh: '/assets/forge-icons-v3/icons/custom/refresh.svg',
})
const allNavigation = computed(() => [
  ...(extensionReady.value ? (extension.navigation || []) : composition.value.navigation),
  { id: 'documentation', route: '/admin/docs', labelKey: 'objectStorage.nav.documentation',
    descriptionKey: 'objectStorage.nav.descriptions.documentation', groupId: 'configuration', icon: 'documentation', glossyIcon: 'docs', order: 100 },
])
const primaryNavigation = Object.freeze([
  { id: 'global-object-storage', route: '/admin', labelKey: 'objectStorage.nav.primary.objectStorage', icon: 'overview', glossyIcon: 'object', order: 10 },
])
const contextualGroups = Object.freeze([
  { id: 'runtime', label: 'Runtime evidence navigation', entryIds: ['backend', 'data-hygiene', 'observability'] },
  { id: 'storage', label: 'Storage configuration navigation', entryIds: ['policies', 'devices', 'disk-sets', 'capacity'] },
  { id: 'tools', label: 'Admin tools navigation', entryIds: ['policy-validation', 'access-keys', 'key-management', 'expiry-policy', 'diagnostics'] },
])
const descriptions = {
  dashboard: 'Liveness, readiness, and component status from the Admin Control Plane.',
  backend: 'Selected backend, catalog sources, and storage-root availability.',
  policies: 'Read-only storage configuration and non-persistent validation.',
  devices: 'Read-only device health, capacity, and eligibility.',
  'disk-sets': 'Read-only failure-domain topology.', capacity: 'Bucket capacity accounting without object access.',
  'data-hygiene': 'Provider-backed recovery, garbage-collection, and scrub reports.',
  observability: 'Provider-backed audit, metrics, and traces.',
  diagnostics: 'Signed HeadObject through a separately configured S3 Data Plane client.',
  'key-management': 'Metadata-only local S3 encryption-key status and additive rotation.',
  'access-keys': 'Issue scoped S3 credentials, assign per-bucket permissions, or revoke access keys.',
  'expiry-policy': 'Inspect and commit cluster-wide multipart upload idle expiry thresholds.',
  documentation: 'Generated product, architecture, test, and API documentation.',
  workspace: 'Overview of storage pools, versioned buckets, file manager, users & access keys, and multi-protocol device mounts.',
  'workspace-bucket': 'Browse folders and files, upload directories, configure WORM/quotas/lifecycle, share QR links, and rewind versions.',
}
const kind = computed(() => String(route.meta.kind || 'dashboard'))
const pageTitle = computed(() => ({
  dashboard: 'Admin dashboard', backend: 'Backend status', policies: 'Storage policies',
  'policy-detail': String(route.params.id || 'Storage policy'), 'policy-validation': 'Validate a policy proposal',
  devices: 'Storage devices', 'device-detail': String(route.params.id || 'Storage device'),
  'disk-sets': 'Disk-set topology', 'disk-set-detail': String(route.params.id || 'Disk set'),
  capacity: 'Bucket capacity lookup', 'capacity-detail': `Capacity: ${String(route.params.bucket || '')}`,
  'data-hygiene': 'Data hygiene', observability: 'Observability', diagnostics: 'S3 HeadObject diagnostic',
  'key-management': 'Local S3 key management',
  'access-keys': 'S3 access keys & bucket permissions',
  'expiry-policy': 'Multipart upload expiry policy',
  documentation: 'Documentation',
  workspace: 'Storage Console',
  'workspace-bucket': `Bucket: ${String(route.params.bucket || '')}`,
}[kind.value] || 'Object Storage administration'))
const pageDescription = computed(() => descriptions[kind.value] || 'Admin Control Plane evidence.')
const documentPageTitle = computed(() => adminDocumentTitleForRoute(route))
const activeNavigationEntry = computed(() => [...allNavigation.value]
  .sort((left, right) => right.route.length - left.route.length)
  .find((item) => route.path === item.route || (item.route !== '/admin' && route.path.startsWith(`${item.route}/`))))
const activeRoute = computed(() => activeNavigationEntry.value?.route)
const activePrimaryRoute = computed(() => (activeNavigationEntry.value ? '/admin' : undefined))
const activeContext = computed(() => (isWorkspaceSurface.value
  ? undefined
  : contextualGroups.find((group) => group.entryIds.includes(activeNavigationEntry.value?.id))))
const secondaryNavigation = computed(() => activeContext.value
  ? activeContext.value.entryIds.flatMap((id) => {
      const entry = allNavigation.value.find((candidate) => candidate.id === id)
      return entry ? [entry] : []
    })
  : [])
const secondaryNavigationLabel = computed(() => activeContext.value?.label || 'Object Storage navigation')
const breadcrumbs = computed(() => {
  if (isWorkspaceSurface.value) {
    const wsCrumbs = [{ label: 'Object Storage', href: '/admin' }, { label: 'User Workspace', href: '/workspace' }]
    if (kind.value === 'workspace-bucket' && route.params.bucket) {
      wsCrumbs.push({ label: String(route.params.bucket) })
    }
    return wsCrumbs
  }
  const crumbs = [{ label: 'Object Storage', href: '/admin' }]
  if (route.path === '/admin') return [{ label: 'Object Storage' }]
  if (kind.value === 'policy-detail') crumbs.push({ label: 'Storage policies', href: '/admin/storage-policies' })
  if (kind.value === 'device-detail') crumbs.push({ label: 'Storage devices', href: '/admin/storage-devices' })
  if (kind.value === 'disk-set-detail') crumbs.push({ label: 'Disk-set topology', href: '/admin/disk-sets' })
  if (kind.value === 'capacity-detail') crumbs.push({ label: 'Bucket capacity', href: '/admin/capacity' })
  crumbs.push({ label: pageTitle.value })
  return crumbs
})
function messageAt(key) {
  return key.split('.').slice(1).reduce((value, segment) => value?.[segment], objectStorageEnglishMessages) || key
}
function navigationLabel(key) { return messageAt(key) }
function switchSurface(targetPath) {
  void router.push(targetPath)
}
async function selectLocale(locale) {
  if (!supportedLocales.some((registration) => registration.locale === locale)) return
  selectedLocale.value = locale
  await props.localePreference?.save(locale)
  props.onLocaleApplied?.(supportedLocales.find((registration) => registration.locale === locale))
}
async function selectAppearance(appearance) {
  if (!['system', 'light', 'dark'].includes(appearance)) return
  selectedAppearance.value = appearance
  props.onAppearanceApplied?.(appearance)
  await props.appearancePreference?.save(appearance)
}
async function retryExtension(extensionId) { composition.value = await composer.retry(extensionId) }

const reportedFallbacks = new Set()
watch([selectedLocale, kind, documentPageTitle], ([locale, pageKind, title]) => {
  props.onPageTitleChange?.(title, locale)
  if (locale !== 'en') {
    const key = `pages.${pageKind}.title`
    if (!reportedFallbacks.has(`${locale}:${key}`)) {
      reportedFallbacks.add(`${locale}:${key}`)
      props.onEnglishFallback?.({ locale, fallbackLocale: 'en', namespace: 'objectStorage', key, outcome: 'fallback' })
    }
  }
}, { immediate: true })
onMounted(async () => { composition.value = await composer.start() })
</script>

<template>
  <ProductShell
    :identity="{ ...defaultProductIdentity, name: 'Magrathea', accessibleName: 'Magrathea Object Storage administration', mark: 'M', logoUrl: '/assets/magrathea-orbit.svg' }"
    :navigation="primaryNavigation" :active-route="activePrimaryRoute"
    :secondary-navigation="secondaryNavigation" :secondary-active-route="activeRoute" :secondary-navigation-label="secondaryNavigationLabel"
    :breadcrumbs="breadcrumbs" :page-title="pageTitle" :page-description="pageDescription" :locales="supportedLocales"
    :selected-locale="selectedLocale" :labels="shellLabels(selectedLocale)"
    :appearance="selectedAppearance" :show-appearance-control="true"
    :glossy-icons="glossyIconCatalog"
    :extension-load-states="composition.extensionLoadStates"
    @locale-change="selectLocale" @appearance-change="selectAppearance" @retry-extension="retryExtension">
    <template #navigation-label="{ entry }">{{ navigationLabel(entry.labelKey) }}</template>
    <template #secondary-navigation-label="{ entry }">{{ navigationLabel(entry.labelKey) }}</template>
    <template #header-actions>
      <a
        v-if="!isWorkspaceSurface"
        class="surface-switch-pill"
        href="/workspace"
        @click.prevent="switchSurface('/workspace')"
      >
        <span class="surface-switch-pill__full">User Workspace</span>
        <span class="surface-switch-pill__short">Workspace</span>
      </a>
      <a
        v-else
        class="surface-switch-pill surface-switch-pill--active"
        href="/admin"
        @click.prevent="switchSurface('/admin')"
      >
        <span class="surface-switch-pill__full">Node Diagnostics</span>
        <span class="surface-switch-pill__short">Admin</span>
      </a>
    </template>
    <template #page-actions>
      <ShellBadge
        v-if="activeS3Session"
        tone="positive"
        :label="`${activeS3Session.accountType === 'HUMAN' ? 'User' : 'S3'}: ${activeS3Session.principal || activeS3Session.accessKey}`"
      />
      <a
        v-if="!isWorkspaceSurface"
        class="shell-button shell-button--secondary surface-page-btn"
        href="/workspace"
        @click.prevent="switchSurface('/workspace')"
      >
        User Workspace →
      </a>
      <a
        v-else
        class="shell-button shell-button--secondary surface-page-btn"
        href="/admin"
        @click.prevent="switchSurface('/admin')"
      >
        Node Diagnostics →
      </a>
    </template>
    <router-view />
  </ProductShell>
</template>

<style scoped>
.surface-switch-pill {
  min-height: 2.5rem;
  padding: 0.35rem 0.7rem;
  display: inline-flex;
  align-items: center;
  white-space: nowrap;
  color: var(--shell-night-ink);
  background: var(--shell-night-raised);
  border: 1px solid var(--shell-night-line-strong);
  border-radius: var(--shell-radius-sm);
  font-size: 0.76rem;
  font-weight: 760;
  text-decoration: none;
}
.surface-switch-pill:hover {
  background: color-mix(in srgb, var(--shell-accent-teal) 26%, var(--shell-night-raised));
}
.surface-switch-pill:focus-visible {
  outline: 3px solid var(--shell-focus-on-dark);
  outline-offset: 3px;
}
.surface-switch-pill__short {
  display: none;
}
.surface-page-btn {
  text-decoration: none;
}
@media (max-width: 36rem) {
  .surface-switch-pill {
    padding: 0.25rem 0.45rem;
    font-size: 0.72rem;
  }
  .surface-switch-pill__full {
    display: none;
  }
  .surface-switch-pill__short {
    display: inline;
  }
}
</style>
