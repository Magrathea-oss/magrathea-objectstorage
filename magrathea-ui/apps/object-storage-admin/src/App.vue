<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { ProductShell, createExtensionComposer, defaultProductIdentity } from '@magrathea/product-shell'
import { createObjectStorageExtension, objectStorageEnglishMessages } from '@magrathea/object-storage-extension'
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
const extension = createObjectStorageExtension()
const composer = props.extensionComposer || createExtensionComposer([extension])
const composition = ref(composer.snapshot())
const selectedLocale = ref(supportedLocales.some(({ locale }) => locale === props.initialLocale) ? props.initialLocale : 'en')
const selectedAppearance = ref(['system', 'light', 'dark'].includes(props.initialAppearance) ? props.initialAppearance : 'system')
const extensionReady = computed(() => composition.value.extensionLoadStates.length === 0)
const navigationGroups = computed(() => extensionReady.value ? (extension.navigationGroups || []) : (composition.value.navigationGroups || []))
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
})
const allNavigation = computed(() => [
  ...(extensionReady.value ? (extension.navigation || []) : composition.value.navigation),
  { id: 'documentation', route: '/admin/docs', labelKey: 'objectStorage.nav.documentation',
    descriptionKey: 'objectStorage.nav.descriptions.documentation', groupId: 'configuration', icon: 'documentation', glossyIcon: 'docs', order: 100 },
])
const primaryNavigation = Object.freeze([
  { id: 'global-dashboard', route: '/admin', labelKey: 'objectStorage.nav.primary.dashboard', icon: 'overview', glossyIcon: 'object', order: 10 },
  { id: 'global-operations', route: '/admin/backend-status', labelKey: 'objectStorage.nav.primary.operations', icon: 'activity', glossyIcon: 'health', order: 20 },
  { id: 'global-storage', route: '/admin/storage-policies', labelKey: 'objectStorage.nav.primary.storage', icon: 'layers', glossyIcon: 'storage', order: 30 },
  { id: 'global-administration', route: '/admin/storage-policies/validate', labelKey: 'objectStorage.nav.primary.administration', icon: 'settings', glossyIcon: 'settings', order: 40 },
  { id: 'global-documentation', route: '/admin/docs', labelKey: 'objectStorage.nav.primary.documentation', icon: 'documentation', glossyIcon: 'docs', order: 50 },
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
  documentation: 'Generated product, architecture, test, and API documentation.',
}
const kind = computed(() => String(route.meta.kind || 'dashboard'))
const pageTitle = computed(() => ({
  dashboard: 'Admin dashboard', backend: 'Backend status', policies: 'Storage policies',
  'policy-detail': String(route.params.id || 'Storage policy'), 'policy-validation': 'Validate a policy proposal',
  devices: 'Storage devices', 'device-detail': String(route.params.id || 'Storage device'),
  'disk-sets': 'Disk-set topology', 'disk-set-detail': String(route.params.id || 'Disk set'),
  capacity: 'Bucket capacity lookup', 'capacity-detail': `Capacity: ${String(route.params.bucket || '')}`,
  'data-hygiene': 'Data hygiene', observability: 'Observability', diagnostics: 'S3 HeadObject diagnostic',
  documentation: 'Documentation',
}[kind.value] || 'Object Storage administration'))
const pageDescription = computed(() => descriptions[kind.value] || 'Admin Control Plane evidence.')
const documentPageTitle = computed(() => adminDocumentTitleForRoute(route))
const activeNavigationEntry = computed(() => [...allNavigation.value]
  .sort((left, right) => right.route.length - left.route.length)
  .find((item) => route.path === item.route || (item.route !== '/admin' && route.path.startsWith(`${item.route}/`))))
const activeRoute = computed(() => activeNavigationEntry.value?.route)
const activePrimaryRoute = computed(() => {
  if (activeNavigationEntry.value?.id === 'dashboard') return '/admin'
  if (activeNavigationEntry.value?.id === 'documentation') return '/admin/docs'
  return ({ health: '/admin/backend-status', storage: '/admin/storage-policies', configuration: '/admin/storage-policies/validate' })[activeNavigationEntry.value?.groupId]
})
const secondaryNavigation = computed(() => {
  const entry = activeNavigationEntry.value
  if (!entry?.groupId || entry.id === 'dashboard' || entry.id === 'documentation') return []
  return allNavigation.value.filter((candidate) => candidate.groupId === entry.groupId && !['dashboard', 'documentation'].includes(candidate.id))
})
const secondaryNavigationLabel = computed(() => {
  const group = navigationGroups.value.find((candidate) => candidate.id === activeNavigationEntry.value?.groupId)
  return group ? `${navigationLabel(group.labelKey)} navigation` : 'Section navigation'
})
const breadcrumbs = computed(() => {
  const crumbs = [{ label: 'Dashboard', href: '/admin' }]
  if (route.path === '/admin') return []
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
    :identity="{ ...defaultProductIdentity, name: 'Magrathea Object Storage', accessibleName: 'Magrathea Object Storage administration', mark: 'OS', logoUrl: '/assets/magrathea-orbit.svg' }"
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
    <router-view />
  </ProductShell>
</template>
