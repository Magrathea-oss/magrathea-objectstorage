<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import type {
  AppearancePreference,
  BrandTokenOverrides,
  LocaleRegistration,
  ProductIdentity,
  ProductNavigationEntry,
  ProductNavigationGroup,
} from '../contracts'
import type { ExtensionLoadState } from '../composition'
import { resolveBrandTokens, resolveProductIdentity } from '../identity'
import type { ProductShellLabels, ShellBreadcrumb } from '../presentation'
import ShellIcon from './ShellIcon.vue'
import ShellGlossyIcon from './ShellGlossyIcon.vue'

const defaultLabels: ProductShellLabels = Object.freeze({
  skipToMain: 'Skip to main content',
  primaryNavigation: 'Primary navigation',
  openNavigation: 'Open navigation',
  closeNavigation: 'Close navigation',
  menu: 'Menu',
  explore: 'Explore',
  workspace: 'Workspace',
  location: 'Location',
  locale: 'Language',
  appearance: 'Appearance',
  systemAppearance: 'System',
  lightAppearance: 'Light',
  darkAppearance: 'Dark',
  retry: 'Try again',
  extensionLoadError: (extensionName: string) => `The ${extensionName} extension could not be loaded.`,
})

const props = withDefaults(defineProps<{
  identity?: Partial<ProductIdentity>
  brandTokens?: BrandTokenOverrides
  labels?: Partial<ProductShellLabels>
  navigation?: readonly ProductNavigationEntry[]
  /** @deprecated Group metadata belongs to contextual navigation owned by the product. */
  navigationGroups?: readonly ProductNavigationGroup[]
  activeRoute?: string
  secondaryNavigation?: readonly ProductNavigationEntry[]
  secondaryActiveRoute?: string
  secondaryNavigationLabel?: string
  breadcrumbs?: readonly ShellBreadcrumb[]
  pageTitle: string
  pageDescription?: string
  locales?: readonly LocaleRegistration[]
  selectedLocale?: string
  appearance?: AppearancePreference
  showAppearanceControl?: boolean
  /** Optional adopted glossy/custom icon catalog (key -> local asset path). Product-owned. */
  glossyIcons?: Readonly<Record<string, string>>
  extensionLoadStates?: readonly ExtensionLoadState[]
}>(), {
  identity: undefined,
  brandTokens: undefined,
  labels: undefined,
  navigation: () => [],
  navigationGroups: () => [],
  activeRoute: undefined,
  secondaryNavigation: () => [],
  secondaryActiveRoute: undefined,
  secondaryNavigationLabel: 'Section navigation',
  breadcrumbs: () => [],
  pageDescription: undefined,
  locales: () => [],
  selectedLocale: 'en',
  appearance: 'system',
  showAppearanceControl: false,
  glossyIcons: () => ({}),
  extensionLoadStates: () => [],
})

const emit = defineEmits<{
  localeChange: [locale: string]
  appearanceChange: [appearance: AppearancePreference]
  retryExtension: [extensionId: string]
}>()

const logoFailed = ref(false)
const identity = computed(() => resolveProductIdentity({ identity: props.identity }))
const brandStyle = computed(() => resolveBrandTokens(props.brandTokens))
const labels = computed<ProductShellLabels>(() => ({ ...defaultLabels, ...props.labels }))
const failedExtensions = computed(() => props.extensionLoadStates.filter((state) => state.status === 'error'))

watch(() => identity.value.logoUrl, () => { logoFailed.value = false })

function selectLocale(event: Event): void {
  emit('localeChange', (event.target as HTMLSelectElement).value)
}

function selectAppearance(event: Event): void {
  emit('appearanceChange', (event.target as HTMLSelectElement).value as AppearancePreference)
}
</script>

<template>
  <div class="product-shell" :style="brandStyle" :data-appearance="appearance">
    <a class="product-shell__skip" href="#main-content">{{ labels.skipToMain }}</a>

    <!-- Global-bar header (no sidebar): brand + horizontal global navigation + appearance/locale actions -->
    <header class="product-shell__header">
      <div class="product-shell__header-inner">
        <a class="product-shell__identity" href="/" :aria-label="`${identity.accessibleName} home`">
          <img v-if="identity.logoUrl && !logoFailed" class="product-shell__logo" :src="identity.logoUrl" alt="" @error="logoFailed = true">
          <span v-else class="product-shell__mark" aria-hidden="true">{{ identity.mark || 'M' }}</span>
          <span class="product-shell__name">{{ identity.name }}</span>
        </a>

        <nav id="primary-navigation" class="product-shell__navigation" :aria-label="labels.primaryNavigation">
          <ul>
            <li v-for="entry in navigation" :key="entry.id">
              <a :href="entry.route" :aria-current="entry.route === activeRoute ? 'page' : undefined">
                <span class="product-shell__nav-icon" aria-hidden="true"><ShellGlossyIcon v-if="entry.glossyIcon && glossyIcons[entry.glossyIcon]" :src="glossyIcons[entry.glossyIcon]" size="sm" /><ShellIcon v-else :name="entry.icon || 'overview'" /></span>
                <span class="product-shell__nav-label"><slot name="navigation-label" :entry="entry">{{ entry.labelKey }}</slot></span>
              </a>
            </li>
          </ul>
        </nav>

        <div class="product-shell__header-actions">
          <slot name="header-actions" />
          <label v-if="showAppearanceControl" class="product-shell__control">
            <span class="shell-sr-only">{{ labels.appearance }}</span>
            <ShellIcon :name="appearance === 'light' ? 'sun' : appearance === 'dark' ? 'moon' : 'system'" />
            <select :value="appearance" :aria-label="labels.appearance" @change="selectAppearance">
              <option value="system">{{ labels.systemAppearance }}</option>
              <option value="light">{{ labels.lightAppearance }}</option>
              <option value="dark">{{ labels.darkAppearance }}</option>
            </select>
          </label>
          <label v-if="locales.length" class="product-shell__control product-shell__locale">
            <span class="shell-sr-only">{{ labels.locale }}</span>
            <select :value="selectedLocale" :aria-label="labels.locale" @change="selectLocale">
              <option v-for="locale in locales" :key="locale.locale" :value="locale.locale" :lang="locale.documentLanguage || locale.locale">
                {{ locale.localizedName }}
              </option>
            </select>
          </label>
        </div>
      </div>
    </header>

    <main id="main-content" class="product-shell__main" tabindex="-1">
      <!-- The context bar exists only when it carries breadcrumb context. -->
      <div v-if="breadcrumbs.length" class="product-shell__context-bar">
        <span class="product-shell__context-mark" aria-hidden="true"></span>
        <span class="product-shell__context-label">{{ labels.location }}</span>
        <nav class="product-shell__breadcrumbs" aria-label="Breadcrumb">
          <ol>
            <li v-for="(item, index) in breadcrumbs" :key="`${item.label}-${index}`">
              <a v-if="item.href && index < breadcrumbs.length - 1" :href="item.href">{{ item.label }}</a>
              <span v-else :aria-current="index === breadcrumbs.length - 1 ? 'page' : undefined">{{ item.label }}</span>
            </li>
          </ol>
        </nav>
      </div>

      <nav v-if="secondaryNavigation.length" class="product-shell__section-navigation" :aria-label="secondaryNavigationLabel">
        <ul>
          <li v-for="entry in secondaryNavigation" :key="entry.id">
            <a :href="entry.route" :aria-current="entry.route === secondaryActiveRoute ? 'page' : undefined">
              <span class="product-shell__section-nav-icon" aria-hidden="true"><ShellGlossyIcon v-if="entry.glossyIcon && glossyIcons[entry.glossyIcon]" :src="glossyIcons[entry.glossyIcon]" size="sm" /><ShellIcon v-else :name="entry.icon || 'overview'" /></span>
              <span><slot name="secondary-navigation-label" :entry="entry">{{ entry.labelKey }}</slot></span>
            </a>
          </li>
        </ul>
      </nav>

      <section v-if="failedExtensions.length" class="product-shell__extension-errors" aria-label="Extension status">
        <div v-for="failure in failedExtensions" :key="failure.extensionId" class="product-shell__extension-error" role="alert">
          <ShellIcon name="error" />
          <p>{{ labels.extensionLoadError(failure.messageParameters.extension) }}</p>
          <button class="shell-button shell-button--secondary" type="button" @click="emit('retryExtension', failure.extensionId)">{{ labels.retry }}</button>
        </div>
      </section>

      <div class="product-shell__page-header">
        <div>
          <p class="product-shell__eyebrow">{{ labels.workspace }}</p>
          <h1>{{ pageTitle }}</h1>
          <p v-if="pageDescription">{{ pageDescription }}</p>
        </div>
        <div v-if="$slots['page-actions']" class="product-shell__page-actions"><slot name="page-actions" /></div>
      </div>
      <slot />
    </main>
  </div>
</template>

<style>
.product-shell { width: 100%; min-width: 0; min-height: 100vh; overflow-x: clip; color: var(--shell-text); background-color: var(--shell-surface-canvas); background-image: linear-gradient(color-mix(in srgb, var(--shell-accent-violet) 3%, transparent) 1px, transparent 1px), linear-gradient(90deg, color-mix(in srgb, var(--shell-accent-teal) 3%, transparent) 1px, transparent 1px), radial-gradient(circle at 90% 8%, color-mix(in srgb, var(--shell-accent-violet) 8%, transparent), transparent 24rem); background-size: 32px 32px, 32px 32px, auto; }
.product-shell__skip { position: fixed; z-index: 100; top: var(--shell-space-3); left: var(--shell-space-3); padding: var(--shell-space-3) var(--shell-space-4); color: var(--shell-on-brand); background: var(--shell-focus); border-radius: var(--shell-radius-sm); font-weight: 750; transform: translateY(-160%); transition: transform var(--shell-motion-fast); }
.product-shell__skip:focus { transform: translateY(0); }

/* Template-conformant global bar: one compact brand/navigation/action row. */
.product-shell__header { position: relative; z-index: 30; color: var(--shell-inverse-text); background: var(--shell-night); border-bottom: 1px solid var(--shell-inverse-border); }
.product-shell__header-inner { width: min(100%, var(--shell-content-max)); min-height: 3rem; margin-inline: auto; padding: 0.25rem clamp(0.75rem, 2vw, 1.5rem); display: flex; align-items: center; gap: var(--shell-space-3); }
.product-shell__identity { min-width: 0; min-height: 2.5rem; display: inline-flex; align-items: center; gap: var(--shell-space-2); color: inherit; font-size: 0.94rem; font-weight: 800; letter-spacing: 0.025em; text-decoration: none; }
.product-shell__name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.product-shell__mark { width: 2rem; height: 2rem; flex: none; display: grid; place-items: center; border: 1px solid rgb(255 255 255 / 18%); border-radius: 0.6rem; color: var(--shell-on-brand); background: linear-gradient(145deg, var(--shell-accent-violet), var(--shell-accent-teal)); font-weight: 850; }
.product-shell__logo { width: 2rem; height: 2rem; flex: none; object-fit: contain; }

/* Only high-level destinations belong in the global bar. On narrower viewports the one-row strip
   moves below brand/actions and scrolls within itself instead of growing into a mega-menu. */
.product-shell__navigation { align-self: stretch; min-width: 0; display: flex; align-items: center; overflow-x: auto; overscroll-behavior-inline: contain; scrollbar-width: thin; }
.product-shell__navigation ul { min-width: max-content; display: flex; align-items: stretch; gap: var(--shell-space-1); padding: 0; margin: 0; list-style: none; }
.product-shell__navigation li { display: flex; flex: none; }
.product-shell__navigation a { min-height: 2.5rem; display: inline-flex; align-items: center; gap: 0.42rem; padding: 0.3rem 0.58rem; white-space: nowrap; color: var(--shell-inverse-text); border-bottom: 2px solid transparent; font-size: 0.76rem; font-weight: 760; text-decoration: none; }
.product-shell__navigation a:hover { color: var(--shell-night-ink); background: var(--shell-night-raised); }
.product-shell__navigation a[aria-current='page'] { color: var(--shell-night-ink); background: color-mix(in srgb, var(--shell-accent-violet) 18%, transparent); border-bottom-color: var(--shell-accent-teal); }
.product-shell__nav-icon { width: 1.125rem; height: 1.125rem; display: grid; place-items: center; flex: none; color: var(--shell-inverse-muted); }
.product-shell__nav-icon .shell-icon { width: 1rem; height: 1rem; }
.product-shell__nav-icon .shell-glossy-icon { width: 1.125rem; height: 1.125rem; }
.product-shell__navigation a[aria-current='page'] .product-shell__nav-icon { color: var(--shell-night-ink); }
.product-shell__nav-label { font-size: inherit; font-weight: inherit; }

.product-shell__header-actions { margin-left: auto; min-width: 0; display: flex; align-items: center; gap: var(--shell-space-2); }
.product-shell__control { position: relative; min-height: 2.75rem; display: inline-flex; align-items: center; color: var(--shell-inverse-muted); }
.product-shell__control > .shell-icon { position: absolute; left: 0.7rem; z-index: 1; width: 1rem; pointer-events: none; }
.product-shell__control select { width: auto; max-width: 9rem; min-height: 2.75rem; padding: 0.45rem 1.8rem 0.45rem 2.1rem; color: var(--shell-inverse-text); background: var(--shell-night-raised); border: 1px solid var(--shell-inverse-border); border-radius: var(--shell-radius-sm); }
.product-shell__locale:not(:has(.shell-icon)) select { padding-left: 0.7rem; }

.product-shell__main { width: min(100%, var(--shell-content-max)); min-width: 0; margin-inline: auto; padding: 0.75rem clamp(1.25rem, 4vw, 3rem) 3rem; }
.product-shell__context-bar { min-width: 0; min-height: 2.5rem; margin-bottom: var(--shell-space-3); padding: 0.22rem 0; display: flex; align-items: center; gap: 0.55rem; border-bottom: 1px solid var(--shell-border-strong); }
.product-shell__context-mark { position: relative; width: 1.35rem; height: 1.35rem; flex: none; border: 1px solid var(--shell-border-strong); border-radius: var(--shell-radius-sm); background: var(--shell-brand-soft); }
.product-shell__context-mark::before, .product-shell__context-mark::after { position: absolute; border-radius: 999px; background: var(--shell-brand); content: ''; }
.product-shell__context-mark::before { width: 0.48rem; height: 0.14rem; top: 0.41rem; left: 0.38rem; }
.product-shell__context-mark::after { width: 0.14rem; height: 0.48rem; top: 0.38rem; left: 0.55rem; }
.product-shell__context-label { color: var(--shell-text-muted); font-size: var(--shell-text-xs); font-weight: 800; letter-spacing: 0.08em; text-transform: uppercase; }
.product-shell__breadcrumbs ol { display: flex; flex-wrap: wrap; gap: var(--shell-space-2); padding: 0; margin: 0; color: var(--shell-text-muted); list-style: none; font-size: var(--shell-text-sm); }
.product-shell__breadcrumbs li + li::before { content: '/'; margin-right: var(--shell-space-2); color: var(--shell-border-strong); }
.product-shell__breadcrumbs a { color: var(--shell-brand); font-weight: 700; }
.product-shell__section-navigation { min-width: 0; margin-bottom: var(--shell-space-5); overflow-x: auto; overscroll-behavior-inline: contain; border-bottom: 1px solid var(--shell-border-strong); scrollbar-width: thin; }
.product-shell__section-navigation ul { min-width: max-content; display: flex; align-items: stretch; gap: var(--shell-space-1); padding: 0; margin: 0; list-style: none; }
.product-shell__section-navigation li { display: flex; flex: none; }
.product-shell__section-navigation a { min-height: 2.75rem; display: inline-flex; align-items: center; gap: var(--shell-space-2); padding: 0.35rem 0.7rem; white-space: nowrap; color: var(--shell-text-muted); border-bottom: 3px solid transparent; font-size: var(--shell-text-sm); font-weight: 750; text-decoration: none; }
.product-shell__section-navigation a:hover { color: var(--shell-text); background: var(--shell-surface-raised); }
.product-shell__section-navigation a[aria-current='page'] { color: var(--shell-brand-strong); border-bottom-color: var(--shell-brand); }
.product-shell__section-nav-icon { width: 1.125rem; height: 1.125rem; display: grid; place-items: center; flex: none; }
.product-shell__section-nav-icon .shell-icon, .product-shell__section-nav-icon .shell-glossy-icon { width: 1.125rem; height: 1.125rem; }

.product-shell__extension-errors { display: grid; gap: var(--shell-space-3); margin-bottom: var(--shell-space-5); }
.product-shell__extension-error { display: grid; grid-template-columns: auto minmax(0, 1fr) auto; align-items: center; gap: var(--shell-space-3); padding: var(--shell-space-4); color: var(--shell-danger); background: var(--shell-danger-soft); border: 1px solid color-mix(in srgb, var(--shell-danger) 55%, var(--shell-border)); border-radius: var(--shell-radius); }
.product-shell__extension-error p { min-width: 0; margin: 0; overflow-wrap: anywhere; color: var(--shell-text); font-weight: 700; }
.product-shell__page-header { display: flex; flex-wrap: wrap; align-items: end; justify-content: space-between; gap: var(--shell-space-5); margin-bottom: var(--shell-space-6); padding-bottom: var(--shell-space-5); border-bottom: 1px solid var(--shell-border); }
.product-shell__page-header h1 { max-width: 26ch; margin: 0; overflow-wrap: anywhere; font-size: var(--shell-text-xl); font-weight: 800; line-height: 1.08; letter-spacing: -0.035em; }
.product-shell__page-header p:not(.product-shell__eyebrow) { max-width: 68ch; margin: var(--shell-space-3) 0 0; color: var(--shell-text-muted); line-height: 1.6; }
.product-shell__eyebrow { margin: 0 0 var(--shell-space-2); color: var(--shell-brand); font-size: var(--shell-text-xs); font-weight: 800; letter-spacing: 0.13em; text-transform: uppercase; }
.product-shell__page-actions { min-width: 0; display: flex; flex-wrap: wrap; gap: var(--shell-space-2); }

.product-shell__navigation a:focus-visible, .product-shell__identity:focus-visible, .product-shell__control select:focus-visible { outline: 3px solid var(--shell-focus-on-dark); outline-offset: 3px; box-shadow: 0 0 0 1px var(--shell-night-deep); }
.product-shell__section-navigation a:focus-visible { outline: 3px solid var(--shell-focus); outline-offset: -3px; }

@media (max-width: 30rem) {
  .product-shell__name { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0, 0, 0, 0); white-space: nowrap; border: 0; }
  .product-shell__header-inner { gap: var(--shell-space-2); padding-inline: var(--shell-space-3); }
  .product-shell__navigation a, .product-shell__identity { min-height: 2.75rem; }
  .product-shell__control select { width: 4.6rem; padding-left: 0.55rem; }
  .product-shell__control > .shell-icon { display: none; }
  .product-shell__extension-error { grid-template-columns: auto minmax(0, 1fr); }
  .product-shell__extension-error .shell-button { grid-column: 1 / -1; width: 100%; }
}

@media (forced-colors: active) {
  .product-shell { background-image: none; }
  .product-shell__header, .product-shell__context-bar, .product-shell__extension-error { border: 1px solid CanvasText; }
  .product-shell__navigation a[aria-current='page'], .product-shell__section-navigation a[aria-current='page'] { outline: 2px solid Highlight; outline-offset: -2px; }
  .product-shell__mark, .product-shell__nav-icon, .product-shell__section-nav-icon { border: 1px solid ButtonText; }
}

@media (prefers-reduced-motion: reduce) { .product-shell__skip { transition: none; } }
</style>
