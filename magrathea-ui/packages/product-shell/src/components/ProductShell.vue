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
import { createNavigationSections } from '../presentation'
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
  navigationGroups?: readonly ProductNavigationGroup[]
  activeRoute?: string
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
const navigationSections = computed(() => props.navigationGroups.length || props.navigation.some((entry) => entry.groupId)
  ? createNavigationSections(props.navigation, props.navigationGroups)
  : [{ entries: props.navigation }])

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
          <section v-for="(section, sectionIndex) in navigationSections" :key="section.group?.id || `ungrouped-${sectionIndex}`" class="product-shell__nav-section">
            <header v-if="section.group" class="product-shell__nav-section-heading">
              <ShellGlossyIcon v-if="section.group.glossyIcon && glossyIcons[section.group.glossyIcon]" :src="glossyIcons[section.group.glossyIcon]" size="sm" />
              <ShellIcon v-else-if="section.group.icon" :name="section.group.icon" />
              <div class="product-shell__nav-section-heading-copy">
                <h2><slot name="navigation-group-label" :group="section.group">{{ section.group.labelKey }}</slot></h2>
                <p v-if="section.group.descriptionKey"><slot name="navigation-group-description" :group="section.group">{{ section.group.descriptionKey }}</slot></p>
              </div>
            </header>
            <ul>
              <li v-for="entry in section.entries" :key="entry.id">
                <a :href="entry.route" :aria-current="entry.route === activeRoute ? 'page' : undefined">
                  <span class="product-shell__nav-icon" aria-hidden="true"><ShellGlossyIcon v-if="entry.glossyIcon && glossyIcons[entry.glossyIcon]" :src="glossyIcons[entry.glossyIcon]" size="sm" /><ShellIcon v-else :name="entry.icon || 'overview'" /></span>
                  <span class="product-shell__nav-copy">
                    <span class="product-shell__nav-label"><slot name="navigation-label" :entry="entry">{{ entry.labelKey }}</slot></span>
                    <span v-if="entry.descriptionKey" class="product-shell__nav-description"><slot name="navigation-description" :entry="entry">{{ entry.descriptionKey }}</slot></span>
                  </span>
                  <span v-if="entry.status" class="product-shell__nav-status" :class="`product-shell__nav-status--${entry.status.tone || 'neutral'}`">
                    <slot name="navigation-status" :status="entry.status" :entry="entry">{{ entry.status.labelKey }}</slot>
                  </span>
                </a>
              </li>
            </ul>
          </section>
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
      <!-- Breadcrumbs context-bar below the header (matching the global-bar template) -->
      <div class="product-shell__context-bar">
        <nav v-if="breadcrumbs.length" class="product-shell__breadcrumbs" aria-label="Breadcrumb">
          <ol>
            <li v-for="(item, index) in breadcrumbs" :key="`${item.label}-${index}`">
              <a v-if="item.href && index < breadcrumbs.length - 1" :href="item.href">{{ item.label }}</a>
              <span v-else :aria-current="index === breadcrumbs.length - 1 ? 'page' : undefined">{{ item.label }}</span>
            </li>
          </ol>
        </nav>
      </div>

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

/* Global-bar header (no sidebar): brand + horizontal navigation + appearance/locale actions */
.product-shell__header { position: sticky; z-index: 30; top: 0; color: var(--shell-inverse-text); background: var(--shell-night); border-bottom: 1px solid var(--shell-inverse-border); box-shadow: 0 8px 24px rgb(0 0 0 / 13%); }
.product-shell__header-inner { width: min(100%, var(--shell-content-max)); min-height: 3.75rem; margin-inline: auto; padding: var(--shell-space-2) clamp(0.75rem, 2vw, 1.5rem); display: flex; flex-wrap: wrap; align-items: center; gap: var(--shell-space-3); }
.product-shell__identity { min-width: 0; display: inline-flex; align-items: center; gap: var(--shell-space-3); color: inherit; font-size: var(--shell-text-md); font-weight: 800; letter-spacing: -0.015em; text-decoration: none; }
.product-shell__name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.product-shell__mark, .product-shell__logo { width: 2rem; height: 2rem; flex: none; display: grid; place-items: center; border: 1px solid rgb(255 255 255 / 18%); border-radius: 0.6rem; color: var(--shell-on-brand); background: linear-gradient(145deg, var(--shell-accent-violet), var(--shell-accent-teal)); font-weight: 850; box-shadow: inset 0 1px rgb(255 255 255 / 22%); }
.product-shell__logo { object-fit: contain; background: #fff; }

/* Horizontal global navigation (replaces the sidebar/drawer). The nav is a flex row of sections;
   each section is a horizontal row of compact links (inline icon + label, no wide description) so
   links flow in horizontal rows, never one-per-row in narrow columns. Sections sit side by side on
   wide viewports and wrap to full-width rows on narrow viewports (no vertical column stack). */
.product-shell__navigation { align-self: stretch; min-width: 0; display: flex; flex-wrap: wrap; flex: 1 1 100%; order: 3; align-items: center; gap: var(--shell-space-3); }
.product-shell__nav-section { min-width: 0; display: flex; flex: 0 1 auto; flex-wrap: wrap; align-items: center; gap: var(--shell-space-2); }
.product-shell__nav-section-heading { min-width: 0; display: flex; align-items: center; gap: var(--shell-space-2); color: var(--shell-inverse-muted); }
.product-shell__nav-section-heading > .shell-icon { width: 1rem; flex: none; color: var(--shell-inverse-muted); }
.product-shell__nav-section-heading > .shell-glossy-icon { width: 1rem; height: 1rem; flex: none; }
.product-shell__nav-section-heading h2 { margin: 0; color: var(--shell-inverse-muted); font-size: var(--shell-text-xs); font-weight: 800; letter-spacing: 0.06em; text-transform: uppercase; }
.product-shell__nav-section-heading p { display: none; margin: 0; }
.product-shell__navigation ul { min-width: 0; display: flex; flex: 1 1 auto; flex-wrap: wrap; align-items: center; gap: var(--shell-space-1); padding: 0; margin: 0; list-style: none; }
.product-shell__navigation li { min-width: 0; flex: 0 1 auto; }
.product-shell__navigation a { min-width: 0; min-height: 2.75rem; display: inline-flex; align-items: center; gap: var(--shell-space-2); padding: 0.3rem 0.58rem; white-space: nowrap; color: var(--shell-inverse-text); border-bottom: 2px solid transparent; font-size: var(--shell-text-sm); font-weight: 700; text-decoration: none; }
.product-shell__navigation a:hover { color: var(--shell-night-ink); background: var(--shell-night-raised); border-bottom-color: transparent; }
.product-shell__navigation a[aria-current='page'] { color: var(--shell-night-ink); background: color-mix(in srgb, var(--shell-accent-violet) 18%, transparent); border-bottom-color: var(--shell-accent-teal); }
.product-shell__nav-icon { width: 1.125rem; height: 1.125rem; display: grid; place-items: center; flex: none; color: var(--shell-inverse-muted); }
.product-shell__nav-icon .shell-icon { width: 1rem; height: 1rem; }
.product-shell__nav-icon .shell-glossy-icon { width: 1.125rem; height: 1.125rem; }
.product-shell__navigation a[aria-current='page'] .product-shell__nav-icon { color: var(--shell-night-ink); }
.product-shell__nav-copy { min-width: 0; display: inline-flex; align-items: baseline; gap: var(--shell-space-2); }
.product-shell__nav-label { font-size: var(--shell-text-sm); font-weight: 700; }
.product-shell__nav-description { display: none; color: var(--shell-inverse-muted); font-size: 0.7rem; line-height: 1.3; }
.product-shell__nav-status { flex: none; color: var(--shell-inverse-muted); font-size: 0.67rem; font-weight: 800; }
.product-shell__nav-status::before { content: ''; width: 0.42rem; height: 0.42rem; display: inline-block; margin-right: var(--shell-space-1); background: currentColor; border-radius: 50%; }
.product-shell__nav-status--positive { color: color-mix(in srgb, var(--shell-positive) 65%, var(--shell-night-ink)); }.product-shell__nav-status--warning { color: color-mix(in srgb, var(--shell-warning) 70%, var(--shell-night-ink)); }.product-shell__nav-status--critical { color: color-mix(in srgb, var(--shell-danger) 65%, var(--shell-night-ink)); }.product-shell__nav-status--info { color: color-mix(in srgb, var(--shell-info) 65%, var(--shell-night-ink)); }.product-shell__nav-status--unavailable { color: color-mix(in srgb, var(--shell-inverse-muted) 60%, var(--shell-night-ink)); }

.product-shell__header-actions { margin-left: auto; min-width: 0; order: 2; display: flex; align-items: center; gap: var(--shell-space-2); }
.product-shell__control { position: relative; min-height: 2.75rem; display: inline-flex; align-items: center; color: var(--shell-inverse-muted); }
.product-shell__control > .shell-icon { position: absolute; left: 0.7rem; z-index: 1; width: 1rem; pointer-events: none; }
.product-shell__control select { width: auto; max-width: 9rem; min-height: 2.75rem; padding: 0.45rem 1.8rem 0.45rem 2.1rem; color: var(--shell-inverse-text); background: var(--shell-night-raised); border: 1px solid var(--shell-inverse-border); border-radius: var(--shell-radius-sm); }
.product-shell__locale:not(:has(.shell-icon)) select { padding-left: 0.7rem; }

.product-shell__main { width: min(100%, var(--shell-content-max)); min-width: 0; margin-inline: auto; padding: clamp(1.25rem, 4vw, 3rem); }
.product-shell__context-bar { min-width: 0; min-height: 2.5rem; margin-bottom: var(--shell-space-4); padding: 0.22rem 0; display: flex; align-items: center; border-bottom: 1px solid var(--shell-border-strong); }
.product-shell__breadcrumbs ol { display: flex; flex-wrap: wrap; gap: var(--shell-space-2); padding: 0; margin: 0; color: var(--shell-text-muted); list-style: none; font-size: var(--shell-text-sm); }
.product-shell__breadcrumbs li + li::before { content: '/'; margin-right: var(--shell-space-2); color: var(--shell-border-strong); }
.product-shell__breadcrumbs a { color: var(--shell-brand); font-weight: 700; }

.product-shell__extension-errors { display: grid; gap: var(--shell-space-3); margin-bottom: var(--shell-space-5); }
.product-shell__extension-error { display: grid; grid-template-columns: auto minmax(0, 1fr) auto; align-items: center; gap: var(--shell-space-3); padding: var(--shell-space-4); color: var(--shell-danger); background: var(--shell-danger-soft); border: 1px solid color-mix(in srgb, var(--shell-danger) 55%, var(--shell-border)); border-radius: var(--shell-radius); }
.product-shell__extension-error p { min-width: 0; margin: 0; overflow-wrap: anywhere; color: var(--shell-text); font-weight: 700; }
.product-shell__page-header { display: flex; flex-wrap: wrap; align-items: end; justify-content: space-between; gap: var(--shell-space-5); margin-bottom: var(--shell-space-6); padding-bottom: var(--shell-space-5); border-bottom: 1px solid var(--shell-border); }
.product-shell__page-header h1 { max-width: 26ch; margin: 0; overflow-wrap: anywhere; font-size: var(--shell-text-xl); font-weight: 800; line-height: 1.08; letter-spacing: -0.035em; }
.product-shell__page-header p:not(.product-shell__eyebrow) { max-width: 68ch; margin: var(--shell-space-3) 0 0; color: var(--shell-text-muted); line-height: 1.6; }
.product-shell__eyebrow { margin: 0 0 var(--shell-space-2); color: var(--shell-brand); font-size: var(--shell-text-xs); font-weight: 800; letter-spacing: 0.13em; text-transform: uppercase; }
.product-shell__page-actions { min-width: 0; display: flex; flex-wrap: wrap; gap: var(--shell-space-2); }

.product-shell__navigation a:focus-visible, .product-shell__identity:focus-visible, .product-shell__control select:focus-visible { outline: 3px solid var(--shell-focus-on-dark); outline-offset: 3px; box-shadow: 0 0 0 1px var(--shell-night-deep); }

@media (max-width: 30rem) {
  .product-shell__name { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0, 0, 0, 0); white-space: nowrap; border: 0; }
  .product-shell__header-inner { gap: var(--shell-space-2); padding-inline: var(--shell-space-3); }
  .product-shell__navigation a, .product-shell__identity { min-height: 2.75rem; }
  .product-shell__nav-section { flex: 1 1 100%; }
  .product-shell__control select { width: 4.6rem; padding-left: 0.55rem; }
  .product-shell__control > .shell-icon { display: none; }
  .product-shell__extension-error { grid-template-columns: auto minmax(0, 1fr); }
  .product-shell__extension-error .shell-button { grid-column: 1 / -1; width: 100%; }
}



@media (min-width: 75rem) {
  .product-shell__nav-section-heading-copy { display: contents; }
}

@media (forced-colors: active) {
  .product-shell { background-image: none; }
  .product-shell__header, .product-shell__context-bar, .product-shell__extension-error { border: 1px solid CanvasText; }
  .product-shell__navigation a[aria-current='page'] { outline: 2px solid Highlight; outline-offset: -2px; }
  .product-shell__mark, .product-shell__nav-icon { border: 1px solid ButtonText; }
  .product-shell__nav-status::before { border: 1px solid currentColor; }
}

@media (prefers-reduced-motion: reduce) { .product-shell__skip { transition: none; } }
</style>
