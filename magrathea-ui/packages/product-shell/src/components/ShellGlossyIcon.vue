<script setup lang="ts">
import { computed } from 'vue'

/**
 * Product-neutral glossy SVG icon renderer.
 *
 * Renders an adopted Magrathea forge-icons-v3 glossy/custom SVG served from the local
 * static-resource catalog. The catalog lives on the consuming product application (the
 * Object Storage admin app serves `/assets/forge-icons-v3/...`); the shell passes a
 * resolved `src` through `glossyIcons` in `ProductShell`. The shell itself never names
 * product-specific vocabulary or endpoint paths (REQ-ADMIN-015 static boundary).
 *
 * Icons are decorative in navigation (adjacent text labels carry the accessible name), so
 * the element is `aria-hidden` unless an explicit `label` is supplied.
 */
const props = withDefaults(defineProps<{
  src?: string
  label?: string
  size?: 'sm' | 'md' | 'lg'
}>(), { src: undefined, label: undefined, size: 'sm' })

const resolved = computed(() => props.src?.trim() || '')
</script>

<template>
  <img
    v-if="resolved"
    class="shell-glossy-icon"
    :class="`shell-glossy-icon--${size}`"
    :src="resolved"
    :alt="label || ''"
    :aria-hidden="label ? undefined : 'true'"
    :role="label ? 'img' : undefined"
  />
  <span v-else class="shell-glossy-icon shell-glossy-icon--fallback" :aria-hidden="'true'">•</span>
</template>

<style>
.shell-glossy-icon { display: block; flex: none; object-fit: contain; }
.shell-glossy-icon--sm { width: 1.25rem; height: 1.25rem; }
.shell-glossy-icon--md { width: 1.75rem; height: 1.75rem; }
.shell-glossy-icon--lg { width: 2.5rem; height: 2.5rem; }
.shell-glossy-icon--fallback { display: grid; place-items: center; border-radius: 0.25rem; color: var(--shell-text-muted); background: var(--shell-surface-subtle); }
@media (prefers-reduced-motion: reduce) { .shell-glossy-icon { transition: none; } }
</style>
