<template>
  <template v-for="(block, bi) in blocks" :key="bi">
    <p v-if="block.type === 'paragraph'" class="docs-paragraph" v-html="block.html"></p>

    <div v-else-if="block.type === 'code'" class="docs-code" v-html="block.html"></div>

    <div
      v-else-if="block.type === 'admonition'"
      class="docs-admonition"
      :class="`docs-admonition--${String(block.admonitionType || 'NOTE').toLowerCase()}`"
    >
      <strong class="docs-admonition-label">{{ block.admonitionType || 'NOTE' }}</strong>
      <div v-if="block.html" class="docs-admonition-body" v-html="block.html"></div>
      <DocBlockRenderer v-if="block.blocks && block.blocks.length" :blocks="block.blocks" />
    </div>

    <div v-else-if="block.type === 'section'" class="docs-subsection">
      <h3 v-if="block.title" :id="block.id" class="docs-subsection-title">
        {{ decodeEntities(block.title) }}
      </h3>
      <DocBlockRenderer :blocks="block.blocks || []" />
    </div>

    <div v-else-if="block.type === 'list'" class="docs-list-wrapper">
      <ol v-if="block.style === 'arabic'" class="docs-list docs-list--ordered">
        <li v-for="(item, li) in (block.items || [])" :key="'ol'+li">
          <template v-if="typeof item === 'string'">{{ item }}</template>
          <span v-else-if="item.text !== undefined" v-html="item.text"></span>
          <DocBlockRenderer v-if="item && typeof item === 'object' && item.blocks && item.blocks.length" :blocks="item.blocks" />
        </li>
      </ol>
      <ul v-else class="docs-list">
        <li v-for="(item, li) in (block.items || [])" :key="'ul'+li">
          <template v-if="typeof item === 'string'">{{ item }}</template>
          <span v-else-if="item.text !== undefined" v-html="item.text"></span>
          <DocBlockRenderer v-if="item && typeof item === 'object' && item.blocks && item.blocks.length" :blocks="item.blocks" />
        </li>
      </ul>
    </div>

    <figure v-else-if="block.type === 'image'" class="docs-image">
      <img :src="block.src || extractSrc(block.html)" :alt="block.alt || ''" class="docs-image-img" loading="lazy" />
      <figcaption v-if="block.alt" class="docs-image-caption">{{ block.alt }}</figcaption>
    </figure>

    <div v-else-if="block.type === 'table'" class="docs-table-wrapper">
      <table class="docs-table">
        <thead v-if="block.headers && block.headers.length">
          <tr>
            <th
              v-for="(h, hi) in block.headers"
              :key="'h'+hi"
              :colspan="h.colspan || 1"
              :rowspan="h.rowspan || 1"
              v-html="h.text || h"
            ></th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="(row, ri) in (block.rows || [])" :key="'r'+ri">
            <td
              v-for="(cell, ci) in row"
              :key="'c'+ci"
              :colspan="cell.colspan || 1"
              :rowspan="cell.rowspan || 1"
              v-html="cell.text || cell"
            ></td>
          </tr>
        </tbody>
      </table>
    </div>
  </template>
</template>

<script>
export default {
  name: 'DocBlockRenderer',
}
</script>

<script setup>
defineProps({
  blocks: {
    type: Array,
    default: () => [],
  },
})

const ENTITY_MAP = {
  '&amp;': '&',
  '&lt;': '<',
  '&gt;': '>',
  '&quot;': '"',
  '&#39;': "'",
  '&#8212;': '—',
  '&#8211;': '–',
  '&mdash;': '—',
  '&ndash;': '–',
}

function decodeEntities(input) {
  if (!input) return ''
  return String(input)
    .replace(/<[^>]+>/g, '')
    .replace(/&(?:amp|lt|gt|quot|#39|#8212|#8211|mdash|ndash);/g, (m) => ENTITY_MAP[m] || m)
}

function extractSrc(html) {
  if (!html) return ''
  const match = html.match(/src="([^"]+)"/)
  return match ? match[1] : ''
}
</script>

<style scoped>
.docs-subsection {
  margin-top: 1.4rem;
  padding-top: 1.15rem;
  border-top: 1px solid var(--shell-border);
}
.docs-subsection:first-child {
  margin-top: 0;
  padding-top: 0;
  border-top: none;
}
.docs-subsection-title {
  font-size: 1.14rem;
  font-weight: 780;
  color: var(--shell-text);
  margin: 0 0 0.55em;
  scroll-margin-top: 2rem;
}
.docs-paragraph {
  margin: 0.65em 0;
  max-width: 74ch;
  color: var(--shell-text);
}
.docs-admonition {
  margin: 1rem 0;
  padding: 0.85rem 1.05rem;
  max-width: 74ch;
  border: 1px solid var(--shell-border);
  border-left: 4px solid var(--shell-brand);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface-canvas);
  color: var(--shell-text);
  font-size: var(--shell-text-sm);
}
.docs-admonition-label {
  display: block;
  margin-bottom: 0.25rem;
  font-size: var(--shell-text-xs);
  font-weight: 800;
  letter-spacing: 0.05em;
  color: var(--shell-brand);
}
.docs-table-wrapper {
  margin: 1.1em 0;
  overflow-x: auto;
}
.docs-table {
  border-collapse: collapse;
  width: 100%;
  font-size: var(--shell-text-sm);
}
.docs-table th,
.docs-table td {
  border: 1px solid var(--shell-border);
  padding: 0.6rem 0.85rem;
  text-align: left;
}
.docs-table th {
  background: var(--shell-surface-canvas);
  font-weight: 750;
  color: var(--shell-text);
}
.docs-table td {
  color: var(--shell-text);
}
.docs-list {
  padding-left: 1.5em;
  margin: 0.6em 0;
  max-width: 74ch;
}
.docs-list li {
  margin: 0.4em 0;
  color: var(--shell-text);
}
.docs-code {
  margin: 1em 0;
  overflow-x: auto;
  background: var(--shell-surface-canvas);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  padding: 0.9rem 1rem;
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 0.84rem;
  line-height: 1.5;
  color: var(--shell-text);
}
.docs-image {
  margin: 1.3em 0 0.6em;
  padding: 0;
  background: transparent;
  border: none;
}
.docs-image-img {
  display: block;
  max-width: 100%;
  height: auto;
  border: none;
  border-radius: 0;
}
.docs-image-caption {
  margin-top: 0.35rem;
  padding: 0 0.35rem;
  color: var(--shell-text-muted);
  font-size: var(--shell-text-xs);
  font-weight: 600;
}
</style>
