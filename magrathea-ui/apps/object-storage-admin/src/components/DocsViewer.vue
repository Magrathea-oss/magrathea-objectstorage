<template>
  <div class="docs-viewer">
    <div class="docs-header">
      <h2 class="docs-title">{{ decodeHtmlEntities(docData?.title) || $t('docs.title') }}</h2>
      <div class="docs-controls">
        <button class="shell-button shell-button--secondary" type="button" @click="router.push('/admin')">
          ← {{ $t('nav.dashboard') }}
        </button>
        <button class="shell-button" type="button" @click="refreshDocs">
          <ShellGlossyIcon :src="'/assets/forge-icons-v3/icons/custom/refresh.svg'" size="sm" />
          {{ $t('actions.refresh') }}
        </button>
      </div>
    </div>

    <div v-if="activeTab !== 'adr'" class="docs-tabs" role="tablist" aria-label="Documentation sections">
      <button
        v-for="tab in visibleTabs"
        :key="tab.id"
        type="button"
        role="tab"
        :aria-selected="activeTab === tab.id"
        class="docs-tab"
        :class="{ 'docs-tab--active': activeTab === tab.id }"
        @click="switchTab(tab.id)"
      >
        {{ tab.label }}
      </button>
    </div>

    <div v-if="loading" class="docs-loading" role="status">
      <span class="loading-spinner" aria-hidden="true"></span>
      <span>{{ $t('docs.loading') }}</span>
    </div>

    <div v-else-if="error" class="docs-error" role="alert">
      <span class="error-icon" aria-hidden="true">⚠</span>
      <span>{{ error }}</span>
      <button class="shell-button shell-button--secondary" type="button" @click="fetchDocs">{{ $t('actions.retry') }}</button>
    </div>

    <div v-else-if="docData" class="docs-gitbook-shell">
      <!-- Mobile Chapter Drawer Toggle -->
      <div v-if="chapterTree.length > 1" class="docs-mobile-bar">
        <button
          type="button"
          class="shell-button shell-button--secondary docs-mobile-toggle"
          :aria-expanded="mobileTreeOpen ? 'true' : 'false'"
          @click="mobileTreeOpen = !mobileTreeOpen"
        >
          ☰ Chapters ({{ activeChapterIndex + 1 }}/{{ chapterTree.length }})
        </button>
        <span class="docs-mobile-current">{{ activeChapter?.title }}</span>
      </div>

      <div class="docs-gitbook-grid" :class="{ 'docs-gitbook-grid--single': chapterTree.length <= 1 }">
        <!-- Lateral Collapsible Chapter Tree -->
        <aside
          v-if="chapterTree.length > 1"
          class="docs-sidebar"
          :class="{ 'docs-sidebar--open': mobileTreeOpen }"
          aria-label="Documentation chapter tree"
        >
          <div class="docs-filter-box">
            <input
              v-model="treeQuery"
              type="search"
              class="docs-filter-input"
              placeholder="Filter chapters & topics…"
              aria-label="Filter chapters and topics"
            />
          </div>

          <ul class="docs-tree">
            <li
              v-for="chapter in filteredChapterTree"
              :key="chapter.id"
              class="docs-tree-node"
              :class="{
                'is-expanded': isExpanded(chapter.id),
                'is-current': chapter.id === activeChapter?.id,
              }"
            >
              <div class="docs-tree-row">
                <button
                  v-if="chapter.children.length"
                  type="button"
                  class="docs-tree-chevron"
                  :aria-expanded="isExpanded(chapter.id) ? 'true' : 'false'"
                  :aria-label="`Toggle ${chapter.title}`"
                  @click="toggleExpand(chapter.id)"
                >
                  ▸
                </button>
                <span v-else class="docs-tree-spacer" aria-hidden="true"></span>
                <button
                  type="button"
                  class="docs-tree-chapter-btn"
                  :class="{ 'is-active': chapter.id === activeChapter?.id }"
                  @click="selectChapter(chapter.id, null)"
                >
                  {{ chapter.title }}
                </button>
              </div>

              <ul v-if="chapter.children.length && isExpanded(chapter.id)" class="docs-tree-children">
                <li v-for="sub in chapter.children" :key="sub.id">
                  <button
                    type="button"
                    class="docs-tree-sub-btn"
                    :class="{
                      'is-active': activeSubId === sub.id,
                      'docs-tree-sub-btn--nested': sub.depth > 1,
                    }"
                    @click="selectChapter(chapter.id, sub.id)"
                  >
                    {{ sub.title }}
                  </button>
                </li>
              </ul>
            </li>
          </ul>
        </aside>

        <!-- Single-Chapter Focused Reading Pane -->
        <article v-if="activeChapter" class="docs-content" @click="handleDocLinkClick">
          <header class="docs-chapter-header">
            <span v-if="chapterTree.length > 1" class="docs-chapter-kicker">
              Chapter {{ activeChapterIndex + 1 }} of {{ chapterTree.length }}
            </span>
            <h2 :id="activeChapter.id" class="docs-section-title">{{ activeChapter.title }}</h2>
          </header>

          <div class="docs-json">
            <DocBlockRenderer :blocks="activeChapter.section.blocks || []" />
          </div>

          <nav v-if="chapterTree.length > 1" class="docs-pager" aria-label="Chapter pagination">
            <button
              v-if="prevChapter"
              type="button"
              class="docs-pager-btn"
              @click="selectChapter(prevChapter.id, null)"
            >
              <span class="docs-pager-dir">← Previous</span>
              <strong>{{ prevChapter.title }}</strong>
            </button>
            <span v-else></span>

            <button
              v-if="nextChapter"
              type="button"
              class="docs-pager-btn docs-pager-btn--next"
              @click="selectChapter(nextChapter.id, null)"
            >
              <span class="docs-pager-dir">Next →</span>
              <strong>{{ nextChapter.title }}</strong>
            </button>
          </nav>
        </article>
      </div>
    </div>

    <div class="docs-footer">
      <span class="docs-info">{{ $t('docs.generated') }} — {{ lastUpdated }}</span>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, watch, nextTick } from 'vue'
import { useI18n } from 'vue-i18n'
import { useRouter, useRoute } from 'vue-router'
import { ShellGlossyIcon } from '@magrathea/product-shell'
import DocBlockRenderer from './DocBlockRenderer.vue'

const { t, locale } = useI18n()
const router = useRouter()
const route = useRoute()

const props = defineProps({
  initialDocType: {
    type: String,
    default: 'usermanual',
  },
})

const loading = ref(true)
const error = ref(null)
const docData = ref(null)
const lastUpdated = ref('')
const docCache = ref({})
const activeTab = ref(props.initialDocType)
const currentDocUrl = ref('')
const optionalAvailable = ref({})

const activeChapterId = ref('')
const activeChapterOrdinal = ref(0)
const activeSubId = ref('')
const expandedMap = ref({})
const treeQuery = ref('')
const mobileTreeOpen = ref(false)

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

function decodeHtmlEntities(input) {
  if (!input) return ''
  return String(input)
    .replace(/<[^>]+>/g, '')
    .replace(/&(?:amp|lt|gt|quot|#39|#8212|#8211|mdash|ndash);/g, (m) => ENTITY_MAP[m] || m)
}

function collectChildSections(blocks, depth = 1, acc = []) {
  if (!Array.isArray(blocks)) return acc
  for (const block of blocks) {
    if (block?.type === 'section' && block.id && block.title) {
      acc.push({
        id: block.id,
        title: decodeHtmlEntities(block.title),
        depth,
      })
      if (depth < 2 && Array.isArray(block.blocks)) {
        collectChildSections(block.blocks, depth + 1, acc)
      }
    }
  }
  return acc
}

const chapterTree = computed(() => {
  const sections = docData.value?.document?.sections || []
  return sections.map((section, idx) => ({
    index: idx,
    id: section.id || `chapter-${idx}`,
    title: decodeHtmlEntities(section.title) || `Section ${idx + 1}`,
    section,
    children: collectChildSections(section.blocks || []),
  }))
})

const filteredChapterTree = computed(() => {
  const q = treeQuery.value.trim().toLowerCase()
  if (!q) return chapterTree.value
  const out = []
  for (const ch of chapterTree.value) {
    const chMatches = ch.title.toLowerCase().includes(q)
    const matchingChildren = chMatches
      ? ch.children
      : ch.children.filter((sub) => sub.title.toLowerCase().includes(q))
    if (chMatches || matchingChildren.length > 0) {
      out.push({
        ...ch,
        children: matchingChildren,
      })
    }
  }
  return out
})

const activeChapterIndex = computed(() => {
  const idx = chapterTree.value.findIndex((c) => c.id === activeChapterId.value)
  return idx >= 0 ? idx : 0
})

const activeChapter = computed(() => chapterTree.value[activeChapterIndex.value] || null)
const prevChapter = computed(() =>
  activeChapterIndex.value > 0 ? chapterTree.value[activeChapterIndex.value - 1] : null,
)
const nextChapter = computed(() =>
  activeChapterIndex.value < chapterTree.value.length - 1
    ? chapterTree.value[activeChapterIndex.value + 1]
    : null,
)

function isExpanded(chapterId) {
  if (treeQuery.value.trim()) return true
  return Boolean(expandedMap.value[chapterId])
}

function toggleExpand(chapterId) {
  expandedMap.value = {
    ...expandedMap.value,
    [chapterId]: !expandedMap.value[chapterId],
  }
}

async function selectChapter(chapterId, subId) {
  const foundIdx = chapterTree.value.findIndex((c) => c.id === chapterId)
  if (foundIdx >= 0) {
    activeChapterOrdinal.value = foundIdx
  }
  activeChapterId.value = chapterId
  activeSubId.value = subId || ''
  expandedMap.value = {
    ...expandedMap.value,
    [chapterId]: true,
  }
  mobileTreeOpen.value = false
  await nextTick()
  if (subId) {
    const el = document.getElementById(subId)
    if (el) {
      el.scrollIntoView({ behavior: 'smooth', block: 'start' })
      return
    }
  }
}

function findOwnerChapterBySectionId(targetId) {
  for (const ch of chapterTree.value) {
    if (ch.id === targetId) return { chapterId: ch.id, subId: '' }
    if (findSectionInBlocks(ch.section.blocks, targetId)) {
      return { chapterId: ch.id, subId: targetId }
    }
  }
  return null
}

function normalizeDocLanguage(rawLocale) {
  const code = String(rawLocale || 'en')
  if (code === 'zh-CN' || code.toLowerCase().startsWith('zh')) return 'cn'
  const short = code.split('-')[0].toLowerCase()
  return ['en', 'it', 'es', 'de', 'cn'].includes(short) ? short : 'en'
}

const allTabs = [
  { id: 'usermanual', label: 'User Manual', url: (lang) => `/docs/index.${normalizeDocLanguage(lang)}.json`, optional: false },
  { id: 'arc42', label: 'Architecture (arc42)', url: () => '/docs/arc42.json', optional: false },
  { id: 'testreport', label: 'Test Report', url: () => '/docs/test-report.json', optional: false },
  { id: 'apidocs', label: 'Javadoc', url: () => '/docs/javadoc-json/index.json', optional: true },
  { id: 'clover', label: 'JaCoCo', url: () => '/docs/jacoco-json/dashboard.json', optional: true },
  { id: 'cucumber', label: 'Cucumber', url: () => '/docs/cucumber-json/overview-features.json', optional: true },
]

const visibleTabs = computed(() =>
  allTabs.filter((tab) => !tab.optional || optionalAvailable.value[tab.id] === true),
)

function getDocUrl(tabId) {
  if (tabId === 'adr') {
    const adrId = route.params.id
    return `/docs/adr/${adrId}.json`
  }
  const tab = allTabs.find((item) => item.id === tabId)
  if (!tab) return `/docs/index.${normalizeDocLanguage(locale.value)}.json`
  return tab.id === 'usermanual' ? tab.url(locale.value) : tab.url()
}

async function probeOptionalTabs() {
  const detected = {}
  await Promise.all(
    allTabs.filter((tab) => tab.optional).map(async (tab) => {
      try {
        const res = await fetch(tab.url(), { method: 'HEAD' })
        const ct = res.headers.get('content-type') || ''
        detected[tab.id] = res.ok && ct.includes('json')
      } catch {
        detected[tab.id] = false
      }
    }),
  )
  optionalAvailable.value = detected
}

watch(locale, () => {
  if (activeTab.value === 'usermanual') {
    void fetchDocs(true)
  }
})

async function fetchDocs(preserveOrdinal = false) {
  await loadJson(getDocUrl(activeTab.value), '', preserveOrdinal)
}

function switchTab(tabId) {
  activeTab.value = tabId
  activeChapterOrdinal.value = 0
  treeQuery.value = ''
  void fetchDocs(false)
}

function handleDocLinkClick(event) {
  const link = event.target.closest('a')
  if (!link) return
  const href = link.getAttribute('href')
  if (!href) return

  if (href.startsWith('#')) {
    const targetId = href.substring(1)
    const owner = findOwnerChapterBySectionId(targetId)
    if (owner) {
      event.preventDefault()
      void selectChapter(owner.chapterId, owner.subId)
    }
    return
  }

  if (href.startsWith('/docs/adr/')) {
    event.preventDefault()
    const adrId = href.replace('/docs/adr/', '').replace(/\/$/, '')
    router.push(`/admin/docs/adr/${adrId}`)
    return
  }

  const hrefNoHash = href.split('#')[0]
  if (!hrefNoHash.endsWith('.json')) return
  event.preventDefault()
  const hash = href.includes('#') ? href.substring(href.indexOf('#')) : ''
  let url = hrefNoHash
  if (!href.startsWith('/docs/') && !href.startsWith('http')) {
    if (currentDocUrl.value) {
      const base = currentDocUrl.value.startsWith('http')
        ? currentDocUrl.value
        : window.location.origin + currentDocUrl.value
      url = new URL(hrefNoHash, base).toString()
    } else {
      const baseUrl = getDocUrl(activeTab.value)
      const baseDir = baseUrl.substring(0, baseUrl.lastIndexOf('/') + 1)
      url = baseDir + hrefNoHash
    }
  }
  void loadJson(url, hash, false)
}

async function loadJson(url, hash = '', preserveOrdinal = false) {
  loading.value = true
  error.value = null
  try {
    const res = await fetch(url)
    if (!res.ok) throw new Error(`HTTP ${res.status}: ${res.statusText}`)
    const json = await res.json()
    docData.value = json
    lastUpdated.value = new Date().toLocaleString()
    currentDocUrl.value = url

    const tree = chapterTree.value
    if (hash) {
      const scrollId = hash.startsWith('#') ? hash.substring(1) : hash
      const owner = findOwnerChapterBySectionId(scrollId)
      if (owner) {
        await selectChapter(owner.chapterId, owner.subId)
        return
      }
    }
    if (tree.length > 0) {
      const idx = preserveOrdinal && activeChapterOrdinal.value < tree.length
        ? activeChapterOrdinal.value
        : 0
      const chosen = tree[idx]
      activeChapterId.value = chosen.id
      activeSubId.value = ''
      expandedMap.value = { [chosen.id]: true }
    }
  } catch (e) {
    error.value = e.message || t('errors.general')
  } finally {
    loading.value = false
  }
}

function refreshDocs() {
  const lang = normalizeDocLanguage(locale.value)
  delete docCache.value[lang]
  void fetchDocs(true)
}

function getDocSection(sectionId) {
  if (!docData.value?.document?.sections) return null
  const found = docData.value.document.sections.find((s) => s.id === sectionId)
  if (found) return found
  for (const section of docData.value.document.sections) {
    const sub = findSectionInBlocks(section.blocks, sectionId)
    if (sub) return sub
  }
  return null
}

function findSectionInBlocks(blocks, sectionId) {
  if (!blocks) return null
  for (const block of blocks) {
    if (block.type === 'section') {
      if (block.id === sectionId) return block
      const found = findSectionInBlocks(block.blocks, sectionId)
      if (found) return found
    }
  }
  return null
}

if (typeof window !== 'undefined') {
  window.__getDocSection = getDocSection
}

onMounted(() => {
  void probeOptionalTabs()
  void fetchDocs(false)
})
</script>

<style scoped>
.docs-viewer {
  display: grid;
  gap: var(--shell-space-4);
}
.docs-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: var(--shell-space-3);
}
.docs-title {
  margin: 0;
  font-size: var(--shell-text-lg);
  font-weight: 800;
  color: var(--shell-text);
}
.docs-controls {
  display: flex;
  flex-wrap: wrap;
  gap: var(--shell-space-2);
}
.docs-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: var(--shell-space-2);
  border-bottom: 1px solid var(--shell-border-strong);
  padding-bottom: var(--shell-space-2);
}
.docs-tab {
  min-height: 2.5rem;
  padding: 0.45rem 1rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface);
  color: var(--shell-text-muted);
  font-size: var(--shell-text-sm);
  font-weight: 700;
  cursor: pointer;
}
.docs-tab:hover {
  color: var(--shell-text);
  border-color: var(--shell-brand);
}
.docs-tab--active {
  background: var(--shell-brand);
  color: var(--shell-on-brand, #ffffff);
  border-color: var(--shell-brand);
}
.docs-loading {
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 0.75rem;
  padding: 3rem;
  color: var(--shell-text-muted);
}
.loading-spinner {
  width: 22px;
  height: 22px;
  border: 2px solid var(--shell-border-strong);
  border-top-color: var(--shell-brand);
  border-radius: 50%;
  animation: spin 0.8s linear infinite;
}
@keyframes spin {
  to { transform: rotate(360deg); }
}
.docs-error {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.75rem;
  padding: var(--shell-space-4);
  background: var(--shell-danger-soft);
  border: 1px solid var(--shell-danger);
  border-radius: var(--shell-radius-md);
  color: var(--shell-text);
}

/* GitBook Shell & Collapsible Chapter Tree */
.docs-gitbook-shell {
  display: grid;
  gap: var(--shell-space-3);
}
.docs-mobile-bar {
  display: none;
  align-items: center;
  gap: var(--shell-space-3);
  padding: 0.55rem 0.75rem;
  background: var(--shell-surface);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
}
.docs-mobile-current {
  font-size: var(--shell-text-sm);
  font-weight: 700;
  color: var(--shell-text-muted);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.docs-gitbook-grid {
  display: grid;
  grid-template-columns: 17.5rem minmax(0, 1fr);
  gap: var(--shell-space-4);
  align-items: start;
}
.docs-gitbook-grid--single {
  grid-template-columns: 1fr;
}
.docs-sidebar {
  position: sticky;
  top: 1rem;
  max-height: calc(100vh - 3rem);
  overflow-y: auto;
  padding: 0.9rem 0.75rem;
  background: var(--shell-surface);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-md);
}
.docs-filter-box {
  margin-bottom: 0.75rem;
  padding-bottom: 0.75rem;
  border-bottom: 1px solid var(--shell-border);
}
.docs-filter-input {
  width: 100%;
  box-sizing: border-box;
  padding: 0.45rem 0.65rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface-canvas);
  color: var(--shell-text);
  font-size: var(--shell-text-xs);
}
.docs-tree,
.docs-tree-children {
  list-style: none;
  margin: 0;
  padding: 0;
}
.docs-tree {
  display: grid;
  gap: 0.16rem;
}
.docs-tree-row {
  display: flex;
  align-items: flex-start;
  gap: 0.15rem;
}
.docs-tree-chevron {
  flex: 0 0 1.4rem;
  height: 1.8rem;
  padding: 0;
  border: none;
  border-radius: 4px;
  background: transparent;
  color: var(--shell-text-muted);
  font-size: 0.78rem;
  cursor: pointer;
  transition: transform 140ms ease;
}
.docs-tree-node.is-expanded > .docs-tree-row .docs-tree-chevron {
  transform: rotate(90deg);
}
.docs-tree-spacer {
  flex: 0 0 1.4rem;
}
.docs-tree-chapter-btn {
  flex: 1 1 auto;
  min-width: 0;
  padding: 0.42rem 0.55rem;
  border: none;
  border-radius: var(--shell-radius-sm);
  background: transparent;
  color: var(--shell-text);
  font-size: var(--shell-text-xs);
  font-weight: 700;
  line-height: 1.35;
  text-align: left;
  cursor: pointer;
}
.docs-tree-chapter-btn:hover {
  background: var(--shell-surface-canvas);
}
.docs-tree-chapter-btn.is-active {
  background: var(--shell-brand);
  color: var(--shell-on-brand, #ffffff);
}
.docs-tree-children {
  margin: 0.15rem 0 0.35rem 1.05rem;
  padding-left: 0.55rem;
  border-left: 1px solid var(--shell-border);
  display: grid;
  gap: 0.1rem;
}
.docs-tree-sub-btn {
  width: 100%;
  padding: 0.3rem 0.5rem;
  border: none;
  border-radius: 4px;
  background: transparent;
  color: var(--shell-text-muted);
  font-size: 0.77rem;
  font-weight: 600;
  line-height: 1.35;
  text-align: left;
  cursor: pointer;
}
.docs-tree-sub-btn--nested {
  padding-left: 1rem;
  font-size: 0.74rem;
}
.docs-tree-sub-btn:hover {
  color: var(--shell-text);
  background: var(--shell-surface-canvas);
}
.docs-tree-sub-btn.is-active {
  color: var(--shell-brand);
  background: var(--shell-surface-canvas);
  font-weight: 750;
}

.docs-content {
  min-width: 0;
  background: var(--shell-surface);
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-md);
  padding: clamp(1.2rem, 3vw, 2.25rem);
}
.docs-chapter-header {
  margin-bottom: 1.1rem;
  border-bottom: 1px solid var(--shell-border);
  padding-bottom: 0.75rem;
}
.docs-chapter-kicker {
  display: inline-block;
  margin-bottom: 0.35rem;
  font-size: var(--shell-text-xs);
  font-weight: 800;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  color: var(--shell-brand);
}
.docs-section-title {
  margin: 0;
  font-size: clamp(1.35rem, 2.4vw, 1.7rem);
  font-weight: 820;
  color: var(--shell-text);
}
.docs-json {
  line-height: 1.65;
}
.docs-pager {
  margin-top: 2rem;
  padding-top: 1.25rem;
  border-top: 1px solid var(--shell-border);
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: var(--shell-space-3);
}
.docs-pager-btn {
  padding: 0.85rem 1rem;
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 0.2rem;
  border: 1px solid var(--shell-border);
  border-radius: var(--shell-radius-sm);
  background: var(--shell-surface-canvas);
  color: var(--shell-text);
  text-align: left;
  cursor: pointer;
}
.docs-pager-btn:hover {
  border-color: var(--shell-brand);
}
.docs-pager-btn--next {
  align-items: flex-end;
  text-align: right;
}
.docs-pager-dir {
  font-size: var(--shell-text-xs);
  font-weight: 800;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--shell-brand);
}
.docs-pager-btn strong {
  font-size: var(--shell-text-sm);
}

@media (max-width: 60rem) {
  .docs-mobile-bar {
    display: flex;
  }
  .docs-gitbook-grid {
    grid-template-columns: 1fr;
  }
  .docs-sidebar {
    display: none;
    position: static;
    max-height: none;
  }
  .docs-sidebar--open {
    display: block;
  }
}

@media (max-width: 38rem) {
  .docs-pager {
    grid-template-columns: 1fr;
  }
  .docs-pager-btn--next {
    align-items: flex-start;
    text-align: left;
  }
}

.docs-footer {
  padding-top: var(--shell-space-2);
  border-top: 1px solid var(--shell-border);
  display: flex;
  justify-content: flex-end;
}
.docs-info {
  font-size: var(--shell-text-xs);
  color: var(--shell-text-muted);
}
</style>
