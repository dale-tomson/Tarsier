(function() {
'use strict';
function formatTime(isoStr) {
if (!isoStr) return '--';
try {
const d = new Date(isoStr);
if (isNaN(d.getTime())) return isoStr;
const pad = (n, len = 2) => String(n).padStart(len, '0');
const y = d.getUTCFullYear();
const m = pad(d.getUTCMonth() + 1);
const day = pad(d.getUTCDate());
const hh = pad(d.getUTCHours());
const mm = pad(d.getUTCMinutes());
const ss = pad(d.getUTCSeconds());
const ms = pad(d.getUTCMilliseconds(), 3);
return `${y}-${m}-${day} ${hh}:${mm}:${ss}.${ms}`;
} catch (e) {
return isoStr;
}
}
const MAX_HIGHLIGHT_MATCHES = 50;
const MAX_LINE_HIGHLIGHT_LEN = 2000;
const MAX_HIGHLIGHT_QUERY_LEN = 256;
const MAX_LOG_ENTRIES = 2000;
const MAX_POLL_PAGES = 10;
let cachedRegexKey = '';
let cachedRegex = null;
function compileHighlightRegex(query, isRegex) {
if (isRegex && query.length > MAX_HIGHLIGHT_QUERY_LEN) return null;
if (isRegex && /\([^)]*[+*][^)]*\)[+*{]/.test(query)) return null;
const key = (isRegex ? 'r:' : 'p:') + query;
if (key === cachedRegexKey && cachedRegex) return cachedRegex;
let re;
try {
if (isRegex) {
re = new RegExp(query, 'gi');
} else {
const escaped = query.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
re = new RegExp(escaped, 'gi');
}
} catch (e) {
return null;
}
cachedRegexKey = key;
cachedRegex = re;
return re;
}
function highlightSegments(line, query, isRegex) {
if (!query || !line) {
return [{ text: line, match: false }];
}
if (line.length > MAX_LINE_HIGHLIGHT_LEN) {
return [{ text: line, match: false }];
}
const re = compileHighlightRegex(query, isRegex);
if (!re) {
return [{ text: line, match: false }];
}
re.lastIndex = 0;
const segments = [];
let lastIndex = 0;
let match;
let matches = 0;
while ((match = re.exec(line)) !== null) {
if (matches >= MAX_HIGHLIGHT_MATCHES) {
break;
}
if (match.index > lastIndex) {
segments.push({ text: line.substring(lastIndex, match.index), match: false });
}
segments.push({ text: match[0], match: true });
lastIndex = re.lastIndex;
matches++;
if (match[0].length === 0) {
re.lastIndex++;
}
}
if (lastIndex < line.length) {
segments.push({ text: line.substring(lastIndex), match: false });
}
return segments.length > 0 ? segments : [{ text: line, match: false }];
}
function sortLatestFirst(entries) {
if (!Array.isArray(entries)) return [];
return entries.sort((a, b) => {
const tsA = (a && a.ts) || '';
const tsB = (b && b.ts) || '';
const msA = Date.parse(tsA);
const msB = Date.parse(tsB);
if (!isNaN(msA) && !isNaN(msB) && msA !== msB) {
return msA < msB ? 1 : -1;
}
if (tsA !== tsB) {
return tsA < tsB ? 1 : -1;
}
const idA = (a && a.id) || '';
const idB = (b && b.id) || '';
return idA < idB ? 1 : (idA > idB ? -1 : 0);
});
}
function extractLogsMeta(res) {
if (!res) {
return { hasMore: false, nextCursor: '', scannedBlocks: 0, fromCache: false };
}
return {
hasMore: !!(res.has_more !== undefined ? res.has_more : res.hasMore),
nextCursor: (res.next_cursor !== undefined ? res.next_cursor : res.nextCursor) || '',
scannedBlocks: (res.scanned_blocks !== undefined ? res.scanned_blocks : res.scannedBlocks) || 0,
fromCache: !!(res.from_cache !== undefined ? res.from_cache : res.fromCache)
};
}
window.LogsController = function(appStore) {
let fetchSeq = 0;
let pollSeq = 0;
let fetchAbort = null;
let pollAbort = null;
return {
sources: [],
selectedSource: '',
sourceDropdownOpen: false,
sourceSearchQuery: '',
highlightedSourceIndex: 0,
boundDocClickHandler: null,
query: '',
regex: false,
timeRange: '',
timeFrom: '',
timeTo: '',
level: '',
stream: '',
limit: 50,
entries: [],
loading: false,
error: null,
nextCursor: '',
hasMore: false,
scannedBlocks: 0,
fromCache: false,
polling: true,
pollTimer: null,
pollInterval: 3000,
pollInflight: false,
newLogsCount: 0,
newLogsTimer: null,
isFullscreen: false,
wrapLines: true,
boundKeyHandler: null,
expandedID: null,
contextModalOpen: false,
contextLoading: false,
contextEntries: [],
contextTargetIndex: -1,
contextSource: '',
get currentSource() {
return (this.sources || []).find(s => String(s.id) === String(this.selectedSource)) || null;
},
get filteredSources() {
const list = this.sources || [];
if (!this.sourceSearchQuery || !this.sourceSearchQuery.trim()) {
return list;
}
const q = this.sourceSearchQuery.trim().toLowerCase();
return list.filter(s => {
const name = (s.name || '').toLowerCase();
const kind = (s.kind || '').toLowerCase();
const typeLabel = (this.getSourceTypeLabel(s) || '').toLowerCase();
return name.includes(q) || kind.includes(q) || typeLabel.includes(q);
});
},
getSourceTypeLabel(s) {
if (!s) return '';
if (s.kind === 'container') return 'container';
if (s.kind === 'file') {
if (s.name && (s.name.startsWith('/var/log') || s.name.startsWith('var/log'))) {
return 'var log';
}
return 'file';
}
return s.kind || 'log';
},
isContainer(s) {
return s && s.kind === 'container';
},
isContainerLive(s) {
return s && s.kind === 'container' && (s.status === 'running' || s.status === 'healthy');
},
get timeRangeLabel() {
if (this.timeRange === 'custom') {
const fromStr = this.timeFrom ? this.timeFrom.replace('T', ' ') : 'Start';
const toStr = this.timeTo ? this.timeTo.replace('T', ' ') : 'Now';
return `${fromStr} → ${toStr}`;
}
if (!this.timeRange) return 'All Time';
const labels = {
'15m': 'Last 15m',
'30m': 'Last 30m',
'1h': 'Last 1h',
'6h': 'Last 6h',
'12h': 'Last 12h',
'24h': 'Last 24h',
'7d': 'Last 7d'
};
return labels[this.timeRange] || this.timeRange;
},
parseDurationSeconds(range) {
switch (range) {
case '15m': return 15 * 60;
case '30m': return 30 * 60;
case '1h': return 3600;
case '6h': return 6 * 3600;
case '12h': return 12 * 3600;
case '24h': return 24 * 3600;
case '7d': return 7 * 86400;
default: return 0;
}
},
onTimeRangeChange() {
if (this.timeRange === 'custom') {
if (!this.timeFrom && !this.timeTo) {
const now = new Date();
const past = new Date(now.getTime() - 3600000);
const pad = n => String(n).padStart(2, '0');
const fmt = d => `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
this.timeFrom = fmt(past);
this.timeTo = fmt(now);
}
}
this.onFilterChange();
},
toggleSourceDropdown() {
if (this.sourceDropdownOpen) {
this.closeSourceDropdown();
} else {
this.openSourceDropdown();
}
},
openSourceDropdown() {
this.sourceDropdownOpen = true;
this.sourceSearchQuery = '';
this.highlightedSourceIndex = 0;
setTimeout(() => {
const el = document.getElementById('log-source-search-input');
if (el) el.focus();
}, 50);
},
closeSourceDropdown() {
this.sourceDropdownOpen = false;
this.sourceSearchQuery = '';
this.highlightedSourceIndex = 0;
},
selectSource(s) {
if (!s) return;
this.selectedSource = String(s.id);
this.closeSourceDropdown();
this.onSourceChange();
},
navigateSource(step) {
const list = this.filteredSources;
if (!list || list.length === 0) return;
let next = this.highlightedSourceIndex + step;
if (next < 0) next = 0;
if (next >= list.length) next = list.length - 1;
this.highlightedSourceIndex = next;
setTimeout(() => {
const activeEl = document.querySelector('.custom-select-option.highlighted');
if (activeEl && activeEl.scrollIntoView) {
activeEl.scrollIntoView({ block: 'nearest' });
}
}, 0);
},
selectHighlightedSource() {
const list = this.filteredSources;
if (list && list.length > 0) {
const idx = Math.max(0, Math.min(this.highlightedSourceIndex, list.length - 1));
this.selectSource(list[idx]);
}
},
mounted() {
if (this.boundKeyHandler) {
window.removeEventListener('keydown', this.boundKeyHandler);
this.boundKeyHandler = null;
}
if (this.boundDocClickHandler) {
document.removeEventListener('click', this.boundDocClickHandler);
this.boundDocClickHandler = null;
}
this.loadSources();
if (this.polling) {
this.startPolling();
}
this.boundKeyHandler = (e) => {
if (e.key === 'Escape') {
if (this.sourceDropdownOpen) {
this.closeSourceDropdown();
} else if (this.isFullscreen) {
this.toggleFullscreen();
}
}
};
window.addEventListener('keydown', this.boundKeyHandler);

this.boundDocClickHandler = (e) => {
if (!this.sourceDropdownOpen) return;
const selectWrap = document.getElementById('log-source-select-wrap');
if (selectWrap && !selectWrap.contains(e.target)) {
this.closeSourceDropdown();
}
};
document.addEventListener('click', this.boundDocClickHandler);
},
cancelInflight() {
fetchSeq++;
pollSeq++;
if (fetchAbort) {
fetchAbort.abort();
fetchAbort = null;
}
if (pollAbort) {
pollAbort.abort();
pollAbort = null;
}
this.pollInflight = false;
},
unmounted() {
this.cancelInflight();
this.stopPolling();
if (this.boundKeyHandler) {
window.removeEventListener('keydown', this.boundKeyHandler);
this.boundKeyHandler = null;
}
if (this.boundDocClickHandler) {
document.removeEventListener('click', this.boundDocClickHandler);
this.boundDocClickHandler = null;
}
if (this.newLogsTimer) {
clearTimeout(this.newLogsTimer);
this.newLogsTimer = null;
}
},
async loadSources() {
try {
const hashQuery = window.location.hash.includes('?') ? window.location.hash.split('?')[1] : '';
const urlParams = new URLSearchParams(hashQuery);
let containerParam = (appStore.routeParams && appStore.routeParams.container) || urlParams.get('container') || '';
if (containerParam) {
containerParam = String(containerParam).trim().replace(/^\/+/, '');
}
const res = await appStore.apiFetch('/api/v1/sources');
this.sources = (res && res.sources) || [];
let target = appStore.selectedLogSource || (containerParam ? ('container:' + containerParam) : '');
appStore.selectedLogSource = null;
if (target) {
const cleanTarget = target.replace(/^container:\/?/, '');
const matched = this.sources.find(s =>
String(s.id) === target ||
s.name === target ||
(s.kind + ':' + s.name) === target ||
s.name === cleanTarget ||
(s.kind === 'container' && s.name === cleanTarget)
);
if (matched) {
this.selectedSource = String(matched.id);
this.error = null;
} else {
this.selectedSource = '';
this.entries = [];
this.error = 'Source "' + target + '" not found. It may not have generated logs yet.';
return;
}
} else if (!this.selectedSource || !this.sources.some(s => String(s.id) === this.selectedSource)) {
if (this.sources.length > 0) {
this.selectedSource = String(this.sources[0].id);
this.error = null;
} else {
this.selectedSource = '';
this.entries = [];
}
}
if (this.selectedSource) {
this.fetchLogs(false);
}
} catch (e) {
this.error = e.message;
}
},
async refreshAll() {
await this.loadSources();
},
onSourceChange() {
this.cancelInflight();
this.nextCursor = '';
this.hasMore = false;
this.entries = [];
this.error = null;
this.fetchLogs(false);
},
onFilterChange() {
this.cancelInflight();
this.nextCursor = '';
this.hasMore = false;
this.fetchLogs(false);
},
toggleFullscreen() {
this.isFullscreen = !this.isFullscreen;
},
toggleWrap() {
this.wrapLines = !this.wrapLines;
},
clearQuery() {
this.query = '';
this.onFilterChange();
},
resetFilters() {
this.query = '';
this.regex = false;
this.timeRange = '';
this.timeFrom = '';
this.timeTo = '';
this.level = '';
this.stream = '';
this.limit = 50;
this.onFilterChange();
},
toggleRegex() {
this.regex = !this.regex;
this.onFilterChange();
},
togglePolling() {
this.polling = !this.polling;
if (this.polling) {
this.startPolling();
} else {
this.stopPolling();
}
},
startPolling() {
this.stopPolling();
this.pollTimer = setInterval(() => {
if (!document.hidden && appStore.authenticated && appStore.route === 'logs') {
this.pollLatest();
}
}, this.pollInterval);
},
stopPolling() {
if (this.pollTimer) {
clearInterval(this.pollTimer);
this.pollTimer = null;
}
},
async fetchLogs(appendMode = false) {
if (!this.selectedSource) return;
const seq = ++fetchSeq;
const sourceAtStart = this.selectedSource;
if (fetchAbort) {
fetchAbort.abort();
}
const controller = new AbortController();
fetchAbort = controller;
this.loading = true;
this.error = null;
try {
const limitVal = this.limit || 50;
let url = '/api/v1/logs?source=' + encodeURIComponent(sourceAtStart) + '&limit=' + encodeURIComponent(limitVal);
if (this.query) {
url += '&q=' + encodeURIComponent(this.query);
if (this.regex) {
url += '&regex=true';
}
}
if (this.level) {
url += '&level=' + encodeURIComponent(this.level);
}
if (this.stream) {
url += '&stream=' + encodeURIComponent(this.stream);
}
if (this.timeRange === 'custom') {
if (this.timeFrom) {
const fromDate = new Date(this.timeFrom);
if (!isNaN(fromDate.getTime())) {
url += '&from=' + encodeURIComponent(fromDate.toISOString());
}
}
if (this.timeTo) {
const toDate = new Date(this.timeTo);
if (!isNaN(toDate.getTime())) {
url += '&to=' + encodeURIComponent(toDate.toISOString());
}
}
} else if (this.timeRange) {
const durSec = this.parseDurationSeconds(this.timeRange);
if (durSec > 0) {
const fromDate = new Date(Date.now() - durSec * 1000);
url += '&from=' + encodeURIComponent(fromDate.toISOString());
}
}
if (appendMode && this.nextCursor) {
url += '&cursor=' + encodeURIComponent(this.nextCursor);
}
const res = await appStore.apiFetch(url, { signal: controller.signal });
if (seq !== fetchSeq || this.selectedSource !== sourceAtStart) return;
const newEntries = (res && res.entries) || [];
const meta = extractLogsMeta(res);
this.hasMore = meta.hasMore;
this.nextCursor = meta.nextCursor;
this.scannedBlocks = meta.scannedBlocks;
this.fromCache = meta.fromCache;
if (appendMode) {
if (this.entries.length >= MAX_LOG_ENTRIES) {
this.hasMore = false;
this.nextCursor = '';
return;
}
const seen = new Set(this.entries.map(e => e.id));
for (let i = 0; i < newEntries.length; i++) {
if (!seen.has(newEntries[i].id)) {
this.entries.push(newEntries[i]);
seen.add(newEntries[i].id);
}
}
sortLatestFirst(this.entries);
if (this.entries.length > MAX_LOG_ENTRIES) {
this.entries = this.entries.slice(0, MAX_LOG_ENTRIES);
this.hasMore = false;
this.nextCursor = '';
}
} else {
this.entries = sortLatestFirst(newEntries);
}
} catch (e) {
if ((e && e.name === 'AbortError') || seq !== fetchSeq) return;
this.error = e.message;
} finally {
if (seq === fetchSeq) {
this.loading = false;
}
}
},
async pollLatest() {
if (!this.selectedSource || this.loading || this.pollInflight) return;
if (this.timeRange === 'custom' && this.timeTo) {
const toDate = new Date(this.timeTo);
if (!isNaN(toDate.getTime()) && toDate.getTime() < Date.now() - 10000) {
return;
}
}
this.pollInflight = true;
const seq = ++pollSeq;
const sourceAtStart = this.selectedSource;
if (pollAbort) {
pollAbort.abort();
}
const controller = new AbortController();
pollAbort = controller;
try {
let baseUrl = '/api/v1/logs?source=' + encodeURIComponent(sourceAtStart) + '&limit=200';
if (this.query) {
baseUrl += '&q=' + encodeURIComponent(this.query);
if (this.regex) baseUrl += '&regex=true';
}
if (this.level) baseUrl += '&level=' + encodeURIComponent(this.level);
if (this.stream) baseUrl += '&stream=' + encodeURIComponent(this.stream);
let addedFromParam = false;
if (this.entries.length > 0) {
const newestMs = Date.parse(this.entries[0] && this.entries[0].ts);
if (!isNaN(newestMs)) {
const pollFromMs = newestMs - 5000;
let finalFromMs = pollFromMs;
if (this.timeRange && this.timeRange !== 'custom') {
const durSec = this.parseDurationSeconds(this.timeRange);
if (durSec > 0) {
const rangeFromMs = Date.now() - durSec * 1000;
finalFromMs = Math.max(pollFromMs, rangeFromMs);
}
}
baseUrl += '&from=' + encodeURIComponent(new Date(finalFromMs).toISOString());
addedFromParam = true;
}
}
if (!addedFromParam) {
if (this.timeRange === 'custom') {
if (this.timeFrom) {
const fromDate = new Date(this.timeFrom);
if (!isNaN(fromDate.getTime())) {
baseUrl += '&from=' + encodeURIComponent(fromDate.toISOString());
}
}
} else if (this.timeRange) {
const durSec = this.parseDurationSeconds(this.timeRange);
if (durSec > 0) {
const fromDate = new Date(Date.now() - durSec * 1000);
baseUrl += '&from=' + encodeURIComponent(fromDate.toISOString());
}
}
}
// shortcut: fills at most MAX_POLL_PAGES x 200 lines per tick; faster sources can still lose lines until poll cursors are server-driven.
let cursor = '';
let page = 0;
const fetched = [];
let firstMeta = null;
while (page < MAX_POLL_PAGES) {
const pageUrl = cursor ? (baseUrl + '&cursor=' + encodeURIComponent(cursor)) : baseUrl;
const res = await appStore.apiFetch(pageUrl, { signal: controller.signal });
if (seq !== pollSeq || this.selectedSource !== sourceAtStart) return;
const meta = extractLogsMeta(res);
if (!firstMeta) firstMeta = meta;
const pageEntries = (res && res.entries) || [];
for (let i = 0; i < pageEntries.length; i++) {
fetched.push(pageEntries[i]);
}
if (!meta.hasMore || !meta.nextCursor || pageEntries.length === 0) {
break;
}
cursor = meta.nextCursor;
page++;
}
if (fetched.length === 0) return;
if (this.entries.length === 0) {
this.entries = sortLatestFirst(fetched);
this.nextCursor = firstMeta ? firstMeta.nextCursor : '';
this.hasMore = firstMeta ? firstMeta.hasMore : false;
this.scannedBlocks = firstMeta ? firstMeta.scannedBlocks : 0;
this.fromCache = firstMeta ? firstMeta.fromCache : false;
return;
}
const existingIDs = new Set(this.entries.map(e => e.id));
const toAdd = [];
for (let i = 0; i < fetched.length; i++) {
if (!existingIDs.has(fetched[i].id)) {
toAdd.push(fetched[i]);
existingIDs.add(fetched[i].id);
}
}
if (toAdd.length > 0) {
this.entries = sortLatestFirst(toAdd.concat(this.entries));
if (this.entries.length > MAX_LOG_ENTRIES) {
this.entries = this.entries.slice(0, MAX_LOG_ENTRIES);
this.nextCursor = '';
this.hasMore = false;
}
this.newLogsCount = toAdd.length;
if (this.newLogsTimer) clearTimeout(this.newLogsTimer);
this.newLogsTimer = setTimeout(() => {
this.newLogsCount = 0;
this.newLogsTimer = null;
}, 2500);
}
} catch (e) {
if (e && e.name === 'AbortError') return;
} finally {
if (seq === pollSeq) {
this.pollInflight = false;
}
}
},
loadOlder() {
if (this.entries.length >= MAX_LOG_ENTRIES) {
this.hasMore = false;
return;
}
if (this.hasMore && !this.loading) {
this.fetchLogs(true);
}
},
toggleExpand(id) {
this.expandedID = this.expandedID === id ? null : id;
},
async openContext(entry) {
if (!entry || !entry.id) return;
this.contextModalOpen = true;
this.contextLoading = true;
this.contextEntries = [];
this.contextTargetIndex = -1;
this.contextSource = this.selectedSource;
try {
const url = '/api/v1/logs/context?source=' + encodeURIComponent(this.selectedSource) +
'&id=' + encodeURIComponent(entry.id) + '&before=20&after=20';
const res = await appStore.apiFetch(url);
this.contextEntries = (res && res.entries) || [];
this.contextTargetIndex = (res && res.target_index !== undefined) ? res.target_index : -1;
} catch (e) {
appStore.toast.show('Failed to load log context: ' + e.message, 'error');
this.contextModalOpen = false;
} finally {
this.contextLoading = false;
}
},
closeContext() {
this.contextModalOpen = false;
this.contextEntries = [];
this.contextTargetIndex = -1;
},
copyLine(text) {
if (navigator.clipboard && navigator.clipboard.writeText) {
navigator.clipboard.writeText(text).then(() => {
appStore.toast.show('Line copied to clipboard', 'info', 2000);
}).catch(() => {});
}
},
formatTime,
highlightSegments(line) {
return highlightSegments(line, this.query, this.regex);
},
levelBadgeClass(level) {
switch ((level || '').toLowerCase()) {
case 'fatal': return 'badge-fatal';
case 'error': return 'badge-danger';
case 'warn':
case 'warning': return 'badge-warning';
case 'info': return 'badge-success';
case 'debug': return 'badge-muted';
default: return 'badge-muted';
}
}
};
};
})();