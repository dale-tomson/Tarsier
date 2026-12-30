(function() {
  'use strict';

  function parseRangeSeconds(range) {
    switch (range) {
      case '6h': return 6 * 3600;
      case '24h': return 24 * 3600;
      case '7d': return 7 * 86400;
      case '30d': return 30 * 86400;
      case '1h':
      default: return 3600;
    }
  }

  function formatMs(v) {
    if (v == null || isNaN(v)) return '--';
    if (v >= 1000) return (v / 1000).toFixed(2) + ' s';
    return Math.round(v * 10) / 10 + ' ms';
  }

  function formatCount(v) {
    if (v == null || isNaN(v)) return '0';
    return Number(v).toLocaleString();
  }

  function RequestsController(appStore) {
    return {
      store: appStore,
      range: '1h',
      source: '',
      sources: [],
      summary: null,
      routes: [],
      families: [],
      loading: false,
      error: '',
      _timer: null,

      mounted() {
        this.refresh();
        this.startTimer();
      },

      unmounted() {
        this.stopTimer();
      },

      rangeSeconds() {
        return parseRangeSeconds(this.range);
      },

      formatMs: formatMs,
      formatCount: formatCount,

      formatBucket(ts, group) {
        if (!ts) return '--';
        const d = new Date(ts * 1000);
        if (isNaN(d.getTime())) return String(ts);
        if (group === 'hour') {
          return d.toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
        }
        if (group === 'month') {
          return d.toLocaleDateString(undefined, { year: 'numeric', month: 'short' });
        }
        if (group === 'year') {
          return d.toLocaleDateString(undefined, { year: 'numeric' });
        }
        return d.toLocaleDateString(undefined, { year: 'numeric', month: 'short', day: 'numeric' });
      },

      async refresh() {
        if (!this.store.authenticated) return;
        this.loading = true;
        const to = Math.floor(Date.now() / 1000);
        const from = to - this.rangeSeconds();
        const sourceParam = this.source ? '&source=' + encodeURIComponent(this.source) : '';
        const base = '/api/v1/requests';
        try {
          const summary = await this.store.apiFetch(
            base + '/summary?from=' + from + '&to=' + to + sourceParam + '&tier=auto'
          );
          this.summary = summary;
          this.sources = (summary && summary.sources) || [];
          const results = await Promise.all([
            this.store.apiFetch(base + '/routes?from=' + from + '&to=' + to + sourceParam + '&limit=20&sort=count'),
            this.store.apiFetch(base + '/clients?from=' + from + '&to=' + to + sourceParam + '&limit=20')
          ]);
          this.routes = (results[0] && results[0].routes) || [];
          this.families = (results[1] && results[1].families) || [];
          this.error = '';
        } catch (err) {
          this.error = (err && err.message) || 'Failed to load request data';
        } finally {
          this.loading = false;
        }
      },

      onFilterChange() {
        this.refresh();
      },

      startTimer() {
        this.stopTimer();
        let ms = 10000;
        if (this.store.refreshInterval === '5s') ms = 5000;
        else if (this.store.refreshInterval === '10s') ms = 10000;
        else if (this.store.refreshInterval === '30s') ms = 30000;
        else if (this.store.refreshInterval === '0') return;
        this._timer = setInterval(() => {
          if (!document.hidden && this.store.authenticated && this.store.route === 'requests') {
            this.refresh();
          }
        }, ms);
      },

      stopTimer() {
        if (this._timer) {
          clearInterval(this._timer);
          this._timer = null;
        }
      }
    };
  }

  window.RequestsController = RequestsController;
})();
