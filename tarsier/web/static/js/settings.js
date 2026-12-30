(function() {
  'use strict';

  function formatBytes(bytes) {
    if (bytes == null || isNaN(bytes) || bytes <= 0) return '0 B';
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    const idx = Math.max(0, Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1));
    const val = bytes / Math.pow(1024, idx);
    return (idx === 0 ? val.toFixed(0) : val.toFixed(2)) + ' ' + units[idx];
  }

  function formatDuration(ms) {
    if (ms == null || isNaN(ms) || ms < 0) return '0ms';
    if (ms < 1000) return ms + 'ms';
    const totalSecs = ms / 1000;
    if (totalSecs < 60) {
      return totalSecs.toFixed(totalSecs < 10 ? 1 : 0) + 's';
    }
    const mins = Math.floor(totalSecs / 60);
    const secs = Math.round(totalSecs % 60);
    if (mins < 60) {
      return secs > 0 ? (mins + 'm ' + secs + 's') : (mins + 'm');
    }
    const hrs = Math.floor(mins / 60);
    const remMins = mins % 60;
    return remMins > 0 ? (hrs + 'h ' + remMins + 'm') : (hrs + 'h');
  }

  function escapeHTML(str) {
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function wrapInReportDocument(bodyHTML) {
    return '<!DOCTYPE html>\n<html>\n<head>\n<meta charset="utf-8">\n<style>\n' +
      'body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; padding: 16px; color: #24292f; background: #fff; line-height: 1.5; font-size: 13px; margin: 0; }\n' +
      'h1 { font-size: 18px; border-bottom: 2px solid #eaecef; padding-bottom: 6px; margin: 0 0 12px 0; color: #1f2328; }\n' +
      'h2 { font-size: 14px; border-bottom: 1px solid #eaecef; padding-bottom: 4px; margin: 18px 0 8px 0; color: #1f2328; }\n' +
      'h3 { font-size: 13px; margin: 12px 0 4px 0; color: #1f2328; }\n' +
      'h4 { font-size: 12px; margin: 8px 0 4px 0; color: #1f2328; }\n' +
      'table { width: 100%; border-collapse: collapse; margin: 8px 0 16px 0; font-size: 12px; }\n' +
      'th, td { border: 1px solid #d0d7de; padding: 6px 10px; text-align: left; }\n' +
      'th { background: #f6f8fa; font-weight: 600; color: #24292f; }\n' +
      'tr:nth-child(even) { background: #fbfcfd; }\n' +
      'code { font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace; font-size: 12px; background: #f6f8fa; border: 1px solid #e1e4e8; border-radius: 3px; padding: 2px 4px; }\n' +
      'blockquote { border-left: 3px solid #d0d7de; color: #57606a; margin: 4px 0 8px 0; padding: 0 8px; }\n' +
      'ul { margin: 4px 0 12px 20px; padding: 0; }\n' +
      'li { margin-bottom: 4px; }\n' +
      'p { margin: 4px 0 8px 0; }\n' +
      'strong { font-weight: 600; }\n' +
      '</style>\n</head>\n<body>\n' + bodyHTML + '\n</body>\n</html>';
  }

  const SETTINGS_SCHEMA = [
    { key: 'retention', title: 'Retention', fields: [
      { path: 'logs', label: 'Logs', type: 'text' },
      { path: 'metrics_raw', label: 'Metrics Raw', type: 'text' },
      { path: 'metrics_1m', label: 'Metrics 1m', type: 'text' },
      { path: 'metrics_5m', label: 'Metrics 5m', type: 'text' },
      { path: 'metrics_1d', label: 'Metrics 1d', type: 'text' },
      { path: 'containers_exited', label: 'Containers Exited', type: 'text' }
    ]},
    { key: 'notifiers_public', title: 'Public Notifiers', fields: [
      { path: 'email.enabled', label: 'Email Enabled', type: 'bool' },
      { path: 'email.smtp_host', label: 'SMTP Host', type: 'text' },
      { path: 'email.smtp_port', label: 'SMTP Port', type: 'number' },
      { path: 'email.security', label: 'Security', type: 'text' },
      { path: 'email.from', label: 'From', type: 'text' },
      { path: 'email.to', label: 'Recipients (comma separated)', type: 'csv' },
      { path: 'discord.enabled', label: 'Discord Enabled', type: 'bool' },
      { path: 'discord.mention', label: 'Discord Mention', type: 'text' }
    ]},
    { key: 'update_check', title: 'Update Check', fields: [
      { path: 'enabled', label: 'Enabled', type: 'bool' },
      { path: 'interval', label: 'Interval', type: 'text' },
      { path: 'repo', label: 'Repository', type: 'text' }
    ]},
    { key: 'ingest', title: 'Request Ingest', fields: [
      { path: 'enabled', label: 'Enabled', type: 'bool' },
      { path: 'segment_max_bytes', label: 'Segment Max Bytes', type: 'number' },
      { path: 'max_spool_bytes', label: 'Max Spool Bytes', type: 'number' },
      { path: 'max_raw_rows', label: 'Max Raw Rows', type: 'number' },
      { path: 'max_routes', label: 'Max Routes', type: 'number' },
      { path: 'sample_rate', label: 'Sample Rate', type: 'number' },
      { path: 'retention.raw', label: 'Raw Retention', type: 'text' },
      { path: 'retention.hourly', label: 'Hourly Retention', type: 'text' },
      { path: 'retention.daily', label: 'Daily Retention', type: 'text' }
    ]}
  ];

  function getPath(obj, path) {
    return path.split('.').reduce(function(acc, key) {
      if (acc === null || acc === undefined) return undefined;
      return acc[key];
    }, obj);
  }

  function setPath(obj, path, value) {
    const parts = path.split('.');
    let cur = obj;
    for (let i = 0; i < parts.length; i++) {
      const key = parts[i];
      if (i === parts.length - 1) {
        cur[key] = value;
      } else {
        if (!cur[key] || typeof cur[key] !== 'object') cur[key] = {};
        cur = cur[key];
      }
    }
  }

  function SettingsController(store) {
    return {
      history: [],
      historyLoading: false,
      sections: [],
      settingsLoading: false,
      saving: {},
      errors: {},
      restartNotice: '',
      dryRunLoading: false,
      manualRunLoading: false,
      reloadLoading: false,

      // Ingest keys
      ingestKeys: [],
      ingestKeysLoading: false,
      newKeyName: '',
      newKeySource: '',
      createdKey: '',
      keyError: '',
      keyCreating: false,

      // Stored Report Modal
      reportModalOpen: false,
      reportLoading: false,
      selectedReport: null,
      reportViewMode: 'rendered', // 'rendered' | 'raw'

      // Confirmation Modal
      confirmRunModalOpen: false,

      // Custom Template Preview Modal
      templateModalOpen: false,
      templateFormat: 'text',
      templateInput: '',
      templatePreview: '',
      templateLoading: false,
      templateError: '',
      templatePreviewMode: 'rendered', // 'rendered' | 'raw'

      formatBytes: formatBytes,
      formatDuration: formatDuration,

      formatUnixTime(ts) {
        if (!ts) return 'Never';
        try {
          return new Date(ts * 1000).toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
        } catch (e) {
          return String(ts);
        }
      },

      getReportSrcdoc() {
        if (!this.selectedReport || !this.selectedReport.report_body) return '';
        const body = this.selectedReport.report_body.trim();
        if (body.startsWith('<!DOCTYPE') || body.startsWith('<html') || this.selectedReport.report_format === 'html') {
          return body;
        }
        return wrapInReportDocument('<pre style="font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:12px; white-space:pre-wrap; margin:0; line-height:1.4;">' + escapeHTML(body) + '</pre>');
      },

      toggleReportViewMode() {
        this.reportViewMode = (this.reportViewMode === 'raw' ? 'rendered' : 'raw');
      },

      getTemplatePreviewSrcdoc() {
        if (!this.templatePreview) return '';
        const body = this.templatePreview.trim();
        if (body.startsWith('<!DOCTYPE') || body.startsWith('<html') || this.templateFormat === 'html') {
          return body;
        }
        return wrapInReportDocument('<pre style="font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:12px; white-space:pre-wrap; margin:0; line-height:1.4;">' + escapeHTML(body) + '</pre>');
      },

      toggleTemplatePreviewMode() {
        this.templatePreviewMode = (this.templatePreviewMode === 'raw' ? 'rendered' : 'raw');
      },

      mounted() {
        this.fetchHistory();
        this.fetchEditableSettings();
        this.fetchIngestKeys();
      },

      async fetchIngestKeys() {
        this.ingestKeysLoading = true;
        try {
          const data = await store.apiFetch('/api/v1/ingest/keys');
          this.ingestKeys = Array.isArray(data) ? data : [];
        } catch (err) {
          this.ingestKeys = [];
        } finally {
          this.ingestKeysLoading = false;
        }
      },

      async createIngestKey() {
        if (!this.newKeyName.trim()) {
          this.keyError = 'Key name is required';
          return;
        }
        this.keyCreating = true;
        this.keyError = '';
        this.createdKey = '';
        try {
          const res = await store.apiFetch('/api/v1/ingest/keys', {
            method: 'POST',
            body: {
              name: this.newKeyName.trim(),
              source: this.newKeySource.trim()
            }
          });
          this.createdKey = (res && res.key) || '';
          this.newKeyName = '';
          this.newKeySource = '';
          store.toast.show('Ingest key created', 'success', 3000);
          await this.fetchIngestKeys();
        } catch (err) {
          this.keyError = (err && err.message) || 'Failed to create ingest key';
        } finally {
          this.keyCreating = false;
        }
      },

      dismissCreatedKey() {
        this.createdKey = '';
      },

      async revokeIngestKey(id) {
        if (!id) return;
        try {
          await store.apiFetch('/api/v1/ingest/keys/' + encodeURIComponent(id), {
            method: 'DELETE'
          });
          store.toast.show('Ingest key revoked', 'success', 3000);
          await this.fetchIngestKeys();
        } catch (err) {
          // Toast is shown by store.apiFetch
        }
      },

      async fetchEditableSettings() {
        this.settingsLoading = true;
        try {
          const data = await store.apiFetch('/api/v1/settings');
          const byKey = data || {};
          this.sections = SETTINGS_SCHEMA.map(function(schema) {
            const item = byKey[schema.key] || { value: {}, source: 'yaml', version: 0 };
            return {
              key: schema.key,
              title: schema.title,
              fields: schema.fields,
              source: item.source || 'yaml',
              version: item.version || 0,
              draft: JSON.parse(JSON.stringify(item.value || {}))
            };
          });
        } catch (err) {
          this.sections = [];
        } finally {
          this.settingsLoading = false;
        }
      },

      getField(sectionKey, path) {
        const sec = this.sections.find(function(s) { return s.key === sectionKey; });
        if (!sec) return '';
        const val = getPath(sec.draft, path);
        if (Array.isArray(val)) return val.join(', ');
        if (val === undefined || val === null) return '';
        return val;
      },

      setField(sectionKey, path, raw, type) {
        const sec = this.sections.find(function(s) { return s.key === sectionKey; });
        if (!sec) return;
        let val = raw;
        if (type === 'number') {
          val = raw === '' ? 0 : Number(raw);
        } else if (type === 'bool') {
          val = !!raw;
        } else if (type === 'csv') {
          val = String(raw).split(',').map(function(s) { return s.trim(); }).filter(Boolean);
        }
        setPath(sec.draft, path, val);
      },

      async saveSection(sectionKey) {
        const sec = this.sections.find(function(s) { return s.key === sectionKey; });
        if (!sec) return;
        this.saving[sectionKey] = true;
        this.errors[sectionKey] = '';
        this.restartNotice = '';
        try {
          const res = await store.apiFetch('/api/v1/settings/' + encodeURIComponent(sectionKey), {
            method: 'PUT',
            body: sec.draft
          });
          const restart = res.restart_required || [];
          if (restart.length) {
            this.restartNotice = 'Restart required for: ' + restart.join(', ');
          }
          sec.source = 'db';
          sec.version = res.version || sec.version;
          if (res.value) sec.draft = JSON.parse(JSON.stringify(res.value));
          store.toast.show('Settings saved', 'success', 3000);
          await store.loadSettings();
        } catch (err) {
          this.errors[sectionKey] = (err && err.message) || 'Failed to save settings';
        } finally {
          this.saving[sectionKey] = false;
        }
      },

      async resetSection(sectionKey) {
        const sec = this.sections.find(function(s) { return s.key === sectionKey; });
        if (!sec) return;
        this.saving[sectionKey] = true;
        this.errors[sectionKey] = '';
        this.restartNotice = '';
        try {
          const res = await store.apiFetch('/api/v1/settings/' + encodeURIComponent(sectionKey), {
            method: 'DELETE'
          });
          const restart = res.restart_required || [];
          if (restart.length) {
            this.restartNotice = 'Restart required for: ' + restart.join(', ');
          }
          sec.source = 'yaml';
          sec.version = 0;
          if (res.value) sec.draft = JSON.parse(JSON.stringify(res.value));
          store.toast.show('Settings reset to YAML', 'success', 3000);
          await store.loadSettings();
        } catch (err) {
          this.errors[sectionKey] = (err && err.message) || 'Failed to reset settings';
        } finally {
          this.saving[sectionKey] = false;
        }
      },

      async fetchHistory() {
        this.historyLoading = true;
        try {
          const data = await store.apiFetch('/api/v1/system/cleanup/history');
          this.history = Array.isArray(data) ? data : [];
        } catch (e) {
          this.history = [];
        } finally {
          this.historyLoading = false;
        }
      },

      async triggerDryRun() {
        this.dryRunLoading = true;
        try {
          const res = await store.apiFetch('/api/v1/system/cleanup/run?dry_run=true', {
            method: 'POST'
          });
          store.toast.show(
            'Dry-run completed: would reclaim ' + formatBytes(res.bytes_reclaimed || 0) +
            ' across ' + (res.logs_deleted || 0) + ' log lines',
            'info',
            5000
          );
          await this.fetchHistory();
          await store.loadSettings();
          if (res.id) {
            this.viewReport(res.id);
          }
        } catch (err) {
          // Toast is shown by store.apiFetch
        } finally {
          this.dryRunLoading = false;
        }
      },

      openConfirmRun() {
        this.confirmRunModalOpen = true;
      },

      closeConfirmRun() {
        this.confirmRunModalOpen = false;
      },

      async triggerCleanup() {
        this.closeConfirmRun();
        this.manualRunLoading = true;
        store.toast.show('Retention cleanup started...', 'info', 3000);
        try {
          const res = await store.apiFetch('/api/v1/system/cleanup/run?dry_run=false', {
            method: 'POST'
          });
          if (res && res.status === 'blocked') {
            store.toast.show(
              'Cleanup blocked by delivery policy: ' + (res.report_detail || 'report delivery failed'),
              'warning',
              7000
            );
          } else {
            store.toast.show(
              'Cleanup completed: reclaimed ' + formatBytes((res && res.bytes_reclaimed) || 0) +
              ' (' + ((res && res.logs_deleted) || 0) + ' logs, ' + ((res && res.metrics_deleted) || 0) + ' metric rows)',
              'success',
              5000
            );
          }
          await this.fetchHistory();
          await store.loadSettings();
        } catch (err) {
          // Toast is shown by store.apiFetch
        } finally {
          this.manualRunLoading = false;
        }
      },

      async reloadConfig() {
        this.reloadLoading = true;
        try {
          await store.apiFetch('/api/v1/system/reload', { method: 'POST' });
          store.toast.show('Configuration reloaded successfully', 'success', 3000);
          await store.loadSettings();
        } catch (err) {
          // Toast is shown by store.apiFetch
        } finally {
          this.reloadLoading = false;
        }
      },

      async viewReport(id) {
        this.reportLoading = true;
        this.reportModalOpen = true;
        this.selectedReport = null;
        this.reportViewMode = 'rendered';
        try {
          const data = await store.apiFetch('/api/v1/system/cleanup/' + id + '/report');
          this.selectedReport = data;
        } catch (err) {
          this.closeReportModal();
        } finally {
          this.reportLoading = false;
        }
      },

      closeReportModal() {
        this.reportModalOpen = false;
        this.selectedReport = null;
        this.reportViewMode = 'rendered';
      },

      async downloadTemplate(format) {
        const url = '/api/v1/system/cleanup/template?format=' + encodeURIComponent(format);
        try {
          const res = await fetch(url);
          if (res.status === 401) {
            store.authenticated = false;
            store.user = '';
            if (store.stopAllTimers) store.stopAllTimers();
            store.toast.show('Session expired. Please log in again.', 'warning');
            return;
          }
          if (!res.ok) {
            const data = await res.json().catch(() => ({}));
            const msg = (data && data.error && data.error.message) || ('HTTP ' + res.status);
            store.toast.show(msg, 'error');
            return;
          }
          const blob = await res.blob();
          const objUrl = URL.createObjectURL(blob);
          const a = document.createElement('a');
          a.href = objUrl;
          a.download = format === 'html' ? 'tarsier-report-default.html' : 'tarsier-report-default.txt';
          document.body.appendChild(a);
          a.click();
          a.remove();
          URL.revokeObjectURL(objUrl);
        } catch (err) {
          store.toast.show((err && err.message) || 'Download failed', 'error');
        }
      },

      openTemplateModal() {
        this.templateModalOpen = true;
        this.templateFormat = 'text';
        this.templateInput = '';
        this.templatePreview = '';
        this.templateError = '';
        this.templatePreviewMode = 'rendered';
      },

      closeTemplateModal() {
        this.templateModalOpen = false;
        this.templatePreview = '';
        this.templateError = '';
        this.templatePreviewMode = 'rendered';
      },

      async previewTemplate() {
        if (!this.templateInput.trim()) {
          this.templateError = 'Template content cannot be empty';
          return;
        }
        this.templateLoading = true;
        this.templateError = '';
        try {
          const res = await store.apiFetch('/api/v1/system/cleanup/preview', {
            method: 'POST',
            body: {
              format: this.templateFormat,
              template: this.templateInput
            }
          });
          this.templatePreview = res.rendered || '';
        } catch (err) {
          this.templateError = err.message || 'Template preview failed';
          this.templatePreview = '';
        } finally {
          this.templateLoading = false;
        }
      }
    };
  }

  window.SettingsController = SettingsController;
})();
