(function () {
  'use strict';
  const $ = id => document.getElementById(id);
  const esc = window.EnoseData?.escapeHTML || (s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])));
  const liveSupported = ['http:', 'https:'].includes(location.protocol);
  let deadLettersCache = [];

  function formatTime(isoOrMs) {
    if (!isoOrMs) return '—';
    const d = new Date(isoOrMs);
    if (Number.isNaN(d.getTime())) return '—';
    return d.toLocaleString('id-ID', { hour12: false });
  }

  function formatDuration(ms) {
    if (!Number.isFinite(ms) || ms < 0) return '—';
    const sec = Math.floor(ms / 1000);
    if (sec < 60) return sec + ' dtk';
    const min = Math.floor(sec / 60);
    if (min < 60) return min + ' mnt';
    const hr = Math.floor(min / 60);
    return hr + ' jam ' + (min % 60) + ' mnt';
  }

  function stateBadge(connectionState) {
    if (connectionState === 'online') return '<span class="state-pill online">Daring</span>';
    if (connectionState === 'offline_shutdown') return '<span class="state-pill shutdown">Luring · Shutdown</span>';
    if (connectionState === 'offline_lost') return '<span class="state-pill lost">Luring · Hilang Kontak (LWT)</span>';
    return '<span class="state-pill shutdown">' + esc(connectionState || 'Tidak diketahui') + '</span>';
  }

  const GAS_NAMES = ['Etanol', 'Etilena', 'Amonia', 'Asetaldehida', 'Aseton', 'Toluena'];
  let telemetryCache = [];

  function otaStateBadge(state) {
    const s = state || 'IDLE';
    const cls = s === 'CONFIRMED' ? 'online'
      : (s === 'FAILED' || s === 'ROLLED_BACK') ? 'lost'
      : (s === 'DOWNLOADING' || s === 'VERIFYING' || s === 'SELF_TEST') ? 'stalled'
      : 'shutdown';
    return '<span class="state-pill ' + cls + '">' + esc(s) + '</span>';
  }

  function renderDevices(devices) {
    const tbody = $('devices-5c-body');
    const otaBody = $('ota-progress-body');
    if (!tbody || !otaBody) return;

    if (!devices.length) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty-table">Belum ada perangkat terdaftar.</td></tr>';
      otaBody.innerHTML = '<tr><td colspan="5" class="empty-table">Belum ada kampanye OTA aktif.</td></tr>';
      return;
    }

    tbody.innerHTML = devices.map(d => {
      const heap = typeof d.heap_bebas_byte === 'number' ? (Math.round(d.heap_bebas_byte / 1024) + ' KiB') : '—';
      const rssi = typeof d.rssi_dbm === 'number' ? (d.rssi_dbm + ' dBm') : '—';
      return (
        '<tr>' +
        '<td><strong>' + esc(d.device_id) + '</strong></td>' +
        '<td>' + esc(d.tenant || '—') + '</td>' +
        '<td>' + stateBadge(d.connection_state) + '</td>' +
        '<td><code>' + esc(d.fw_version || '—') + '</code></td>' +
        '<td>' + esc(d.slot_aktif || '—') + '</td>' +
        '<td>' + esc(d.mode || '—') + '</td>' +
        '<td>' + esc(heap + ' · ' + rssi) + '</td>' +
        '<td>' + esc(formatTime(d.last_seen || d.last_seen_ms)) + '</td>' +
        '</tr>'
      );
    }).join('');

    const otaDevices = devices.filter(d => d.ota_state || d.ota_campaign_id);
    if (!otaDevices.length) {
      otaBody.innerHTML = '<tr><td colspan="5" class="empty-table">Belum ada laporan status OTA dari perangkat.</td></tr>';
      return;
    }

    const now = Date.now();
    otaBody.innerHTML = otaDevices.map(d => {
      const elapsedMs = d.ota_updated_at_ms ? now - d.ota_updated_at_ms : 0;
      const isStalled = (d.ota_state === 'DOWNLOADING' || d.ota_state === 'VERIFYING') && elapsedMs > 15 * 60 * 1000;
      const total = Number(d.ota_chunk_total || 0);
      const recv = Number(d.ota_chunk_diterima || 0);
      const chunkCell = total > 0
        ? '<div class="ota-chunk-bar"><progress value="' + recv + '" max="' + total + '"></progress><span>' + recv + ' / ' + total + '</span></div>'
        : '—';
      const stalledBadge = isStalled ? ' <span class="state-pill stalled">Mandek &gt;15 mnt</span>' : '';
      return (
        '<tr>' +
        '<td><strong>' + esc(d.device_id) + '</strong></td>' +
        '<td><code>' + esc(d.ota_campaign_id || '—') + '</code></td>' +
        '<td>' + otaStateBadge(d.ota_state) + stalledBadge + '</td>' +
        '<td>' + chunkCell + '</td>' +
        '<td>' + esc(formatDuration(elapsedMs)) + '</td>' +
        '</tr>'
      );
    }).join('');
  }

  function renderInferences(messages) {
    telemetryCache = messages || [];
    const onlyReal = $('filter-non-synthetic')?.checked ?? true;
    const infList = telemetryCache
      .filter(m => m?.payload && typeof m.payload.label === 'string')
      .filter(m => !onlyReal || m.payload.synthetic === false);

    const latest = infList.at(-1);
    const labelEl = $('inf-latest-label');
    const latEl = $('inf-latest-latency');
    const srcEl = $('inf-latest-source');
    const barsEl = $('inf-prob-bars');
    const tbody = $('inf-5c-body');
    if (!labelEl || !barsEl || !tbody) return;

    if (!latest) {
      labelEl.textContent = '—';
      latEl.textContent = 'Latensi: — µs';
      srcEl.textContent = 'Cuplikan: —';
      barsEl.innerHTML = '<div class="empty-table">Menunggu pesan telemetry/inference…</div>';
      tbody.innerHTML = '<tr><td colspan="6" class="empty-table">Belum ada hasil inferensi kontrak v1.0.</td></tr>';
      return;
    }

    const p = latest.payload;
    labelEl.textContent = p.label + (p.synthetic ? ' (sintetis)' : '');
    latEl.textContent = 'Latensi: ' + (p.latensi_inferensi_us ?? '—') + ' µs';
    srcEl.textContent = 'Cuplikan: ' + (p.sumber_cuplikan || '—');

    const scores = Array.isArray(p.skor) ? p.skor : [];
    barsEl.innerHTML = GAS_NAMES.map((name, i) => {
      const raw = Number(scores[i] ?? 0);
      const pct = Math.max(0, Math.min(100, raw <= 1 ? raw * 100 : raw));
      return (
        '<div class="prob-row">' +
        '<span>' + esc(name) + '</span>' +
        '<span class="prob-track"><span class="prob-fill" style="width:' + pct.toFixed(1) + '%"></span></span>' +
        '<span>' + pct.toFixed(1) + '%</span>' +
        '</div>'
      );
    }).join('');

    tbody.innerHTML = infList.slice(-20).reverse().map(m => {
      const mp = m.payload;
      const sc = Array.isArray(mp.skor) && mp.skor.length ? Math.max(...mp.skor.map(Number)) : null;
      const scText = sc === null ? '—' : ((sc <= 1 ? sc * 100 : sc).toFixed(1) + '%');
      return (
        '<tr>' +
        '<td><strong>' + esc(mp.device_id || '—') + '</strong></td>' +
        '<td>' + esc(mp.label) + '</td>' +
        '<td>' + esc(scText) + '</td>' +
        '<td>' + esc(mp.latensi_inferensi_us ?? '—') + '</td>' +
        '<td>' + esc(mp.mode || '—') + '</td>' +
        '<td>' + esc(formatTime(m.received_at_ms)) + '</td>' +
        '</tr>'
      );
    }).join('');
  }

  function renderAlarms(alarms) {
    const tbody = $('alarms-5c-body');
    if (!tbody) return;
    if (!alarms.length) {
      tbody.innerHTML = '<tr><td colspan="5" class="empty-table">Belum ada alarm.</td></tr>';
      return;
    }
    tbody.innerHTML = alarms.slice(0, 30).map(item => {
      const p = item.payload || {};
      const tingkat = p.tingkat || 'info';
      const pillCls = tingkat === 'kritis' ? 'lost' : tingkat === 'peringatan' ? 'stalled' : 'shutdown';
      const valText = (p.nilai_pemicu ?? '—') + ' / ' + (p.ambang ?? '—');
      return (
        '<tr>' +
        '<td><strong>' + esc(item.device_id) + '</strong></td>' +
        '<td>' + esc(p.jenis || '—') + ' <span class="state-pill ' + pillCls + '">' + esc(tingkat) + '</span></td>' +
        '<td>' + esc(valText) + '</td>' +
        '<td>' + esc(p.pesan || '—') + '</td>' +
        '<td>' + esc(formatTime(item.received_at_ms || item.received_at)) + '</td>' +
        '</tr>'
      );
    }).join('');
  }

  function renderDeadLetters(items) {
    deadLettersCache = items || [];
    const tbody = $('dlq-5c-body');
    if (!tbody) return;
    if (!deadLettersCache.length) {
      tbody.innerHTML = '<tr><td colspan="4" class="empty-table">Belum ada muatan ditolak.</td></tr>';
      return;
    }
    tbody.innerHTML = deadLettersCache.slice(0, 30).map((item, idx) => (
      '<tr>' +
      '<td><code>' + esc(item.topic || '—') + '</code></td>' +
      '<td><span class="state-pill lost">' + esc(item.reason || 'ditolak') + '</span></td>' +
      '<td>' + esc(formatTime(item.received_at_ms || item.received_at)) + '</td>' +
      '<td><button type="button" class="text-button dlq-inspect" data-idx="' + idx + '">Lihat</button></td>' +
      '</tr>'
    )).join('');
  }

  async function refreshPlatform5C() {
    if (!liveSupported) return;
    try {
      const [healthRes, devRes, alarmRes, dlqRes, telRes] = await Promise.all([
        fetch('/api/health', { cache: 'no-store' }),
        fetch('/api/devices', { cache: 'no-store' }),
        fetch('/api/alarms', { cache: 'no-store' }),
        fetch('/api/dead-letters', { cache: 'no-store' }),
        fetch('/api/telemetry', { cache: 'no-store' })
      ]);

      if (healthRes.ok) {
        const h = await healthRes.json();
        const c = h.counters || {};
        if ($('cnt-received')) $('cnt-received').textContent = String(c.received ?? 0);
        if ($('cnt-accepted')) $('cnt-accepted').textContent = String(c.accepted ?? 0);
        if ($('cnt-rejected')) $('cnt-rejected').textContent = String(c.rejected ?? 0);
        if ($('cnt-duplicates')) $('cnt-duplicates').textContent = String(c.duplicates ?? 0);
        if ($('platform5c-status')) {
          $('platform5c-status').textContent = h.status === 'ok'
            ? 'EMQX Cloud & Cosmos DB aktif'
            : 'Sebagian layanan terputus';
        }
      }
      if (devRes.ok) {
        const d = await devRes.json();
        renderDevices(d.devices || []);
      }
      if (alarmRes.ok) {
        const a = await alarmRes.json();
        renderAlarms(a.alarms || []);
      }
      if (dlqRes.ok) {
        const dlq = await dlqRes.json();
        renderDeadLetters(dlq.dead_letters || []);
      }
      if (telRes.ok) {
        const tel = await telRes.json();
        renderInferences(tel.messages || []);
      }
    } catch {
      if ($('platform5c-status')) $('platform5c-status').textContent = 'Backend belum terjangkau';
    }
  }

  $('dlq-5c-body')?.addEventListener('click', event => {
    const btn = event.target.closest('button.dlq-inspect');
    if (!btn) return;
    const item = deadLettersCache[Number(btn.dataset.idx)];
    if (!item || !$('detail-dialog')) return;
    $('detail-description').textContent = 'Surat mati · Topik: ' + (item.topic || '—') + ' · Alasan: ' + (item.reason || '—');
    $('detail-payload').textContent = JSON.stringify(item, null, 2);
    $('detail-dialog').showModal();
  });

  $('refresh-platform5c')?.addEventListener('click', refreshPlatform5C);
  $('filter-non-synthetic')?.addEventListener('change', () => renderInferences(telemetryCache));

  $('ota-campaign-form')?.addEventListener('submit', async event => {
    event.preventDefault();
    const resultEl = $('camp-result');
    const btn = $('camp-submit');
    const fileInput = $('camp-file');
    const file = fileInput?.files?.[0];
    if (!file) {
      resultEl.textContent = 'Pilih berkas .bin terlebih dahulu.';
      return;
    }

    const form = new FormData();
    form.append('tenant', $('camp-tenant').value.trim());
    form.append('device_id', $('camp-device').value.trim());
    form.append('fw_version', $('camp-fw-version').value.trim());
    form.append('fw_version_code', $('camp-fw-code').value.trim());
    form.append('chunk_size_byte', $('camp-chunk-size').value.trim());
    form.append('timeout_unduh_s', $('camp-timeout-dl').value.trim());
    form.append('timeout_self_test_s', $('camp-timeout-st').value.trim());
    form.append('chunk_delay_ms', $('camp-chunk-delay')?.value.trim() || '200');
    form.append('allow_downgrade', String($('camp-allow-downgrade').checked));
    form.append('corrupt_hash', String($('camp-corrupt-hash')?.checked ?? false));
    form.append('file', file);

    btn.disabled = true;
    resultEl.textContent = 'Mengirim manifes & potongan OTA ke EMQX Cloud…';
    try {
      const res = await fetch('/api/ota/campaign', { method: 'POST', body: form });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || 'Gagal memulai kampanye OTA.');
      resultEl.textContent = 'Kampanye ' + data.campaign_id + ' dimulai (' + data.chunk_count + ' potongan).';
      refreshPlatform5C();
    } catch (err) {
      resultEl.textContent = 'Error: ' + err.message;
    } finally {
      btn.disabled = false;
    }
  });

  if (liveSupported) {
    refreshPlatform5C();
    setInterval(refreshPlatform5C, 2500);
  }
})();
