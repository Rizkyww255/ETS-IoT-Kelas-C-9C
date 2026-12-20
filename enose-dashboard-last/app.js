(function () {
  'use strict';
  const { MAX_RECORDS, createRecord, parseTelemetry, demoPayload, demoLedPayload, hasDeviceTelemetry, activeFirmware, latestTelemetryRecord, deviceSnapshot, sensorLabel, escapeHTML: esc, toCSV } = window.EnoseData;
  const $ = id => document.getElementById(id);
  const STORAGE_KEY = 'enose.dashboard.records.v1';
  const COLORS = ['#78976a', '#b7bc8b', '#c0a67e', '#7e9c9c', '#b09091', '#9293b8', '#849b52', '#9f8659', '#587d81', '#ab9e77', '#857e9b', '#879777'];
  const number = (value, places = 1) => new Intl.NumberFormat('id-ID', { maximumFractionDigits: places }).format(value);
  const clock = date => new Intl.DateTimeFormat('id-ID', { hour:'2-digit', minute:'2-digit', second:'2-digit' }).format(new Date(date));
  let records = [];
  let simulationTimer = null;
  let simulationIndex = 0;
  let page = 1;
  let chartWindow = 20;
  let filter = 'all';
  let toastTimer;
  let activeDevice = '';
  let displayUnit = 'native';
  const hiddenChannels = new Set();
  const seenMqttIds = new Set();
  // Baca ulang pesan yang dahulu ditolak oleh validator sensor, tanpa menggandakan pesan yang sudah tersimpan.
  const SEEN_KEY = 'enose.dashboard.seen-mqtt.v2';
  const liveSupported = ['http:', 'https:'].includes(location.protocol);
  let dashboardMode = liveSupported ? 'live' : 'simulation';
  let simulationProfile = 'led';
  let streamPaused = false;
  let apiState = liveSupported ? 'connecting' : 'unavailable';
  let mqttConnected = false;
  let mqttSubscribed = false;
  let databaseConnected = null;
  let storageMode = '';
  let pendingMessages = 0;
  let lastMessages = [];
  let inputError = '';

  const modeRecords = () => records.filter(record => dashboardMode === 'simulation' ? record.transport === 'simulation' : record.transport !== 'simulation');
  const deviceRecords = () => activeDevice ? modeRecords().filter(record => record.payload.device_id === activeDevice) : modeRecords();
  const latestRecord = () => latestTelemetryRecord(deviceRecords());
  const deviceLabel = payload => payload.device_id_inferred ? (payload.fw_state ? 'Pesan OTA tanpa identitas' : 'ti_project · tanpa ID') : payload.device_id;
  const simulationPayload = (index, timestamp) => simulationProfile === 'led' ? demoLedPayload(index, timestamp) : demoPayload(index, timestamp);
  const transportLabel = record => record.transport === 'mqtt' ? (record.payload.source === 'simulation' ? 'MQTT · simulasi' : 'MQTT') : record.transport === 'manual' ? 'Impor JSON' : 'Simulasi';
  const chartUnit = payload => displayUnit === 'V' && payload.sensor_unit === 'mV' ? 'V' : payload.sensor_unit || 'belum ditentukan';
  const chartValue = (value, payload) => displayUnit === 'V' && payload.sensor_unit === 'mV' ? value / 1000 : value;
  const channelColor = name => { const i = window.EnoseData.DEMO_CHANNELS.indexOf(name); return COLORS[(i < 0 ? [...name].reduce((sum, c) => sum + c.charCodeAt(0), 0) : i) % COLORS.length]; };

  function notify(message) {
    clearTimeout(toastTimer);
    $('toast').textContent = message;
    $('toast').hidden = false;
    toastTimer = setTimeout(() => { $('toast').hidden = true; }, 3500);
  }

  function save() {
    try { localStorage.setItem(STORAGE_KEY, JSON.stringify(records)); localStorage.setItem(SEEN_KEY, JSON.stringify([...seenMqttIds])); }
    catch { $('storage-note').textContent = 'Penyimpanan browser tidak tersedia. Ekspor CSV agar riwayat sesi ini dapat disimpan.'; $('storage-note').hidden = false; }
  }

  function trimRecords() {
    const counts = {live:0, simulation:0};
    records = records.slice().reverse().filter(record => ++counts[record.transport === 'simulation' ? 'simulation' : 'live'] <= MAX_RECORDS).reverse();
  }

  function restore() {
    try {
      try { const seen = JSON.parse(localStorage.getItem(SEEN_KEY) || '[]'); if (Array.isArray(seen)) seen.slice(-2000).filter(id => typeof id === 'string' && id.length <= 160).forEach(id => seenMqttIds.add(id)); } catch { /* Riwayat tetap dipulihkan jika cache ID rusak. */ }
      const stored = JSON.parse(localStorage.getItem(STORAGE_KEY) || '[]');
      if (!Array.isArray(stored)) return;
      for (const item of stored.slice(-MAX_RECORDS * 2)) {
        try { const record = createRecord(item.payload, item.transport, item.received_at, item.message_id); records.push(record); if (record.message_id) seenMqttIds.add(record.message_id); }
        catch { /* Abaikan hanya satu rekaman browser yang rusak. */ }
      }
      trimRecords();
    } catch { /* Tetap berfungsi ketika localStorage diblokir. */ }
  }

  function ingest(input, transport = 'manual', receivedAt, messageId) {
    // Validasi dilakukan sebelum state berubah; payload gagal tidak menghentikan demo.
    const record = createRecord(input, transport, receivedAt, messageId);
    if (transport === 'manual') { dashboardMode = 'live'; streamPaused = true; stopSimulation(); }
    records.push(record);
    trimRecords();
    page = 1;
    save();
    render();
    return record.payload;
  }

  function updateMode() {
    const running = simulationTimer !== null;
    let title, description;
    if (dashboardMode === 'simulation') { title = running ? 'Simulasi lokal · berjalan' : 'Simulasi lokal · dijeda'; description = 'Contoh ' + (simulationProfile === 'led' ? 'status LED dan firmware' : 'delapan sensor E-Nose') + ' dibuat di browser. Pilih Live untuk melihat pesan backend.'; }
    else if (streamPaused) { title = 'Pembaruan dashboard dijeda'; description = 'Backend tetap menerima pesan. Klik Lanjutkan stream untuk membaca kembali pesan yang masih tersedia.'; }
    else if (apiState === 'unavailable') { title = 'Buka dashboard melalui localhost'; description = 'Jalankan node serve.mjs untuk mengaktifkan pembacaan API dan unggah firmware.'; }
    else if (apiState === 'offline') { title = 'Backend belum terjangkau'; description = 'Jalankan cargo run di folder backend. Halaman memeriksa kembali secara otomatis; nilai lama tetap riwayat.'; }
    else if (apiState === 'connecting') { title = 'Menghubungkan dashboard ke backend…'; description = 'Menunggu respons API lokal.'; }
    else if (apiState === 'database-error') { title = 'Azure Cosmos DB belum terjangkau'; description = 'Data terakhir tetap menjadi riwayat. Dashboard mencoba membaca kembali secara otomatis.'; }
    else if (!mqttConnected) { title = 'API aktif · MQTT terputus'; description = 'Backend dapat dibaca, tetapi koneksi ke EMQX Cloud belum aktif. Nilai lama tetap riwayat.'; }
    else if (!mqttSubscribed) { title = 'EMQX Cloud terhubung · menunggu subscribe'; description = 'Periksa izin topik dan terminal backend.'; }
    else { title = storageMode === 'azure-cosmosdb' && databaseConnected ? 'Live · EMQX Cloud dan Azure Cosmos DB terhubung' : 'MQTT terhubung · pembaruan otomatis'; description = 'Pesan backend diperiksa setiap 1 detik. Sumber data uji tetap diberi label simulasi.'; }
    if (dashboardMode === 'live' && inputError && apiState === 'online') description += ' ' + inputError;
    if (dashboardMode === 'live' && pendingMessages > 0) description += ' ' + pendingMessages + ' pesan menunggu disimpan.';
    $('mode-title').textContent = title;
    $('mode-description').textContent = description;
    $('simulation-button').innerHTML = '<svg class="icon"><use href="#i-' + (running ? 'pause' : 'play') + '"/></svg><span>' + (running ? 'Jeda simulasi' : 'Mulai simulasi') + '</span>';
    $('simulation-button').setAttribute('aria-pressed', String(running));
    $('simulation-button').hidden = dashboardMode !== 'simulation';
    $('stream-button').textContent = streamPaused ? 'Lanjutkan stream' : 'Jeda stream';
    $('stream-button').setAttribute('aria-pressed', String(streamPaused));
    $('stream-button').disabled = !liveSupported;
    $('stream-button').hidden = dashboardMode !== 'live';
    $('mode-select').value = dashboardMode;
    $('simulation-profile').value = simulationProfile;
    $('simulation-profile-control').hidden = dashboardMode !== 'simulation';
    $('mode-help').textContent = dashboardMode === 'simulation' ? 'Data contoh lokal · terpisah dari pesan backend.' : 'Pesan dari backend · sumber simulasi tetap ditandai.';
    if ($('workflow-mqtt')) {
      $('workflow-mqtt').textContent = apiState === 'online' && mqttConnected && mqttSubscribed ? 'Terhubung ke EMQX Cloud' : 'Menunggu koneksi';
      $('workflow-backend').textContent = apiState === 'database-error' ? 'Cosmos DB belum terjangkau' : apiState === 'online' ? (storageMode === 'azure-cosmosdb' && databaseConnected ? 'Cosmos DB terhubung' : 'API lokal aktif') : 'Menunggu API lokal';
    }
  }

  function startSimulation() {
    if (simulationTimer !== null) return;
    dashboardMode = 'simulation';
    streamPaused = true;
    simulationTimer = setInterval(() => { ingest(simulationPayload(simulationIndex++), 'simulation'); }, 2500);
    ingest(simulationPayload(simulationIndex++), 'simulation');
  }

  function stopSimulation() {
    if (simulationTimer !== null) clearInterval(simulationTimer);
    simulationTimer = null;
    updateMode();
  }

  function selectMode(mode) {
    if (!['live','simulation'].includes(mode)) return;
    dashboardMode = mode;
    activeDevice = '';
    filter = 'all';
    $('history-filter').value = 'all';
    page = 1;
    if (mode === 'simulation') startSimulation();
    else { stopSimulation(); streamPaused = false; ingestMqttBatch(lastMessages); }
    render();
  }

  function prepareTelemetryLayout() {
    // Tambahan UI dipasang lewat JavaScript agar index.html dan judul pilihan pengguna tetap terjaga.
    if (document.head && document.createElement && !$('telemetry-ui-style')) {
      const style = document.createElement('style');
      style.id = 'telemetry-ui-style';
      style.textContent = `
        .device-telemetry-grid{grid-template-columns:repeat(3,minmax(0,1fr))}
        .device-reading small{white-space:pre-line;line-height:1.65}
        #reported-fw-state[data-state=FAILED]{color:#a24c3c}
        #reported-fw-state[data-state=UPDATED]{color:#39734e}
        #reported-fw-state[data-state=UNREPORTED]{color:#7b7569}
        .telemetry-evidence{display:flex;align-items:center;gap:13px;margin:0 24px 14px;padding:15px 17px;border:1px solid #dbe7d8;background:#f0f5ec;border-radius:12px;min-width:0}
        .telemetry-evidence-mark{font-size:24px;color:#54734f;flex-shrink:0}
        .telemetry-evidence>div{min-width:0;flex:1}
        .telemetry-evidence strong{display:block;font-size:13px;font-weight:600;overflow-wrap:anywhere}
        .telemetry-evidence p{margin:5px 0 0;font-size:11px;line-height:1.75;color:#75816d;overflow-wrap:anywhere}
        .telemetry-evidence .outline-tag{white-space:normal;font-size:9px}
        .telemetry-identity-note{margin:0 24px 14px;padding:12px 15px;border:1px solid #eadfbe;background:#fbf7eb;border-radius:10px;color:#8a713b;font-size:11px;line-height:1.8;overflow-wrap:anywhere}
        .device-telemetry-grid .device-reading{min-height:136px}
        .prediction-metric #prediction{font-size:clamp(23px,2.3vw,34px)}
        @media(max-width:1100px){.device-telemetry-grid{grid-template-columns:repeat(2,minmax(0,1fr))}.device-telemetry-grid .device-reading:last-child{grid-column:1/-1}}
        @media(max-width:680px){.device-telemetry-grid{grid-template-columns:1fr}.telemetry-evidence{margin:0 17px 12px;padding:12px;gap:10px;align-items:flex-start}.telemetry-evidence .outline-tag{display:none}.telemetry-evidence strong{font-size:12px}.telemetry-evidence p,.telemetry-identity-note{font-size:10px}.telemetry-identity-note{margin:0 17px 12px}.device-telemetry-grid .device-reading{min-height:120px}.prediction-metric #prediction{font-size:23px}}
      `;
      document.head.append(style);
    }
    const note = $('telemetry-note');
    if (note?.insertAdjacentHTML && !$('firmware-observation')) {
      note.insertAdjacentHTML('beforebegin', '<div class="telemetry-evidence" id="firmware-observation" hidden><span class="telemetry-evidence-mark" aria-hidden="true">↗</span><div><strong id="firmware-observation-title"></strong><p id="firmware-observation-description"></p></div><span class="outline-tag" id="firmware-observation-source"></span></div><p class="telemetry-identity-note" id="telemetry-identity-note" role="status" hidden></p>');
    }
    const ledCard = $('led-status')?.closest?.('.device-reading');
    if (ledCard) ledCard.hidden = true;
    $('telemetry-title').textContent = 'Firmware perangkat';
    for (const [id,label] of [['led-color','Warna uji firmware'],['reported-fw-version','Versi firmware aktif'],['reported-fw-state','Status pembaruan firmware']]) {
      const card = $(id)?.closest?.('.device-reading');
      const heading = card?.querySelector('span');
      if (heading) heading.textContent = label;
    }
  }

  function renderDeviceTelemetry() {
    const s = deviceSnapshot(deviceRecords());
    $('device-telemetry').hidden = !s?.hasTelemetry;
    if (!s?.hasTelemetry) return;
    const latest = s.latest;
    const status = s.ledReport?.payload.status_led;
    $('led-status').textContent = status || 'Belum dilaporkan';
    $('led-status').dataset.state = status || '';
    $('led-status-at').textContent = s.ledReport ? 'Sampel ' + clock(s.ledReport.received_at) + (s.intervalMs ? '\nJeda laporan ≈ ' + number(s.intervalMs/1000,1) + ' detik' : '') : 'Menunggu status LED';
    $('led-color').textContent = s.colorName || 'Belum dilaporkan';
    $('led-swatch').hidden = !s.swatch;
    $('led-swatch').style.backgroundColor = s.swatch;
    $('led-swatch').title = s.namedColor ? 'Warna dari label ' + s.colorName + ' pada telemetri.' : 'Warna dari nilai RGB yang dilaporkan.';
    $('led-rgb').textContent = s.colorName ? 'Label warna dari perangkat.' : 'Menunggu label warna perangkat.';
    $('reported-fw-version').textContent = s.firmware?.version || 'Belum dilaporkan';
    $('reported-fw-title').textContent = [s.title || 'Versi dari telemetri perangkat', s.firmware ? 'Dilaporkan ' + clock(s.versionReport.received_at) : 'Menunggu versi aktif dari perangkat'].join('\n');
    const stateLabels = {QUEUED:'Dalam antrean',INITIATED:'Update dimulai',DOWNLOADING:'Mengunduh',DOWNLOADED:'Unduhan selesai',VERIFIED:'Berkas diverifikasi',APPLYING:'Memasang',UPDATING:'Memasang',UPDATED:'Selesai dilaporkan',FAILED:'Gagal'};
    $('reported-fw-state').textContent = stateLabels[s.otaState] || s.otaState || 'Belum ada laporan';
    $('reported-fw-state').dataset.state = s.otaState || 'UNREPORTED';
    $('reported-fw-state-at').textContent = s.otaReport ? (stateLabels[s.otaState] || s.otaState) + ' · ' + clock(s.otaReport.received_at) + (s.otaState === 'UPDATED' ? '\nCocokkan versi aktif setelah perangkat menyala kembali.' : '\nKabar proses update dari perangkat.') : 'Kabar proses mengunduh atau memasang firmware akan muncul di sini.';
    $('reported-fw-error').textContent = s.error;
    $('reported-fw-error').hidden = !s.error;
    $('telemetry-source').textContent = transportLabel(latest);
    $('telemetry-source').className = 'source-pill ' + latest.transport;
    $('telemetry-device').textContent = deviceLabel(latest.payload);
    $('telemetry-note').textContent = 'Terakhir diterima ' + new Date(latest.received_at).toLocaleString('id-ID') + '.' + (latest.payload.device_id_inferred ? ' Identitas perangkat belum disertakan dalam pesan.' : '') + (latest.payload.test_id ? ' ID uji: ' + latest.payload.test_id + '.' : '');
    if ($('firmware-observation')) {
      $('firmware-observation').hidden = !s.firmware;
      $('firmware-observation-title').textContent = s.firmware ? 'Firmware v' + s.firmware.version + ' terbaca' : '';
      $('firmware-observation-description').textContent = s.transition ? 'Perubahan versi ' + s.transition.before + ' → ' + s.transition.after + ' terdeteksi ' + clock(s.transition.received_at) + '. Kabar proses update ditampilkan pada kartu status pembaruan.' : 'Versi yang sedang berjalan dilaporkan lewat telemetri. Kabar proses update tersedia pada kartu status pembaruan.';
      $('firmware-observation-source').textContent = transportLabel(latest);
    }
    if ($('telemetry-identity-note')) {
      const unassigned = modeRecords().filter(record => record.transport === latest.transport && record.payload.source === latest.payload.source && record.payload.device_id_inferred && record.payload.fw_state && !latest.payload.device_id_inferred);
      $('telemetry-identity-note').hidden = !unassigned.length;
      $('telemetry-identity-note').textContent = unassigned.length ? 'Riwayat menyimpan ' + unassigned.length + ' pesan proses update tanpa identitas perangkat. Pesannya sudah diterima; keterkaitannya dengan ' + latest.payload.device_id + ' belum diketahui. Pilih “Semua perangkat · terbaru” untuk memeriksanya di riwayat.' : '';
    }
  }

  function renderMetrics() {
    const latest = latestRecord();
    if (!latest) {
      $('prediction').textContent = '—'; $('confidence').textContent = '—'; $('confidence-fill').style.width = '0%';
      $('prediction-source').textContent = 'Menunggu data'; $('device').textContent = activeDevice || '—';
      $('sensor-count').textContent = '0'; $('sensor-note').textContent = 'Menunggu nilai sensor'; $('sample-count').textContent = '0';
      $('updated-at').textContent = 'Belum ada pesan'; $('chart-unit').textContent = 'Satuan mengikuti payload';
      $('channel-footnote').textContent = 'Delapan kanal gas dan DHT22 ditampilkan sesuai data yang diterima.';
      for (const key of ['dht1_temp','dht1_hum','dht2_temp','dht2_hum']) $(key.replace('_','-')).textContent = '—';
      return;
    }
    const p = latest.payload;
    const channels = Object.keys(p.sensors || {});
    $('prediction').textContent = p.prediction || 'Belum ada prediksi';
    $('confidence').textContent = Number.isFinite(p.confidence_pct) ? number(p.confidence_pct) : '—';
    $('confidence-fill').style.width = (p.confidence_pct || 0) + '%';
    $('prediction-source').textContent = transportLabel(latest);
    $('device').textContent = deviceLabel(p);
    $('sensor-count').textContent = channels.length;
    $('sensor-note').textContent = channels.length ? (latest.transport === 'simulation' ? '4 MQ + 4 TGS · nilai simulasi' : 'Kanal gas sesuai payload JSON') : 'Data sensor belum disertakan';
    $('sample-count').textContent = number(deviceRecords().length, 0);
    $('updated-at').textContent = 'Diterima ' + clock(latest.received_at);
    $('chart-unit').textContent = channels.length ? 'Satuan tampilan: ' + chartUnit(p) : 'Tanpa data sensor';
    $('channel-footnote').textContent = latest.transport === 'simulation' ? 'Delapan nama sensor mengikuti repo. Nilai tegangan merupakan simulasi.' : 'DHT22 ditampilkan terpisah dari kanal gas. Nilai mengikuti payload.';
    for (const key of ['dht1_temp','dht1_hum','dht2_temp','dht2_hum']) {
      const value = p.environment?.[key];
      $(key.replace('_','-')).textContent = Number.isFinite(value) ? number(value) : '—';
    }
  }

  function renderChannels() {
    const latest = latestRecord()?.payload;
    const entries = Object.entries(latest?.sensors || {});
    $('channels-title').textContent = entries.length ? entries.length + ' sensor gas' : 'Menunggu sensor gas';
    $('channel-list').innerHTML = entries.length ? entries.map(([key, value]) => '<div class="channel-row"><div class="channel-top"><span class="channel-name"><i style="background:' + channelColor(key) + '"></i>' + esc(sensorLabel(key)) + '</span><strong class="channel-value">' + number(chartValue(value, latest), displayUnit === 'V' ? 3 : 2) + '</strong></div><div class="channel-unit">' + esc(chartUnit(latest)) + '</div></div>').join('') : '<p class="empty-channels">' + (latest ? 'Nilai sensor belum disertakan dalam pesan ini.' : 'Menunggu data dari backend.') + '</p>';
  }

  function svgElement(name, attributes, text) {
    const node = document.createElementNS('http://www.w3.org/2000/svg', name);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, String(value));
    if (text !== undefined) node.textContent = String(text);
    return node;
  }

  function renderChart() {
    const svg = $('sensor-chart');
    svg.replaceChildren();
    const latest = latestRecord();
    const allChannels = Object.keys(latest?.payload.sensors || {});
    const channels = allChannels.filter(channel => !hiddenChannels.has(channel));
    $('chart-legend').innerHTML = allChannels.map(channel => '<button type="button" class="legend-item channel-toggle' + (hiddenChannels.has(channel) ? ' channel-hidden' : '') + '" data-channel="' + esc(channel) + '" aria-pressed="' + !hiddenChannels.has(channel) + '"><i class="legend-line" style="background:' + channelColor(channel) + '"></i>' + esc(sensorLabel(channel)) + '</button>').join('');
    $('chart-empty').hidden = channels.length > 0;
    $('chart-empty').textContent = allChannels.length ? 'Pilih kanal pada legenda atau klik Semua kanal.' : latest ? 'Pesan ini belum menyertakan nilai sensor.' : 'Menunggu data sensor dari backend.';
    $('chart-subtitle').textContent = channels.length ? (latest.transport === 'simulation' ? 'Pola sintetis untuk menguji tampilan; bukan pengukuran hardware.' : 'Arahkan kursor ke titik untuk melihat nilai dan waktu terima. Celah berarti data tidak tersedia.') : latest ? 'Grafik mengikuti nilai sensor yang disertakan dalam pesan.' : 'Menunggu pesan dari backend.';
    if (!channels.length) return;
    // Hindari mencampur kanal beda perangkat, satuan, atau sumber dalam satu plot.
    const history = modeRecords().filter(record => record.transport === latest.transport && record.payload.source === latest.payload.source && record.payload.device_id === latest.payload.device_id && record.payload.sensor_unit === latest.payload.sensor_unit).slice(-chartWindow);
    const values = history.flatMap(record => channels.map(channel => record.payload.sensors?.[channel]).filter(Number.isFinite).map(value => chartValue(value, record.payload)));
    if (!values.length) return;
    const low = Math.min(...values), high = Math.max(...values);
    const spread = Math.max(high - low, Math.abs(high) * .05, chartUnit(latest.payload) === 'V' ? .001 : 1);
    const yMin = low - spread * .15;
    const yMax = high + spread * .15;
    const box = { left:58, right:744, top:18, bottom:222 };
    const times = history.map(record => Date.parse(record.received_at));
    const firstTime = Math.min(...times), lastTime = Math.max(...times);
    const x = i => box.left + (lastTime === firstTime ? (box.right - box.left) / 2 : (times[i] - firstTime) * (box.right - box.left) / (lastTime - firstTime));
    const y = v => box.bottom - (v - yMin) / (yMax - yMin) * (box.bottom - box.top);
    for (let i = 0; i <= 4; i++) {
      const yy = box.top + i * (box.bottom - box.top) / 4;
      svg.append(svgElement('line', {x1:box.left,y1:yy,x2:box.right,y2:yy,stroke:'#edf0e6','stroke-width':1,'stroke-dasharray':'3 5'}));
      const val = yMax - i * (yMax - yMin) / 4;
      const label = Math.abs(val) >= 1000000 ? val.toExponential(1) : number(val, spread < 10 ? 2 : 0);
      svg.append(svgElement('text', {x:box.left-12,y:yy+4,fill:'#a5ad98','font-size':10,'text-anchor':'end','font-family':'Segoe UI, Arial, sans-serif'}, label));
    }
    const tickCount = Math.min(5, history.length);
    for (let i = 0; i < tickCount; i++) {
      const index = tickCount === 1 ? 0 : Math.round(i * (history.length - 1) / (tickCount - 1));
      svg.append(svgElement('text', {x:x(index),y:246,fill:'#a5ad98','font-size':9,'text-anchor':'middle','font-family':'Segoe UI, Arial, sans-serif'}, clock(history[index].received_at)));
    }
    channels.forEach(channel => {
      let path = '', connected = false;
      history.forEach((record, j) => {
        const raw = record.payload.sensors?.[channel];
        if (!Number.isFinite(raw)) { connected = false; return; }
        const value = chartValue(raw, record.payload);
        path += (connected ? ' L ' : ' M ') + x(j).toFixed(2) + ' ' + y(value).toFixed(2);
        connected = true;
        const point = svgElement('circle', {cx:x(j),cy:y(value),r:4,fill:channelColor(channel),stroke:'#fff','stroke-width':1.2,class:'chart-point'});
        point.append(svgElement('title', {}, sensorLabel(channel) + ': ' + number(value, 3) + ' ' + chartUnit(record.payload) + ' · ' + clock(record.received_at) + ' · ' + record.payload.device_id));
        svg.append(point);
      });
      svg.append(svgElement('path', {d:path.trim(),fill:'none',stroke:channelColor(channel),'stroke-width':2.5,'stroke-linejoin':'round','stroke-linecap':'round','pointer-events':'none'}));
    });
  }

  function filteredRecords() {
    return records.map((record, index) => ({record,index})).reverse().filter(({record}) => (dashboardMode === 'simulation' ? record.transport === 'simulation' : record.transport !== 'simulation') && (!activeDevice || record.payload.device_id === activeDevice) && (filter === 'all' || record.transport === filter));
  }

  function renderHistory() {
    const rows = filteredRecords();
    const pages = Math.max(1, Math.ceil(rows.length / 6));
    page = Math.max(1, Math.min(page, pages));
    $('history-body').innerHTML = rows.slice((page - 1) * 6, page * 6).map(({record,index}) => {
      const p = record.payload;
      const firmware = activeFirmware(p);
      const summary = p.prediction || (hasDeviceTelemetry(p) ? [p.warna || p.warna_kedip || '', firmware ? 'v' + firmware.version : '', p.fw_state || ''].filter(Boolean).join(' · ') || 'Telemetri perangkat' : 'Belum ada prediksi');
      return '<tr><td>' + esc(deviceLabel(p)) + '</td><td>' + esc(new Intl.DateTimeFormat('id-ID', {day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit',second:'2-digit'}).format(new Date(record.received_at))) + '</td><td title="' + esc(summary) + '">' + esc(summary) + '</td><td><div class="table-confidence"><span>' + (Number.isFinite(p.confidence_pct) ? number(p.confidence_pct) + '%' : '—') + '</span><span class="table-confidence-track"><span style="width:' + (p.confidence_pct || 0) + '%"></span></span></div></td><td><span class="source-pill ' + record.transport + '">' + esc(transportLabel(record)) + '</span></td><td><button class="detail-button" data-index="' + index + '" aria-label="Lihat payload pesan ' + (index + 1) + '"><svg class="icon"><use href="#i-arrow"/></svg></button></td></tr>';
    }).join('') || '<tr><td colspan="6" class="empty-table">Belum ada pesan untuk sumber ini.</td></tr>';
    $('history-summary').textContent = rows.length ? 'Menampilkan ' + ((page-1)*6+1) + '–' + Math.min(page*6, rows.length) + ' dari ' + rows.length + ' pesan' : '0 pesan';
    $('page-number').textContent = page + ' / ' + pages;
    $('previous-page').disabled = page <= 1;
    $('next-page').disabled = page >= pages;
    $('export-button').disabled = rows.length === 0;
  }

  function renderControls() {
    const visible = modeRecords();
    const devices = [...new Set(visible.filter(record => !record.payload.device_id_inferred).map(record => record.payload.device_id))].sort();
    if (activeDevice && !devices.includes(activeDevice)) activeDevice = '';
    $('device-filter').innerHTML = '<option value="">Semua perangkat · terbaru</option>' + devices.map(device => {
      const record = visible.findLast(item => item.payload.device_id === device && item.payload.device_id_inferred && item.payload.fw_state) || visible.findLast(item => item.payload.device_id === device);
      return '<option value="' + esc(device) + '">' + esc(deviceLabel(record.payload)) + '</option>';
    }).join('');
    $('device-filter').value = activeDevice;
    const payload = latestRecord()?.payload;
    const canConvert = payload && ['mV', 'V'].includes(payload.sensor_unit);
    if (!canConvert) displayUnit = 'native';
    $('display-unit').disabled = !canConvert;
    $('display-unit').value = displayUnit;
    $('display-unit').options[0].textContent = 'Asli' + (payload?.sensor_unit ? ' (' + payload.sensor_unit + ')' : '');
    $('all-channels').disabled = !Object.keys(payload?.sensors || {}).length;
    $('invert-channels').disabled = $('all-channels').disabled;
  }

  function render() { renderControls(); renderDeviceTelemetry(); renderMetrics(); renderChannels(); renderChart(); renderHistory(); updateMode(); }

  function ingestMqttBatch(messages) {
    let changed = false;
    for (const message of messages) {
      if (!message || typeof message.id !== 'string' || !message.id.trim() || message.id.length > 160 || seenMqttIds.has(message.id)) continue;
      seenMqttIds.add(message.id);
      while (seenMqttIds.size > 2000) seenMqttIds.delete(seenMqttIds.values().next().value);
      changed = true;
      try {
        if (!Number.isSafeInteger(message.received_at_ms) || message.received_at_ms < 0) throw new Error('Waktu terima backend tidak valid.');
        const record = createRecord(message.payload, 'mqtt', new Date(message.received_at_ms).toISOString(), message.id);
        records.push(record);
        inputError = '';
      } catch (error) {
        inputError = 'Ada payload yang ditolak: ' + error.message;
        console.warn(inputError);
      }
    }
    if (changed) { trimRecords(); page = 1; save(); render(); }
  }

  async function pollBackend() {
    try {
      const response = await fetch('/api/telemetry', {cache:'no-store', signal:AbortSignal.timeout(7000)});
      const data = await response.json();
      if (!response.ok) {
        if (data.database_connected === false) {
          apiState = 'database-error'; databaseConnected = false;
          mqttConnected = data.mqtt_connected === true; mqttSubscribed = data.mqtt_subscribed === true;
          pendingMessages = Number.isSafeInteger(data.pending_messages) ? data.pending_messages : 0;
          return;
        }
        throw new Error('API ' + response.status);
      }
      if (!Array.isArray(data.messages) || typeof data.mqtt_connected !== 'boolean' || typeof data.mqtt_subscribed !== 'boolean') throw new Error('Respons API tidak sesuai.');
      apiState = 'online'; mqttConnected = data.mqtt_connected; mqttSubscribed = data.mqtt_subscribed;
      databaseConnected = typeof data.database_connected === 'boolean' ? data.database_connected : null;
      storageMode = data.storage || '';
      pendingMessages = Number.isSafeInteger(data.pending_messages) && data.pending_messages >= 0 ? data.pending_messages : 0;
      lastMessages = data.messages;
      if (dashboardMode === 'live' && !streamPaused) ingestMqttBatch(lastMessages);
    } catch { apiState = 'offline'; mqttConnected = false; mqttSubscribed = false; databaseConnected = null; }
    finally { updateMode(); setTimeout(pollBackend, 1000); }
  }

  const minimalExample = { source:'simulation', test_id:'ti-project-led-001', status_led:'NYALA', warna:'HIJAU', r:0, g:60, b:0, current_fw_version:'2.0.0', current_fw_title:'esp32-fw' };
  $('today').textContent = new Intl.DateTimeFormat('id-ID', {day:'numeric',month:'long',year:'numeric'}).format(new Date());
  $('json-input').value = JSON.stringify(minimalExample, null, 2);
  $('simulation-button').addEventListener('click', () => simulationTimer !== null ? stopSimulation() : startSimulation());
  $('mode-select').addEventListener('change', event => selectMode(event.target.value));
  $('simulation-profile').addEventListener('change', event => { if (!['led','sensors'].includes(event.target.value)) return; simulationProfile = event.target.value; activeDevice = ''; stopSimulation(); startSimulation(); render(); });
  $('stream-button').addEventListener('click', () => { streamPaused = !streamPaused; if (!streamPaused) { stopSimulation(); ingestMqttBatch(lastMessages); } render(); });
  $('device-filter').addEventListener('change', event => { activeDevice = event.target.value; page = 1; render(); });
  $('display-unit').addEventListener('change', event => { displayUnit = event.target.value; render(); });
  $('all-channels').addEventListener('click', () => { hiddenChannels.clear(); renderChart(); });
  $('invert-channels').addEventListener('click', () => { Object.keys(latestRecord()?.payload.sensors || {}).forEach(channel => hiddenChannels.has(channel) ? hiddenChannels.delete(channel) : hiddenChannels.add(channel)); renderChart(); });
  $('chart-legend').addEventListener('click', event => { const button = event.target.closest('button[data-channel]'); if (!button) return; const channel = button.dataset.channel; hiddenChannels.has(channel) ? hiddenChannels.delete(channel) : hiddenChannels.add(channel); renderChart(); });
  $('import-button').addEventListener('click', () => { $('json-error').hidden = true; $('json-dialog').showModal(); });
  $('close-json').addEventListener('click', () => $('json-dialog').close());
  $('example-button').addEventListener('click', () => { $('json-input').value = JSON.stringify(minimalExample, null, 2); $('json-error').hidden = true; });
  $('json-form').addEventListener('submit', event => {
    event.preventDefault();
    try { ingest($('json-input').value); $('json-dialog').close(); notify('JSON ditampilkan. Simulasi dijeda.'); }
    catch (error) { $('json-error').textContent = error.message; $('json-error').hidden = false; }
  });
  $('chart-window').addEventListener('change', event => { chartWindow = Number(event.target.value); renderChart(); });
  $('history-filter').addEventListener('change', event => { filter = event.target.value; page = 1; renderHistory(); });
  $('previous-page').addEventListener('click', () => { page--; renderHistory(); });
  $('next-page').addEventListener('click', () => { page++; renderHistory(); });
  $('history-body').addEventListener('click', event => {
    const button = event.target.closest('button[data-index]');
    if (!button) return;
    const record = records[Number(button.dataset.index)];
    if (!record) return;
    $('detail-description').textContent = 'Diterima ' + new Date(record.received_at).toLocaleString('id-ID') + ' melalui ' + transportLabel(record) + (record.message_id ? ' · ID ' + record.message_id : '') + '.';
    $('detail-payload').textContent = JSON.stringify(record.payload, null, 2);
    $('detail-dialog').showModal();
  });
  $('close-detail').addEventListener('click', () => $('detail-dialog').close());
  $('export-button').addEventListener('click', () => {
    const exported = filteredRecords().map(({record}) => record).reverse();
    const blob = new Blob([toCSV(exported)], {type:'text/csv;charset=utf-8;'});
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url; a.download = 'enose-riwayat-' + new Date().toISOString().slice(0,10) + '.csv';
    document.body.append(a); a.click(); a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
    notify(exported.length + ' pesan sesuai filter diekspor ke CSV.');
  });
  document.querySelectorAll('.nav-link').forEach(link => link.addEventListener('click', () => {
    document.querySelectorAll('.nav-link').forEach(item => item.classList.remove('active'));
    link.classList.add('active');
  }));
  if ('IntersectionObserver' in window) {
    const observer = new IntersectionObserver(entries => {
      for (const entry of entries) {
        if (!entry.isIntersecting) continue;
        document.querySelectorAll('.nav-link').forEach(link => link.classList.toggle('active', link.getAttribute('href') === '#' + entry.target.id));
      }
    }, {rootMargin:'-15% 0px -60% 0px',threshold:0});
    ['overview','platform5c','history','ota','workflow'].forEach(id => { const el = $(id); if (el) observer.observe(el); });
  }

  // Titik integrasi berikutnya. Fungsi ini tidak membuka koneksi MQTT/API sendiri.
  window.enoseDashboard = Object.freeze({ ingestTelemetry: payload => ingest(payload), pauseSimulation: stopSimulation, validateTelemetry: parseTelemetry });
  restore();
  simulationIndex = records.length;
  if (!records.length && !liveSupported) {
    const now = Date.now();
    for (let i = 0; i < 18; i++) {
      const timestamp = new Date(now - (18-i) * 2500).toISOString();
      records.push(createRecord(simulationPayload(i,timestamp), 'simulation', timestamp));
    }
    simulationIndex = 18;
  }
  prepareTelemetryLayout();
  render();
  // Saat membuka kembali riwayat impor, jangan menimpanya dengan demo otomatis.
  if (liveSupported) pollBackend();
  else if (records.at(-1)?.transport !== 'manual') startSimulation();
})();
