/* Validasi data dipisah agar mudah digunakan kembali saat backend Rust siap. */
(function (root) {
  'use strict';
  const MAX_RECORDS = 500;
  // Urutan mengikuti README dan firmware Rust repo TA-Rafi-Cepmek.
  const SENSOR_CONFIG = [
    {key:'mq6',label:'MQ-6',adc:'ADS 0x48 · A0'},
    {key:'mq135',label:'MQ-135',adc:'ADS 0x48 · A1'},
    {key:'mq7',label:'MQ-7',adc:'ADS 0x48 · A2'},
    {key:'mq3',label:'MQ-3',adc:'ADS 0x48 · A3'},
    {key:'tgs2602',label:'TGS-2602',adc:'ADS 0x49 · A0'},
    {key:'tgs2620',label:'TGS-2620',adc:'ADS 0x49 · A1'},
    {key:'tgs2611',label:'TGS-2611',adc:'ADS 0x49 · A2'},
    {key:'tgs2600',label:'TGS-2600',adc:'ADS 0x49 · A3'}
  ];
  const DEMO_CHANNELS = SENSOR_CONFIG.map(sensor => sensor.key);
  const ENVIRONMENT_KEYS = ['dht1_temp','dht1_hum','dht2_temp','dht2_hum'];
  const DEVICE_FIELDS = ['status_led','warna','r','g','b','current_fw_title','current_fw_version','fw_title','fw_version','warna_kedip','fw_state','fw_error'];
  const hasDeviceTelemetry = payload => DEVICE_FIELDS.some(key => payload?.[key] !== undefined);
  const sensorKey = name => {
    const compact = name.toLowerCase().replace(/[-_\s]/g,'');
    return DEMO_CHANNELS.includes(compact) ? compact : name;
  };
  const sensorLabel = name => SENSOR_CONFIG.find(sensor => sensor.key === name)?.label || name;

  function shortText(value, name, max, required) {
    if (value == null && !required) return undefined;
    if (typeof value !== 'string' || !value.trim() || value.length > max) {
      throw new Error(name + ' harus berupa teks 1–' + max + ' karakter.');
    }
    return value.trim();
  }

  function parseTelemetry(input) {
    let value = input;
    if (typeof input === 'string') {
      try { value = JSON.parse(input); }
      catch { throw new Error('JSON belum valid. Periksa tanda kutip, koma, dan kurung kurawal.'); }
    }
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      throw new Error('Payload harus berupa satu objek JSON.');
    }
    const rawSensors = value.sensors;
    const isRepoPayload = rawSensors && typeof rawSensors === 'object' && !Array.isArray(rawSensors) && Object.keys(rawSensors).some(key => DEMO_CHANNELS.includes(sensorKey(key)));
    const deviceTelemetry = {};
    for (const key of ['warna','current_fw_title','current_fw_version','fw_title','fw_version','warna_kedip','fw_state','fw_error']) {
      if (value[key] !== undefined) deviceTelemetry[key] = shortText(value[key], key, key === 'fw_error' ? 240 : 80, true);
    }
    if (value.status_led !== undefined) {
      const status = shortText(value.status_led, 'status_led', 16, true).toUpperCase();
      if (!['NYALA','PADAM'].includes(status)) throw new Error('status_led harus NYALA atau PADAM.');
      deviceTelemetry.status_led = status;
    }
    for (const key of ['r','g','b']) {
      if (value[key] === undefined) continue;
      if (!Number.isInteger(value[key]) || value[key] < 0 || value[key] > 255) throw new Error(key + ' harus bilangan bulat 0–255.');
      deviceTelemetry[key] = value[key];
    }
    const inferredDevice = value.device_id === undefined && hasDeviceTelemetry(deviceTelemetry);
    const result = { device_id: inferredDevice ? 'ti-project-tanpa-id' : value.device_id === undefined && isRepoPayload ? 'serial-import' : shortText(value.device_id, 'device_id', 80, true) };
    if (inferredDevice || (result.device_id === 'ti-project-tanpa-id' && value.device_id_inferred === true)) result.device_id_inferred = true;
    Object.assign(result, deviceTelemetry);
    if (value.test_id !== undefined) result.test_id = shortText(value.test_id, 'test_id', 120, true);
    if (value.prediction !== undefined) result.prediction = shortText(value.prediction, 'prediction', 80, true);
    if (value.confidence_pct !== undefined) {
      if (typeof value.confidence_pct !== 'number' || !Number.isFinite(value.confidence_pct) || value.confidence_pct < 0 || value.confidence_pct > 100) {
        throw new Error('confidence_pct harus berupa angka 0–100, misalnya 95.5.');
      }
      result.confidence_pct = value.confidence_pct;
    }
    if (value.source !== undefined) result.source = shortText(value.source, 'source', 80, true);
    if (value.timestamp !== undefined) {
      if (Number.isSafeInteger(value.timestamp) && value.timestamp >= 0) {
        // Timestamp numerik pada repo adalah uptime, bukan waktu kalender.
        result.uptime_ms = value.timestamp;
      } else {
        if (typeof value.timestamp !== 'string' || !/^\d{4}-\d{2}-\d{2}T/.test(value.timestamp) || !/(Z|[+-]\d{2}:\d{2})$/.test(value.timestamp) || !Number.isFinite(Date.parse(value.timestamp))) {
          throw new Error('timestamp harus ISO 8601 dengan zona waktu, atau uptime milidetik nonnegatif seperti JSON repo.');
        }
        result.timestamp = new Date(value.timestamp).toISOString();
      }
    }
    if (value.uptime_ms !== undefined) {
      if (!Number.isSafeInteger(value.uptime_ms) || value.uptime_ms < 0) throw new Error('uptime_ms harus bilangan bulat nonnegatif.');
      result.uptime_ms = value.uptime_ms;
    }
    if (value.sensors !== undefined) {
      if (!value.sensors || typeof value.sensors !== 'object' || Array.isArray(value.sensors)) {
        throw new Error('sensors harus berupa objek nama kanal dan nilai angka.');
      }
      const entries = Object.entries(value.sensors);
      if (entries.length > 16) throw new Error('Maksimal 12 kanal gas ditambah 4 nilai DHT per pesan.');
      result.sensors = Object.create(null);
      for (const [name, reading] of entries) {
        if (!name.trim() || name.length > 48 || ['__proto__', 'constructor', 'prototype'].includes(name)) {
          throw new Error('Nama kanal sensor tidak valid (maksimal 48 karakter).');
        }
        if (typeof reading !== 'number' || !Number.isFinite(reading) || Math.abs(reading) > 1e12) {
          throw new Error('Nilai kanal ' + name + ' harus angka valid antara -1e12 dan 1e12.');
        }
        if (ENVIRONMENT_KEYS.includes(name)) {
          result.environment ||= {};
          result.environment[name] = reading;
        } else {
          const key = sensorKey(name);
          if (Object.hasOwn(result.sensors,key)) throw new Error('Kanal sensor muncul dua kali: ' + key);
          result.sensors[key] = reading;
        }
      }
      if (Object.keys(result.sensors).length > 12) throw new Error('Maksimal 12 kanal gas per pesan.');
      const sorted = Object.create(null);
      [...DEMO_CHANNELS, ...Object.keys(result.sensors).filter(key => !DEMO_CHANNELS.includes(key))].forEach(key => {
        if (Object.hasOwn(result.sensors,key)) sorted[key] = result.sensors[key];
      });
      result.sensors = sorted;
    }
    if (value.environment !== undefined) {
      if (!value.environment || typeof value.environment !== 'object' || Array.isArray(value.environment)) throw new Error('environment harus objek nilai DHT.');
      for (const key of ENVIRONMENT_KEYS) {
        if (value.environment[key] === undefined) continue;
        if (!Number.isFinite(value.environment[key]) || Math.abs(value.environment[key]) > 1e12) throw new Error(key + ' harus angka valid.');
        result.environment ||= {};
        result.environment[key] = value.environment[key];
      }
    }
    if (value.sensor_unit !== undefined) result.sensor_unit = shortText(value.sensor_unit, 'sensor_unit', 32, true);
    else if (isRepoPayload && value.device_id === undefined) result.sensor_unit = 'mV';
    if (!result.prediction && !Object.keys(result.sensors || {}).length && !hasDeviceTelemetry(result)) throw new Error('Sertakan data sensor, prediksi, status LED, atau informasi firmware.');
    if (value.status && typeof value.status === 'object' && !Array.isArray(value.status)) {
      result.status = {};
      for (const key of ['inlet_pump','inlet_valve','outlet_pump','outlet_valve','inlet_time','outlet_time','elapsed_time']) {
        const item = value.status[key];
        if (typeof item === 'boolean' || (typeof item === 'number' && Number.isFinite(item))) result.status[key] = item;
      }
    }
    return result;
  }

  function createRecord(input, transport = 'manual', receivedAt = new Date().toISOString(), messageId) {
    const payload = parseTelemetry(input);
    if (!['manual', 'simulation', 'mqtt'].includes(transport)) throw new Error('Cara masuk pesan tidak dikenal.');
    if (!Number.isFinite(Date.parse(receivedAt))) throw new Error('Waktu terima tidak valid.');
    const record = { payload, transport, received_at: new Date(receivedAt).toISOString() };
    if (transport === 'mqtt') record.message_id = shortText(messageId, 'id pesan MQTT', 160, true);
    return record;
  }

  function demoPayload(index, timestamp = new Date().toISOString()) {
    const sensors = {};
    const base = [1440, 2210, 1800, 1030, 1610, 2450, 1200, 1990];
    DEMO_CHANNELS.forEach((name, i) => {
      sensors[name] = Math.round(base[i] + Math.sin(index * .38 + i * .9) * (180 + i * 18) + Math.cos(index * .73 + i) * 45);
    });
    return { device_id: 'enose-01', prediction: 'Arabica', confidence_pct: Number((94.2 + Math.sin(index * .31) * 2.3).toFixed(1)), source: 'simulation', timestamp, sensors, sensor_unit: 'mV', environment:{dht1_temp:28.5+Math.sin(index*.12)*.4,dht1_hum:65.2,dht2_temp:28.7,dht2_hum:64.9} };
  }

  function demoLedPayload(index, timestamp = new Date().toISOString()) {
    const on = index % 2 === 0;
    return {device_id:'ti-project-demo', source:'simulation', timestamp, status_led:on ? 'NYALA' : 'PADAM', warna:'HIJAU', r:0, g:on ? 60 : 0, b:0, current_fw_version:'2.0.0', current_fw_title:'esp32-fw'};
  }

  // Firmware kelas A mengirim fw_version bersama status_led sebagai versi berjalan.
  // fw_version pada pesan proses OTA saja dapat berarti versi tujuan.
  function activeFirmware(payload) {
    if (payload?.current_fw_version) return {version:payload.current_fw_version, field:'current_fw_version'};
    if (payload?.status_led !== undefined && payload.fw_version) return {version:payload.fw_version, field:'fw_version'};
    return null;
  }

  function latestTelemetryRecord(records) {
    // Laporan proses MQTT tanpa ID tetap di riwayat; jangan menutupi telemetri
    // perangkat. Impor manual tetap menjadi pilihan eksplisit pengguna.
    const candidates = records.filter(record => !(record.transport === 'mqtt' && record.payload.device_id_inferred && record.payload.fw_state && record.payload.status_led === undefined && !record.payload.sensors && !record.payload.prediction));
    return (candidates.length ? candidates : records).reduce((latest,record) => !latest || Date.parse(record.received_at) >= Date.parse(latest.received_at) ? record : latest, undefined);
  }

  const COLOR_NAMES = Object.freeze({
    HIJAU:'#42a765', GREEN:'#42a765', MERAH:'#e05652', RED:'#e05652',
    BIRU:'#4c83d5', BLUE:'#4c83d5', KUNING:'#e4b932', YELLOW:'#e4b932',
    UNGU:'#9c6acc', PURPLE:'#9c6acc', PUTIH:'#f4f4f0', WHITE:'#f4f4f0',
    HITAM:'#242a25', BLACK:'#242a25', ORANYE:'#e89435', JINGGA:'#e89435',
    ORANGE:'#e89435', CYAN:'#42b8c0', TOSKA:'#42b8c0'
  });

  function deviceSnapshot(records) {
    const latest = latestTelemetryRecord(records);
    if (!latest) return null;
    const sameSource = record => record.transport === latest.transport && record.payload.source === latest.payload.source;
    const matching = records.filter(record => sameSource(record) && record.payload.device_id === latest.payload.device_id && Boolean(record.payload.device_id_inferred) === Boolean(latest.payload.device_id_inferred))
      .slice().sort((a,b) => Date.parse(a.received_at) - Date.parse(b.received_at));
    const field = key => matching.findLast(record => record.payload[key] !== undefined);
    const ledReport = field('status_led');
    const rgbReport = matching.findLast(record => ['r','g','b'].every(key => Number.isInteger(record.payload[key])));
    const rgb = rgbReport ? ['r','g','b'].map(key => rgbReport.payload[key]) : null;
    const colorReport = matching.findLast(record => record.payload.warna || record.payload.warna_kedip);
    const colorName = colorReport?.payload.warna || colorReport?.payload.warna_kedip || '';
    const namedColor = COLOR_NAMES[colorName.trim().toUpperCase()];
    const swatch = namedColor || (rgb ? 'rgb(' + rgb.join(',') + ')' : '');
    const versions = matching.filter(record => activeFirmware(record.payload));
    const versionReport = versions.at(-1);
    const firmware = versionReport ? activeFirmware(versionReport.payload) : null;
    let transition = null;
    for (let i=1;i<versions.length;i++) {
      const before = activeFirmware(versions[i-1].payload).version;
      const after = activeFirmware(versions[i].payload).version;
      if (before !== after) transition = {before, after, received_at:versions[i].received_at};
    }
    const titleReport = matching.findLast(record => record.payload.current_fw_title || (record.payload.status_led !== undefined && record.payload.fw_title));
    const title = titleReport?.payload.current_fw_title || titleReport?.payload.fw_title || '';
    const otaReport = field('fw_state');
    const otaState = otaReport?.payload.fw_state?.toUpperCase() || '';
    const errorReport = field('fw_error');
    const error = errorReport && (!otaReport || matching.indexOf(errorReport) >= matching.indexOf(otaReport)) ? errorReport.payload.fw_error : '';
    const unassignedOta = latest.payload.device_id_inferred ? [] : records.filter(record => sameSource(record) && record.payload.device_id_inferred && record.payload.fw_state);
    const ledReports = matching.filter(record => record.payload.status_led !== undefined).slice(-12);
    const intervals = ledReports.slice(1).map((record,i) => Date.parse(record.received_at) - Date.parse(ledReports[i].received_at)).filter(value => value > 0).sort((a,b) => a-b);
    const intervalMs = intervals.length ? intervals[Math.floor(intervals.length/2)] : null;
    const repeatedOff = ledReports.length >= 4 && ledReports.slice(-4).every(record => record.payload.status_led === 'PADAM');
    return {latest, matching, hasTelemetry:matching.some(record => hasDeviceTelemetry(record.payload)), ledReport, rgbReport, rgb,
      colorName, swatch, namedColor:Boolean(namedColor), versionReport, firmware, title, transition,
      otaReport, otaState, error, unassignedOta, intervalMs, repeatedOff};
  }

  function escapeHTML(value) {
    return String(value).replace(/[&<>"']/g, character => ({ '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;' }[character]));
  }

  function csvCell(value) {
    let text = value == null ? '' : String(value);
    // Teks dari perangkat tidak boleh menjadi formula saat CSV dibuka di spreadsheet.
    if (typeof value === 'string' && /^[\s]*[=+\-@\t\r\n]/.test(text)) text = "'" + text;
    return '"' + text.replace(/"/g, '""') + '"';
  }

  function toCSV(records) {
    const deviceColumns = ['status_led','warna','r','g','b','current_fw_title','current_fw_version','fw_title','fw_version','fw_state','fw_error','test_id','device_id_inferred'];
    const headers = ['received_at', 'device_timestamp', 'device_id', 'prediction', 'confidence_pct', 'source', 'input_method', 'sensor_unit', ...DEMO_CHANNELS, 'sensors_json', 'device_uptime_ms', 'environment_json', 'status_json', 'message_id', ...deviceColumns, 'active_fw_version','active_fw_version_field'];
    const rows = records.map(record => {
      const p = record.payload;
      const active = activeFirmware(p);
      return [record.received_at, p.timestamp, p.device_id, p.prediction, p.confidence_pct, p.source, record.transport, p.sensor_unit, ...DEMO_CHANNELS.map(key => p.sensors?.[key]), p.sensors ? JSON.stringify(p.sensors) : '', p.uptime_ms, p.environment ? JSON.stringify(p.environment) : '', p.status ? JSON.stringify(p.status) : '', record.message_id, ...deviceColumns.map(key => p[key]), active?.version, active?.field].map(csvCell).join(',');
    });
    return '\uFEFF' + [headers.join(','), ...rows].join('\r\n');
  }

  const api = { MAX_RECORDS, SENSOR_CONFIG, DEMO_CHANNELS, sensorLabel, parseTelemetry, createRecord, demoPayload, demoLedPayload, hasDeviceTelemetry, activeFirmware, latestTelemetryRecord, deviceSnapshot, escapeHTML, toCSV };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  if (root) root.EnoseData = api;
})(typeof window !== 'undefined' ? window : null);
