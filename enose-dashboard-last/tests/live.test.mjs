import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { Readable } from 'node:stream';
import { createHandler } from '../serve.mjs';

const require = createRequire(import.meta.url);
const data = require('../data.js');
const appSource = await readFile(new URL('../app.js', import.meta.url), 'utf8');
const html = await readFile(new URL('../index.html', import.meta.url), 'utf8');

class Element {
  constructor(name = 'div', register) {
    this.name = name; this.style = {}; this.dataset = {}; this.attributes = {};
    this.register = register;
    this.children = []; this.listeners = {}; this.value = ''; this.textContent = '';
    this.hidden = false; this.options = [{textContent:''}]; this.classList = {add(){},remove(){},toggle(){}};
  }
  set innerHTML(value) { this.html = value; if (this.name === 'select') this.options = [...value.matchAll(/<option[^>]*>(.*?)<\/option>/g)].map(match => ({textContent:match[1]})); }
  get innerHTML() { return this.html || ''; }
  set id(value) { this._id = value; this.register?.(value,this); }
  get id() { return this._id; }
  insertAdjacentHTML(_,value) { for(const match of value.matchAll(/<([a-z0-9-]+)\b[^>]*\bid="([^"]+)"/g)){ const node=new Element(match[1],this.register);node.id=match[2]; } }
  setAttribute(name, value) { this.attributes[name] = value; }
  addEventListener(name, fn) { this.listeners[name] = fn; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  showModal() { this.open = true; }
  close() { this.open = false; }
}

const flush = async () => { await new Promise(resolve => setImmediate(resolve)); await new Promise(resolve => setImmediate(resolve)); };

function harness({storage = new Map(), messages = [], connected = true} = {}) {
  const elements = new Map();
  const register=(id,node)=>elements.set(id,node);
  for (const match of html.matchAll(/<([a-z0-9-]+)\b[^>]*\bid="([^"]+)"/g)) elements.set(match[2], new Element(match[1],register));
  const timers = new Map(); let timerId = 0;
  const backend = {messages, mqtt_connected:connected, mqtt_subscribed:connected, database_connected:true, storage:'postgresql', pending_messages:0, fail:false, ok:true};
  const document = {head:new Element('head',register),getElementById:id=>elements.get(id),querySelectorAll:()=>[],createElement:name=>new Element(name,register),createElementNS:(_,name)=>new Element(name,register)};
  const context = vm.createContext({window:{EnoseData:data},document,location:{protocol:'http:'},console:{warn(){}},AbortSignal,
    localStorage:{getItem:key=>storage.get(key)??null,setItem:(key,value)=>storage.set(key,value)},
    setTimeout:(fn,ms)=>{const id=++timerId;timers.set(id,{fn,ms});return id;},clearTimeout:id=>timers.delete(id),
    setInterval:(fn,ms)=>{const id=++timerId;timers.set(id,{fn,ms,interval:true});return id;},clearInterval:id=>timers.delete(id),
    fetch:async()=>{if(backend.fail)throw new Error('offline');return {ok:backend.ok,json:async()=>backend};}
  });
  vm.runInContext(appSource, context);
  return {elements,storage,backend,context,timers,
    async poll(){await flush();const entry=[...timers].find(([,timer])=>timer.fn.name==='pollBackend');assert.ok(entry,'scheduled API poll');timers.delete(entry[0]);await entry[1].fn();await flush();},
    async click(id,event={}){elements.get(id).listeners.click(event);await flush();},
    async change(id,value){elements.get(id).listeners.change({target:{value}});await flush();},
    records(){return JSON.parse(storage.get('enose.dashboard.records.v1')||'[]');}
  };
}

function reading(id, {device='enose-01',confidence=95.5, sensors=false}={}) {
  const payload = sensors ? {...data.demoPayload(0),device_id:device,confidence_pct:confidence} : {device_id:device,prediction:'Arabica',confidence_pct:confidence,source:'simulation'};
  return {id,received_at_ms:1792315567193,payload};
}

test('API proxy uses fixed backend, returns live JSON, and reports offline without fabricated data', async()=>{
  const payload={mqtt_connected:true,mqtt_subscribed:true,messages:[reading('a-1')]};
  let requested;
  const handler=createHandler({fetchBackend:async url=>{requested=String(url);return {ok:true,json:async()=>payload};}});
  const request=(method='GET',url='/api/telemetry',headers={})=>Object.assign(Readable.from([]),{method,url,headers:{host:'localhost:5173',...headers}});
  const response=()=>({status:0,headers:{},writeHead(status,headers){this.status=status;this.headers=headers;},end(body){this.body=body;}});
  const good=response();await handler(request(),good);assert.equal(good.status,200);assert.equal(requested,'http://127.0.0.1:3000/api/telemetry');assert.deepEqual(JSON.parse(good.body),payload);
  const offline=createHandler({fetchBackend:async()=>{throw new Error('offline');}});
  const bad=response();await offline(request(),bad);assert.equal(bad.status,503);assert.equal(JSON.parse(bad.body).messages,undefined);
  const post=response();await handler(request('POST'),post);assert.equal(post.status,405);
  const secret=response();await handler(request('GET','/backend/.env'),secret);assert.equal(secret.status,404);
  const cross=response();await handler(request('GET','/api/telemetry',{origin:'https://unrelated.example'}),cross);assert.equal(cross.status,403);
});

test('live messages deduplicate by ID across polls and reloads, while identical new readings remain distinct', async()=>{
  const first=reading('session-1');
  const ui=harness({messages:[first]});await flush();
  assert.equal(ui.elements.get('prediction').textContent,'Arabica');
  assert.equal(ui.elements.get('prediction-source').textContent,'MQTT · simulasi');
  assert.equal(ui.records().length,1);assert.equal(ui.records()[0].transport,'mqtt');
  await ui.poll();assert.equal(ui.records().length,1);
  ui.backend.messages.push(reading('session-2'));await ui.poll();assert.equal(ui.records().length,2);
  const reloaded=harness({storage:ui.storage,messages:ui.backend.messages});await flush();assert.equal(reloaded.records().length,2);
  const csv=data.toCSV(reloaded.records());assert.ok(csv.includes('message_id'));assert.ok(csv.includes('session-2'));
});

test('pause/resume, broker disconnect, unavailable API, and missing sensor data retain truthful states',async()=>{
  const ui=harness({messages:[reading('s-1')]});await flush();
  assert.equal(ui.elements.get('sensor-count').textContent,0);
  assert.equal(ui.elements.get('chart-empty').hidden,false);
  await ui.click('stream-button');ui.backend.messages.push(reading('s-2',{confidence:88}));await ui.poll();assert.equal(ui.records().length,1);
  await ui.click('stream-button');await ui.poll();assert.equal(ui.records().length,2);assert.equal(ui.elements.get('confidence').textContent,'88');
  ui.backend.mqtt_connected=false;ui.backend.mqtt_subscribed=false;await ui.poll();assert.match(ui.elements.get('mode-title').textContent,/MQTT terputus/);assert.equal(ui.records().length,2);
  ui.backend.fail=true;await ui.poll();assert.match(ui.elements.get('mode-title').textContent,/Backend belum terjangkau/);assert.equal(ui.elements.get('prediction').textContent,'Arabica');
});

test('eight channels preserve identity through selection, convert mV to V, show point values, and filter devices',async()=>{
  const ui=harness({messages:[reading('a-1',{sensors:true}),reading('b-1',{device:'enose-02',confidence:82,sensors:true})]});await flush();
  assert.equal(ui.elements.get('sensor-count').textContent,8);
  assert.equal(ui.elements.get('device').textContent,'enose-02');
  await ui.change('device-filter','enose-01');assert.equal(ui.elements.get('device').textContent,'enose-01');assert.equal(ui.elements.get('sample-count').textContent,'1');
  await ui.change('display-unit','V');assert.match(ui.elements.get('chart-unit').textContent,/V$/);assert.ok(ui.elements.get('channel-list').innerHTML.includes('1,485'));
  let points=ui.elements.get('sensor-chart').children.filter(node=>node.name==='circle');assert.equal(points.length,8);assert.match(points[0].children[0].textContent,/MQ-6: 1,485 V/);
  const color=points[1].attributes.fill;
  await ui.click('chart-legend',{target:{closest:()=>({dataset:{channel:'mq6'}})}});
  points=ui.elements.get('sensor-chart').children.filter(node=>node.name==='circle');assert.equal(points.length,7);assert.equal(points[0].attributes.fill,color);
  await ui.click('invert-channels');assert.equal(ui.elements.get('sensor-chart').children.filter(node=>node.name==='circle').length,1);
  await ui.click('all-channels');assert.equal(ui.elements.get('sensor-chart').children.filter(node=>node.name==='circle').length,8);
});

test('bounded backend replay does not churn the 500-record browser history or count malformed JSON repeatedly',async()=>{
  const ui=harness({messages:Array.from({length:500},(_,i)=>reading('s-'+i))});await flush();assert.equal(ui.records().length,500);
  ui.backend.messages=Array.from({length:500},(_,i)=>reading('s-'+(i+100)));await ui.poll();assert.equal(ui.records().length,500);
  const before=ui.storage.get('enose.dashboard.records.v1');await ui.poll();assert.equal(ui.storage.get('enose.dashboard.records.v1'),before);
  ui.backend.messages.push({id:'bad-1',received_at_ms:1792315567193,payload:{device_id:'bad',prediction:'x',confidence_pct:101}});
  await ui.poll();assert.equal(ui.records().length,500);assert.match(ui.elements.get('mode-description').textContent,/payload yang ditolak/);
});

const ledPayload = {source:'simulation',test_id:'ti-project-led-001',status_led:'NYALA',warna:'HIJAU',r:0,g:60,b:0,current_fw_version:'2.0.0',current_fw_title:'esp32-fw'};
const ledMessage = (id, payload=ledPayload, time=1792329635045) => ({id,received_at_ms:time,payload});

test('pesan ti_project asli diterima tanpa device_id, sensor, atau prediksi; metadata tetap tersedia di CSV',()=>{
  const parsed=data.parseTelemetry(ledPayload);
  assert.equal(parsed.device_id_inferred,true);
  for(const [key,value] of Object.entries(ledPayload))assert.equal(parsed[key],value);
  assert.equal(parsed.sensors,undefined);assert.equal(parsed.prediction,undefined);assert.equal(parsed.confidence_pct,undefined);
  assert.equal(data.parseTelemetry(parsed).device_id_inferred,true);
  const csv=data.toCSV([data.createRecord(ledPayload,'mqtt',new Date().toISOString(),'led-csv')]);
  for(const key of ['status_led','warna','current_fw_version','test_id','device_id_inferred'])assert.ok(csv.split('\r\n')[0].includes(key));
  assert.ok(csv.includes('ti-project-led-001'));assert.ok(csv.includes('NYALA'));
  assert.doesNotThrow(()=>data.parseTelemetry({current_fw_title:'esp32-fw',current_fw_version:'2.0.0'}));
  assert.doesNotThrow(()=>data.parseTelemetry({fw_state:'DOWNLOADING'}));
  for(const value of [-1,256,0.5,'60',null])assert.throws(()=>data.parseTelemetry({...ledPayload,g:value}));
  assert.throws(()=>data.parseTelemetry({...ledPayload,status_led:'online'}));
  assert.throws(()=>data.parseTelemetry({test_id:'empty'}));
});

test('pembaruan memulihkan ID LED yang ditolak versi lama dan tidak menampilkan prediksi atau sensor buatan',async()=>{
  const storage=new Map([['enose.dashboard.seen-mqtt.v1',JSON.stringify(['old-led'])]]);
  const ui=harness({storage,messages:[ledMessage('old-led')]});await flush();
  assert.equal(ui.records().length,1);assert.equal(ui.elements.get('device-telemetry').hidden,false);
  assert.equal(ui.elements.get('led-status').textContent,'NYALA');assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.equal(ui.elements.get('led-rgb').textContent,'Label warna dari perangkat.');
  assert.equal(ui.elements.get('prediction').textContent,'Belum ada prediksi');assert.equal(ui.elements.get('sensor-count').textContent,0);
  assert.equal(ui.elements.get('reported-fw-state').textContent,'Belum ada laporan');
  assert.match(ui.elements.get('telemetry-note').textContent,/Identitas perangkat belum disertakan/);
  assert.match(ui.elements.get('telemetry-note').textContent,/ti-project-led-001/);
  assert.match(ui.elements.get('mode-title').textContent,/PostgreSQL/);
  await ui.poll();assert.equal(ui.records().length,1);
});

test('pilihan Live dan Simulasi memisahkan tampilan, tetap menampung API terbaru, dan mendukung contoh delapan sensor',async()=>{
  const ui=harness({messages:[ledMessage('live-led-1')]});await flush();
  await ui.change('mode-select','simulation');
  assert.equal(ui.elements.get('mode-select').value,'simulation');assert.equal(ui.elements.get('telemetry-source').textContent,'Simulasi');
  assert.equal(ui.elements.get('simulation-profile-control').hidden,false);
  ui.backend.messages.push(ledMessage('live-led-2',{...ledPayload,current_fw_version:'2.0.1'}));await ui.poll();
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  await ui.change('simulation-profile','sensors');assert.equal(ui.elements.get('sensor-count').textContent,8);
  assert.equal(ui.elements.get('device-telemetry').hidden,true);
  await ui.change('mode-select','live');
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.1');assert.equal(ui.elements.get('sensor-count').textContent,0);
  assert.equal(ui.elements.get('sample-count').textContent,'2');assert.equal(ui.elements.get('simulation-button').hidden,true);
  assert.equal(ui.elements.get('telemetry-source').textContent,'MQTT · simulasi');
  assert.equal([...ui.timers.values()].filter(timer=>timer.interval).length,0);
});

test('simulasi panjang tidak menghapus pesan Live atau membuat tampilan Live memakai nilai simulasi lokal',async()=>{
  const ui=harness({messages:[ledMessage('retained-live')]});await flush();await ui.change('mode-select','simulation');
  const timer=[...ui.timers.values()].find(timer=>timer.interval);assert.ok(timer);
  for(let i=0;i<505;i++)timer.fn();
  assert.equal(ui.records().filter(record=>record.transport==='simulation').length,500);
  assert.equal(ui.records().filter(record=>record.transport==='mqtt').length,1);
  await ui.change('mode-select','live');assert.equal(ui.elements.get('sample-count').textContent,'1');
  ui.backend.fail=true;await ui.poll();assert.equal(ui.elements.get('mode-select').value,'live');
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.equal([...ui.timers.values()].filter(timer=>timer.interval).length,0);
});

test('laporan OTA parsial mempertahankan metadata aktual pada perangkat dan sumber yang sama',async()=>{
  const ui=harness({messages:[ledMessage('meta',{...ledPayload,device_id:'esp-a'}),ledMessage('ota',{device_id:'esp-a',source:'simulation',fw_state:'DOWNLOADING',fw_version:'3.0.0'},1792329636045)]});await flush();
  assert.equal(ui.elements.get('reported-fw-state').textContent,'Mengunduh');
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.equal(ui.elements.get('led-status').textContent,'NYALA');
  ui.backend.messages.push(ledMessage('other',{device_id:'esp-b',source:'simulation',fw_state:'DOWNLOADING'},1792329637045));await ui.poll();
  assert.equal(ui.elements.get('reported-fw-version').textContent,'Belum dilaporkan');
  assert.equal(ui.elements.get('led-status').textContent,'Belum dilaporkan');assert.equal(ui.elements.get('led-swatch').hidden,true);
});

test('kegagalan PostgreSQL ditampilkan sebagai kegagalan database, lalu pulih tanpa menggandakan pesan',async()=>{
  const ui=harness({messages:[ledMessage('pg-1')]});await flush();
  ui.backend.ok=false;ui.backend.database_connected=false;ui.backend.pending_messages=2;await ui.poll();
  assert.match(ui.elements.get('mode-title').textContent,/PostgreSQL belum terjangkau/);
  assert.match(ui.elements.get('mode-description').textContent,/2 pesan menunggu/);
  assert.equal(ui.elements.get('led-status').textContent,'NYALA');assert.equal(ui.records().length,1);
  ui.backend.ok=true;ui.backend.database_connected=true;ui.backend.pending_messages=0;await ui.poll();
  assert.match(ui.elements.get('mode-title').textContent,/PostgreSQL terhubung/);assert.equal(ui.records().length,1);
});

test('proxy meneruskan kondisi database terputus tanpa membocorkan rincian internal backend',async()=>{
  const handler=createHandler({fetchBackend:async()=>({ok:false,status:503,json:async()=>({database_connected:false,mqtt_connected:true,mqtt_subscribed:true,pending_messages:2,error:'detail internal'})})});
  const req=Object.assign(Readable.from([]),{method:'GET',url:'/api/telemetry',headers:{host:'localhost:5173'}});
  const res={writeHead(status){this.status=status;},end(body){this.body=body;}};
  await handler(req,res);
  assert.equal(res.status,503);const payload=JSON.parse(res.body);
  assert.equal(payload.database_connected,false);assert.equal(payload.pending_messages,2);assert.ok(!res.body.includes('detail internal'));
});

const physicalLed=(version='2.0.0',extra={})=>({device_id:'esp32s3_enose',status_led:'PADAM',warna:'HIJAU',r:0,g:0,b:0,fw_version:version,...extra});

test('telemetri kelas A: versi fw_version terbaca, label HIJAU berwarna hijau, RGB nol dan PADAM tetap benar',async()=>{
  const messages=Array.from({length:5},(_,i)=>ledMessage('physical-'+i,physicalLed(),1792417200000+i*6000));
  const ui=harness({messages});await flush();
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.match(ui.elements.get('reported-fw-title').textContent,/Dilaporkan/);
  assert.equal(ui.elements.get('led-color').textContent,'HIJAU');
  assert.equal(ui.elements.get('led-swatch').style.backgroundColor,'#42a765');
  assert.equal(ui.elements.get('led-status').textContent,'PADAM');
  assert.deepEqual(data.deviceSnapshot(ui.records()).rgb,[0,0,0]);
  assert.match(ui.elements.get('led-status-at').textContent,/6 detik/);
  assert.doesNotMatch(ui.elements.get('telemetry-note').textContent,/PADAM|sampel/i);
  assert.match(ui.elements.get('history-body').innerHTML,/HIJAU.*v2.0.0/);
  assert.doesNotMatch(ui.elements.get('history-body').innerHTML,/LED PADAM|sampel/i);
  assert.equal(ui.elements.get('reported-fw-state').dataset.state,'UNREPORTED');
  assert.match(ui.elements.get('firmware-observation-title').textContent,/2.0.0/);
  assert.equal(ui.elements.get('sensor-count').textContent,0);
});

test('OTA tanpa ID tetap dapat diperiksa dan tidak menggantikan identitas atau status perangkat aktif',async()=>{
  const ui=harness({messages:[ledMessage('identified',physicalLed(),1792417200000),ledMessage('anonymous',{fw_state:'UPDATED'},1792417201000)]});await flush();
  assert.equal(ui.elements.get('telemetry-device').textContent,'esp32s3_enose');
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.equal(ui.elements.get('reported-fw-state').dataset.state,'UNREPORTED');
  assert.equal(ui.elements.get('telemetry-identity-note').hidden,false);
  assert.match(ui.elements.get('telemetry-identity-note').textContent,/1 pesan proses update tanpa identitas/);
  assert.match(ui.elements.get('history-body').innerHTML,/Pesan OTA tanpa identitas/);
  assert.doesNotMatch(ui.elements.get('device-filter').innerHTML,/ti-project-tanpa-id|Pesan OTA tanpa identitas/);
  assert.equal(data.deviceSnapshot(ui.records().filter(record=>record.payload.device_id_inferred)).otaState,'UPDATED');
  assert.equal(ui.records().length,2);
});

test('perubahan versi dibedakan dari bukti proses OTA; pesan tujuan saja tidak menjadi versi aktif',async()=>{
  const ui=harness({messages:[ledMessage('old',physicalLed('1.0.0',{warna:'MERAH'}),1792417190000),ledMessage('new',physicalLed(),1792417200000)]});await flush();
  assert.match(ui.elements.get('firmware-observation-description').textContent,/1.0.0 → 2.0.0/);
  assert.equal(ui.elements.get('reported-fw-state').dataset.state,'UNREPORTED');
  ui.backend.messages.push(ledMessage('target',{device_id:'esp32s3_enose',fw_version:'3.0.0',fw_state:'DOWNLOADING'},1792417202000));await ui.poll();
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.equal(ui.elements.get('reported-fw-state').dataset.state,'DOWNLOADING');
  assert.match(ui.elements.get('reported-fw-state-at').textContent,/Mengunduh/);
  ui.backend.messages.push(ledMessage('failed',{device_id:'esp32s3_enose',fw_state:'FAILED',fw_error:'HTTP status 404'},1792417203000));await ui.poll();
  assert.equal(ui.elements.get('reported-fw-error').hidden,false);
  assert.match(ui.elements.get('reported-fw-error').textContent,/404/);
  ui.backend.messages.push(ledMessage('retry',{device_id:'esp32s3_enose',fw_state:'DOWNLOADING'},1792417204000));await ui.poll();
  assert.equal(ui.elements.get('reported-fw-error').hidden,true);
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
});

test('versi dan warna tidak dipinjam dari perangkat, transport, atau sumber lain',()=>{
  const record=(payload,transport,time,id)=>data.createRecord(payload,transport,new Date(time).toISOString(),id);
  const old=record(physicalLed('1.0.0',{source:'simulation'}),'mqtt',1792417200000,'sim-old');
  const physical=record(physicalLed(),'mqtt',1792417201000,'real');
  const manual=record(physicalLed('8.0.0'),'manual',1792417202000);
  let view=data.deviceSnapshot([old,physical,manual]);assert.equal(view.firmware.version,'8.0.0');assert.equal(view.transition,null);
  view=data.deviceSnapshot([old,physical]);assert.equal(view.firmware.version,'2.0.0');assert.equal(view.transition,null);
  view=data.deviceSnapshot([physical,record({device_id:'other',fw_state:'DOWNLOADING'},'mqtt',1792417203000,'other')]);assert.equal(view.firmware,null);assert.equal(view.swatch,'');
  assert.equal(data.activeFirmware({fw_version:'4.0.0'}),null);
  assert.equal(data.activeFirmware({fw_state:'DOWNLOADING',fw_version:'4.0.0'}),null);
  assert.equal(data.activeFirmware({current_fw_version:'2.0.0',fw_version:'4.0.0',status_led:'NYALA'}).version,'2.0.0');
});

test('rekaman terlambat, RGB parsial, muat ulang, dan CSV mempertahankan arti data firmware',async()=>{
  const ui=harness({messages:[ledMessage('v2',physicalLed(),1792417202000),ledMessage('late-v1',physicalLed('1.0.0'),1792417200000),ledMessage('partial',{device_id:'esp32s3_enose',r:60},1792417203000)]});await flush();
  assert.equal(ui.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.deepEqual(data.deviceSnapshot(ui.records()).rgb,[0,0,0]);
  const restored=harness({storage:ui.storage,messages:ui.backend.messages});await flush();
  assert.equal(restored.elements.get('reported-fw-version').textContent,'2.0.0');
  assert.equal(restored.records().length,3);
  const csv=data.toCSV(restored.records());
  assert.match(csv.split('\r\n')[0],/active_fw_version_field/);
  assert.match(csv, /"fw_version"/);
  assert.equal(restored.elements.get('led-swatch').style.backgroundColor,'#42a765');
});

test('impor manual tanpa ID tetap ditampilkan setelah telemetri perangkat yang memiliki ID',async()=>{
  const ui=harness({messages:[ledMessage('identified-before-import',physicalLed(),1792417200000)]});await flush();
  ui.context.window.enoseDashboard.ingestTelemetry({...ledPayload,current_fw_version:'9.0.0'});
  assert.equal(ui.elements.get('reported-fw-version').textContent,'9.0.0');
  assert.equal(ui.elements.get('telemetry-source').textContent,'Impor JSON');
  assert.match(ui.elements.get('mode-title').textContent,/dijeda/);
});
