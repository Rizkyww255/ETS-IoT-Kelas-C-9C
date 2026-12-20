// Dashboard, unggah firmware, dan penerusan API ke backend MQTT Rust lokal.
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { resolve } from 'node:path';
import { handleFirmware } from './firmware.mjs';

const allowed = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/index.html', ['index.html', 'text/html; charset=utf-8']],
  ['/styles.css', ['styles.css', 'text/css; charset=utf-8']],
  ['/data.js', ['data.js', 'text/javascript; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
  ['/ota.js', ['ota.js', 'text/javascript; charset=utf-8']],
  ['/examples/ti-project-led.json', ['examples/ti-project-led.json', 'application/json; charset=utf-8']],
  ['/examples/telemetry.json', ['examples/telemetry.json', 'application/json; charset=utf-8']],
  ['/examples/repo-serial.json', ['examples/repo-serial.json', 'application/json; charset=utf-8']]
]);
export function createHandler({firmwareDirectory=fileURLToPath(new URL('runtime/firmware/',import.meta.url)),backendUrl='http://127.0.0.1:3000',fetchBackend=fetch}={}) {
 return async (req,res) => {
  const host=req.headers.host;
  if(typeof host!=='string' || !/^(localhost|127\.0\.0\.1)(:\d+)?$/.test(host)) {res.writeHead(403);res.end('Gunakan localhost.');return;}
  if(req.headers.origin && req.headers.origin!=='http://'+host) {res.writeHead(403);res.end('Origin tidak diizinkan.');return;}
  let url;
  try {url=new URL(req.url,'http://'+host);} catch {res.writeHead(400);res.end('URL tidak valid.');return;}
  if(url.pathname==='/api/telemetry') {
    if(req.method!=='GET') {res.writeHead(405,{Allow:'GET'});res.end();return;}
    try {
      const upstream=await fetchBackend(new URL('/api/telemetry',backendUrl),{signal:AbortSignal.timeout(5000),headers:{Accept:'application/json'}});
      if(!upstream.ok) {
        const failure=await upstream.json();
        if(failure.database_connected===false) {
          const pending=Number.isSafeInteger(failure.pending_messages)&&failure.pending_messages>=0?failure.pending_messages:0;
          res.writeHead(503,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store'});
          res.end(JSON.stringify({error:'PostgreSQL belum dapat dibaca.',database_connected:false,mqtt_connected:failure.mqtt_connected===true,mqtt_subscribed:failure.mqtt_subscribed===true,pending_messages:pending,storage:'postgresql'}));
          return;
        }
        throw new Error('Backend merespons '+upstream.status);
      }
      const payload=await upstream.json();
      if(!Array.isArray(payload.messages)||typeof payload.mqtt_connected!=='boolean'||typeof payload.mqtt_subscribed!=='boolean') throw new Error('Respons API tidak sesuai.');
      res.writeHead(200,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff'});
      res.end(JSON.stringify(payload));
    } catch {
      res.writeHead(503,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store'});
      res.end(JSON.stringify({error:'Backend Rust belum dapat dijangkau. Jalankan cargo run di folder backend.'}));
    }
    return;
  }
  if(await handleFirmware(req,res,url,firmwareDirectory)) return;
  if (!['GET','HEAD'].includes(req.method)) { res.writeHead(405, {Allow:'GET, HEAD'}); res.end(); return; }
  const asset = allowed.get(url.pathname);
  if (!asset) { res.writeHead(404, {'Content-Type':'text/plain; charset=utf-8'}); res.end('File tidak ditemukan.'); return; }
  try {
    const content = await readFile(new URL(asset[0], import.meta.url));
    res.writeHead(200, {'Content-Type':asset[1],'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'});
    res.end(req.method === 'HEAD' ? undefined : content);
  } catch { res.writeHead(500); res.end('File tidak dapat dibaca.'); }
 };
}
// Import modul oleh pemeriksaan otomatis tidak membuka port.
if(process.argv[1] && resolve(process.argv[1])===fileURLToPath(import.meta.url)) {
 const port=Number(process.env.PORT||5173);
 if(!Number.isInteger(port)||port<1||port>65535) throw new Error('PORT harus angka 1–65535.');
 const server=createServer(createHandler());
 server.on('error',error=>{console.error(error.code==='EADDRINUSE'?'Port '+port+' sedang dipakai. Hentikan server sebelumnya atau ubah PORT.':error.message);process.exitCode=1;});
 server.listen(port,'127.0.0.1',()=>console.log('Dashboard E.Nose: http://localhost:'+port+'\nUnggah firmware lokal aktif; pengiriman ke ESP32 belum aktif.\nHentikan dengan Ctrl+C.'));
}
