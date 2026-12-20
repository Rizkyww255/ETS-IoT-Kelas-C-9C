// Penyimpanan firmware lokal; tidak mengirim perintah atau mem-flash ESP32.
import { createHash, randomUUID } from 'node:crypto';
import { mkdir, readFile, readdir, rename, unlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
export const MAX_FIRMWARE_BYTES = 8 * 1024 * 1024;
const ID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
export class UploadError extends Error { constructor(message,status=400) { super(message); this.status=status; } }

export function validateFirmware(buffer,metadata) {
  const {filename,device_id,version}=metadata;
  if(typeof filename!=='string' || filename.length>140 || !/^[a-zA-Z0-9][a-zA-Z0-9 ._+()-]*\.bin$/i.test(filename) || /bootloader|partition|merged/i.test(filename)) throw new UploadError('Pilih .bin aplikasi dengan nama sederhana; berkas bootloader, partition, dan merged tidak diterima.');
  if(typeof device_id!=='string' || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$/.test(device_id)) throw new UploadError('ID perangkat tidak valid.');
  if(typeof version!=='string' || !/^[A-Za-z0-9][A-Za-z0-9._+\-]{0,63}$/.test(version)) throw new UploadError('Versi firmware tidak valid.');
  if(!Buffer.isBuffer(buffer) || buffer.length<24) throw new UploadError('Berkas terlalu kecil untuk header image ESP32.');
  if(buffer.length>MAX_FIRMWARE_BYTES) throw new UploadError('Berkas melebihi batas unggah 8 MiB.',413);
  if(buffer[0]!==0xe9) throw new UploadError('Header image ESP32 tidak dikenali. Gunakan .bin aplikasi hasil build.');
  // Pemeriksaan dasar ini bukan verifikasi chip, tanda tangan, atau kecocokan partisi.
  return {filename,device_id,version};
}
export async function storeFirmware(directory,bytes,input) {
  const metadata=validateFirmware(bytes,input);
  const id=randomUUID();
  const record={id,...metadata,target:'ESP32-S3',size_bytes:bytes.length,sha256:createHash('sha256').update(bytes).digest('hex'),uploaded_at:new Date().toISOString(),storage_status:'stored_locally',device_status:'not_sent',download_path:'/firmware/'+id+'.bin'};
  await mkdir(directory,{recursive:true});
  const binaryPath=join(directory,id+'.bin'),manifestPath=join(directory,id+'.json');
  try {
    await writeFile(binaryPath+'.tmp',bytes,{flag:'wx'});
    await rename(binaryPath+'.tmp',binaryPath);
    await writeFile(manifestPath+'.tmp',JSON.stringify(record,null,2),{flag:'wx'});
    await rename(manifestPath+'.tmp',manifestPath);
  } catch(error) {
    await Promise.allSettled([binaryPath,binaryPath+'.tmp',manifestPath+'.tmp'].map(path=>unlink(path)));
    throw error;
  }
  return record;
}
export async function listFirmware(directory) {
  let files;
  try { files=await readdir(directory); } catch(error) { if(error.code==='ENOENT') return []; throw error; }
  const records=[];
  for(const file of files) {
    if(!file.endsWith('.json') || !ID.test(file.slice(0,-5))) continue;
    try { const item=JSON.parse(await readFile(join(directory,file),'utf8')); if(item.id===file.slice(0,-5) && typeof item.uploaded_at==='string') records.push(item); } catch { /* Satu metadata rusak tidak menghalangi berkas lain. */ }
  }
  return records.sort((a,b)=>b.uploaded_at.localeCompare(a.uploaded_at));
}
export async function readFirmware(directory,id) {
  if(!ID.test(id)) throw new UploadError('Berkas tidak ditemukan.',404);
  try { return await readFile(join(directory,id+'.bin')); } catch(error) { if(error.code==='ENOENT') throw new UploadError('Berkas tidak ditemukan.',404); throw error; }
}
async function readUpload(req) {
  if(req.headers['content-type']?.split(';')[0].trim()!=='application/octet-stream') throw new UploadError('Content-Type harus application/octet-stream.',415);
  const length=req.headers['content-length'];
  if(length!==undefined && (!/^\d+$/.test(length) || Number(length)>MAX_FIRMWARE_BYTES)) throw new UploadError('Berkas melebihi batas unggah 8 MiB.',413);
  const chunks=[];let size=0;
  for await(const chunk of req) { const bytes=Buffer.isBuffer(chunk)?chunk:Buffer.from(chunk);size+=bytes.length;if(size>MAX_FIRMWARE_BYTES) throw new UploadError('Berkas melebihi batas unggah 8 MiB.',413);chunks.push(bytes); }
  return Buffer.concat(chunks,size);
}
function json(res,status,value) { res.writeHead(status,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff'});res.end(JSON.stringify(value)); }
export async function handleFirmware(req,res,url,directory) {
  if(url.pathname!=='/api/firmware' && !url.pathname.startsWith('/firmware/')) return false;
  try {
    if(url.pathname==='/api/firmware' && req.method==='GET') json(res,200,{mode:'local-staging',max_bytes:MAX_FIRMWARE_BYTES,firmware:await listFirmware(directory)});
    else if(url.pathname==='/api/firmware' && req.method==='POST') {
      const bytes=await readUpload(req);
      const record=await storeFirmware(directory,bytes,{filename:url.searchParams.get('filename'),device_id:url.searchParams.get('device_id'),version:url.searchParams.get('version')});
      json(res,201,record);
    } else if(url.pathname.startsWith('/firmware/') && ['GET','HEAD'].includes(req.method)) {
      const name=url.pathname.slice('/firmware/'.length);
      if(!name.endsWith('.bin')) throw new UploadError('Berkas tidak ditemukan.',404);
      const bytes=await readFirmware(directory,name.slice(0,-4));
      res.writeHead(200,{'Content-Type':'application/octet-stream','Content-Length':bytes.length,'Content-Disposition':'attachment; filename="firmware.bin"','Cache-Control':'no-store','X-Content-Type-Options':'nosniff'});
      res.end(req.method==='HEAD'?undefined:bytes);
    } else { res.setHeader('Allow',url.pathname==='/api/firmware'?'GET, POST':'GET, HEAD');json(res,405,{error:'Metode tidak didukung.'}); }
  } catch(error) { json(res,error.status||500,{error:error instanceof UploadError?error.message:'Firmware belum dapat disimpan. Periksa izin folder server.'}); }
  return true;
}
