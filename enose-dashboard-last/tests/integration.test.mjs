import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { createHandler } from '../serve.mjs';
import { MAX_FIRMWARE_BYTES, validateFirmware } from '../firmware.mjs';
const require=createRequire(import.meta.url);
const data=require('../data.js');

test('delapan kanal gas dan DHT22 dipisah; JSON repo tanpa model tetap terbaca',async()=>{
 const input=JSON.parse(await readFile(new URL('../examples/repo-serial.json',import.meta.url),'utf8'));
 const result=data.parseTelemetry(input);
 assert.equal(Object.keys(result.sensors).length,8);
 assert.equal(Object.keys(result.environment).length,4);
 assert.equal(result.environment.dht1_temp,28.5);
 assert.equal(result.device_id,'serial-import');
 assert.equal(result.uptime_ms,12055);
 assert.equal(result.timestamp,undefined);
 assert.equal(result.sensor_unit,'mV');
 assert.equal(result.prediction,undefined);
 assert.equal(result.confidence_pct,undefined);
 assert.deepEqual(Object.keys(result.sensors),data.DEMO_CHANNELS);
 assert.equal(data.sensorLabel('mq6'),'MQ-6');
});
test('JSON HiveMQ lama tetap diterima dan confidence tak valid ditolak',()=>{
 const base={device_id:'enose-01',prediction:'Arabica',confidence_pct:95.5,source:'simulation'};
 assert.deepEqual(data.parseTelemetry(base),base);
 for(const value of [-1,101,null,Infinity,'95.5']) assert.throws(()=>data.parseTelemetry({...base,confidence_pct:value}));
 assert.equal(data.parseTelemetry({...base,sensors:{'MQ-6':12},sensor_unit:'ADC'}).sensors.mq6,12);
 assert.equal(data.parseTelemetry({...base,sensors:{'MQ-6':12}}).sensor_unit,undefined);
 assert.throws(()=>data.parseTelemetry({...base,sensors:{'mq6':12,'MQ-6':13}}));
 assert.throws(()=>data.parseTelemetry({...base,sensors:JSON.parse('{"__proto__":9}')}));
 const csv=data.toCSV([data.createRecord({...base,prediction:'=SUM(1,2)'})]);
 assert.ok(csv.includes('"\'=SUM(1,2)"'));
 for(let i=0;i<100;i++)assert.equal(Object.keys(data.parseTelemetry(data.demoPayload(i)).sensors).length,8);
});

function request({method='GET',url='/api/firmware',body=Buffer.alloc(0),headers={}}={}){
 const req=Readable.from([body]);req.method=method;req.url=url;req.headers={host:'localhost:5173',...headers};return req;
}
function response(){return {headers:{},status:0,writeHead(status,headers={}){this.status=status;Object.assign(this.headers,headers);},setHeader(key,value){this.headers[key]=value;},end(bytes){this.body=bytes;},json(){return JSON.parse(this.body);}};}
test('API benar-benar menyimpan .bin, menghitung hash, dan tidak mengaku sudah update perangkat',async()=>{
 const dir=await mkdtemp(join(tmpdir(),'enose-ota-test-'));
 try{
  const handler=createHandler({firmwareDirectory:dir});
  const bytes=Buffer.alloc(512,0x12);bytes[0]=0xe9; // Fixture header, bukan firmware yang dapat di-flash.
  const res=response();
  await handler(request({method:'POST',url:'/api/firmware?filename=app.bin&device_id=enose-01&version=1.2.3',body:bytes,headers:{origin:'http://localhost:5173','content-type':'application/octet-stream','content-length':String(bytes.length)}}),res);
  assert.equal(res.status,201);
  const item=res.json();assert.equal(item.storage_status,'stored_locally');assert.equal(item.device_status,'not_sent');
  assert.equal(item.sha256,createHash('sha256').update(bytes).digest('hex'));
  assert.deepEqual(await readFile(join(dir,item.id+'.bin')),bytes);
  const download=response();await handler(request({url:item.download_path}),download);assert.equal(download.status,200);assert.deepEqual(download.body,bytes);
  const list=response();await handler(request(),list);assert.equal(list.json().firmware.length,1);
  assert.equal(list.json().firmware[0].id,item.id);
  const head=response();await handler(request({method:'HEAD',url:item.download_path}),head);assert.equal(head.body,undefined);assert.equal(head.headers['Content-Length'],512);
 }finally{await rm(dir,{recursive:true,force:true});}
});
test('API menolak file tidak valid, body besar, path traversal, dan request beda origin',async()=>{
 const dir=await mkdtemp(join(tmpdir(),'enose-ota-reject-'));
 try{
  const handler=createHandler({firmwareDirectory:dir});
  const bytes=Buffer.alloc(64);bytes[0]=0xe9;
  const metadata={filename:'app.bin',device_id:'enose-01',version:'1.0.0'};
  for(const filename of ['../app.bin','C:\\app.bin','bootloader.bin','partitions.bin','merged.bin','app.js'])assert.throws(()=>validateFirmware(bytes,{...metadata,filename}));
  assert.throws(()=>validateFirmware(Buffer.alloc(64),metadata));
  const large=response();await handler(request({method:'POST',headers:{'content-type':'application/octet-stream','content-length':String(MAX_FIRMWARE_BYTES+1)}}),large);assert.equal(large.status,413);
  const origin=response();await handler(request({method:'POST',headers:{origin:'https://unrelated.example','content-type':'application/octet-stream'}}),origin);assert.equal(origin.status,403);
  const host=response();await handler(request({headers:{host:'unrelated.example'}}),host);assert.equal(host.status,403);
  const path=response();await handler(request({url:'/firmware/%2e%2e%2fsecret.bin'}),path);assert.equal(path.status,404);
  const invalid=response();await handler(request({method:'POST',url:'/api/firmware?filename=app.bin&device_id=enose-01&version=1.0.0',body:Buffer.alloc(64),headers:{'content-type':'application/octet-stream'}}),invalid);assert.equal(invalid.status,400);
  const list=response();await handler(request(),list);assert.deepEqual(list.json().firmware,[]);
 }finally{await rm(dir,{recursive:true,force:true});}
});
