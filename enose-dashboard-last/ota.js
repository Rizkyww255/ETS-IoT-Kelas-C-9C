(function () {
 'use strict';
 const $=id=>document.getElementById(id),esc=window.EnoseData.escapeHTML,MAX_BYTES=8*1024*1024;
 let serverAvailable=false,busy=false,selectedFile=null,latestRecords=[];
 // Paket ThingsBoard dan unggah lokal memiliki catatan penyimpanan yang berbeda.
 // Status perangkat tetap berasal dari telemetri, bukan dari hasil unggah berkas.
 $('ota-title').textContent='Paket firmware lokal';
 $('ota-state-title').textContent='Arsip firmware lokal';
 $('ota-state-description').textContent='Paket yang diunggah di ThingsBoard dikelola di ThingsBoard. Versi aktif dan laporan OTA ESP32 ditampilkan pada panel LED & firmware.';
 if($('firmware-device').value==='enose-01')$('firmware-device').value='esp32s3_enose';
 const subtitle=$('ota')?.querySelector?.('.panel-subtitle');if(subtitle)subtitle.textContent='Simpan salinan .bin di laptop. Paket OTA di ThingsBoard dikelola terpisah.';
 const steps=$('ota-step-upload').parentElement?.children;
 if(steps?.[2])steps[2].innerHTML='<span>03</span>Perintah OTA melalui EMQX Cloud<small>Topik iot5/{tenant}/{device_id}/ota/offer &amp; ota/chunk</small>';
 if(steps?.[3])steps[3].innerHTML='<span>04</span>ESP32 mengunduh firmware<small>Gunakan URL internet untuk pengujian beda Wi-Fi</small>';
 const note=$('ota')?.querySelector?.('.ota-note>span');if(note)note.textContent='Unggah di sini menyimpan berkas lokal. Versi aktif dan progres OTA berasal dari telemetri ESP32 pada panel LED & firmware.';
 const formatSize=bytes=>new Intl.NumberFormat('id-ID',{maximumFractionDigits:2}).format(bytes/1024/1024)+' MiB';
 function showError(message){$('firmware-error').textContent=message;$('firmware-error').hidden=!message;}
 function updateButton(){$('firmware-upload').disabled=!serverAvailable||!selectedFile||busy;}
 function validateFile(file){
  if(!file) throw new Error('Pilih berkas .bin terlebih dahulu.');
  if(!/^[a-zA-Z0-9][a-zA-Z0-9 ._+()-]*\.bin$/i.test(file.name)||/bootloader|partition|merged/i.test(file.name)||file.name.length>140) throw new Error('Gunakan .bin aplikasi dengan nama sederhana. Berkas bootloader, partition, dan merged tidak diterima.');
  if(file.size<24||file.size>MAX_BYTES) throw new Error('Ukuran berkas harus 24 byte sampai 8 MiB.');
 }
 function renderFiles(records){
  latestRecords=records;
  $('firmware-list').innerHTML=records.length?records.map((item,index)=>'<tr><td><strong>'+esc(item.filename)+'</strong><div class="firmware-meta">v'+esc(item.version)+' · '+esc(new Date(item.uploaded_at).toLocaleString('id-ID'))+'</div><div class="firmware-hash" title="'+esc(item.sha256)+'">SHA-256: '+esc(item.sha256.slice(0,16))+'…</div></td><td>'+esc(item.device_id)+'</td><td>'+esc(formatSize(item.size_bytes))+'</td><td><span class="source-pill manual">Tersimpan lokal</span><div class="firmware-meta">Pemasangan mengikuti laporan perangkat</div></td><td><button type="button" class="text-button manifest-button" data-index="'+index+'">Manifest ↓</button></td></tr>').join(''):'<tr><td colspan="5" class="empty-table">Belum ada firmware di server lokal.</td></tr>';
 }
 async function refreshFiles(){
  if(!['http:','https:'].includes(window.location.protocol)){$('ota-server-badge').textContent='Buka melalui localhost';$('ota-availability').textContent='Jalankan node serve.mjs, lalu buka http://localhost:5173.';serverAvailable=false;updateButton();return;}
  try{
   const response=await fetch('/api/firmware',{cache:'no-store'});if(!response.ok) throw new Error();
   const result=await response.json();if(result.mode!=='local-staging'||!Array.isArray(result.firmware)) throw new Error();
   serverAvailable=true;$('ota-server-badge').textContent='Server unggah lokal aktif';$('ota-availability').textContent='Berkas disimpan di laptop ini.';renderFiles(result.firmware);
  }catch{serverAvailable=false;$('ota-server-badge').textContent='Server unggah belum tersedia';$('ota-availability').textContent='Hentikan server lama, lalu jalankan node serve.mjs dari paket terbaru.';$('firmware-list').innerHTML='<tr><td colspan="5" class="empty-table">Daftar berkas belum dapat dimuat dari server lokal.</td></tr>';}
  updateButton();
 }
 $('firmware-file').addEventListener('change',async event=>{
  if(busy)return;selectedFile=null;updateButton();showError('');$('ota-step-file').classList.remove('done');$('ota-step-upload').classList.remove('done');$('firmware-progress-wrap').hidden=true;$('ota-state-title').textContent='Menunggu berkas';$('ota-state-description').textContent='Pilih berkas aplikasi, isi versi, lalu unggah ke server lokal.';
  const file=event.target.files?.[0];if(!file){$('firmware-selection').textContent='Belum ada berkas dipilih.';return;}
  try{
   validateFile(file);const header=new Uint8Array(await file.slice(0,24).arrayBuffer());if(header[0]!==0xe9)throw new Error('Header image ESP32 tidak dikenali. Pilih .bin aplikasi hasil build.');
   if($('firmware-file').files?.[0]!==file)return;
   selectedFile=file;$('firmware-selection').textContent=file.name+' · '+formatSize(file.size);$('ota-state-title').textContent='Berkas dipilih';$('ota-state-description').textContent='Pemeriksaan header dasar lolos. Isi versi, lalu unggah untuk menyimpan berkas.';$('ota-step-file').classList.add('done');$('firmware-progress-wrap').hidden=true;
  }catch(error){showError(error.message);$('firmware-selection').textContent='Berkas belum dapat digunakan.';}
  updateButton();
 });
 function uploadFile(file,device,version){return new Promise((resolve,reject)=>{
  const query=new URLSearchParams({filename:file.name,device_id:device,version}),xhr=new XMLHttpRequest();xhr.open('POST','/api/firmware?'+query.toString());xhr.timeout=120000;xhr.setRequestHeader('Content-Type','application/octet-stream');
  xhr.upload.onprogress=event=>{if(!event.lengthComputable)return;const percent=Math.round(event.loaded/event.total*100);$('firmware-progress').value=percent;$('firmware-progress-text').textContent=percent+'%';$('firmware-progress-label').textContent=percent===100?'Memeriksa dan menyimpan berkas…':'Mengunggah ke server…';};
  xhr.onload=()=>{let data;try{data=JSON.parse(xhr.responseText);}catch{reject(new Error('Respons server tidak dikenali. Jalankan server dari paket terbaru.'));return;}if(xhr.status>=200&&xhr.status<300&&data.storage_status==='stored_locally')resolve(data);else reject(new Error(data.error||'Unggah gagal.'));};
  xhr.onerror=()=>reject(new Error('Koneksi server terputus. Pastikan terminal node serve.mjs tetap berjalan.'));xhr.ontimeout=()=>reject(new Error('Unggah melewati batas waktu. Coba lagi setelah mengecek server.'));xhr.send(file);
 });}
 $('ota-form').addEventListener('submit',async event=>{
  event.preventDefault();if(busy)return;showError('');const device=$('firmware-device').value.trim(),version=$('firmware-version').value.trim();
  try{
   validateFile(selectedFile);if(!serverAvailable)throw new Error('Server unggah lokal belum aktif.');
   if(!/^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$/.test(device)||!/^[A-Za-z0-9][A-Za-z0-9._+\-]{0,63}$/.test(version))throw new Error('Isi ID perangkat dan versi dengan huruf, angka, titik, atau tanda hubung.');
   busy=true;updateButton();$('firmware-file').disabled=true;$('firmware-progress-wrap').hidden=false;$('firmware-progress').value=0;$('firmware-progress-text').textContent='0%';$('firmware-progress-label').textContent='Mengunggah ke server…';
   const item=await uploadFile(selectedFile,device,version);$('firmware-progress').value=100;$('firmware-progress-text').textContent='100%';$('firmware-progress-label').textContent='Tersimpan di server lokal';$('ota-state-title').textContent='Firmware tersimpan';$('ota-state-description').textContent=item.filename+' v'+item.version+' tersimpan lokal untuk '+item.device_id+'. Cocokkan versi aktif dan laporan OTA pada panel LED & firmware.';$('ota-step-upload').classList.add('done');await refreshFiles();
  }catch(error){showError(error.message);$('firmware-progress-wrap').hidden=true;}
  finally{busy=false;$('firmware-file').disabled=false;updateButton();}
 });
 $('firmware-refresh').addEventListener('click',refreshFiles);
 $('firmware-list').addEventListener('click',event=>{
  const button=event.target.closest('button[data-index]');if(!button)return;const item=latestRecords[Number(button.dataset.index)];if(!item)return;
  const manifest={...item,note:'Berkas tersimpan lokal; belum ada perintah OTA yang dikirim. download_path hanya dapat diakses dari laptop ini. URL HTTPS untuk perangkat disiapkan saat integrasi cloud.'};
  const url=URL.createObjectURL(new Blob([JSON.stringify(manifest,null,2)],{type:'application/json'})),a=document.createElement('a');a.href=url;a.download='firmware-'+item.version+'-manifest.json';document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
 });
 refreshFiles();
})();
