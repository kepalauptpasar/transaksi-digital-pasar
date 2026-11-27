import { initializeApp } from 'https://www.gstatic.com/firebasejs/13.4.0/firebase-app.js';
import { getAuth, onAuthStateChanged, signInWithEmailAndPassword, signOut } from 'https://www.gstatic.com/firebasejs/13.4.0/firebase-auth.js';
import { initializeFirestore, getFirestore, persistentLocalCache, persistentMultipleTabManager, collection, doc, getDoc, getDocs, setDoc, updateDoc, onSnapshot, query, where, writeBatch, runTransaction, serverTimestamp } from 'https://www.gstatic.com/firebasejs/13.4.0/firebase-firestore.js';
import { firebaseConfig, bootstrapAdminUid } from './firebase-config.js';

const $ = (s, root=document) => root.querySelector(s);
const $$ = (s, root=document) => [...root.querySelectorAll(s)];
const safeText = v => String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const money = n => new Intl.NumberFormat('id-ID',{style:'currency',currency:'IDR',maximumFractionDigits:0}).format(Number(n)||0);
const today = () => new Date().toISOString().slice(0,10);
const placeholderConfig = Object.values(firebaseConfig).some(v => String(v).startsWith('ISI_')) || !firebaseConfig.projectId || firebaseConfig.projectId === 'ISI_PROJECT_ID' || !bootstrapAdminUid || bootstrapAdminUid.startsWith('ISI_');
const loginView = $('#loginView'), appView = $('#appView'), toastEl = $('#toast');
let app, auth, db, currentUser=null, profile=null, page='dashboard', localSql=null, SQL=null;
let traders=[], payments=[], users=[], staffDirectory=[], privateByTrader={};
let unsubscribers=[], modalAction=null, cacheQueue=Promise.resolve(), toastTimer;

function toast(message){toastEl.textContent=message;toastEl.classList.add('show');clearTimeout(toastTimer);toastTimer=setTimeout(()=>toastEl.classList.remove('show'),3500)}
function setSync(label){$('#syncStatus').textContent=label}
function sqliteKey(){return `database:${currentUser?.uid||'none'}`}
function friendlyError(e){
  const code=e?.code||'';
  if(code.includes('permission-denied')) return 'Akses ditolak. Periksa akun aktif dan Firestore Rules.';
  if(code.includes('unauthenticated')||code.includes('invalid-credential')) return 'Email atau kata sandi tidak cocok.';
  if(code.includes('network-request-failed')) return 'Jaringan terputus. Data cache lokal tetap dapat dibaca.';
  if(code.includes('already-exists')) return 'Data dengan ID tersebut sudah ada.';
  return e?.message||'Terjadi kesalahan.';
}

function setupFirebase(){
  if(placeholderConfig){$('#configNotice').classList.remove('hidden');$('#configNotice').innerHTML='Konfigurasi Firebase belum diisi. Ikuti <b>SETUP.md</b>, lalu isi <code>firebase-config.js</code> dan terbitkan Firestore Rules sebelum masuk.';$('#loginForm').querySelector('button').disabled=true;return false}
  app=initializeApp(firebaseConfig);auth=getAuth(app);
  try{db=initializeFirestore(app,{localCache:persistentLocalCache({tabManager:persistentMultipleTabManager()})})}
  catch{db=getFirestore(app)}
  return true;
}

function idbOpen(){return new Promise((resolve,reject)=>{const r=indexedDB.open('transaksi-digital-pasar',1);r.onupgradeneeded=()=>r.result.createObjectStore('cache');r.onsuccess=()=>resolve(r.result);r.onerror=()=>reject(r.error)})}
async function idbGet(key){const idb=await idbOpen();return new Promise((resolve,reject)=>{const tx=idb.transaction('cache','readonly'),r=tx.objectStore('cache').get(key);r.onsuccess=()=>resolve(r.result);r.onerror=()=>reject(r.error)})}
async function idbSet(key,value){const idb=await idbOpen();return new Promise((resolve,reject)=>{const tx=idb.transaction('cache','readwrite');tx.objectStore('cache').put(value,key);tx.oncomplete=()=>resolve();tx.onerror=()=>reject(tx.error)})}

async function initSQLite(){
  if(localSql)return;
  if(!window.initSqlJs) throw new Error('SQLite browser engine tidak termuat; periksa koneksi CDN.');
  SQL=await window.initSqlJs({locateFile:f=>`https://cdnjs.cloudflare.com/ajax/libs/sql.js/1.8.0/${f}`});
  const saved=await idbGet(sqliteKey());localSql=saved?new SQL.Database(new Uint8Array(saved)):new SQL.Database();
  localSql.run(`CREATE TABLE IF NOT EXISTS traders(npwrd TEXT PRIMARY KEY,name TEXT,market TEXT,type TEXT,block TEXT,los TEXT,size TEXT,bill INTEGER,paid_total INTEGER,installment_count INTEGER,qr_payload TEXT,nik TEXT,birthplace TEXT,birth_date TEXT,address TEXT);
    CREATE TABLE IF NOT EXISTS payments(id TEXT PRIMARY KEY,trader_id TEXT,officer_uid TEXT,officer_name TEXT,amount INTEGER,paid_at TEXT,installment_no INTEGER,id_billing TEXT);
    CREATE TABLE IF NOT EXISTS staff(uid TEXT PRIMARY KEY,name TEXT,email TEXT,role TEXT,active INTEGER);`);
}
async function persistSql(){if(!localSql||!currentUser)return;const bytes=localSql.export();await idbSet(sqliteKey(),Array.from(bytes))}
function sqlText(v){return v==null?'':String(v)}
function replaceLocalCache(){
  if(!localSql)return;
  localSql.run('BEGIN; DELETE FROM traders; DELETE FROM payments; DELETE FROM staff;');
  const ti=localSql.prepare('INSERT OR REPLACE INTO traders VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)');
  for(const t of traders){const p=privateByTrader[t.npwrd]||{};ti.run([t.npwrd,t.name,t.market,t.type,t.block,t.los,t.size,Number(t.bill)||0,Number(t.paidTotal)||0,Number(t.installmentCount)||0,t.qrPayload||'',p.nik||'',p.birthplace||'',p.birthDate||'',p.address||''])}ti.free();
  const pi=localSql.prepare('INSERT OR REPLACE INTO payments VALUES(?,?,?,?,?,?,?,?)');
  for(const p of payments)pi.run([p.id,p.traderId,p.officerUid,p.officerName,p.amount,p.paidAt,p.installmentNo,p.idBilling||'']);pi.free();
  const si=localSql.prepare('INSERT OR REPLACE INTO staff VALUES(?,?,?,?,?)');
  const localUsers=users.length?users:(profile?[profile]:[]);
  for(const u of localUsers)si.run([u.uid,u.name,u.email,u.role,u.active?1:0]);si.free();localSql.run('COMMIT;');
  cacheQueue=cacheQueue.then(persistSql).catch(()=>setSync('Firestore aktif · SQLite lokal tidak tersimpan'));
}
function stopListeners(){unsubscribers.forEach(fn=>fn());unsubscribers=[]}
function attachReference(ref, callback){
  const unsub=onSnapshot(ref,{includeMetadataChanges:true},snap=>{
    callback(snap.docs.map(d=>({id:d.id,...d.data()})));
    replaceLocalCache();
    const source=snap.metadata.fromCache?'cache lokal':'online';setSync(navigator.onLine?`Tersinkron · ${source}`:'Offline · cache lokal');
    if(profile)render();
  },e=>{setSync('Sinkronisasi gagal');toast(friendlyError(e))});unsubscribers.push(unsub);
}
function attachCollection(name,callback){attachReference(collection(db,name),callback)}
function listenData(){
  stopListeners();
  attachCollection('traders',rows=>{traders=rows.sort((a,b)=>(a.name||'').localeCompare(b.name||''))});
  const paymentRef=collection(db,'payments');
  attachReference(profile.role==='petugas'?query(paymentRef,where('officerUid','==',profile.uid)):paymentRef,rows=>{payments=rows.sort((a,b)=>(b.paidAt||'').localeCompare(a.paidAt||''))});
  if(['admin','bendahara'].includes(profile.role))attachCollection('traderPrivate',rows=>{privateByTrader=Object.fromEntries(rows.map(r=>[r.id,r]))});
  if(profile.role==='admin'){
    attachCollection('users',rows=>{users=rows.map(r=>({uid:r.id,...r})).sort((a,b)=>(a.name||'').localeCompare(b.name||''))});
    attachCollection('staffDirectory',rows=>{staffDirectory=rows});
  }else users=[];
}

function pageAllowed(p){return p!=='staff'||profile?.role==='admin'}
function activateApp(){
  loginView.classList.add('hidden');appView.classList.remove('hidden');
  const roleLabel={admin:'Admin',bendahara:'Bendahara',petugas:'Petugas'}[profile.role]||profile.role;
  $('#userLabel').textContent=`${profile.name} · ${roleLabel}`;
  $$('.sidebar nav button[data-admin-only]').forEach(b=>b.classList.toggle('hidden',profile.role!=='admin'));
  if(profile.role==='petugas'){$$('.sidebar nav button[data-page="reports"]').forEach(b=>b.classList.add('hidden'))}
  initSQLite().then(()=>{replaceLocalCache();setSync(navigator.onLine?'SQLite lokal siap · menyinkronkan':'Offline · SQLite lokal')}).catch(e=>setSync('SQLite lokal gagal'));
  listenData();render();
}
function showLogin(){stopListeners();if(localSql){localSql.close();localSql=null}currentUser=null;profile=null;traders=[];payments=[];users=[];staffDirectory=[];privateByTrader={};appView.classList.add('hidden');loginView.classList.remove('hidden')}

async function onSignedIn(user){
  currentUser=user;
  try{
    let snap=await getDoc(doc(db,'users',user.uid));
    if(!snap.exists()&&user.uid===bootstrapAdminUid&&bootstrapAdminUid&&!bootstrapAdminUid.startsWith('ISI_')){
      await setDoc(doc(db,'users',user.uid),{name:user.displayName||user.email?.split('@')[0]||'Admin',email:user.email||'',role:'admin',active:true,createdAt:serverTimestamp()});
      snap=await getDoc(doc(db,'users',user.uid));
    }
    if(!snap.exists()||snap.data().active!==true){await signOut(auth);$('#loginError').textContent='Akun belum terdaftar/aktif. Hubungi Admin UPT Pasar.';return}
    profile={uid:user.uid,...snap.data()};$('#loginError').textContent='';activateApp();
  }catch(e){await signOut(auth).catch(()=>{});$('#loginError').textContent=friendlyError(e)}
}

function fmtLocation(t){return [t.market,t.type,t.block&&t.block!=='-'?`Blok ${t.block}`:'',t.los?`Los ${t.los}`:''].filter(Boolean).join(' · ')}
function paidLabel(t){const paid=Number(t.paidTotal)||0;return paid>=Number(t.bill)?'LUNAS':'BELUM LUNAS'}
function statusPill(t){return `<span class="pill ${paidLabel(t)==='LUNAS'?'':'wait'}">${paidLabel(t)}</span>`}
function header(title,subtitle,actions=''){return `<div class="page-head"><div><h1>${title}</h1><p>${subtitle}</p></div><div class="actions">${actions}</div></div>`}
function render(){if(!profile)return;$('#pageTitle').textContent=({dashboard:'Ringkasan',traders:'Pedagang',payments:'Pembayaran',reports:'Laporan',staff:'Pengguna'})[page]||'Transaksi Digital Pasar';if(!pageAllowed(page))page='dashboard';const el=$('#pageContent');el.innerHTML=({dashboard:renderDashboard,traders:renderTraders,payments:renderPayments,reports:renderReports,staff:renderStaff}[page]||renderDashboard)();}
function renderDashboard(){
  const bill=traders.reduce((n,t)=>n+(Number(t.bill)||0),0),paid=traders.reduce((n,t)=>n+(Number(t.paidTotal)||0),0),due=traders.filter(t=>paidLabel(t)!=='LUNAS').length;
  const month=today().slice(0,7),monthPaid=payments.filter(p=>(p.paidAt||'').startsWith(month)).reduce((n,p)=>n+(Number(p.amount)||0),0);
  const recent=payments.slice(0,8).map(p=>`<tr><td>${safeText(p.paidAt)}</td><td>${safeText(p.traderName||p.traderId)}</td><td>${safeText(p.officerName)}</td><td class="amount">${money(p.amount)}</td></tr>`).join('');
  return `${header('Ringkasan','Data Firestore tersinkron ke cache SQLite lokal.')}
    <div class="cards"><div class="card"><small>Total pedagang</small><strong>${traders.length}</strong></div><div class="card"><small>Tagihan keseluruhan</small><strong>${money(bill)}</strong></div><div class="card"><small>Pembayaran bulan ini</small><strong>${money(monthPaid)}</strong></div><div class="card"><small>Belum lunas</small><strong>${due}</strong></div></div>
    <div class="panel"><h2>Pembayaran terbaru</h2>${recent?`<div class="table-wrap"><table class="table"><thead><tr><th>Tanggal</th><th>Pedagang</th><th>Petugas</th><th class="right">Nominal</th></tr></thead><tbody>${recent}</tbody></table></div>`:'<div class="empty">Belum ada transaksi pembayaran.</div>'}</div>
    <p class="hint">Total tagihan: ${money(bill-paid)} tersisa dari ${money(bill)}.</p>`;
}
function renderTraders(){
  const canEdit=['admin','bendahara'].includes(profile.role),actions=canEdit?'<button class="button primary" data-action="add-trader">+ Pedagang</button>':'';
  return `${header('Data Pedagang','Cari pedagang, lihat lokasi, tagihan, QR, dan status pembayaran.',actions)}
    <div class="toolbar"><input id="traderSearch" type="search" placeholder="Cari nama atau NPWRD…"><select id="marketFilter"><option value="">Semua pasar</option><option>Kacangan</option><option>Kemusu</option><option>Kunti</option></select><select id="statusFilter"><option value="">Semua status</option><option>BELUM LUNAS</option><option>LUNAS</option></select></div><div id="traderTable"></div>`;
}
function drawTraderTable(){
  const root=$('#traderTable');if(!root)return;
  const q=($('#traderSearch')?.value||'').trim().toLowerCase(),market=$('#marketFilter')?.value||'',status=$('#statusFilter')?.value||'';
  const rows=traders.filter(t=>(!q||`${t.name} ${t.npwrd}`.toLowerCase().includes(q))&&(!market||t.market===market)&&(!status||paidLabel(t)===status));
  const canEdit=['admin','bendahara'].includes(profile.role);
  root.innerHTML=`<div class="table-wrap"><table class="table"><thead><tr><th>NPWRD</th><th>Nama</th><th>Lokasi</th><th>Tagihan</th><th>Dibayar</th><th>Status</th><th>QR</th>${canEdit?'<th>Aksi</th>':''}</tr></thead><tbody>${rows.map(t=>`<tr><td>${safeText(t.npwrd)}</td><td><b>${safeText(t.name)}</b></td><td>${safeText(fmtLocation(t))}</td><td class="amount">${money(t.bill)}</td><td class="amount">${money(t.paidTotal)}</td><td>${statusPill(t)}</td><td><button class="text-button" data-action="qr" data-id="${safeText(t.npwrd)}">Lihat QR</button></td>${canEdit?`<td><button class="text-button" data-action="edit-trader" data-id="${safeText(t.npwrd)}">Edit</button></td>`:''}</tr>`).join('')||'<tr><td colspan="8" class="empty">Tidak ada data yang cocok.</td></tr>'}</tbody></table></div><p class="hint">Menampilkan ${rows.length} dari ${traders.length} pedagang.</p>`;
}
function renderPayments(){
  const canPay=profile.role==='petugas';
  const actions=canPay?'<button class="button primary" data-action="add-payment">+ Catat Pembayaran</button>':'';
  return `${header('Pembayaran','Riwayat pembayaran tersimpan online di Firestore.',actions)}<div class="toolbar"><input id="paymentSearch" type="search" placeholder="Cari nama, NPWRD, atau petugas…"><input id="paymentDate" type="date" aria-label="Filter tanggal"></div><div id="paymentTable"></div>`;
}
function drawPaymentTable(){
  const root=$('#paymentTable');if(!root)return;const q=($('#paymentSearch')?.value||'').trim().toLowerCase(),date=$('#paymentDate')?.value||'';
  const rows=payments.filter(p=>(!q||`${p.traderName} ${p.traderId} ${p.officerName}`.toLowerCase().includes(q))&&(!date||p.paidAt===date));
  root.innerHTML=`<div class="table-wrap"><table class="table"><thead><tr><th>Tanggal</th><th>NPWRD</th><th>Pedagang</th><th>Petugas</th><th>Angsuran</th><th>ID Billing</th><th class="right">Nominal</th></tr></thead><tbody>${rows.map(p=>`<tr><td>${safeText(p.paidAt)}</td><td>${safeText(p.traderId)}</td><td>${safeText(p.traderName)}</td><td>${safeText(p.officerName)}</td><td>${safeText(p.installmentNo)}</td><td>${safeText(p.idBilling||'—')}</td><td class="amount">${money(p.amount)}</td></tr>`).join('')||'<tr><td colspan="7" class="empty">Belum ada pembayaran.</td></tr>'}</tbody></table></div><p class="hint">${rows.length} transaksi · Total ${money(rows.reduce((n,p)=>n+(Number(p.amount)||0),0))}</p>`;
}
function renderReports(){
  const start=$('#reportStart')?.value||new Date(new Date().getFullYear(),new Date().getMonth(),1).toISOString().slice(0,10),end=$('#reportEnd')?.value||today();
  const rows=payments.filter(p=>p.paidAt>=start&&p.paidAt<=end),byOfficer={};for(const p of rows){const k=p.officerName||'—';byOfficer[k]??={count:0,total:0};byOfficer[k].count++;byOfficer[k].total+=Number(p.amount)||0}
  return `${header('Laporan','Rekap transaksi berdasarkan rentang tanggal.')}
  <div class="toolbar"><label>Dari<input id="reportStart" type="date" value="${start}"></label><label>Sampai<input id="reportEnd" type="date" value="${end}"></label><button class="button secondary" data-action="refresh">Terapkan</button></div>
  <div class="cards"><div class="card"><small>Jumlah transaksi</small><strong>${rows.length}</strong></div><div class="card"><small>Total pembayaran</small><strong>${money(rows.reduce((n,p)=>n+(Number(p.amount)||0),0))}</strong></div></div>
  <div class="panel"><h2>Rekap per petugas</h2><div class="table-wrap"><table class="table"><thead><tr><th>Petugas</th><th>Transaksi</th><th class="right">Jumlah</th></tr></thead><tbody>${Object.entries(byOfficer).map(([name,x])=>`<tr><td>${safeText(name)}</td><td>${x.count}</td><td class="amount">${money(x.total)}</td></tr>`).join('')||'<tr><td colspan="3" class="empty">Tidak ada transaksi pada rentang ini.</td></tr>'}</tbody></table></div></div>`;
}
function renderStaff(){
  return `${header('Pengguna','Profil peran Firestore. Buat akun Auth lebih dulu di Firebase Console, lalu daftarkan UID di sini.', '<button class="button primary" data-action="add-user">+ Tambah pengguna</button>')}
  <div class="panel"><h2>Roster dari Excel</h2><p class="hint">${staffDirectory.length?staffDirectory.map(x=>`${safeText(x.username)} (${safeText(x.role)})`).join(' · '):'Roster akan muncul setelah impor awal.'}</p></div>
  <div class="panel"><h2>Akun aplikasi</h2><div class="table-wrap"><table class="table"><thead><tr><th>UID</th><th>Nama</th><th>Email</th><th>Peran</th><th>Status</th><th>Aksi</th></tr></thead><tbody>${users.map(u=>`<tr><td><code>${safeText(u.uid)}</code></td><td>${safeText(u.name)}</td><td>${safeText(u.email)}</td><td>${safeText(u.role)}</td><td><span class="pill ${u.active?'':'off'}">${u.active?'Aktif':'Nonaktif'}</span></td><td><button class="text-button" data-action="toggle-user" data-id="${safeText(u.uid)}">${u.active?'Nonaktifkan':'Aktifkan'}</button></td></tr>`).join('')||'<tr><td colspan="6" class="empty">Belum ada akun lain.</td></tr>'}</tbody></table></div></div>
  <div class="panel"><h2>Impor data Excel</h2><p class="hint">Pilih <code>private-data/firestore-import.json</code> dari folder paket. Impor hanya untuk database baru yang belum berisi pedagang/transaksi.</p><div class="toolbar"><input id="importFile" type="file" accept="application/json"><button class="button secondary" data-action="import-data">Impor awal</button></div></div>`;
}

function openModal(title,body,action,label='Simpan'){$('#modalTitle').textContent=title;$('#modalBody').innerHTML=body;$('#modalSubmit').textContent=label;$('#modalError').textContent='';modalAction=action;$('#modal').showModal()}
function closeModal(){$('#modal').close();modalAction=null}
function traderForm(t={}){return `<div class="modal-body-grid"><label>NPWRD<input name="npwrd" required value="${safeText(t.npwrd||'')}" ${t.npwrd?'readonly':''}></label><label>Nama<input name="name" required value="${safeText(t.name||'')}"></label><label>Pasar<select name="market"><option ${t.market==='Kacangan'?'selected':''}>Kacangan</option><option ${t.market==='Kemusu'?'selected':''}>Kemusu</option><option ${t.market==='Kunti'?'selected':''}>Kunti</option></select></label><label>Tipe<select name="type"><option ${t.type==='Kios'?'selected':''}>Kios</option><option ${t.type==='Los'?'selected':''}>Los</option></select></label><label>Blok<input name="block" value="${safeText(t.block||'')}"></label><label>Nomor Los<input name="los" value="${safeText(t.los||'')}"></label><label>Ukuran<input name="size" value="${safeText(t.size||'')}"></label><label>Tagihan (Rp)<input name="bill" type="number" min="0" required value="${Number(t.bill)||0}"></label>${['admin','bendahara'].includes(profile.role)?`<label>NIK<input name="nik" value="${safeText(privateByTrader[t.npwrd]?.nik||'')}"></label><label>Tempat lahir<input name="birthplace" value="${safeText(privateByTrader[t.npwrd]?.birthplace||'')}"></label><label>Tanggal lahir<input name="birthDate" value="${safeText(privateByTrader[t.npwrd]?.birthDate||'')}"></label><label class="span-two">Alamat<textarea name="address">${safeText(privateByTrader[t.npwrd]?.address||'')}</textarea></label>`:''}</div>`}
function showQr(npwrd){
  const t=traders.find(x=>x.npwrd===npwrd);if(!t)return;
  const payload=t.qrPayload||`PASARKU|NPWRD:${t.npwrd}|PASAR:${t.market}|TIPE:${String(t.type).toUpperCase()}|BLOK:${t.block||''}|LOS:${t.los||''}`;
  openModal(`QR ${t.npwrd}`,`<div class="qr-modal"><div id="qrRender"></div><b>${safeText(t.name)}</b><p>${safeText(fmtLocation(t))}</p><button class="button secondary" type="button" data-action="print-qr">Cetak QR</button></div>`,null,'Tutup');$('#modalSubmit').classList.add('hidden');
  const target=$('#qrRender'),image=document.createElement('img');image.alt=`QR ${t.npwrd}`;image.width=200;image.height=200;image.src=`qrcodes/${encodeURIComponent(t.npwrd)}.svg`;image.onerror=()=>{image.remove();if(window.QRCode)new QRCode(target,{text:payload,width:200,height:200,correctLevel:QRCode.CorrectLevel.M});else target.textContent=payload};target.append(image);
  $('#modal').dataset.qr=npwrd;
}

async function saveTrader(form){
  const f=new FormData(form),id=String(f.get('npwrd')||'').trim(),exists=traders.some(t=>t.npwrd===id);
  if(!id||!String(f.get('name')||'').trim())throw new Error('NPWRD dan nama wajib diisi.');
  const current=traders.find(t=>t.npwrd===id)||{}, core={npwrd:id,name:String(f.get('name')).trim(),market:String(f.get('market')),type:String(f.get('type')),block:String(f.get('block')||'').trim(),los:String(f.get('los')||'').trim(),size:String(f.get('size')||'').trim(),bill:Number(f.get('bill'))||0,paidTotal:Number(current.paidTotal)||0,installmentCount:Number(current.installmentCount)||0,lastPaymentId:current.lastPaymentId||'',qrPayload:`PASARKU|NPWRD:${id}|PASAR:${String(f.get('market'))}|TIPE:${String(f.get('type')).toUpperCase()}|BLOK:${String(f.get('block')||'').trim()}|LOS:${String(f.get('los')||'').trim()}`,updatedAt:serverTimestamp()};
  if(core.bill<core.paidTotal)throw new Error('Tagihan tidak boleh lebih kecil dari total pembayaran.');
  const batch=writeBatch(db);batch.set(doc(db,'traders',id),exists?core:{...core,createdAt:serverTimestamp()},{merge:true});
  if(['admin','bendahara'].includes(profile.role))batch.set(doc(db,'traderPrivate',id),{nik:String(f.get('nik')||'').trim(),birthplace:String(f.get('birthplace')||'').trim(),birthDate:String(f.get('birthDate')||'').trim(),address:String(f.get('address')||'').trim(),updatedAt:serverTimestamp()},{merge:true});
  await batch.commit();closeModal();toast(exists?'Data pedagang disimpan.':'Pedagang ditambahkan.');
}
async function recordPayment(form){
  const f=new FormData(form),id=String(f.get('traderId')||''),amount=Number(f.get('amount')),paidAt=String(f.get('paidAt')||today()),idBilling=String(f.get('idBilling')||'').trim();
  if(profile.role!=='petugas')throw new Error('Hanya akun petugas yang dapat mencatat pembayaran.');
  if(!Number.isInteger(amount)||amount<=0)throw new Error('Nominal pembayaran harus berupa angka positif.');
  const traderRef=doc(db,'traders',id),paymentRef=doc(collection(db,'payments'));
  await runTransaction(db,async tx=>{
    const snap=await tx.get(traderRef);if(!snap.exists())throw new Error('Pedagang tidak ditemukan.');
    const t=snap.data(),paid=Number(t.paidTotal)||0,bill=Number(t.bill)||0,count=Number(t.installmentCount)||0;
    if(paid>=bill)throw new Error('Tagihan pedagang sudah lunas.');
    if(amount>bill-paid)throw new Error(`Melebihi sisa tagihan ${money(bill-paid)}.`);
    const payment={traderId:id,traderName:t.name,officerUid:profile.uid,officerName:profile.name,amount,paidAt,installmentNo:count+1,idBilling,createdAt:serverTimestamp()};
    tx.update(traderRef,{paidTotal:paid+amount,installmentCount:count+1,lastPaymentId:paymentRef.id,updatedAt:serverTimestamp()});tx.set(paymentRef,payment);
  });closeModal();toast('Pembayaran tersimpan di Firestore.');
}

async function importInitial(){
  if(profile.role!=='admin')throw new Error('Hanya Admin dapat mengimpor data.');
  const file=$('#importFile').files[0];if(!file)throw new Error('Pilih file private-data/firestore-import.json terlebih dahulu.');
  const existing=await getDocs(collection(db,'traders'));const existingPayments=await getDocs(collection(db,'payments'));
  if(existing.size||existingPayments.size)throw new Error('Impor awal dibatalkan: database sudah berisi data. Gunakan proses migrasi khusus agar transaksi tidak tertimpa.');
  const data=JSON.parse(await file.text());if(!Array.isArray(data.traders)||!Array.isArray(data.staff))throw new Error('Format file impor tidak cocok.');
  const jobs=[];
  for(const t of data.traders){
    const id=String(t.npwrd||'').trim();if(!id||!t.name)continue;
    const core={npwrd:id,name:t.name,market:t.market,type:t.type,block:t.block||'',los:t.los||'',size:t.size||'',bill:Number(t.bill)||0,paidTotal:0,installmentCount:0,lastPaymentId:'',qrPayload:t.qrPayload||`PASARKU|NPWRD:${id}|PASAR:${t.market}|TIPE:${String(t.type).toUpperCase()}|BLOK:${t.block||''}|LOS:${t.los||''}`,createdAt:serverTimestamp()};
    jobs.push([doc(db,'traders',id),core]);
    const priv={nik:t.nik||'',birthplace:t.birthplace||'',birthDate:t.birthDate||'',address:t.address||'',createdAt:serverTimestamp()};
    if(priv.nik||priv.address||priv.birthDate)jobs.push([doc(db,'traderPrivate',id),priv]);
  }
  for(const s of data.staff){const username=String(s.username||'').trim();if(!username)continue;const id=username.toLowerCase().replace(/[^a-z0-9]+/g,'-');jobs.push([doc(db,'staffDirectory',id),{username,role:s.role||'petugas',active:false,source:'pedagang27Fix.xlsx'}])}
  const chunks=[];for(let i=0;i<jobs.length;i+=400)chunks.push(jobs.slice(i,i+400));
  for(let i=0;i<chunks.length;i++){const b=writeBatch(db);for(const [ref,val] of chunks[i])b.set(ref,val);await b.commit();setSync(`Impor ${Math.min((i+1)*400,jobs.length)}/${jobs.length} berkas…`)}
  await refreshCollections();toast(`Impor selesai: ${data.traders.length} pedagang, ${data.staff.length} roster petugas.`);
}
async function refreshCollections(){stopListeners();listenData()}
async function exportSQLite(){
  await cacheQueue;if(!localSql)await initSQLite();replaceLocalCache();await cacheQueue;
  const bytes=localSql.export(),blob=new Blob([bytes],{type:'application/x-sqlite3'}),url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=`transaksi-digital-pasar-${today()}.sqlite3`;a.click();URL.revokeObjectURL(url);toast('Cadangan SQLite lokal diunduh.');
}
function showPaymentForm(){
  const open=traders.filter(t=>Number(t.bill)>(Number(t.paidTotal)||0));
  if(!open.length){toast('Semua tagihan sudah lunas.');return}
  openModal('Catat Pembayaran',`<label>Pedagang<select name="traderId" required>${open.map(t=>`<option value="${safeText(t.npwrd)}">${safeText(t.name)} · ${safeText(t.npwrd)} · sisa ${money(Number(t.bill)-(Number(t.paidTotal)||0))}</option>`).join('')}</select></label><div class="modal-body-grid"><label>Nominal (Rp)<input name="amount" type="number" min="1" required></label><label>Tanggal<input name="paidAt" type="date" value="${today()}" required></label></div><label>ID Billing (opsional)<input name="idBilling"></label>`,recordPayment,'Simpan pembayaran');
}

$('#loginForm').addEventListener('submit',async e=>{e.preventDefault();if(!auth)return;const button=e.currentTarget.querySelector('button');button.disabled=true;$('#loginError').textContent='';try{await signInWithEmailAndPassword(auth,$('#loginEmail').value.trim(),$('#loginPassword').value)}catch(err){$('#loginError').textContent=friendlyError(err)}finally{button.disabled=false}});
$('#logoutButton').addEventListener('click',()=>signOut(auth));
$('#nav').addEventListener('click',e=>{const b=e.target.closest('[data-page]');if(!b||!pageAllowed(b.dataset.page))return;page=b.dataset.page;$$('#nav button').forEach(x=>x.classList.toggle('selected',x===b));render()});
$('#backupButton').addEventListener('click',()=>exportSQLite().catch(e=>toast(friendlyError(e))));
$('#pageContent').addEventListener('input',e=>{if(['traderSearch','marketFilter','statusFilter'].includes(e.target.id))drawTraderTable();if(['paymentSearch','paymentDate'].includes(e.target.id))drawPaymentTable()});
$('#pageContent').addEventListener('click',async e=>{
  const b=e.target.closest('[data-action]');if(!b)return;const id=b.dataset.id;
  try{switch(b.dataset.action){
    case 'add-trader':openModal('Tambah Pedagang',traderForm(),saveTrader);break;
    case 'edit-trader':{const t=traders.find(x=>x.npwrd===id);openModal('Edit Pedagang',traderForm(t),saveTrader);break}
    case 'qr':showQr(id);break;
    case 'add-payment':showPaymentForm();break;
    case 'refresh':render();break;
    case 'add-user':openModal('Tambah Pengguna',`<p class="warning">Buat akun terlebih dulu di Firebase Console → Authentication. Masukkan UID akun tersebut di bawah. Kata sandi diatur melalui Firebase Auth, bukan spreadsheet lama.</p><label>UID Firebase Auth<input name="uid" required></label><div class="modal-body-grid"><label>Nama<input name="name" required></label><label>Email<input name="email" type="email" required></label><label>Peran<select name="role"><option value="petugas">Petugas</option><option value="bendahara">Bendahara</option><option value="admin">Admin</option></select></label><label>Status<select name="active"><option value="true">Aktif</option><option value="false">Nonaktif</option></select></label></div>`,async form=>{const f=new FormData(form),uid=String(f.get('uid')).trim();await setDoc(doc(db,'users',uid),{name:String(f.get('name')).trim(),email:String(f.get('email')).trim(),role:String(f.get('role')),active:f.get('active')==='true',createdAt:serverTimestamp()});closeModal();toast('Profil pengguna disimpan.')});break;
    case 'toggle-user':{const u=users.find(x=>x.uid===id);if(!u)return;if(id===profile.uid&&u.active)throw new Error('Admin tidak dapat menonaktifkan akunnya sendiri.');await updateDoc(doc(db,'users',id),{active:!u.active,updatedAt:serverTimestamp()});toast('Status pengguna diperbarui.');break}
    case 'import-data':if(confirm('Impor awal akan mengirim data pedagang dan data pribadi ke Firestore yang dilindungi Rules. Lanjutkan?'))await importInitial();break;
    case 'print-qr':window.print();break;
  }}catch(err){if($('#modal').open)$('#modalError').textContent=friendlyError(err);else toast(friendlyError(err))}
});
$('#modalForm').addEventListener('submit',async e=>{e.preventDefault();if(!modalAction){closeModal();return}const submit=$('#modalSubmit');submit.disabled=true;$('#modalError').textContent='';try{await modalAction(e.currentTarget)}catch(err){$('#modalError').textContent=friendlyError(err)}finally{submit.disabled=false}});
$$('[data-close-modal]').forEach(b=>b.addEventListener('click',closeModal));
$('#modal').addEventListener('click',e=>{if(e.target===$('#modal'))closeModal()});
window.addEventListener('online',()=>setSync('Online · menyinkronkan Firestore'));
window.addEventListener('offline',()=>setSync('Offline · cache Firestore/SQLite lokal'));

if(!setupFirebase()){}else onAuthStateChanged(auth,user=>{if(user)onSignedIn(user);else showLogin()});
