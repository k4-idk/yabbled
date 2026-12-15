const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const DB=process.env.DATA_FILE||path.join(__dirname,'data.json');
let D={users:{},prof:{},S:[{n:'Yabbled HQ',l:'Y',owner:'',c:{'Text Channels':['general','announcements','memes'],'Voice Channels':['Lounge']}}],M:{}};
try{D=Object.assign(D,JSON.parse(fs.readFileSync(DB,'utf8')))}catch(e){}
D.sess=D.sess||{};
let dirty=false;const save=()=>{dirty=true};
const flush=()=>{if(dirty){dirty=false;try{fs.writeFileSync(DB,JSON.stringify(D))}catch(e){}}};
setInterval(flush,5000);process.on('SIGTERM',()=>{flush();process.exit(0)});
const page=()=>{for(const p of [path.join(__dirname,'app.html'),path.join(__dirname,'index.html'),path.join(__dirname,'index (10).html'),path.join(__dirname,'public','index.html')])if(fs.existsSync(p))return fs.readFileSync(p);return 'index.html is missing'};
const srv=http.createServer((q,r)=>{if(q.url==='/healthz'){r.end('ok');return}
 r.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-cache','x-content-type-options':'nosniff'});r.end(page())});
const wss=new WebSocketServer({server:srv,maxPayload:1.5e6});
const clients=new Set();
const send=(w,o)=>{if(w.readyState===1)w.send(JSON.stringify(o))};
const dmOk=(k,u)=>k.startsWith('dm/')&&k.slice(3).split('|').includes(u);
const bc=(k,o)=>clients.forEach(w=>{if(w.u&&(!k.startsWith('dm/')||dmOk(k,w.u)))send(w,o)});
const online=()=>[...new Set([...clients].filter(w=>w.u).map(w=>w.u))];
const presence=()=>clients.forEach(w=>w.u&&send(w,{t:'users',users:Object.keys(D.users),on:online()}));
const sh=t=>crypto.createHash('sha256').update(t).digest('hex');
function mint(u){const tok=crypto.randomBytes(32).toString('hex'),n=Date.now();for(const k in D.sess)if(D.sess[k].exp<n)delete D.sess[k];
 const mine=Object.keys(D.sess).filter(k=>D.sess[k].u===u).sort((a,b)=>D.sess[a].exp-D.sess[b].exp);while(mine.length>=10)delete D.sess[mine.shift()];
 D.sess[sh(tok)]={u,exp:n+30*864e5};save();return tok}
const hash=(p,s)=>crypto.scryptSync(p,s,32).toString('hex');
const okKey=(k,u)=>{if(typeof k!=='string'||k.length>200)return false;if(k.startsWith('dm/'))return dmOk(k,u);
 const i=k.indexOf('/'),s=D.S.find(x=>x.n===k.slice(0,i));return !!s&&s.c['Text Channels'].includes(k.slice(i+1))};
const clean=s=>String(s).replace(/[\/|]/g,'').trim();
function cleanRx(n,o,u){const r={};for(const e of new Set([...Object.keys(o||{}),...Object.keys(n)])){if(e.length>8||Object.keys(r).length>=20)continue;
 const l=((o||{})[e]||[]).filter(x=>x!==u);if(Array.isArray(n[e])&&n[e].includes(u))l.push(u);if(l.length)r[e]=l}return r}
function auth(w,m){const fail=e=>{send(w,{t:'auth',ok:false,err:e});if(++w.f>5)w.close()};
 if(m.mode==='token'){const tk=String(m.tok||''),s=D.sess[sh(tk)];if(!s||s.exp<Date.now()||!D.users[s.u])return fail('Session expired. Please log in again.');s.exp=Date.now()+30*864e5;w.u=s.u;save();return finish(w,tk)}
 const u=String(m.u||'').trim(),p=String(m.p||'');
 if(!/^[A-Za-z0-9_]{3,20}$/.test(u))return fail('Username must be 3-20 letters, numbers or _.');
 if(!p)return fail('A password is required.');
 const key=Object.keys(D.users).find(x=>x.toLowerCase()===u.toLowerCase());
 if(m.mode==='reg'){if(key)return fail('That username is taken.');if(p.length<6)return fail('Password must be at least 6 characters.');
  const s=crypto.randomBytes(16).toString('hex');D.users[u]={s,h:hash(p,s)};D.prof[u]={};save();w.u=u}
 else{if(!key)return fail('Invalid username or password.');const o=D.users[key];
  if(!crypto.timingSafeEqual(Buffer.from(hash(p,o.s),'hex'),Buffer.from(o.h,'hex')))return fail('Invalid username or password.');w.u=key}
 finish(w,mint(w.u))}
function finish(w,tok){send(w,{t:'auth',ok:true,u:w.u,tok});
 const M={};for(const k in D.M)if(!k.startsWith('dm/')||dmOk(k,w.u))M[k]=D.M[k];
 send(w,{t:'init',S:D.S,M,U:D.prof,users:Object.keys(D.users),on:online().concat([w.u])});presence()}
function handle(w,m){const u=w.u;
 if(m.t==='logout'){delete D.sess[sh(String(m.tok||''))];save();return}
 if(m.t==='typing'&&okKey(m.k,u)){bc(m.k,{t:'typing',k:m.k,u});return}
 if(m.t==='add'&&okKey(m.k,u)&&Array.isArray(m.m)){const g=m.m,raw=String(g[1]||''),img=/^\[img\]data:image\/(png|jpeg|gif|webp);base64,[A-Za-z0-9+\/=]+$/.test(raw)&&raw.length<=280000,t=img?raw:raw.slice(0,2000);if(!t.trim())return;
  const id=String(g[6]||crypto.randomUUID()).slice(0,40);if((D.M[m.k]||[]).some(x=>x[6]===id))return;
  const msg=[u,t,'',g[3]?String(g[3]).slice(0,100):null,{},0,id,Date.now()];
  const a=D.M[m.k]=D.M[m.k]||[];a.push(msg);if(a.length>500)a.shift();save();bc(m.k,{t:'add',k:m.k,m:msg})}
 else if(m.t==='upd'&&okKey(m.k,u)){const x=(D.M[m.k]||[]).find(y=>y[6]===m.id);if(!x)return;
  if(m.text!=null&&x[0]===u){x[1]=String(m.text).slice(0,2000);x[5]=1}
  if(m.rx&&typeof m.rx==='object')x[4]=cleanRx(m.rx,x[4],u);
  save();bc(m.k,{t:'upd',k:m.k,m:x})}
 else if(m.t==='del'&&okKey(m.k,u)){const a=D.M[m.k]||[],i=a.findIndex(y=>y[6]===m.id&&y[0]===u);if(i<0)return;a.splice(i,1);save();bc(m.k,{t:'del',k:m.k,id:m.id})}
 else if(m.t==='servers'&&Array.isArray(m.S)){
  for(const s of m.S.slice(0,100)){if(!s||typeof s.n!=='string')continue;const n=clean(s.n).slice(0,30);if(!n)continue;
   let x=D.S.find(y=>y.n===n);
   if(!x){if(D.S.length>=100)continue;x={n,l:clean(s.l||n[0]).slice(0,2)||n[0],owner:u,c:{'Text Channels':['general'],'Voice Channels':['Lounge']}};D.S.push(x)}
   for(const cat of ['Text Channels','Voice Channels'])for(const c0 of ((s.c&&s.c[cat])||[]).slice(0,40)){const c=clean(c0).slice(0,30);if(c&&!x.c[cat].includes(c)&&x.c[cat].length<40)x.c[cat].push(c)}
   if(x.owner===u){if(typeof s.banner==='string'&&s.banner.length<300000)x.banner=s.banner;else delete x.banner}}
  save();clients.forEach(w=>w.u&&send(w,{t:'S',S:D.S}))}
 else if(m.t==='profile'&&m.p&&typeof m.p==='object'){const p=m.p,o={};
  if(typeof p.avatar==='string'&&p.avatar.startsWith('data:image/')&&p.avatar.length<200000)o.avatar=p.avatar;
  if(typeof p.banner==='string'&&p.banner.length<300000&&(p.banner[0]==='#'||p.banner.startsWith('data:image/')))o.banner=p.banner;
  if(typeof p.bio==='string')o.bio=p.bio.slice(0,120);if(typeof p.gn==='string')o.gn=p.gn.slice(0,32);
  if(p.nick&&typeof p.nick==='object'){o.nick={};for(const k of Object.keys(p.nick).slice(0,50))if(typeof p.nick[k]==='string')o.nick[k]=p.nick[k].slice(0,32)}
  D.prof[u]=o;save();clients.forEach(w=>w.u&&send(w,{t:'prof',u,p:o}))}}
wss.on('connection',w=>{clients.add(w);w.f=0;w.ts=[];
 w.on('close',()=>{clients.delete(w);if(w.u)presence()});
 w.on('message',raw=>{let m;try{m=JSON.parse(raw)}catch(e){return}
  if(!m||typeof m!=='object')return;if(!w.u){if(m.t==='auth')auth(w,m);return}
  const n=Date.now();w.ts=w.ts.filter(x=>n-x<10000);if(w.ts.length>=25)return;w.ts.push(n);
  try{handle(w,m)}catch(e){}})});
srv.listen(process.env.PORT||3000,()=>console.log('Yabbled listening'));
