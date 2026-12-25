/* XSURF 360 multiplayer server — Node.js 18+, no packages needed.
   One process runs the real-time WebSocket endpoint (/ws) and /health; if public/index.html is there it serves the game too.
   Rooms (public / private, 5-letter codes), up to 12 players each, four modes: free ride, race, trick battle,
   surf competition. Players send their state ~12 times a second; the server relays the latest state of everyone in
   the room 15 times a second, runs the race / battle / heat clocks, validates checkpoints and scores, keeps a
   rating and win counts per player (data/players.json) and logs reports (data/reports.log).
   Communication is preset only: message ids and emote ids — there is no free text anywhere.
   v2: each state can carry the rider's body pose (base64 bone data), profiles carry the full look and the exact gear
   selection, and only states that changed since the last relay are sent on.
   Run:  node server.js        (PORT env var, default 8080)                                                    */
'use strict';
const http=require('http'),crypto=require('crypto'),fs=require('fs'),path=require('path');
const PORT=+process.env.PORT||8080,ROOT=__dirname,PUB=path.join(ROOT,'public'),DATA=path.join(ROOT,'data');
try{fs.mkdirSync(DATA,{recursive:true})}catch(e){}
const MAXP=12,TICK=1000/15,KEEP=60000,VER=6;
/* a room whose last player lost the connection (a phone in a pocket) waits this long for them and for their invite links;
   MAXE = most empty rooms kept at once */
const KEEPD=600000,MAXE=200;
const MODES=['free','race','trick','surf'];
const QUICK=16,EMOTES=10;        /* number of preset messages / emotes the client knows */
/* ---------------- players' profiles: rating and wins (persisted) ---------------- */
/* no prototype: a player id such as "__proto__" or "constructor" is a key like any other */
const DB=Object.create(null);try{Object.assign(DB,JSON.parse(fs.readFileSync(path.join(DATA,'players.json'),'utf8')))}catch(e){}
let dirty=false;setInterval(()=>{if(!dirty)return;dirty=false;fs.writeFile(path.join(DATA,'players.json'),JSON.stringify(DB),()=>{})},10000);
function prof(pid,name){let p=DB[pid];if(!p)p=DB[pid]={name,rating:1000,races:0,raceWins:0,battles:0,battleWins:0,heats:0,heatWins:0,best:0};p.name=name;return p}
function top(n){return Object.entries(DB).map(([id,p])=>({name:p.name,rating:Math.round(p.rating),wins:p.raceWins+p.battleWins+p.heatWins})).sort((a,b)=>b.rating-a.rating).slice(0,n)}
/* results of a race / battle / heat: wins and an Elo-style rating update between every pair */
function rate(order,kind){const ps=order.map(c=>prof(c.pid,c.name));ps.forEach((p,i)=>{p[kind+'s']=(p[kind+'s']||0)+1;if(i==0&&order.length>1)p[kind+'Wins']=(p[kind+'Wins']||0)+1});
 const d=new Array(ps.length).fill(0);for(let i=0;i<ps.length;i++)for(let j=i+1;j<ps.length;j++){const e=1/(1+Math.pow(10,(ps[j].rating-ps[i].rating)/400)),k=24/Math.max(1,ps.length-1);d[i]+=k*(1-e);d[j]-=k*(1-e)}
 ps.forEach((p,i)=>p.rating+=d[i]);dirty=true;return ps.map((p,i)=>Math.round(d[i]))}
/* ---------------- names: printable, short, and a small blocklist ----------------
   never < > & " ` or \. An apostrophe is fine (O'Brien, Dana's room): every client, old ones too, escapes names before they go
   into HTML. The blocklist is checked without apostrophes, so they cannot hide a word */
const BAD=['fuck','shit','bitch','cunt','nigg','fag','whore','slut','dick','pussy','זונה','שרמוטה','מניאק','קוקסינל','בן זונה'];
function cleanName(s){s=String(s||'').replace(/[\u0000-\u001f\u007f<>&"\x60\\]/g,'').replace(/\s+/g,' ').trim().slice(0,16);const l=s.toLowerCase().replace(/['’]/g,'');if(!l.trim()||BAD.some(b=>l.includes(b)))s='Surfer'+(100+Math.floor(Math.random()*900));return s}
/* ---------------- WebSocket (RFC 6455) without packages ---------------- */
function accept(key){return crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')}
function frame(str){const b=Buffer.from(str),n=b.length;let h;if(n<126){h=Buffer.from([0x81,n])}else if(n<65536){h=Buffer.alloc(4);h[0]=0x81;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=0x81;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}return Buffer.concat([h,b])}
class Conn{constructor(sock){this.s=sock;this.buf=Buffer.alloc(0);this.frag=null;this.open=true;this.onmsg=null;this.onclose=null;this.last=Date.now();
  sock.on('data',d=>this.data(d));sock.on('close',()=>this.end());sock.on('error',()=>this.end());sock.setNoDelay(true)}
 data(d){this.buf=Buffer.concat([this.buf,d]);if(this.buf.length>1<<20){this.close();return}
  while(this.open&&this.buf.length>=2){const b0=this.buf[0],b1=this.buf[1],op=b0&15,fin=b0&128,mask=b1&128;let len=b1&127,o=2;
   if(len==126){if(this.buf.length<4)return;len=this.buf.readUInt16BE(2);o=4}else if(len==127){if(this.buf.length<10)return;len=Number(this.buf.readBigUInt64BE(2));o=10}
   if(len>65536){this.close();return}if(!mask){this.close();return}if(this.buf.length<o+4+len)return;const k=this.buf.slice(o,o+4),p=Buffer.from(this.buf.slice(o+4,o+4+len));this.buf=this.buf.slice(o+4+len);
   for(let i=0;i<p.length;i++)p[i]^=k[i&3];this.last=Date.now();
   if(op==8){this.close();return}if(op==9){this.raw(Buffer.concat([Buffer.from([0x8a,p.length]),p]));continue}if(op==10)continue;
   if(op==1||op==2){if(fin){this.msg(p.toString())}else this.frag=[p]}else if(op==0&&this.frag){this.frag.push(p);if(this.frag.length>64){this.close();return}if(fin){const m=Buffer.concat(this.frag).toString();this.frag=null;this.msg(m)}}}}
 /* one bad message must never take the server down for everybody */
 msg(t){if(!this.open||!this.onmsg)return;try{this.onmsg(t)}catch(e){console.error('message error',e)}}
 raw(b){if(this.open)try{this.s.write(b)}catch(e){}}
 send(o){if(this.open)this.raw(frame(typeof o=='string'?o:JSON.stringify(o)))}
 close(){if(this.open){try{this.s.write(Buffer.from([0x88,0]))}catch(e){}try{this.s.end()}catch(e){}}this.end()}
 end(){if(!this.open)return;this.open=false;try{this.s.destroy()}catch(e){}this.onclose&&this.onclose()}}
/* ---------------- rooms ---------------- */
const rooms=new Map(),clients=new Map();let seq=1;
const AL='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function code(){let c;do{c='';for(let i=0;i<5;i++)c+=AL[Math.floor(Math.random()*AL.length)]}while(rooms.has(c));return c}
function roomInfo(r){return{code:r.code,name:r.name,mode:r.mode,n:[...r.players.values()].filter(p=>p.conn).length,max:MAXP,pub:r.pub,host:r.host&&r.players.get(r.host)?r.players.get(r.host).name:'',game:r.game?r.game.ph:'idle',area:r.area}}
/* rooms with someone connected: empty ones that are only kept do not count */
function active(){return[...rooms.values()].filter(r=>roomInfo(r).n>0)}
function publicList(){return active().filter(r=>r.pub).map(roomInfo).sort((a,b)=>b.n-a.n).slice(0,40)}
function pubPlayer(c){return{id:c.id,name:c.name,look:c.look,eq:c.eq||{},sport:c.sport,gear:c.gear,gt:c.gt||'',stats:c.stats,rating:Math.round(prof(c.pid,c.name).rating),away:!c.conn}}
function bcast(r,o,except){const s=JSON.stringify(o);for(const c of r.players.values())if(c.conn&&c!==except&&!(o.from&&c.blocked.has(o.from)))c.conn.send(s)}
function newRoom(o,c){const r={code:code(),name:cleanName(o.name||c.name+"'s room"),mode:MODES.includes(o.mode)?o.mode:'free',pub:!!o.pub,players:new Map(),host:null,game:null,area:String(o.area||'').slice(0,12),empty:0,lost:false,cond:null,clk:null};rooms.set(r.code,r);return r}
/* lobby conditions: one shared world per room. The host owns wind, waves and weather; the server keeps them and a shared
   wave clock (a = wave time at server time b, running at speed s), so every player's waves break at the same place and time */
const CK={wind:[0,40],wave:[0,10],wspd:[.5,2],sx:[0,3],tod:[0,24],sky:[0,3],wdir:[-3.2,3.2]};
function sanCond(o){const n={};if(o&&typeof o=='object')for(const k in CK){const v=+o[k];if(o[k]!=null&&Number.isFinite(v))n[k]=Math.round(Math.min(CK[k][1],Math.max(CK[k][0],v))*100)/100}return n}
function clkNow(r){return r.clk?r.clk.a+(Date.now()-r.clk.b)/1000*r.clk.s:0}
function handOver(r){/* the host left or lost the connection: the longest-connected player still online takes over */const nx=[...r.players.values()].find(p=>p.conn&&p.id!=r.host);if(nx){r.host=nx.id;bcast(r,{t:'host',host:r.host})}}
function join(r,c){if(r.players.get(c.id)===c){/* back after a dropped connection: same place, the others just see them return */c.conn.send({t:'joined',room:roomInfo(r),you:c.id,host:r.host,players:[...r.players.values()].map(pubPlayer),game:r.game,top:top(10),back:1,cond:r.cond,clk:r.clk});bcast(r,{t:'pu',p:pubPlayer(c)},c);return}
 if([...r.players.values()].filter(p=>p.conn).length>=MAXP&&!r.players.has(c.id))return c.conn.send({t:'err',e:'full'});
 leave(c);c.room=r;r.players.set(c.id,c);if(!r.host||!r.players.has(r.host)||!r.players.get(r.host).conn){const had=r.host!=null;r.host=c.id;if(had)bcast(r,{t:'host',host:r.host},c)}r.empty=0;r.lost=false;
 c.conn.send({t:'joined',room:roomInfo(r),you:c.id,host:r.host,players:[...r.players.values()].map(pubPlayer),game:r.game,top:top(10),cond:r.cond,clk:r.clk});
 bcast(r,{t:'pj',p:pubPlayer(c)},c);
 /* gear built in the workshop: the recipes of those already here, and mine for them */
 for(const p of r.players.values())if(p!==c&&p.bld)c.conn.send({t:'bld',id:p.id,b:p.bld});if(c.bld)bcast(r,{t:'bld',id:c.id,b:c.bld},c)}
function leave(c){const r=c.room;if(!r)return;r.players.delete(c.id);c.room=null;
 if(r.game&&r.game.st)delete r.game.st[c.id];
 if(r.host==c.id){const nx=[...r.players.values()].find(p=>p.conn);r.host=nx?nx.id:null}
 bcast(r,{t:'pl',id:c.id,host:r.host});if(r.players.size==0){r.game=null;/* nobody left to compete; a player with a short break still has a place, so the game goes on for them */r.empty=c.conn?Date.now():c.gone;r.lost=!c.conn}}
/* empty rooms: closed a minute after everyone left, ten minutes after the last one was disconnected; too many at once: those
   left on purpose go first, then the ones empty the longest. A room with a player in it is never touched */
function sweep(now){const E=[];for(const r of rooms.values())if(r.players.size==0&&r.empty){if(now-r.empty>(r.lost?KEEPD:KEEP))rooms.delete(r.code);else E.push(r)}
 if(E.length>MAXE)for(const r of E.sort((a,b)=>a.lost-b.lost||a.empty-b.empty).slice(0,E.length-MAXE))rooms.delete(r.code)}
/* ---------------- games: race, trick battle, surf competition ---------------- */
const DUR={race:600,trick:180,surf:240};
function startGame(r,o){const active=[...r.players.values()].filter(p=>p.conn);if(!active.length)return;
 const g={kind:r.mode,ph:'count',t0:Date.now()+5000,seed:Math.floor(Math.random()*1e9),dur:DUR[r.mode]||180,st:{}};
 if(r.mode=='race'){/* the host's course: checkpoints sent by the host's game (validated: up to 12 points, finite) */const cp=Array.isArray(o.cp)?o.cp.slice(0,12).filter(q=>Array.isArray(q)&&q.length==3&&q.every(Number.isFinite)):[];if(cp.length<2)return r.host&&r.players.get(r.host).conn.send({t:'err',e:'course'});g.cp=cp;g.start=o.start}
 for(const p of active)g.st[p.id]={name:p.name,sport:p.sport,cp:0,fin:0,pts:0,waves:[],last:0};r.game=g;bcast(r,{t:'game',g})}
function gameTick(r){const g=r.game;if(!g)return;const now=Date.now();
 if(g.ph=='count'&&now>=g.t0){g.ph='run';bcast(r,{t:'game',g})}
 else if(g.ph=='run'){const allFin=g.kind=='race'&&Object.entries(g.st).every(([id,s])=>s.fin||!(r.players.get(+id)&&r.players.get(+id).conn));
  /* once someone has finished, the others get 45 seconds to come in */
  if(g.kind=='race'&&!g.cut&&Object.values(g.st).some(s=>s.fin)){g.cut=now+45000;bcast(r,{t:'game',g})}
  if(now>g.t0+g.dur*1000||allFin||(g.cut&&now>g.cut))finish(r)}
 else if(g.ph=='done'&&now>g.tEnd+20000){r.game=null;bcast(r,{t:'game',g:null})}}
function finish(r){const g=r.game;g.ph='done';g.tEnd=Date.now();const ids=Object.keys(g.st);
 const val=id=>{const s=g.st[id];if(g.kind=='race')return s.fin?-s.fin:(s.cp>0?-1e12+s.cp:-1e13);if(g.kind=='surf'){const w=s.waves.slice().sort((a,b)=>b-a);return(w[0]||0)+(w[1]||0)}return s.pts};
 ids.sort((a,b)=>val(b)-val(a));g.res=ids.map(id=>({id:+id,name:g.st[id].name,v:g.kind=='race'?(g.st[id].fin?(g.st[id].fin-g.t0)/1000:null):Math.round(val(id)*10)/10,cp:g.st[id].cp}));
 const order=ids.map(id=>r.players.get(+id)).filter(Boolean);if(order.length>1){const dr=rate(order,g.kind=='race'?'race':g.kind=='trick'?'battle':'heat');g.res.forEach((q,i)=>q.dr=dr[i]||0)}
 bcast(r,{t:'game',g,top:top(10)})}
/* ---------------- messages ---------------- */
function onMsg(c,txt){let m;try{m=JSON.parse(txt)}catch(e){return}if(!m||typeof m!='object'||!c.conn)return;/* the connection may already be closed: more messages of the same packet are still on their way */
 /* rate limit: 40 messages per second, more and the connection is dropped */
 const t=Date.now();if(t-c.rw>1000){c.rw=t;c.rn=0}if(++c.rn>40){c.conn.close();return}
 const r=c.room;
 switch(m.t){
  case 'st':if(r&&Array.isArray(m.s)&&m.s.length<160&&m.s.every(v=>typeof v=='number'&&isFinite(v))){c.st=m.s;c.stT=t;c.stN=(c.stN||0)+1;c.sport=typeof m.sp=='string'?m.sp.slice(0,8):c.sport;c.b=typeof m.b=='string'&&m.b.length<=1200&&/^[A-Za-z0-9+/=]*$/.test(m.b)?m.b:null}break;
  case 'ping':c.conn.send({t:'pong',c:m.c,s:t});break;
  case 'list':c.conn.send({t:'rooms',rooms:publicList(),top:top(10),online:clients.size});break;
  case 'create':{const nr=newRoom(m,c);join(nr,c);break}
  /* a direct message to one player in the same room (XSURF DUO: invites, the boat's state, the crew's hands) – small and rate-limited */
  case 'dm':{if(!r)break;const to=r.players.get(+m.to);if(!to||!to.conn||to.id==c.id)break;const now=Date.now();c.dmT=c.dmT&&now-c.dmW<1000?c.dmT+1:(c.dmW=now,1);if(c.dmT>40)break;
   let d;try{d=JSON.stringify(m.d||{})}catch(e){break}if(d.length>700)break;to.conn.send({t:'dm',from:c.id,k:String(m.k||'').slice(0,8),d:m.d});break}
  case 'cond':if(r&&r.host==c.id){const n=sanCond(m.c),wt=+m.wt;
   if(!r.clk)r.clk={a:Number.isFinite(wt)?Math.max(0,Math.min(1e6,wt)):0,b:Date.now(),s:n.wspd||1};else if(n.wspd&&n.wspd!=r.clk.s)r.clk={a:clkNow(r),b:Date.now(),s:n.wspd};
   r.cond=Object.assign(r.cond||{},n);bcast(r,{t:'cond',c:r.cond,clk:r.clk})}break;
  case 'join':{const q=rooms.get(String(m.code||'').toUpperCase().trim());if(q)join(q,c);
   /* right after a restart the players of a room come back one by one with its code: the first one opens it again */
   else if(m.re&&process.uptime()<900&&/^[A-HJ-NP-Z2-9]{5}$/.test(String(m.code||''))){const r=newRoom({name:m.re.name,mode:m.re.mode,pub:!!m.re.pub},c);rooms.delete(r.code);r.code=m.code;rooms.set(r.code,r);join(r,c)}
   else c.conn.send({t:'err',e:'noroom'});break}
  case 'quick':{let q=publicList().find(x=>x.mode=='free'&&x.n<MAXP);join(q?rooms.get(q.code):newRoom({mode:'free',pub:true,name:'Free ride'},c),c);break}
  case 'leave':leave(c);c.conn.send({t:'left'});break;
  case 'prof':c.name=cleanName(m.name);c.look=sanLook(m.look);if(m.eq)c.eq=sanEq(m.eq);c.gear=String(m.gear||'').slice(0,40);c.gt=String(m.gt||'').replace(/[<>&"'\x60\\]/g,'').slice(0,60);c.stats=sanStats(m.stats);if(r)bcast(r,{t:'pu',p:pubPlayer(c)});break;
  /* workshop gear in use: small recipes (numbers, colours, two small pictures), sent when it changes */
  case 'bld':{if(c.bldT&&t-c.bldT<400)break;c.bldT=t;c.bld=sanBld(m.b);if(r)bcast(r,{t:'bld',id:c.id,b:c.bld||{}},c);break}
  case 'emote':if(r&&Number.isInteger(m.k)&&m.k>=0&&m.k<EMOTES)bcast(r,{t:'emote',from:c.id,k:m.k},null);break;
  case 'msg':if(r&&Number.isInteger(m.k)&&m.k>=0&&m.k<QUICK)bcast(r,{t:'msg',from:c.id,k:m.k},null);break;
  case 'ev':if(r&&typeof m.n=='string')bcast(r,{t:'ev',from:c.id,n:m.n.replace(/[<>&"'\x60\\]/g,'').slice(0,40),s:+m.s||0},c);
   /* scores count in a running trick battle / surf heat */
   if(r&&r.game&&r.game.ph=='run'){const s=r.game.st[c.id];if(s){const v=Math.max(0,Math.min(10,+m.s||0)),pts=Math.max(0,Math.min(1000,+m.p||0));if(r.game.kind=='trick')s.pts+=pts;if(r.game.kind=='surf'&&(m.w||m.k=='wave'))s.waves.push(v);bcast(r,{t:'score',id:c.id,pts:s.pts,waves:s.waves.slice().sort((a,b)=>b-a).slice(0,2)})}}break;
  case 'cp':if(r&&r.game&&r.game.kind=='race'&&r.game.ph=='run'){const s=r.game.st[c.id];if(s&&!s.fin&&m.i===s.cp&&t-s.last>800){s.cp++;s.last=t;if(s.cp>=r.game.cp.length)s.fin=t;bcast(r,{t:'cp',id:c.id,cp:s.cp,fin:s.fin?(s.fin-r.game.t0)/1000:0})}}break;
  case 'start':if(r&&r.host==c.id&&r.mode!='free'&&(!r.game||r.game.ph=='done'))startGame(r,m);break;
  case 'stop':if(r&&r.host==c.id&&r.game){r.game=null;bcast(r,{t:'game',g:null})}break;
  case 'mode':if(r&&r.host==c.id&&MODES.includes(m.mode)&&!r.game){r.mode=m.mode;bcast(r,{t:'room',room:roomInfo(r)})}break;
  case 'block':if(Number.isInteger(m.id)){if(m.on)c.blocked.add(m.id);else c.blocked.delete(m.id)}break;
  case 'report':if(Number.isInteger(m.id)){const o=r&&r.players.get(m.id);const line=JSON.stringify({t:new Date().toISOString(),room:r&&r.code,by:{id:c.id,name:c.name},who:{id:m.id,name:o&&o.name},why:String(m.why||'').slice(0,20)})+'\n';
   fs.appendFile(path.join(DATA,'reports.log'),line,()=>{});console.log('REPORT',line.trim());c.conn.send({t:'reported'})}break;
 }}
function sanLook(l){const o={};let n=0;if(l&&typeof l=='object')for(const k in l){if(++n>40)break;if(!/^[a-zA-Z0-9]{1,12}$/.test(k))continue;const v=l[k];
  if(typeof v=='boolean')o[k]=v;else if(typeof v=='number'&&isFinite(v))o[k]=Math.max(-1e6,Math.min(1e6,v));else if(typeof v=='string'&&/^#?[0-9a-zA-Z_-]{1,16}$/.test(v))o[k]=v}return o}
/* the gear in use: sport, its selection and the classic gear indexes – small integers only */
function sanEq(e){const o={};if(!e||typeof e!='object')return o;if(typeof e.sp=='string'&&/^[a-z]{1,8}$/.test(e.sp))o.sp=e.sp;
 for(const f of['sel','c']){const v=e[f];if(!v||typeof v!='object')continue;const r={};let n=0;for(const k in v){if(++n>24)break;if(/^[a-zA-Z0-9]{1,12}$/.test(k)&&Number.isFinite(v[k]))r[k]=Math.max(-1e4,Math.min(1e4,Math.round(v[k])))}o[f]=r}return o}
function sanBld(b){if(!b||typeof b!='object')return null;const o={};let n=0;for(const k in b){if(n>=6)break;const v=b[k];if(!/^(c|sel)\.[a-z]{1,8}$/.test(k)||!v||typeof v!='object'||!/^[a-z0-9]{1,24}$/i.test(String(v.id))||!/^[a-z]{1,8}$/.test(String(v.k)))continue;
  let d;try{d=JSON.stringify(v.d)}catch(e){continue}if(!d||d.length>4096||/[<>]/.test(d))continue;const q={id:String(v.id),k:String(v.k),d:v.d};if(v.p&&typeof v.p=='object'){const p={};for(const s of['deck','bot'])if(typeof v.p[s]=='string'&&v.p[s].length<16000&&/^data:image\/jpeg;base64,[A-Za-z0-9+/=]+$/.test(v.p[s]))p[s]=v.p[s];q.p=p}o[k]=q;n++}return n?o:null}
function sanStats(s){const o={};if(s&&typeof s=='object')for(const k of['rides','tricks','best','wins','km'])if(Number.isFinite(+s[k]))o[k]=Math.max(0,Math.min(1e9,+s[k]));return o}
/* ---------------- the relay: 15 times a second, everyone's latest state to everyone in the room ---------------- */
setInterval(()=>{const now=Date.now();
 for(const r of rooms.values()){gameTick(r);const S=[];for(const c of r.players.values())if(c.st&&now-c.stT<3000&&c.stR!==c.stN){c.stR=c.stN;S.push(c.b?[c.id,c.st,c.sport,c.b]:[c.id,c.st,c.sport])}
  if(S.length){const msg=JSON.stringify({t:'S',ts:now,s:S});for(const c of r.players.values())if(c.conn)c.conn.send(msg)}}
 /* players who dropped: their place is kept for a minute for a reconnect */
 for(const c of clients.values())if(!c.conn&&now-c.gone>KEEP){clients.delete(c.token);leave(c)}sweep(now)},TICK);
/* idle connections: ping every 20 s, drop after 45 s of silence */
setInterval(()=>{const now=Date.now();for(const c of clients.values())if(c.conn){if(now-c.conn.last>45000)c.conn.close();else c.conn.raw(Buffer.from([0x89,0]))}},20000);
/* ---------------- HTTP: the game and the socket ---------------- */
const TYPES={'.html':'text/html; charset=utf-8','.js':'text/javascript','.json':'application/json','.png':'image/png','.jpg':'image/jpeg','.css':'text/css','.ico':'image/x-icon'};
/* the game: public/index.html, or any XSURF*.html put in public/ or next to server.js */
function gameFile(){for(const d of[PUB,ROOT]){try{const l=fs.readdirSync(d).filter(f=>/\.html?$/i.test(f));const f=l.includes('index.html')?'index.html':l.find(f=>/xsurf/i.test(f));if(f)return path.join(d,f)}catch(e){}}return''}
const srv=http.createServer((q,s)=>{let u;try{u=decodeURIComponent((q.url||'/').split('?')[0])}catch(e){/* a broken address (robots send them all the time) */s.writeHead(400,{'content-type':'text/plain'});s.end('bad address');return}
 if(u=='/health'){s.writeHead(200,{'content-type':'application/json','access-control-allow-origin':'*','cache-control':'no-store'});s.end(JSON.stringify({ok:true,ver:VER,rooms:active().length,online:[...clients.values()].filter(c=>c.conn).length}));return}
 if(u=='/'){const g=gameFile();if(g){s.writeHead(200,{'content-type':TYPES['.html'],'cache-control':'no-cache'});fs.createReadStream(g).pipe(s);return}u='/index.html'}const f=path.normalize(path.join(PUB,u));if(!f.startsWith(PUB)){s.writeHead(403);s.end();return}
 fs.readFile(f,(e,b)=>{if(e){if(u=='/index.html'){const g=process.env.GAME_URL;if(g&&/^https?:\/\//.test(g)){s.writeHead(302,{location:g});s.end();return}
   s.writeHead(200,{'content-type':'text/html; charset=utf-8'});s.end('<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width"><title>XSURF multiplayer</title><body style="font:16px system-ui;background:#06202c;color:#dff;padding:24px"><h2>🌊 XSURF multiplayer server is running</h2><p>Players online: '+[...clients.values()].filter(c=>c.conn).length+' · Rooms: '+active().length+'</p><p>Open the game and press 🌐 MULTIPLAYER.</p>');return}
  s.writeHead(404);s.end('not found');return}s.writeHead(200,{'content-type':TYPES[path.extname(f)]||'application/octet-stream','cache-control':'no-cache'});s.end(b)})});
srv.on('upgrade',(q,sock)=>{if(!(q.url||'').startsWith('/ws')||(q.headers.upgrade||'').toLowerCase()!='websocket'){sock.destroy();return}
 const key=q.headers['sec-websocket-key'];if(!key){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept(key)+'\r\n\r\n');
 const conn=new Conn(sock);let c=null;
 conn.onmsg=txt=>{if(c){onMsg(c,txt);return}
  /* first message: hello {name, pid, token, look} — a known token resumes the same player in the same room */
  let m;try{m=JSON.parse(txt)}catch(e){return conn.close()}if(!m||m.t!='hello')return conn.close();
  const old=m.token&&clients.get(m.token);
  /* the same player is back while the old line still hangs (a phone that changed networks): the silent old line is closed, no double rider */
  if(old&&old.conn&&Date.now()-old.conn.last>3000){const o=old.conn;o.onclose=null;old.conn=null;old.gone=Date.now();o.close()}
  if(old&&!old.conn){c=old;c.conn=conn;c.gone=0}else{const token=crypto.randomBytes(12).toString('hex');c={id:seq++,token,pid:String(m.pid||token).slice(0,40),name:cleanName(m.name),look:sanLook(m.look),gear:'',sport:'',stats:sanStats(m.stats),st:null,stT:0,room:null,conn,blocked:new Set(),rw:0,rn:0,gone:0};clients.set(token,c)}
  conn.send({t:'welcome',id:c.id,token:c.token,ver:VER,resumed:!!old,room:c.room?c.room.code:null});
  if(c.room)join(c.room,c);else if(m.room){const q=rooms.get(String(m.room).toUpperCase().trim());if(q)join(q,c);else conn.send({t:'err',e:'noroom'})}};
 conn.onclose=()=>{if(!c)return;c.conn=null;c.gone=Date.now();if(c.room){bcast(c.room,{t:'pa',id:c.id});if(c.room.host==c.id)handOver(c.room)}}});
srv.on('clientError',(e,k)=>{try{k.destroy()}catch(x){}});
process.on('uncaughtException',e=>console.error('kept running after',e));
srv.listen(PORT,()=>console.log('XSURF multiplayer server on http://localhost:'+PORT+'  (game at /, socket at /ws)'));
