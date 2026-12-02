'use strict';
const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000, DATA=process.env.AETH_DATA_FILE||path.join(__dirname,'aethelgard-world-data.json');
const load=()=>{try{return JSON.parse(fs.readFileSync(DATA,'utf8'))}catch{return {players:{},guilds:{},alliances:{}}}};
const db=load(),clients=new Map(),rooms=new Map(),buffers=new Map(),presence=new Map(),queues=new Map(),duels=new Map();
const clean=(v,n=80)=>String(v??'').replace(/[<>\u0000-\u001f]/g,'').trim().slice(0,n);
const okId=v=>typeof v==='string'&&/^[\w-]{3,80}$/.test(v),key=(s,id)=>`${s}:${id}`,id=p=>`${p}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2,7)}`;
let saveTimer;function save(){if(saveTimer)return;saveTimer=setTimeout(()=>{saveTimer=null;try{fs.writeFileSync(DATA+'.tmp',JSON.stringify(db));fs.renameSync(DATA+'.tmp',DATA)}catch(e){console.error('save:',e.message)}},300)}
function player(s,idv){if(!okId(idv))return null;const k=key(s,idv),p=db.players[k]||(db.players[k]={id:idv,srv:s,name:'Aventurier',level:1,faction:null,guildId:null,allianceId:null,pvpWins:0,pvpLosses:0,honor:0});if(p.faction==='Bonta')p.faction='Aurelys';if(p.faction==='Brakmar')p.faction='Varkhane';return p}
const send=(ws,o)=>{if(ws&&ws.readyState===ws.OPEN)ws.send(JSON.stringify(o))};
function broadcast(s,o,except){const d=JSON.stringify(o);for(const [w,m] of clients)if(w!==except&&m.srv===s&&w.readyState===w.OPEN)w.send(d)}
function guild(p){return p?.guildId?db.guilds[p.guildId]:null}function alliance(g){return g?.allianceId?db.alliances[g.allianceId]:null}
function state(ws,m){const p=player(m.srv,m.id),g=guild(p),a=alliance(g);send(ws,{type:'AETH_WORLD_STATE',srv:m.srv,player:p,guild:g?{id:g.id,name:g.name,leader:g.leader,roles:g.roles,allianceId:g.allianceId}:null,alliance:a?{id:a.id,name:a.name,guilds:a.guilds}:null,guildInvites:Object.values(db.guilds).filter(x=>x.srv===m.srv&&x.invites.includes(p.id)).map(x=>({id:x.id,name:x.name})),allianceInvites:Object.values(db.alliances).filter(x=>x.srv===m.srv&&x.invites.includes(g?.id)).map(x=>({id:x.id,name:x.name}))})}
function error(ws,m,code,message){send(ws,{type:'AETH_WORLD_ERROR',srv:m.srv,code,message})}
function removeQueue(s,idv){for(const [k,q] of queues){if(k.startsWith(s+':')){const n=q.filter(x=>x.id!==idv);if(n.length)queues.set(k,n);else queues.delete(k)}}}
function members(g){return Object.keys(g.roles||{})}
function handle(ws,m,x){const p=player(m.srv,m.id);if(!p)return;
 if(x.type==='AETH_WORLD_HELLO'||x.type==='AETH_WORLD_GET'){if(x.name)p.name=clean(x.name,24)||p.name;if(Number.isFinite(+x.lv))p.level=Math.max(1,Math.min(200,+x.lv|0));if(Number.isFinite(+x.gold))p.gold=Math.max(0,Math.floor(+x.gold));if(x.z){m.zone=clean(x.z,64);presence.set(key(m.srv,m.id),{zone:m.zone,ws,seen:Date.now()})}save();return state(ws,m)}
 if(x.type==='AETH_FACTION_CHOOSE'){const chosen=({'Bonta':'Aurelys','Brakmar':'Varkhane'})[x.faction]||x.faction;if(!['Aurelys','Varkhane'].includes(chosen))return error(ws,m,'FACTION','Faction invalide.');if(p.faction&&({'Bonta':'Aurelys','Brakmar':'Varkhane'}[p.faction]||p.faction)!==chosen)return error(ws,m,'LOCKED','La faction est verrouillée pour ce personnage.');p.faction=chosen;save();state(ws,m);return}
 if(x.type==='AETH_GUILD_CREATE'){const n=clean(x.name,24);if((p.gold||0)<1000000)return error(ws,m,'GOLD','Il faut 1 000 000 Oryons pour créer une guilde.');if(n.length<3)return error(ws,m,'NAME','Nom trop court.');if(p.guildId)return error(ws,m,'MEMBER','Tu as déjà une guilde.');if(Object.values(db.guilds).some(g=>g.srv===m.srv&&g.name.toLowerCase()===n.toLowerCase()))return error(ws,m,'EXISTS','Nom déjà utilisé.');const gid=id('guild');db.guilds[gid]={id:gid,srv:m.srv,name:n,leader:p.id,roles:{[p.id]:'leader'},invites:[],allianceId:null};p.guildId=gid;p.gold-=1000000;save();return state(ws,m)}
 if(x.type==='AETH_GUILD_INVITE'){const g=guild(p),t=player(m.srv,clean(x.toId));if(!g||!['leader','officer'].includes(g.roles[p.id]))return error(ws,m,'PERMISSION','Chef/officier requis.');if(!t||t.guildId)return error(ws,m,'TARGET','Joueur indisponible.');if(!g.invites.includes(t.id))g.invites.push(t.id);const pr=presence.get(key(m.srv,t.id));send(pr?.ws,{type:'AETH_WORLD_INVITE',kind:'guild',guild:{id:g.id,name:g.name},srv:m.srv});save();return}
 if(x.type==='AETH_GUILD_ACCEPT'){const g=db.guilds[clean(x.guildId,100)];if(!g||g.srv!==m.srv||!g.invites.includes(p.id)||p.guildId)return error(ws,m,'INVITE','Invitation invalide.');if(members(g).length>=50)return error(ws,m,'FULL','Guilde complète.');g.invites=g.invites.filter(v=>v!==p.id);g.roles[p.id]='member';p.guildId=g.id;save();return state(ws,m)}
 if(x.type==='AETH_GUILD_LEAVE'){const g=guild(p);if(!g)return error(ws,m,'NO_GUILD','Aucune guilde.');if(g.leader===p.id&&members(g).length>1)return error(ws,m,'LEADER','Transfère le rôle de chef avant de partir.');delete g.roles[p.id];p.guildId=null;if(!members(g).length)delete db.guilds[g.id];save();return state(ws,m)}
 if(x.type==='AETH_ALLIANCE_CREATE'){const g=guild(p),n=clean(x.name,24);if((p.gold||0)<5000000)return error(ws,m,'GOLD','Il faut 5 000 000 Oryons pour créer une alliance.');if(!g||g.leader!==p.id)return error(ws,m,'PERMISSION','Chef de guilde requis.');if(g.allianceId)return error(ws,m,'IN_ALLIANCE','Guilde déjà alliée.');if(n.length<3)return error(ws,m,'NAME','Nom trop court.');const aid=id('alliance');db.alliances[aid]={id:aid,srv:m.srv,name:n,leader:g.id,guilds:[g.id],invites:[]};g.allianceId=aid;p.gold-=5000000;save();return state(ws,m)}
 if(x.type==='AETH_ALLIANCE_INVITE'){const g=guild(p),a=alliance(g),tg=db.guilds[clean(x.guildId,100)];if(!g||g.leader!==p.id||!a||a.leader!==g.id)return error(ws,m,'PERMISSION','Chef de l’alliance requis.');if(!tg||tg.srv!==m.srv||tg.allianceId)return error(ws,m,'TARGET','Guilde cible invalide.');if(!a.invites.includes(tg.id))a.invites.push(tg.id);for(const mid of members(tg))send(presence.get(key(m.srv,mid))?.ws,{type:'AETH_WORLD_INVITE',kind:'alliance',alliance:{id:a.id,name:a.name},srv:m.srv});save();return}
 if(x.type==='AETH_ALLIANCE_ACCEPT'){const g=guild(p),a=db.alliances[clean(x.allianceId,100)];if(!g||g.leader!==p.id||!a||a.srv!==m.srv||!a.invites.includes(g.id)||g.allianceId)return error(ws,m,'INVITE','Invitation invalide.');a.invites=a.invites.filter(v=>v!==g.id);a.guilds.push(g.id);g.allianceId=a.id;save();return state(ws,m)}
 if(x.type==='AETH_ALLIANCE_LEAVE'){const g=guild(p),a=alliance(g);if(!g||g.leader!==p.id||!a||a.leader===g.id)return error(ws,m,'PERMISSION','Seul le chef d’une guilde non fondatrice peut quitter.');a.guilds=a.guilds.filter(v=>v!==g.id);g.allianceId=null;save();return state(ws,m)}
 if(x.type==='AETH_AGGRO_REQUEST'){
  const targetId=clean(x.toId,80),t=player(m.srv,targetId),pr=presence.get(key(m.srv,targetId));
  if(!p.faction)return error(ws,m,'FACTION','Choisis une faction avant d’agresser.');
  if(!t||!pr||!pr.ws||pr.ws.readyState!==pr.ws.OPEN)return error(ws,m,'OFFLINE','Joueur hors ligne.');
  const pf=({'Bonta':'Aurelys','Brakmar':'Varkhane'}[p.faction]||p.faction),tf=({'Bonta':'Aurelys','Brakmar':'Varkhane'}[t.faction]||t.faction);
  if(!tf||tf===pf)return error(ws,m,'FACTION_TARGET','Seule la faction adverse peut être agressée.');
  if(targetId===p.id)return error(ws,m,'TARGET','Tu ne peux pas t’agresser toi-même.');
  if(!m.zone||m.zone!==pr.zone)return error(ws,m,'ZONE','Le joueur doit être dans la même zone.');
  if([...duels.values()].some(d=>d.status==='active'&&d.players.some(v=>v.id===p.id||v.id===targetId)&&d.srv===m.srv))return error(ws,m,'BUSY','Un des deux joueurs est déjà en duel.');
  const makeFighter=v=>{const level=Math.max(1,Math.min(200,Number(v.level)||1));const maxHp=100+level*8;return{id:v.id,name:clean(v.name||'Aventurier',24),level,hp:maxHp,maxHp,guard:false}};
  const duel={id:id('pvp'),srv:m.srv,zone:m.zone,players:[makeFighter({id:p.id,name:p.name,level:p.level}),makeFighter({id:t.id,name:t.name,level:t.level})],turnId:p.id,round:1,status:'active',createdAt:Date.now()};
  duels.set(duel.id,duel);const packet={type:'AETH_PVP_STATE',srv:m.srv,duel};send(ws,packet);send(pr.ws,packet);return;
 }
 if(x.type==='AETH_PVP_ACTION'){
  const duel=duels.get(clean(x.duelId,100));if(!duel||duel.srv!==m.srv||duel.status!=='active')return error(ws,m,'DUEL','Ce duel n’est plus actif.');
  const me=duel.players.find(v=>v.id===p.id),foe=duel.players.find(v=>v.id!==p.id);if(!me||!foe)return error(ws,m,'DUEL','Tu ne participes pas à ce duel.');
  if(duel.turnId!==p.id)return error(ws,m,'TURN','Ce n’est pas ton tour.');
  const action=String(x.action||'');
  if(action==='surrender'){duel.status='finished';duel.winnerId=foe.id;}
  else if(action==='guard'){me.guard=true;duel.turnId=foe.id;duel.round++;}
  else if(action==='strike'||action==='heavy'){
   let damage=Math.floor((action==='heavy'?17:10)+me.level*(action==='heavy'?.85:.55));
   if(foe.guard){damage=Math.max(1,Math.floor(damage*.45));foe.guard=false;}
   foe.hp=Math.max(0,foe.hp-damage);duel.lastAction={actor:me.id,kind:action,damage};
   if(foe.hp<=0){duel.status='finished';duel.winnerId=me.id;const win=player(m.srv,me.id),lose=player(m.srv,foe.id);win.pvpWins=(win.pvpWins||0)+1;win.honor=(win.honor||0)+10;lose.pvpLosses=(lose.pvpLosses||0)+1;save();}
   else{duel.turnId=foe.id;duel.round++;}
  }else return error(ws,m,'ACTION','Action inconnue.');
  const packet={type:'AETH_PVP_STATE',srv:m.srv,duel};for(const fighter of duel.players){const pr=presence.get(key(m.srv,fighter.id));send(pr?.ws,packet)}
  if(duel.status==='finished')setTimeout(()=>duels.delete(duel.id),60000);return;
 }

 if(x.type==='AETH_KOLI_QUEUE'){const mode=String(x.mode||'1v1');if(!['1v1','2v2','3v3'].includes(mode))return error(ws,m,'MODE','Mode invalide.');if(!p.faction)return error(ws,m,'FACTION','Choisis une faction avant le Kolizéum.');const k=m.srv+':'+mode;removeQueue(m.srv,p.id);const q=queues.get(k)||[];q.push({id:p.id,ws,level:p.level,joined:Date.now()});const need=2*Number(mode[0]);send(ws,{type:'AETH_KOLI_QUEUED',mode,position:q.length,srv:m.srv});while(q.length>=need){const group=q.splice(0,need),avg=group.reduce((a,v)=>a+v.level,0)/need;if(Math.max(...group.map(v=>v.level))-Math.min(...group.map(v=>v.level))>Math.max(20,avg*.35)&&Date.now()-group[0].joined<90000){q.unshift(...group);break}const players=group.map(v=>({id:v.id,level:v.level})),teams=[players.filter((_,i)=>i%2===0),players.filter((_,i)=>i%2===1)],match={type:'AETH_KOLI_MATCH_FOUND',matchId:id('koli'),mode,teams,srv:m.srv};group.forEach(v=>send(v.ws,match))}if(q.length)queues.set(k,q);else queues.delete(k);return}
 if(x.type==='AETH_KOLI_CANCEL'){removeQueue(m.srv,p.id);send(ws,{type:'AETH_KOLI_CANCELLED',srv:m.srv});return}
}
function drop(ws,m){if(m.id&&m.srv){presence.delete(key(m.srv,m.id));removeQueue(m.srv,m.id);broadcast(m.srv,{type:'AETH_PEER_LEAVE',id:m.id,srv:m.srv},ws);for(const d of duels.values()){if(d.srv===m.srv&&d.status==='active'&&d.players.some(v=>v.id===m.id)){const other=d.players.find(v=>v.id!==m.id);d.status='finished';d.winnerId=other?.id||null;const packet={type:'AETH_PVP_STATE',srv:m.srv,duel:d};send(presence.get(key(m.srv,other?.id))?.ws,packet);}}}if(m.roomKey&&rooms.has(m.roomKey)){rooms.get(m.roomKey).delete(ws);if(!rooms.get(m.roomKey).size){rooms.delete(m.roomKey);buffers.delete(m.roomKey)}}}
const server=http.createServer((req,res)=>{if(req.url==='/health'||req.url==='/'){res.writeHead(200,{'Content-Type':'application/json','Access-Control-Allow-Origin':'*','Cache-Control':'no-store'});return res.end(JSON.stringify({ok:true,players:presence.size,guilds:Object.keys(db.guilds).length,alliances:Object.keys(db.alliances).length}))}res.writeHead(200,{'Content-Type':'text/plain; charset=utf-8','Access-Control-Allow-Origin':'*'});res.end('Aethelgard Online Relay + World Systems OK')});
const wss=new WebSocketServer({server,maxPayload:16384});
wss.on('connection',ws=>{const m={srv:null,id:null,zone:null,roomKey:null,count:0};clients.set(ws,m);ws.isAlive=true;ws.on('pong',()=>ws.isAlive=true);
 ws.on('message',raw=>{if(++m.count>600)return;let x;try{x=JSON.parse(raw.toString())}catch{return}if(!x||typeof x!=='object'||Array.isArray(x))return;const srv=clean(x.srv||m.srv||'Aethelgard',32),claimed=clean(x.id||x.fromId||m.id,80);if(!m.srv)m.srv=srv;if(m.srv!==srv)return;if(!m.id&&okId(claimed))m.id=claimed;if(claimed&&claimed!==m.id)return;if(!m.id)return;
  if(x.type==='AETH_PING'){const pr=presence.get(key(m.srv,m.id));if(pr)pr.seen=Date.now();return send(ws,{type:'AETH_PONG',t:Date.now()})}
  if(x.type==='AETH_PEER_LEAVE'){drop(ws,m);return}
  if(['AETH_WORLD_HELLO','AETH_WORLD_GET'].includes(x.type)||/^(AETH_FACTION_|AETH_GUILD_|AETH_ALLIANCE_|AETH_AGGRO_|AETH_PVP_|AETH_KOLI_)/.test(x.type||''))return handle(ws,m,x);
  if(x.type==='AETH_PEER_ENC'){if(typeof x.z==='string'&&x.z){m.zone=clean(x.z,64);const rk=m.srv+':'+m.zone;if(m.roomKey!==rk){if(m.roomKey&&rooms.has(m.roomKey))rooms.get(m.roomKey).delete(ws);m.roomKey=rk;if(!rooms.has(rk))rooms.set(rk,new Set());rooms.get(rk).add(ws)}presence.set(key(m.srv,m.id),{zone:m.zone,ws,seen:Date.now()})}if(m.roomKey){if(!buffers.has(m.roomKey))buffers.set(m.roomKey,[]);buffers.get(m.roomKey).push(x)}broadcast(m.srv,x,ws);return}
  // Existing party, trade, combat and chat packets continue to relay unchanged.
  broadcast(m.srv,x,ws);
 });ws.on('close',()=>{drop(ws,m);clients.delete(ws)});ws.on('error',()=>{drop(ws,m);clients.delete(ws)});
});
const batch=setInterval(()=>{for(const [k,b] of buffers){if(!b.length)continue;const peers=rooms.get(k);if(peers&&peers.size>1){const data=JSON.stringify({type:'AETH_BATCH',items:b});for(const c of peers)if(c.readyState===c.OPEN)c.send(data)}buffers.set(k,[])}},100);
const heartbeat=setInterval(()=>{for(const [ws,m] of clients){m.count=0;if(!ws.isAlive){drop(ws,m);clients.delete(ws);ws.terminate();continue}ws.isAlive=false;ws.ping()}const now=Date.now();for(const [k,v] of presence)if(now-v.seen>30000)presence.delete(k)},10000);
wss.on('close',()=>{clearInterval(batch);clearInterval(heartbeat)});
wss.on('error',e=>console.error('wss:',e.message));
process.on('uncaughtException',e=>console.error('uncaught:',e));
process.on('unhandledRejection',e=>console.error('unhandled:',e));
// Sauvegarde immédiate à l'arrêt (redéploiement / mise en veille de l'hébergeur)
function flush(){try{fs.writeFileSync(DATA+'.tmp',JSON.stringify(db));fs.renameSync(DATA+'.tmp',DATA)}catch(e){console.error('flush:',e.message)}}
process.on('SIGTERM',()=>{flush();process.exit(0)});process.on('SIGINT',()=>{flush();process.exit(0)});
// Auto-ping de l'URL publique (Render fournit RENDER_EXTERNAL_URL) pour limiter la mise en veille
const SELF_URL=process.env.RENDER_EXTERNAL_URL||process.env.SELF_URL;
if(SELF_URL&&typeof fetch==='function')setInterval(()=>{fetch(SELF_URL.replace(/\/+$/,'')+'/health').catch(()=>{})},10*60*1000);
server.listen(PORT,'0.0.0.0',()=>console.log('Aethelgard relay + world systems listening on '+PORT));
