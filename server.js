const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const FILE=path.join(__dirname,'world.json'),RESPAWN=10*60e3,rooms=new Map();
let saved={};try{saved=JSON.parse(fs.readFileSync(FILE,'utf8'))}catch{}
function room(name){
  if(!rooms.has(name)){const w=saved[name]||{};rooms.set(name,{clients:new Map(),pieces:new Map(w.pieces||[]),nodes:new Map(w.nodes||[])})}
  return rooms.get(name);
}
const send=(ws,m)=>ws.readyState===1&&ws.send(JSON.stringify(m));
const cast=(r,m,skip)=>{for(const c of r.clients.values())if(c!==skip)send(c,m)};
function apply(r,e){
  const p=r.pieces.get(e.id);
  if(e.kind==='piece:add'&&e.piece&&e.piece.id&&e.piece.plan){if(r.pieces.size<5000)r.pieces.set(e.piece.id,e.piece.plan)}
  else if(e.kind==='piece:remove')r.pieces.delete(e.id);
  else if(e.kind==='piece:tier'&&p)p.tier=e.tier;
  else if(e.kind==='door:update'&&p){if(e.door&&p.door)p.door.open=!!e.door.open;if(e.lock!==undefined)p.lock=e.lock}
  else if(e.kind==='node:set'){if(e.alive)r.nodes.delete(e.id);else if(r.nodes.size<50000)r.nodes.set(e.id,Date.now())}
}
const server=http.createServer((req,res)=>{
  if(req.url==='/health')return res.end('ok');
  fs.readFile(path.join(__dirname,'public','index.html'),(err,data)=>{
    if(err){res.writeHead(500);return res.end('no index.html')}
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(data);
  });
});
const wss=new WebSocketServer({server,path:'/ws',maxPayload:512*1024});
wss.on('connection',(ws,req)=>{
  const name=(new URL(req.url,'http://x').searchParams.get('room')||'main').replace(/[^\w-]/g,'').slice(0,16)||'main';
  const r=room(name),rate=name==='x2'?2:1;
  ws.id=crypto.randomUUID();ws.alive=true;
  ws.on('error',()=>{});
  ws.on('pong',()=>ws.alive=true);
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch{return}
    if(!m)return;
    if(m.type==='hello'&&!r.clients.has(ws.id)){
      if(r.clients.size>=24)return send(ws,{type:'server:error',message:'Сервер полон'});
      ws.nick=String(m.name||'Игрок').slice(0,18);
      send(ws,{type:'welcome',id:ws.id,room:name,label:'x'+rate,rate,
        players:[...r.clients.values()].map(c=>({id:c.id,name:c.nick})),
        world:{pieces:[...r.pieces].map(([id,plan])=>({id,plan})),removedNodes:[...r.nodes.keys()]}});
      r.clients.set(ws.id,ws);cast(r,{type:'peer:joined',id:ws.id,name:ws.nick},ws);
    }else if(!r.clients.has(ws.id))return;
    else if(m.type==='signal'){const to=r.clients.get(m.to);if(to)send(to,{type:'signal',from:ws.id,name:ws.nick,signal:m.signal})}
    else if(m.type==='world'&&m.event){apply(r,m.event);cast(r,{type:'world:event',event:m.event},ws)}
  });
  ws.on('close',()=>{if(r.clients.delete(ws.id))cast(r,{type:'peer:left',id:ws.id})});
});
setInterval(()=>{for(const ws of wss.clients){if(!ws.alive){ws.terminate();continue}ws.alive=false;ws.ping();send(ws,{type:'ping'})}},25e3);
setInterval(()=>{for(const r of rooms.values())for(const [id,t] of r.nodes)if(Date.now()-t>RESPAWN){r.nodes.delete(id);cast(r,{type:'world:event',event:{kind:'node:set',id,alive:true}})}},30e3);
setInterval(()=>{for(const [n,r] of rooms)saved[n]={pieces:[...r.pieces],nodes:[...r.nodes]};fs.writeFile(FILE,JSON.stringify(saved),()=>{})},60e3);
server.listen(process.env.PORT||3000,()=>console.log('Rustland server up'));
