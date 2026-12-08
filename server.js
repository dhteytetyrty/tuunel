const http = require('http');
const net = require('net');
const crypto = require('crypto');
const HTTP_PORT = Number(process.env.PORT || 8080);
const TCP_PORT = Number(process.env.TCP_PORT || 7000);
const TOKEN = process.env.TUNNEL_TOKEN || '';
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const MAX_CONNECTIONS = Number(process.env.MAX_CONNECTIONS || 100);
if (!TOKEN || !ADMIN_PASSWORD) { console.error('TUNNEL_TOKEN and ADMIN_PASSWORD are required'); process.exit(1); }
const MAGIC = Buffer.from('RTUN');
const T = { HELLO:1, HELLO_OK:2, OPEN:3, OPEN_OK:4, DATA:5, CLOSE:6, PING:7, PONG:8 };
let controller = null, nextId = 1;
const streams = new Map();
const startedAt = Date.now();
function frame(type,id,p=Buffer.alloc(0)){const h=Buffer.alloc(13);h.writeUInt8(type,0);h.writeUInt32BE(id>>>0,1);h.writeUInt32BE(p.length,5);MAGIC.copy(h,9);return Buffer.concat([h,p]);}
function send(s,t,id,p){if(s&&!s.destroyed)s.write(frame(t,id,p));}
function eq(a,b){const x=Buffer.from(a),y=Buffer.from(b);return x.length===y.length&&crypto.timingSafeEqual(x,y);}
function closeStream(id){const c=streams.get(id);if(c){streams.delete(id);if(!c.destroyed)c.destroy();}}
function parseController(s,initial=Buffer.alloc(0)){
  let buf=initial;s.on('data',chunk=>{buf=Buffer.concat([buf,chunk]);while(buf.length>=13){if(!buf.subarray(9,13).equals(MAGIC))return s.destroy();const n=buf.readUInt32BE(5);if(n>8*1024*1024||buf.length<13+n)return;const t=buf.readUInt8(0),id=buf.readUInt32BE(1),p=buf.subarray(13,13+n);buf=buf.subarray(13+n);if(t===T.DATA){const c=streams.get(id);if(c&&!c.destroyed)c.write(p);}else if(t===T.CLOSE)closeStream(id);else if(t===T.PING)send(s,T.PONG,0);}});
}
function acceptController(s,first){if(controller&&!controller.destroyed)controller.destroy();controller=s;s.setNoDelay(true);send(s,T.HELLO_OK,0);parseController(s,first);s.on('close',()=>{if(controller===s)controller=null;for(const id of [...streams.keys()])closeStream(id);});s.on('error',()=>{});}
function acceptClient(c){if(!controller||controller.destroyed||streams.size>=MAX_CONNECTIONS)return c.destroy();const id=nextId++>>>0;streams.set(id,c);c.setNoDelay(true);send(controller,T.OPEN,id);c.on('data',d=>send(controller,T.DATA,id,d));c.on('close',()=>{send(controller,T.CLOSE,id);streams.delete(id);});c.on('error',()=>{send(controller,T.CLOSE,id);streams.delete(id);});}
const tcp = net.createServer(s=>{
  s.setNoDelay(true);let first=Buffer.alloc(0), decided=false;
  const timer=setTimeout(()=>{if(!decided)s.destroy();},10000);
  const decide=chunk=>{first=Buffer.concat([first,chunk]);if(first.length<13)return;clearTimeout(timer);decided=true;s.removeListener('data',decide);
    const isHello=first.subarray(9,13).equals(MAGIC)&&first.readUInt8(0)===T.HELLO&&first.readUInt32BE(5)===first.length-13;
    if(isHello&&eq(first.subarray(13),TOKEN))acceptController(s,Buffer.alloc(0));else acceptClient(s);
    if(!isHello) s.emit('data',first);
  };
  s.on('data',decide);s.on('error',()=>{});
});
tcp.listen(TCP_PORT,'0.0.0.0',()=>console.log(`TCP tunnel listener on ${TCP_PORT}`));
setInterval(()=>{if(controller&&!controller.destroyed)send(controller,T.PING,0);},25000);
const panel=`<!doctype html><html lang="fa" dir="rtl"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Railway Tunnel</title><style>body{font-family:system-ui;background:#0f172a;color:#e2e8f0;max-width:760px;margin:40px auto;padding:20px}main{background:#1e293b;border-radius:16px;padding:24px}input,button{padding:12px;border-radius:8px;border:1px solid #475569;margin:5px 0;width:100%;box-sizing:border-box}button{background:#38bdf8;border:0;font-weight:700;cursor:pointer}pre{white-space:pre-wrap}</style><main><h1>مدیریت تونل Railway</h1><p>وضعیت agent و اتصال‌های فعال</p><input id="pw" type="password" placeholder="ADMIN_PASSWORD"><button onclick="go()">نمایش وضعیت</button><pre id="o">—</pre></main><script>async function go(){let r=await fetch('/api/status',{headers:{authorization:'Bearer '+pw.value}});o.textContent=JSON.stringify(await r.json(),null,2)}</script>`;
function auth(req){return eq((req.headers.authorization||'').replace(/^Bearer /,''),ADMIN_PASSWORD)}
const api=http.createServer((req,res)=>{if(req.url==='/'&&req.method==='GET'){res.writeHead(200,{'content-type':'text/html; charset=utf-8'});return res.end(panel)}if(req.url==='/health'){res.writeHead(200,{'content-type':'application/json'});return res.end(JSON.stringify({ok:true}))}if(req.url==='/api/status'){if(!auth(req)){res.writeHead(401);return res.end('unauthorized')}res.writeHead(200,{'content-type':'application/json'});return res.end(JSON.stringify({connected:!!controller,activeConnections:streams.size,uptimeSeconds:Math.floor((Date.now()-startedAt)/1000),tcpPort:process.env.RAILWAY_TCP_PROXY_PORT||null,tcpDomain:process.env.RAILWAY_TCP_PROXY_DOMAIN||null}))}res.writeHead(404);res.end('not found')});
api.listen(HTTP_PORT,'0.0.0.0',()=>console.log(`HTTP panel on ${HTTP_PORT}`));
process.on('SIGTERM',()=>{if(controller)controller.destroy();tcp.close();api.close()});
