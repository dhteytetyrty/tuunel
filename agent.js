const net = require('net');
const fs = require('fs');
const path = require('path');
const cfgPath = process.env.CONFIG || path.join(__dirname, 'agent.json');
const cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8'));
const MAGIC = Buffer.from('RTUN');
const T = {HELLO:1, HELLO_OK:2, OPEN:3, OPEN_OK:4, DATA:5, CLOSE:6, PING:7, PONG:8};
const streams = new Map();
function frame(type,id,p=Buffer.alloc(0)){const h=Buffer.alloc(13);h.writeUInt8(type,0);h.writeUInt32BE(id>>>0,1);h.writeUInt32BE(p.length,5);MAGIC.copy(h,9);return Buffer.concat([h,p]);}
function connect(){const s=net.createConnection({host:cfg.railwayHost,port:Number(cfg.railwayPort)},()=>{s.setNoDelay(true);s.write(frame(T.HELLO,0,Buffer.from(cfg.token)));});let buf=Buffer.alloc(0);s.on('data',c=>{buf=Buffer.concat([buf,c]);while(buf.length>=13){if(!buf.subarray(9,13).equals(MAGIC))return s.destroy();const n=buf.readUInt32BE(5);if(buf.length<13+n)return;const type=buf.readUInt8(0),id=buf.readUInt32BE(1),p=buf.subarray(13,13+n);buf=buf.subarray(13+n);handle(s,type,id,p);}});s.on('error',e=>console.error('railway:',e.message));s.on('close',()=>{for(const c of streams.values())c.destroy();streams.clear();setTimeout(connect,cfg.reconnectMs||3000);});}
function handle(s,type,id,p){if(type===T.HELLO_OK){console.log('tunnel connected');return;}if(type===T.PING){s.write(frame(T.PONG,0));return;}if(type===T.OPEN){const c=net.createConnection({host:cfg.targetHost||'127.0.0.1',port:Number(cfg.targetPort||2087)},()=>{streams.set(id,c);s.write(frame(T.OPEN_OK,id));});c.on('data',d=>s.write(frame(T.DATA,id,d)));c.on('close',()=>{s.write(frame(T.CLOSE,id));streams.delete(id);});c.on('error',()=>{s.write(frame(T.CLOSE,id));streams.delete(id);});return;}if(type===T.DATA){const c=streams.get(id);if(c&&!c.destroyed)c.write(p);}if(type===T.CLOSE){const c=streams.get(id);if(c)c.destroy();streams.delete(id);}}
connect();
