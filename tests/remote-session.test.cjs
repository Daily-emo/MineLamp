/* Node >= 20. Test the exact shipped inline MQTT client with a local fake transport. */
const {test}=require('node:test')
const assert=require('node:assert/strict')
const fs=require('node:fs'),crypto=require('node:crypto'),path=require('node:path')
const source=fs.readFileSync(path.join(__dirname,'../index.html'),'utf8').replace(/\r\n/g,'\n')
const script=source.match(/<script>([\s\S]*?)<\/script>/)[1]
const code=script.slice(script.indexOf('(()=>{')+6,script.indexOf('const el=id=>document.getElementById(id)'))
const {RemoteSession,Decoder,packet,publishFrame}=new Function(code+';return {RemoteSession,Decoder,packet,publishFrame}')()
const sid='0000000000000001',v='000000000000000A',instance='F0F0F0F0F0F0F0F0',now=1800000000000,topic='farewell/v1/fixture'
const base={sid,v,on:1,b:62,t:31,n:2,ready:1}
function rig(){
 let ui,hooks={},events=[],timerId=0,mono=0;const timers=new Map
 const s=new RemoteSession({socket:()=>({onOpen:f=>hooks.open=f,onError:f=>hooks.error=f,onClose:f=>hooks.close=f,onMessage:f=>hooks.in=f,close(){},send({data}){new Decoder().feed(new Uint8Array(data),(h,b)=>{if(h!==48)return;const n=2+b[0]*256+b[1];events.push({topic:new TextDecoder().decode(b.subarray(2,n)),m:JSON.parse(new TextDecoder().decode(b.subarray(n)))})})}}),change:o=>ui=o,clock:()=>now+mono,paceClock:()=>mono,delay:(f,ms)=>{const k=++timerId;timers.set(k,{f,at:mono+ms});return k},cancel:k=>timers.delete(k)})
 const advance=ms=>{const end=mono+ms;for(let i=0;i<1000;i++){const t=[...timers.entries()].filter(([,o])=>o.at<=end).sort((a,b)=>a[1].at-b[1].at||a[0]-b[0])[0];if(!t)break;mono=t[1].at;timers.delete(t[0]);t[1].f()}mono=end}
 s.start({url:'wss://fixture.invalid/mqtt',id:'fixture',user:'fixture',pass:'fixture'})
 const raw=b=>hooks.in({data:b.buffer})
 const handshake=()=>{hooks.open();raw(packet(32,[0,0]));raw(packet(144,[0,1,0,0]))}
 handshake()
 const update=(m={})=>raw(publishFrame(topic+'/state',{...base,q:'',...m}))
 const gets=()=>events.filter(x=>x.topic.endsWith('/get'))
 const challenge=(m={})=>update({q:gets().at(-1).m.q,utcMs:now+mono,instance,...m})
 const cmd=()=>events.filter(x=>x.topic.endsWith('/cmd')).map(x=>x.m)
 const write=()=>s.write({op:'set',on:0,b:ui.state?.b,t:ui.state?.t},()=>{})
 const ack=(m={})=>{const c=cmd().at(-1);raw(publishFrame(topic+'/ack',{...base,seq:c.seq,rq:c.rq,rc:'ok',v:'000000000000000B',on:0,...m}))}
 return {s,update,challenge,cmd,write,ui:()=>ui,handshake,advance,gets,ack}
}
test('CSP SHA-256 exactly matches the production inline script',()=>assert(source.includes("script-src 'sha256-"+crypto.createHash('sha256').update(script).digest('base64')+"'")))
for(const [name,m] of [['contradictory brightness at equal version',{b:5}],['contradictory tint despite advancing watermark',{n:3,t:96}],['unverified conflicting boot instance',{v:'000000000000000B',b:5,instance:'FEFEFEFEFEFEFEFE'}]]){
 test(name,()=>{const f=rig();f.challenge();assert(f.ui().writable);f.update(m);assert(!f.write());assert.equal(f.cmd().length,0);assert.equal(f.ui().phase,'awaiting');f.s.stop()})
}
test('zero SID cannot establish a write lease',()=>{const f=rig();f.challenge({sid:'0000000000000000'});assert(!f.ui().writable);assert(!f.write());f.s.stop()})
test('version zero is valid',()=>{const f=rig();f.challenge({v:'0000000000000000'});assert(f.ui().writable);f.s.stop()})
test('matched ready=0 yields fresh read-only state, not unavailable',()=>{const f=rig();f.challenge({ready:0});assert.equal(f.ui().phase,'readonly');assert.equal(f.ui().state.b,62);assert.equal(f.ui().state.t,31);assert(!f.ui().writable);assert(!f.write());f.s.stop()})
test('ready=0 revokes writes, then a matched GET restores them',()=>{const f=rig();f.challenge();f.update({ready:0});assert.equal(f.ui().phase,'readonly');assert(!f.write());f.update({ready:1});assert.equal(f.ui().phase,'awaiting');assert(!f.write());f.challenge();assert(f.ui().writable);f.s.stop()})
test('a timed out read does not claim stale state is live',()=>{const f=rig();f.challenge({ready:0});f.advance(8001);f.s.notify();assert.notEqual(f.ui().phase,'readonly');assert(!f.ui().writable);f.s.stop()})
test('slow verified GET remains readable but cannot authorize a write',()=>{const f=rig();f.advance(1100);f.challenge();assert.equal(f.ui().phase,'readonly');assert.equal(f.ui().state.b,62);assert(!f.write());f.s.stop()})
test('a conflicting matched GET is rejected and must be revalidated',()=>{const f=rig();f.challenge();f.s.read();f.challenge({b:5});assert(!f.write());assert.equal(f.cmd().length,0);f.s.stop()})
test('ordinary valid ACK clears the fence and allows further changes',()=>{const f=rig();f.challenge();assert(f.write());assert(!f.write());f.ack();assert(f.ui().writable);assert(f.write());assert.deepEqual(f.cmd().map(c=>c.seq),[3,4]);f.s.stop()})
test('unresolved command reconnect requires a new matched GET after the 3s fence',()=>{const f=rig();f.challenge();assert(f.write());f.advance(100);f.s.dial();f.handshake();f.challenge();assert(!f.ui().writable);assert(!f.write());const old=f.gets().at(-1).m.q;f.advance(2901);assert(!f.ui().writable);assert(!f.write());assert.notEqual(f.gets().at(-1).m.q,old);f.challenge({n:3,v:'000000000000000B',on:0});assert(f.ui().writable);assert(f.write());assert.deepEqual(f.cmd().map(c=>c.seq),[3,4]);f.s.stop()})
test('late old ACK after reconnect cannot reauthorize',()=>{const f=rig();f.challenge();assert(f.write());f.advance(100);f.s.dial();f.handshake();f.challenge();f.ack();assert(!f.ui().writable);assert(!f.write());f.s.stop()})
test('stale unsolicited version cannot overwrite a newer known state',()=>{const f=rig();f.challenge();f.update({v:'000000000000000B',b:70});f.update({b:9});assert.equal(f.ui().state.b,70);assert(f.write());assert.equal(f.cmd()[0].b,70);f.s.stop()})
