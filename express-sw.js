const SIZE=1500000,TOTAL=86405516,COUNT=58;
async function piece(n,key){
 const file='p'+String(n).padStart(2,'0')+'.bin';
 for(let i=0;i<3;i++){
    try{
       const resp=await fetch('./'+file,{cache:i?'reload':'default',credentials:'omit'});
       if(!resp.ok)throw Error('download '+resp.status);
       const data=new Uint8Array(await resp.arrayBuffer());
       const decoded=await crypto.subtle.decrypt({name:'AES-GCM',iv:data.slice(0,12),additionalData:new TextEncoder().encode(file)},key,data.slice(12));
       if(decoded.byteLength!==Math.min(SIZE,TOTAL-n*SIZE))throw Error('incomplete');
       return new Uint8Array(decoded)
    }catch(e){ if(i===2)throw e;await new Promise(r=>setTimeout(r,600*(i+1))) }
 }
}

self.addEventListener('install',e=>e.waitUntil(self.skipWaiting()));
self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));
async function getKey(id,clientId){
 const caller=clientId&&await self.clients.get(clientId);
 const list=caller?[caller]:await self.clients.matchAll({type:'window'});
 return new Promise((resolve,reject)=>{
   const timer=setTimeout(()=>reject(Error('No ticket')),3000);
   for(const client of list){
     if(!client.url.startsWith(self.registration.scope))continue;
     const pipe=new MessageChannel();
     pipe.port1.onmessage=e=>{clearTimeout(timer);resolve(e.data);pipe.port1.close()};
     client.postMessage({type:'listen',id},[pipe.port2])
   }
 })
}
const cache=new Map();
function getPiece(n,key,id){
 const k=id+':'+n;
 if(!cache.has(k)){
    cache.set(k,piece(n,key).catch(e=>{cache.delete(k);throw e}));
    if(cache.size>4)cache.delete(cache.keys().next().value);
 }
 return cache.get(k)
}
async function stream(e,id){
 const range=e.request.headers.get('range');
 let start=0,end=TOTAL-1;
 if(range){
   const m=/^bytes=(\d*)-(\d*)$/.exec(range);
   if(!m||(!m[1]&&!m[2]))return invalid();
   start=m[1]?Number(m[1]):Math.max(0,TOTAL-Number(m[2]));
   if(m[1]&&m[2])end=Math.min(end,Number(m[2]));
   if(start>end)return invalid();
 }
 function invalid(){return new Response(null,{status:416,headers:{'Content-Range':'bytes */'+TOTAL}})}
 const key=await getKey(id,e.clientId);
 const headers={'Content-Type':'audio/mpeg','Accept-Ranges':'bytes','Content-Length':String(end-start+1),'Cache-Control':'no-store'};
 if(range)headers['Content-Range']='bytes '+start+'-'+end+'/'+TOTAL;
 let offset=start,stopped=false;
 const data=new ReadableStream({
   async pull(ctrl){
     if(stopped)return;
     const n=Math.floor(offset/SIZE);
     const buf=await getPiece(n,key,id);
     if(stopped)return;
     const bytes=buf.subarray(offset-n*SIZE,Math.min(buf.length,end+1-n*SIZE));
     ctrl.enqueue(bytes);offset+=bytes.length;
     if(offset>end)ctrl.close();
   },cancel(){stopped=true}
 });
 return new Response(e.request.method==='HEAD'?null:data,{status:range?206:200,headers})
}
self.addEventListener('fetch',e=>{
 const url=e.request.url;
 if(!url.startsWith(self.registration.scope))return;
 const m=/^voice-([0-9-]+)\.mp3$/.exec(url.slice(self.registration.scope.length));
 if(m)e.respondWith(stream(e,m[1]).catch(()=>new Response(null,{status:403})));
});
