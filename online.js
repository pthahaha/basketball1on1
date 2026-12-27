/* 사람끼리 붙기: 공개 MQTT 중계 서버 여러 곳에 동시에 붙어 '내 상태 한 덩어리'를 주고받는다.
   어느 한 곳만 살아 있어도 되고, 같은 소식이 여러 번 오면 번호로 걸러낸다. */
window.ONLINE=(()=>{
const URLS=window.ONLINE_URLS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081/mqtt'],ROOT='pth-oneonone/v10/',te=new TextEncoder(),td=new TextDecoder();
const rid=n=>{const A='abcdefghjkmnpqrstuvwxyz23456789',b=crypto.getRandomValues(new Uint8Array(n));return[...b].map(x=>A[x%A.length]).join('')};
const str=s=>{const b=te.encode(s);return[b.length>>8,b.length&255,...b]};
const pkt=(h,b)=>{const o=[h];let n=b.length;do{let d=n%128;n=n/128|0;if(n)d|=128;o.push(d)}while(n);return new Uint8Array([...o,...b])};
function link(url,topic,hi,got){let w=null,buf=new Uint8Array(0),up=false,dead=false,wait=1000,ping=0,last=0,tm=0;
 const shut=()=>{up=false;clearInterval(ping);if(w){w.onopen=w.onmessage=w.onclose=w.onerror=null;try{w.close()}catch(e){}w=null}},again=()=>{shut();if(dead)return;clearTimeout(tm);tm=setTimeout(open,wait);wait=Math.min(wait*1.8,15000)};
 function open(){if(dead||w)return;try{w=new WebSocket(url,'mqtt')}catch(e){w=null;return again()}
  w.binaryType='arraybuffer';buf=new Uint8Array(0);last=Date.now();
  w.onopen=()=>w.send(pkt(0x10,[...str('MQTT'),4,2,0,40,...str('oo'+rid(14))]));w.onclose=w.onerror=again;
  ping=setInterval(()=>{if(Date.now()-last>45000)return again();if(up)w.send(new Uint8Array([0xc0,0]))},15000);
  w.onmessage=e=>{last=Date.now();const a=new Uint8Array(e.data),b=new Uint8Array(buf.length+a.length);b.set(buf);b.set(a,buf.length);buf=b;
   for(;;){let n=0,m=1,i=1,d;if(buf.length<2)return;do{if(i>4)return again();if(i>=buf.length)return;d=buf[i++];n+=(d&127)*m;m*=128}while(d&128);if(n>20000)return again();if(buf.length<i+n)return;
    const h=buf[0],p=buf.slice(i,i+n);buf=buf.slice(i+n);
    if(h===0x20){if(p[1])return again();w.send(pkt(0x82,[0,1,...str(topic+'/+'),0]))}
    else if(h===0x90){up=true;wait=1000;hi()}
    else if(h>>4===3&&n>2){const t=p[0]*256+p[1],q=(h>>1&3)?2:0;if(p.length-t<6000)got(td.decode(p.slice(2,2+t)),td.decode(p.slice(2+t+q)))}}}}
 open();
 return{get up(){return up},send(t,s){if(up)try{w.send(pkt(0x30,[...str(t),...te.encode(s)]))}catch(e){}},poke(){if(!w&&!dead){clearTimeout(tm);wait=1000;open()}else if(w&&up&&Date.now()-last>25000)again()},close(){dead=true;clearTimeout(tm);shut()}}}
function join(name){const id=rid(12),topic=ROOT+name,st=new Map(),H=[];let mine={},seq=0,byeT=0,left='';const T0=4500,quiet=v=>v.aw&&Date.now()-v.t>T0; // 화면을 끈 채 소식이 끊긴 상대
 const fire=()=>H.forEach(f=>f()),say=()=>{const s=JSON.stringify({n:++seq,d:mine.d||null,aw:document.visibilityState==='hidden'?1:0});ls.forEach(l=>l.send(topic+'/'+id,s))};
 const got=(t,s)=>{const p=t.slice(topic.length+1);if(!t.startsWith(topic+'/')||p===id||!/^[a-z0-9]{12}$/.test(p))return;let m;try{m=JSON.parse(s)}catch(e){return}
  if(!m||!Number.isInteger(m.n))return;const o=st.get(p);if(o&&o.n>=m.n)return;if(!o&&st.size>200)return;const d=m.d&&typeof m.d==='object'&&!Array.isArray(m.d)?m.d:null;
  st.set(p,{n:m.n,t:Date.now(),d,aw:m.aw===1});if(!d||d.s==='bye')left='bye';if(!o&&d&&mine.d)setTimeout(say,Math.random()*250);fire()};
 const ls=URLS.map(u=>link(u,topic,()=>{if(mine.d)say();fire()},got));
 const beat=setInterval(()=>{if(mine.d)say();const T=Date.now();for(const[k,v]of st)if(T-v.t>(v.d?9000:60000)){if(v.d&&v.d.s!=='bye')left=v.aw?'away':'lost';st.delete(k);fire()}},2000);
 const wake=()=>{if(document.visibilityState==='visible'){ls.forEach(l=>l.poke());if(mine.d)say()}else if(mine.d)say()},gone=()=>{if(mine.d){const d=mine.d;mine.d={v:d.v,s:'bye'};say();mine.d=d}};
 document.addEventListener('visibilitychange',wake);addEventListener('online',wake);addEventListener('pagehide',gone);
 return{name,peers:()=>[{peer:id,sameTab:true,kind:'viewer',presence:mine},...[...st].filter(([,v])=>v.d&&!quiet(v)).map(([k,v])=>({peer:k,sameTab:false,kind:'viewer',presence:{d:v.d}}))],
  // 나갈 때는 '나갔다'를 잠깐 알려 상대가 바로 알게 한다
  presence:async p=>{clearTimeout(byeT);if(p.d){mine={d:p.d};say()}else if(mine.d){mine={d:{v:mine.d.v,s:'bye'}};say();byeT=setTimeout(()=>{mine={};say()},4000)}},
  // 마지막으로 있던 상대가 왜 없어졌나: away(화면 끔), lost(끊김), bye(나감)
  get left(){for(const v of st.values())if(v.d&&quiet(v))return'away';return left},onPeers(f){H.push(f)},get up(){return ls.some(l=>l.up)},get ups(){return ls.map(l=>l.up)},close(){gone();clearInterval(beat);clearTimeout(byeT);document.removeEventListener('visibilitychange',wake);removeEventListener('online',wake);removeEventListener('pagehide',gone);setTimeout(()=>ls.forEach(l=>l.close()),300)}}}
return{join,rid}})();
