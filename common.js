/* 게임들이 함께 쓰는 것: 저장, 아이디, 아바타, 상호작용 문구, 중계 서버 연결 */
const store=(k,v)=>{try{return v===undefined?localStorage.getItem(k):v===null?localStorage.removeItem(k):localStorage.setItem(k,v)}catch{return null}};
const uid=()=>Math.random().toString(36).slice(2,10)+Date.now().toString(36),nap=t=>new Promise(r=>setTimeout(r,t));
const esc=t=>String(t).replace(/[&<>"']/g,c=>'&#'+c.charCodeAt(0)+';');
const EYE='<g fill="#2a1520"><circle cx="16" cy="20" r="1.7"/><circle cx="24" cy="20" r="1.7"/></g>';
const AVN=['고양이','곰','토끼','개구리','병아리','여우','로봇','유령'],AVD=[
'<path d="M10 19 11 8l7 5h4l7-5 1 11Z" fill="#f2a65a"/><circle cx="20" cy="21" r="10" fill="#f2a65a"/>'+EYE+'<path d="M18.500 24h3L20 26ZM8 23l5 1M8 27l5-1M32 23l-5 1M32 27l-5-1" fill="#c2506b" stroke="#8a4a20"/>',
'<g fill="#9a6a45"><circle cx="12" cy="12" r="4.500"/><circle cx="28" cy="12" r="4.500"/><circle cx="20" cy="21" r="11"/></g><ellipse cx="20" cy="25" rx="5" ry="4" fill="#ecd2b4"/>'+EYE+'<circle cx="20" cy="23.500" r="1.800" fill="#2a1520"/>',
'<g fill="#fff" stroke="#c9a9b8"><ellipse cx="15.500" cy="11" rx="3" ry="8"/><ellipse cx="24.500" cy="11" rx="3" ry="8"/><circle cx="20" cy="23" r="9.500"/></g><g fill="#2a1520"><circle cx="16.500" cy="22" r="1.700"/><circle cx="23.500" cy="22" r="1.700"/></g><path d="M18.500 25h3L20 27Z" fill="#e8728f"/>',
'<g fill="#5fb85a"><circle cx="13" cy="13" r="5"/><circle cx="27" cy="13" r="5"/><ellipse cx="20" cy="22" rx="12" ry="9.500"/></g><g fill="#fff"><circle cx="13" cy="13" r="3"/><circle cx="27" cy="13" r="3"/></g><g fill="#2a1520"><circle cx="13" cy="13" r="1.500"/><circle cx="27" cy="13" r="1.500"/></g><path d="M13 23q7 6 14 0" fill="none" stroke="#24552a" stroke-width="1.800" stroke-linecap="round"/>',
'<path d="M20 11q-3-5 1-6M20 11q3-4 5-3" stroke="#e0a400" stroke-width="2" fill="none" stroke-linecap="round"/><circle cx="20" cy="21" r="11" fill="#ffd94a"/>'+EYE+'<path d="M16.500 23.500h7L20 28Z" fill="#f07c1f"/>',
'<path d="M8 8l8 4h8l8-4-2 15-10 9-10-9Z" fill="#e2683a"/><path d="M10.500 21 17 24l3 8-10-8.500ZM29.500 21 23 24l-3 8 10-8.500Z" fill="#fff"/>'+EYE+'<circle cx="20" cy="30" r="1.900" fill="#2a1520"/>',
'<path d="M20 11V6" stroke="#5d7285" stroke-width="2"/><circle cx="20" cy="5.500" r="2" fill="#e8475f"/><rect x="9.500" y="11" width="21" height="19" rx="5" fill="#93aabd"/><rect x="13" y="16" width="5" height="5" rx="1" fill="#16324a"/><rect x="22" y="16" width="5" height="5" rx="1" fill="#16324a"/><path d="M14 26h12" stroke="#16324a" stroke-width="2" stroke-dasharray="2 1.500"/>',
'<path d="M10 31V19a10 10 0 0 1 20 0v12l-3.300-3-3.400 3-3.300-3-3.300 3-3.400-3Z" fill="#fff" stroke="#9a8fc4" stroke-width="1.400"/>'+EYE+'<ellipse cx="20" cy="25" rx="2" ry="2.600" fill="#2a1520"/>'];
const avi=n=>Math.abs(n|0)%AVD.length,pic=(n,c)=>`<svg class="av" viewBox="0 0 40 40" aria-hidden="true"><circle cx="20" cy="20" r="18" fill="#fdf1dc"/>${AVD[avi(n)]}<circle cx="20" cy="20" r="18" fill="none" stroke="${c}" stroke-width="4"/></svg>`;
const SAY=['굳','잘했어요~','기뻐요!','화나요','빡쳐요','빨리해라','깟뜨','ㅋ','뭐하냐?'];
/* 공개 MQTT 중계 서버. 같은 메시지를 모든 서버로 보내고 번호로 중복을 거른다. 내용은 비밀이 아니다 */
const RELAYS=window.RELAYS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
const EN=new TextEncoder,DE=new TextDecoder;
function hub(base,topics,onmsg){
  let end=false,ok,no;const socks=new Map,seen=[],ready=new Promise((a,b)=>{ok=a;no=b}),late=setTimeout(()=>no({code:'net'}),13000);ready.catch(()=>{});
  const str=t=>{const b=EN.encode(t);return[b.length>>8,b.length&255,...b]};
  const pack=(h,body)=>{const L=[];let n=body.length;do{let d=n%128;n=n>>7;L.push(n?d|128:d)}while(n);return new Uint8Array([h,...L,...body])};
  function dial(url){
    if(end)return;let w,buf=new Uint8Array,alive=Date.now(),beat;
    const redo=()=>{clearInterval(beat);if(socks.get(url)===w)socks.delete(url);if(!end)setTimeout(()=>dial(url),1500+Math.random()*1500)};
    try{w=new WebSocket(url,'mqtt')}catch{redo();return}
    w.binaryType='arraybuffer';const quit=setTimeout(()=>w.close(),9000);
    w.onopen=()=>w.send(pack(0x10,[...str('MQTT'),4,2,0,40,...str('d5'+uid())]));
    w.onclose=()=>{clearTimeout(quit);redo()};
    w.onmessage=e=>{alive=Date.now();const a=new Uint8Array(e.data),b=new Uint8Array(buf.length+a.length);b.set(buf);b.set(a,buf.length);buf=b;
      for(;;){let k=1,n=0,m=1,x;if(buf.length<2)return;do{if(k>=buf.length)return;x=buf[k++];n+=(x&127)*m;m*=128}while(x&128);if(buf.length<k+n)return;
        const h=buf[0]>>4,q=buf.slice(k,k+n);buf=buf.slice(k+n);
        if(h===2){if(q[1])w.close();else w.send(pack(0x82,[0,1,...topics.flatMap(t=>[...str(base+t),0])]))}
        else if(h===9){clearTimeout(quit);clearTimeout(late);socks.set(url,w);w.beat=()=>{if(Date.now()-alive>25000)w.close();else w.send(new Uint8Array([0xC0,0]))};beat=setInterval(w.beat,10000);ok()}
        else if(h===3){const t=q[0]<<8|q[1];try{const o=JSON.parse(DE.decode(q.slice(2+t)));if(o&&!seen.includes(o.i)){seen.push(o.i);if(seen.length>400)seen.shift();onmsg(o)}}catch{}}}}}
  RELAYS.forEach(dial);
  const wake=()=>{if(document.visibilityState==='visible')socks.forEach(w=>w.beat())};document.addEventListener('visibilitychange',wake);
  return{ready,pub(t,o){const b=pack(0x30,[...str(base+t),...EN.encode(JSON.stringify({...o,i:uid()}))]);socks.forEach(w=>w.readyState===1&&w.send(b))},
    end(){end=true;document.removeEventListener('visibilitychange',wake);socks.forEach(w=>w.close())}}}
