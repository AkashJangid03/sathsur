const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,fs.existsSync(path.join(__dirname,'public/index.html'))?'public/index.html':'index.html');
const KEY=process.env.YT_KEY,rooms=new Map(),cache=new Map();
const {MongoClient}=require('mongodb');
// without MONGODB_URI everything still works, but is kept in memory only
let col=null;
if(process.env.MONGODB_URI){const c=new MongoClient(process.env.MONGODB_URI,{serverSelectionTimeoutMS:8000});col=c.db('sathsur').collection('rooms');
  c.connect().then(()=>console.log('MongoDB connected'),e=>console.error('MongoDB error:',e.message))}
async function load(code,R){
  if(!col)return;
  try{const d=await col.findOne({_id:code});
    if(d){const {_id,played,...rest}=d;Object.assign(R,rest);R.played=new Set(played)}
  }catch(e){R.noSave=true;console.error('load failed:',e.message)} // never overwrite data we could not read
}
function save(code,R){
  if(!col||R.noSave||R.timer)return;
  R.timer=setTimeout(()=>{R.timer=null;
    const {list,i,repeat,source,likes,chat,pos}=R;
    col.replaceOne({_id:code},{list,i,repeat,source,likes,chat,pos,played:[...R.played].slice(-2000),updated:new Date()},{upsert:true})
      .catch(e=>console.error('save failed:',e.message))},1000);
}
const SINGERS=['Arijit Singh','Udit Narayan','Alka Yagnik','Kumar Sanu','Shreya Ghoshal','Sonu Nigam','Kishore Kumar','Lata Mangeshkar','Mohammed Rafi','Asha Bhosle','Atif Aslam','KK','Sunidhi Chauhan','Neha Kakkar','Jubin Nautiyal','Armaan Malik','Diljit Dosanjh','Seema Mishra','Kapil Jangir','Taylor Swift','Ed Sheeran'];
const singerIn=t=>SINGERS.find(n=>new RegExp('\\b'+n+'\\b','i').test(t));
// song name = first part of the title that is not filler or a singer's name
const norm=t=>{const parts=t.toLowerCase().replace(/official|full|video|songs?|audio|lyrical|lyrics?|hd|4k/g,'').split(/[|\-:(\[\]]/).map(p=>p.replace(/[^\p{L}\p{M}\p{N}]/gu,'')).filter(Boolean);
  return parts.find(p=>!SINGERS.some(n=>n.toLowerCase().replace(/ /g,'')===p))||t};
const secs=iso=>{const m=/^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$/.exec(iso)||[];return(+m[1]||0)*3600+(+m[2]||0)*60+(+m[3]||0)};
const mix=a=>{for(let i=a.length-1;i>0;i--){const j=Math.random()*(i+1)|0;[a[i],a[j]]=[a[j],a[i]]}return a};
const clean=s=>s&&/^[\w-]{11}$/.test(s.v)?{v:s.v,t:String(s.t).slice(0,150),a:String(s.a||'').slice(0,60)}:null;
async function yt(kind,params){const r=await fetch('https://www.googleapis.com/youtube/v3/'+kind+'?'+new URLSearchParams({...params,key:KEY})),j=await r.json();if(!r.ok)throw new Error(j.error.message);return j.items}
async function search(q){
  if(!KEY)throw new Error('Server par YT_KEY set nahi hai');
  const ck=q.toLowerCase().trim();if(cache.has(ck))return cache.get(ck);
  const found=await yt('search',{part:'snippet',type:'video',videoEmbeddable:'true',maxResults:'50',regionCode:'IN',q});
  // real lengths, so that hour-long jukebox videos can be dropped
  const info=found.length?await yt('videos',{part:'contentDetails',id:found.map(i=>i.id.videoId).join(',')}):[];
  const len=new Map(info.map(i=>[i.id,secs(i.contentDetails.duration)])),seen=new Set(),items=[];
  for(const i of found){const t=i.snippet.title,d=len.get(i.id.videoId)||0,k=norm(t);
    if(d<90||d>540||seen.has(k)||/jukebox|non.?stop|mashup|full album|all songs|back to back|top \d+|#shorts|reaction|karaoke|status/i.test(t))continue;
    seen.add(k);items.push({v:i.id.videoId,t,a:i.snippet.channelTitle,d})}
  cache.set(ck,items);return items;
}
const server=http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://x');
  if(u.pathname==='/search'){
    let code=200,body;
    try{body=await search((u.searchParams.get('q')||'').slice(0,100))}catch(e){code=502;body={error:e.message.replace(/<[^>]*>/g,'')}}
    res.writeHead(code,{'content-type':'application/json'});return res.end(JSON.stringify(body));
  }
  res.writeHead(200,{'content-type':'text/html; charset=utf-8','referrer-policy':'strict-origin-when-cross-origin'});
  fs.createReadStream(page).pipe(res);
});
const wss=new WebSocketServer({server,maxPayload:40000});
wss.on('connection',(ws,req)=>{
  const code=new URL(req.url,'http://x').searchParams.get('room')||'';
  if(!/^[A-Z0-9]{6}$/.test(code))return ws.close();
  const R=rooms.get(code)||{peers:new Set(),list:[],i:0,playing:false,pos:0,at:0,rev:0,repeat:false,source:'',played:new Set(),likes:[],chat:[],busy:false};
  rooms.set(code,R);R.peers.add(ws);ws.nm='Guest';ws.alive=true;ws.on('pong',()=>ws.alive=true);
  const all=m=>{if(!['people','react'].includes(m.type))save(code,R);const s=JSON.stringify(m);R.peers.forEach(p=>p.readyState===1&&p.send(s))};
  const snap=(type='state')=>({type,list:R.list,i:R.i,playing:R.playing,pos:R.pos,at:R.at,rev:R.rev,repeat:R.repeat,now:Date.now()});
  const people=()=>all({type:'people',names:[...R.peers].map(p=>p.nm)});
  const play=(i,playing=true,pos=0)=>{R.i=i;R.playing=playing;R.pos=pos;R.at=Date.now()+(playing?2000:0);R.rev++;
    if(R.list[i])R.played.add(norm(R.list[i].t));all(snap())};
  // keep songs waiting after the current one
  async function fill(){
    if(R.busy||R.i<R.list.length-1||!R.list[R.i])return;R.busy=true;
    try{const c=R.list[R.i],by=singerIn(R.source+' '+c.t+' '+c.a)||R.source||c.a;
      const have=new Set(R.list.map(x=>norm(x.t)));
      const fresh=mix((await search(by+' songs')).filter(x=>!have.has(norm(x.t))&&!R.played.has(norm(x.t)))).slice(0,15);
      if(fresh.length){const drop=Math.max(0,R.list.length+fresh.length-100);R.list=R.list.slice(drop).concat(fresh.map(clean));R.i-=drop;all(snap('queue'))}
      else R.played.clear();
    }catch(e){console.error('fill:',e.message)}
    R.busy=false;
  }
  async function next(){
    if(R.i>=R.list.length-1)await fill();
    if(R.i+1<R.list.length){play(R.i+1);fill()}else play(0);
  }
  R.ready=R.ready||load(code,R);
  const hello=R.ready.then(()=>{if(ws.readyState!==1)return;ws.send(JSON.stringify(snap()));ws.send(JSON.stringify({type:'likes',likes:R.likes}));ws.send(JSON.stringify({type:'history',chat:R.chat}))});
  ws.on('message',async raw=>{
    await hello;
    let d;try{d=JSON.parse(raw)}catch{return}
    if(!d)return;
    const song=clean(d.song);
    if(d.type==='ping')return ws.send(JSON.stringify({type:'pong',t:d.t,now:Date.now()}));
    if(d.type==='join'){ws.nm=String(d.name||'Guest').slice(0,20);
      // likes live on the phones too, so a restarted server gets them back
      if(!R.likes.length&&Array.isArray(d.likes)){R.likes=d.likes.map(clean).filter(Boolean).slice(0,100);all({type:'likes',likes:R.likes})}
      return people()}
    if(d.type==='load'&&Array.isArray(d.list)){const list=d.list.map(clean).filter(Boolean).slice(0,50);if(!list.length)return;
      R.source=String(d.source||'').slice(0,100);R.list=list;play(Number.isInteger(d.i)&&list[d.i]?d.i:0);return fill()}
    if((d.type==='add'||d.type==='soon')&&song){
      if(R.list.slice(R.i).some(s=>s.v===song.v)||R.list.length>=100)return;
      if(!R.list.length){R.list=[song];return play(0)}
      R.list.splice(d.type==='soon'?R.i+1:R.list.length,0,song);return all(snap('queue'))}
    if(d.type==='remove'&&Number.isInteger(d.i)&&d.i!==R.i&&R.list[d.i]){R.list.splice(d.i,1);if(d.i<R.i)R.i--;return all(snap('queue'))}
    if(d.type==='shuffle'){R.list=R.list.slice(0,R.i+1).concat(mix(R.list.slice(R.i+1)));return all(snap('queue'))}
    if(d.type==='repeat'){R.repeat=!R.repeat;return all(snap('queue'))}
    if(d.type==='like'&&song){const k=R.likes.findIndex(s=>s.v===song.v);k<0?R.likes.unshift(song):R.likes.splice(k,1);R.likes.length=Math.min(R.likes.length,100);return all({type:'likes',likes:R.likes})}
    if(d.type==='chat'&&d.text){const m={name:ws.nm,text:String(d.text).slice(0,300),time:Date.now()};R.chat.push(m);if(R.chat.length>100)R.chat.shift();return all({type:'chat',...m})}
    if(d.type==='react')return all({type:'react',emoji:String(d.emoji).slice(0,4),name:ws.nm});
    if(!R.list[R.i])return;
    if(d.type==='control'&&Number.isFinite(d.pos))return play(R.i,!!d.playing,d.pos);
    if(d.type==='jump'&&R.list[d.i])return play(d.i);
    if(d.type==='prev')return play(Math.max(0,R.i-1));
    if(d.type==='next'){if(d.auto&&d.rev!==R.rev)return;if(d.auto&&R.repeat)return play(R.i);next()}
  });
  ws.on('close',()=>{R.peers.delete(ws);people();
    if(!R.peers.size)setTimeout(()=>{if(!R.peers.size)rooms.delete(code)},6*3600000)});
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()}),25000);
server.listen(process.env.PORT||3000,()=>console.log('running'));
