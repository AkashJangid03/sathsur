const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const page=path.join(__dirname,fs.existsSync(path.join(__dirname,'public/index.html'))?'public/index.html':'index.html');
const rooms=new Map();
const {MongoClient,GridFSBucket,ObjectId}=require('mongodb');
// without MONGODB_URI everything still works, but is kept in memory only
let col=null,bucket=null,files=null;
if(process.env.MONGODB_URI){const c=new MongoClient(process.env.MONGODB_URI,{serverSelectionTimeoutMS:8000});const db=c.db('sathsur_mp3');col=db.collection('rooms');bucket=new GridFSBucket(db,{bucketName:'songs'});files=db.collection('songs.files');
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
const norm=t=>t.toLowerCase().replace(/\([^)]*\)|\[[^\]]*\]/g,'').replace(/official|full|video|song|audio|lyrical|lyrics?|hd|4k/g,'').split('|').slice(0,2).join('').replace(/[^\p{L}\p{M}\p{N}]/gu,'')||t;
const mix=a=>{for(let i=a.length-1;i>0;i--){const j=Math.random()*(i+1)|0;[a[i],a[j]]=[a[j],a[i]]}return a};
const clean=s=>s&&/^[a-f0-9]{24}$/.test(s.v)?{v:s.v,t:String(s.t).slice(0,150),a:String(s.a||'').slice(0,60)}:null;
const toSong=f=>({v:String(f._id),t:f.filename,a:f.metadata.list,cover:f.metadata.cover||''});
const library=async code=>files?(await files.find({'metadata.room':code}).sort({uploadDate:-1}).toArray()).map(toSong):[];
const body=(req,max)=>new Promise((ok,no)=>{const a=[];let n=0;req.on('data',c=>{n+=c.length;if(n>max){no(new Error('File bahut badi hai'));req.destroy()}else a.push(c)});req.on('end',()=>ok(Buffer.concat(a)));req.on('error',no)});
async function api(req,res,u){
  const q=u.searchParams,room=q.get('room')||'',json=(c,d)=>{res.writeHead(c,{'content-type':'application/json'});res.end(JSON.stringify(d))};
  if(!/^[A-Z0-9]{6}$/.test(room))return json(400,{error:'Room code galat hai'});
  if(!bucket)return json(500,{error:'MONGODB_URI set nahi hai'});
  if(u.pathname==='/songs')return json(200,await library(room));
  if(u.pathname==='/upload'&&req.method==='POST'){
    const type=req.headers['content-type']||'';if(!type.startsWith('audio/'))return json(400,{error:'Sirf audio file'});
    const data=await body(req,15e6);
    const up=bucket.openUploadStream(String(q.get('name')||'Gaana').slice(0,150),{metadata:{room,type,list:String(q.get('list')||'Hamare gaane').slice(0,40)}});
    await new Promise((ok,no)=>{up.on('error',no);up.on('finish',ok);up.end(data)});
    return json(200,{id:String(up.id)});
  }
  const id=q.get('id')||'';if(!/^[a-f0-9]{24}$/.test(id))return json(400,{error:'Galat id'});
  const f=await files.findOne({_id:new ObjectId(id),'metadata.room':room});if(!f)return json(404,{error:'Nahi mila'});
  if(u.pathname==='/cover'&&req.method==='POST'){
    const cover=String(await body(req,200000));if(!cover.startsWith('data:image/jpeg;base64,'))return json(400,{error:'Galat cover'});
    await files.updateOne({_id:f._id},{$set:{'metadata.cover':cover}});return json(200,{});
  }
  // byte ranges let phones seek and keep streaming
  const m=/bytes=(\d*)-(\d*)/.exec(req.headers.range||'');let start=0,end=f.length-1;
  if(m){if(m[1]){start=+m[1];if(m[2])end=Math.min(+m[2],end)}else if(m[2])start=Math.max(0,f.length-+m[2])}
  if(start>end){res.writeHead(416,{'content-range':'bytes */'+f.length});return res.end()}
  res.writeHead(m?206:200,{'content-type':f.metadata.type,'accept-ranges':'bytes','content-length':end-start+1,...(m?{'content-range':`bytes ${start}-${end}/${f.length}`}:{})});
  bucket.openDownloadStream(f._id,{start,end:end+1}).on('error',()=>res.destroy()).pipe(res);
}
const server=http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://x');
  if(['/songs','/upload','/cover','/audio'].includes(u.pathname))return api(req,res,u).catch(e=>{if(!res.headersSent)res.writeHead(500,{'content-type':'application/json'});res.end(JSON.stringify({error:e.message}))});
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
  // auto next starts at once: a pause in a locked phone can end the audio session
  const play=(i,playing=true,pos=0,delay=2000)=>{R.i=i;R.playing=playing;R.pos=pos;R.at=Date.now()+(playing?delay:0);R.rev++;
    if(R.list[i])R.played.add(norm(R.list[i].t));all(snap())};
  async function next(delay){
    if(R.i+1<R.list.length)return play(R.i+1,true,0,delay);
    // queue finished: add songs from the library that have not played yet
    const all_=await library(code),fresh=mix(all_.filter(s=>!R.played.has(norm(s.t))));
    if(fresh.length){R.list=R.list.concat(fresh.map(clean)).slice(-100);return play(R.list.length-Math.min(fresh.length,100),true,0,delay)}
    R.played.clear();mix(R.list);play(0,true,0,delay);
  }
  R.ready=R.ready||load(code,R);
  const hello=R.ready.then(()=>{if(ws.readyState!==1)return;ws.send(JSON.stringify(snap()));ws.send(JSON.stringify({type:'likes',likes:R.likes}));ws.send(JSON.stringify({type:'history',chat:R.chat}))});
  ws.on('message',async raw=>{
    await hello;
    let d;try{d=JSON.parse(raw)}catch{return}
    if(!d)return;
    const song=clean(d.song);
    if(d.type==='join'){ws.nm=String(d.name||'Guest').slice(0,20);
      // likes live on the phones too, so a restarted server gets them back
      if(!R.likes.length&&Array.isArray(d.likes)){R.likes=d.likes.map(clean).filter(Boolean).slice(0,100);all({type:'likes',likes:R.likes})}
      return people()}
    if(d.type==='load'&&Array.isArray(d.list)){const list=d.list.map(clean).filter(Boolean).slice(0,50);if(!list.length)return;
      R.source=String(d.source||'').slice(0,100);R.list=list;return play(Number.isInteger(d.i)&&list[d.i]?d.i:0)}
    if((d.type==='add'||d.type==='soon')&&song){
      if(R.list.slice(R.i).some(s=>s.v===song.v)||R.list.length>=100)return;
      if(!R.list.length){R.list=[song];return play(0)}
      R.list.splice(d.type==='soon'?R.i+1:R.list.length,0,song);return all(snap('queue'))}
    if(d.type==='remove'&&Number.isInteger(d.i)&&d.i!==R.i&&R.list[d.i]){R.list.splice(d.i,1);if(d.i<R.i)R.i--;return all(snap('queue'))}
    if(d.type==='shuffle'){R.list=R.list.slice(0,R.i+1).concat(mix(R.list.slice(R.i+1)));return all(snap('queue'))}
    if(d.type==='repeat'){R.repeat=!R.repeat;return all(snap('queue'))}
    if(d.type==='like'&&song){const k=R.likes.findIndex(s=>s.v===song.v);k<0?R.likes.unshift(song):R.likes.splice(k,1);R.likes.length=Math.min(R.likes.length,100);return all({type:'likes',likes:R.likes})}
    if(d.type==='chat'&&d.text){const m={name:ws.nm,text:String(d.text).slice(0,300),time:Date.now()};R.chat.push(m);if(R.chat.length>100)R.chat.shift();return all({type:'chat',...m})}
    if(d.type==='added')return all({type:'added'});
    if(d.type==='react')return all({type:'react',emoji:String(d.emoji).slice(0,4),name:ws.nm});
    if(!R.list[R.i])return;
    if(d.type==='control'&&Number.isFinite(d.pos))return play(R.i,!!d.playing,d.pos);
    if(d.type==='jump'&&R.list[d.i])return play(d.i);
    if(d.type==='prev')return play(Math.max(0,R.i-1));
    if(d.type==='next'){if(d.auto&&d.rev!==R.rev)return;if(d.auto&&R.repeat)return play(R.i,true,0,0);next(d.auto?0:2000).catch(e=>console.error(e.message))}
  });
  ws.on('close',()=>{R.peers.delete(ws);people();
    if(!R.peers.size)setTimeout(()=>{if(!R.peers.size)rooms.delete(code)},6*3600000)});
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()}),25000);
server.listen(process.env.PORT||3000,()=>console.log('running'));
