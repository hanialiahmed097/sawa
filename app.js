(function(){
'use strict';

var HOSTS=['https://ntfy.envs.net','https://ntfy.adminforge.de'];
var MQTT=['wss://broker.emqx.io:8084/mqtt','wss://test.mosquitto.org:8081/mqtt'];
var mq=[],mqUp=0,sources=[],seq=0,txOk=0,txFail=0,rxCount=0;
var me={id:rand(8),name:''};
var topic='',code='',seen={},isHost=false;
var mode=null,ready=false,curSrc=null,curKind=null,suppressUntil=0,lastT=0,lastAt=0,dirty=false;
var APP_V=15;
var roomKey='';
var ytPlayer=null,vid=null,hls=null,members={},pending=null,started=false,lastSrcAt=0,localPlay=false,chatLog=[],joinedState=false,replyTo=null,msgSeq=0,roomAlive=false;

function $(id){return document.getElementById(id);}
function now(){return Date.now();}
function rand(n){var c='abcdefghijklmnopqrstuvwxyz0123456789',o='';for(var i=0;i<n;i++){o+=c.charAt(Math.floor(Math.random()*c.length));}return o;}
function newCode(){var c='ABCDEFGHJKLMNPQRSTUVWXYZ23456789',o='';for(var i=0;i<6;i++){o+=c.charAt(Math.floor(Math.random()*c.length));}return o;}
function newKey(){var c='abcdefghjkmnpqrstuvwxyz23456789',o='';for(var i=0;i<8;i++){o+=c.charAt(Math.floor(Math.random()*c.length));}return o;}
function roomKeyFor(c){
  var a=getRooms();
  for(var i=0;i<a.length;i++){if(a[i].code===c)return a[i].key||'';}
  return '';
}
function inviteLink(c,k){
  var base=location.origin+location.pathname;
  return base+'?r='+encodeURIComponent(c)+(k?('&k='+encodeURIComponent(k)):'');
}
function parseRoomInput(v){
  v=String(v||'').trim();
  if(!v)return null;
  try{
    if(/^https?:\/\//i.test(v)){
      var u=new URL(v);
      var r=u.searchParams.get('r')||'';
      var k=u.searchParams.get('k')||'';
      if(r)return {code:r.toUpperCase(),key:k};
      return null;
    }
  }catch(e){}
  var m=v.match(/^([A-Za-z0-9]{5,8})[-_ ]([a-z0-9]{6,16})$/);
  if(m)return {code:m[1].toUpperCase(),key:m[2]};
  if(/^[A-Za-z0-9]{5,8}$/.test(v))return {code:v.toUpperCase(),key:''};
  return null;
}
function esc(s){return String(s).replace(/[&<>"']/g,function(m){return ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[m];});}

/* ---------- transport ---------- */
function pub(o){
  if(!topic)return;
  o.i=me.id;o.n=me.name;o.u=me.id+'-'+(++seq);
  var body=JSON.stringify(o);
  for(var j=0;j<mq.length;j++){try{if(mq[j].connected)mq[j].publish(topic,body,{qos:0});}catch(e){}}
  for(var k=0;k<HOSTS.length;k++){
    try{fetch(HOSTS[k]+'/'+topic,{method:'POST',body:body}).then(function(r){if(r.ok)txOk++;else txFail++;}).catch(function(){txFail++;});}catch(e){}
  }
}
function sub(){
  closeAll();
  for(var k=0;k<HOSTS.length;k++){(function(h){
    try{
      var es=new EventSource(h+'/'+topic+'/sse?since=all');
      es.onmessage=function(ev){
        var d;try{d=JSON.parse(ev.data);}catch(e){return;}
        if(!d||!d.message)return;
        if(d.id&&seen['h'+d.id])return;if(d.id)seen['h'+d.id]=1;
        var m;try{m=JSON.parse(d.message);}catch(e){return;}
        if(!m||typeof m!=='object')return;
        onMsg(m);
      };
      sources.push(es);
    }catch(e){}
  })(HOSTS[k]);}
}
function mqttConnect(){
  if(!window.mqtt)return;
  for(var k=0;k<MQTT.length;k++){(function(url,idx){
    try{
      var c=window.mqtt.connect(url,{clientId:'sawa'+me.id+idx+Math.floor(Math.random()*999),clean:true,connectTimeout:7000,reconnectPeriod:5000,keepalive:30});
      c.on('connect',function(){mqUp++;try{c.subscribe([topic,topic+'/state',topic+'/chat'],{qos:0});}catch(e){}});
      c.on('message',function(t,payload){mqRoute(t,payload);});
      c.on('error',function(){});
      mq.push(c);
    }catch(e){}
  })(MQTT[k],k);}
}
function mqttClose(){for(var k=0;k<mq.length;k++){try{mq[k].end(true);}catch(e){}}mq=[];mqUp=0;}

function mqRoute(t,payload){
  var m;try{m=JSON.parse(payload.toString());}catch(e){return;}
  if(!m||typeof m!=='object')return;
  if(t===topic+'/state'){onMsg(m);return;}
  if(t===topic+'/chat'){if(m.t==='cl')mergeChat(m.msgs||[]);return;}
  onMsg(m);
}
function mergeChat(list){
  var have={};
  chatLog.forEach(function(m){have[m.mid||((m.at||0)+'|'+m.n+'|'+m.x)]=1;});
  var added=false;
  list.forEach(function(m){
    var k=m.mid||((m.at||0)+'|'+m.n+'|'+m.x);
    if(!have[k]){have[k]=1;chatLog.push(m);added=true;renderMsg(m);}
  });
  if(added){chatLog.sort(function(a,b){return (a.at||0)-(b.at||0);});}
}
function newMid(){return me.id+'-'+(++msgSeq)+'-'+Math.floor(Math.random()*9999);}
function renderMsg(m){
  var d=document.createElement('div');
  d.className='msg'+(m.mine?' mine':'');
  if(m.mid)d.setAttribute('data-mid',m.mid);
  var html='';
  if(m.r){
    var alive=false;
    for(var i=0;i<chatLog.length;i++){if(chatLog[i].mid===m.r.mid){alive=true;break;}}
    var qtext=alive?(m.r.x||''):'رسالة اتحذفت';
    html+='<div class="quote" data-target="'+(m.r.mid||'')+'"><b>'+esc(m.r.n||'')+'</b><span>'+esc(String(qtext).slice(0,90))+'</span></div>';
  }
  html+='<div class="who">'+esc(m.n||'')+'</div>'+(m.img?'<img class="stk" src="'+esc(m.img)+'" alt="sticker">':esc(m.x||''));
  d.innerHTML=html;
  var q=d.querySelector('.quote');
  if(q){q.onclick=function(ev){ev.stopPropagation();jumpTo(q.getAttribute('data-target'));};}
  var lp=null;
  function start(){lp=setTimeout(function(){lp=null;setReply(m);},480);}
  function stop(){if(lp){clearTimeout(lp);lp=null;}}
  d.addEventListener('touchstart',start,{passive:true});
  d.addEventListener('touchend',stop);
  d.addEventListener('touchmove',stop);
  d.addEventListener('mousedown',start);
  d.addEventListener('mouseup',stop);
  d.addEventListener('mouseleave',stop);
  d.addEventListener('contextmenu',function(ev){ev.preventDefault();setReply(m);});
  var sx=0,sy=0,dragging=false,armed=false,cur=0;
  d.addEventListener('touchstart',function(ev){
    var t=ev.touches[0];sx=t.clientX;sy=t.clientY;dragging=false;armed=false;cur=0;
  },{passive:true});
  d.addEventListener('touchmove',function(ev){
    var t=ev.touches[0];var dx=t.clientX-sx,dy=t.clientY-sy;
    if(!dragging&&Math.abs(dx)>12&&Math.abs(dx)>Math.abs(dy)*1.4)dragging=true;
    if(!dragging)return;
    cur=Math.max(0,Math.min(dx,96));
    d.style.transition='none';
    d.style.transform='translateX('+cur+'px)';
    if(cur>54){if(!armed){armed=true;d.classList.add('armed');}}else{if(armed){armed=false;d.classList.remove('armed');}}
  },{passive:true});
  d.addEventListener('touchend',function(){
    if(dragging){
      d.style.transition='transform .18s ease';
      d.style.transform='translateX(0px)';
      if(cur>60)setReply(m);
    }
    dragging=false;armed=false;d.classList.remove('armed');cur=0;
  });
  var c=$('chat');c.appendChild(d);
  while(c.children.length>200)c.removeChild(c.firstChild);
  c.scrollTop=c.scrollHeight;
  return d;
}
function jumpTo(mid){
  var el=document.querySelector('.msg[data-mid="'+mid+'"]');
  if(!el){sys('الرسالة الأصلية مش موجودة');return;}
  try{el.scrollIntoView({block:'center',behavior:'smooth'});}catch(e){el.scrollIntoView();}
  el.classList.add('flash');
  setTimeout(function(){el.classList.remove('flash');},1200);
}
function setReply(m){
  replyTo={mid:m.mid,n:m.n||'',x:m.x||''};
  $('rb-name').textContent=m.n||'';
  $('rb-text').textContent=m.x||'';
  $('replybar').classList.remove('hidden');
  try{if(navigator.vibrate)navigator.vibrate(12);}catch(e){}
}
function clearReply(){replyTo=null;var b=$('replybar');if(b)b.classList.add('hidden');}
function sendChatSnap(){
  try{
    var _s=chatLog.slice(-30).map(function(m){var c={};for(var k in m)c[k]=m[k];if(c.img&&String(c.img).length>20000){delete c.img;c.x=c.x||'استيكر';}return c;});
    pub({t:'cl',msgs:_s});
  }catch(e){}
}
function chatPub(){
  var _snap=chatLog.slice(-30).map(function(m,i,arr){
    if(m.img&&i<arr.length-3){var c={};for(var k in m)c[k]=m[k];delete c.img;if(!c.x)c.x='استيكر';return c;}
    return m;
  });
  var body=JSON.stringify({t:'cl',msgs:_snap});
  for(var j=0;j<mq.length;j++){try{if(mq[j].connected)mq[j].publish(topic+'/chat',body,{qos:0});}catch(e){}}
}

function closeAll(){for(var k=0;k<sources.length;k++){try{sources[k].close();}catch(e){}}sources=[];}

function onMsg(m){
  if(m.u){if(seen['u'+m.u])return;seen['u'+m.u]=1;}
  rxCount++;
  if(m.i!==me.id&&(m.t==='p'||m.t==='h'||m.t==='v'))roomAlive=true;
  if(m.i===me.id)return;
  if(m.t==='p'||m.t==='h'){
    var isNew=!members[m.i];
    members[m.i]={n:m.n||'?',t:now()};
    if(isNew&&m.t==='p'){sys((m.n||'حد')+' دخل الغرفة');if(chatLog.length)sendChatSnap();}
    if(m.t==='h'){if(isHost)sendState();if(isNew&&m.n)sys(m.n+' دخل الغرفة');}
    renderMembers();
    offerXferTo(m.i);
  }else if(m.t==='bye'){
    if(members[m.i]){sys((members[m.i].n||'حد')+' خرج');delete members[m.i];renderMembers();}
  }else if(m.t==='v'){
    applyRemote(m);
  }else if(m.t==='cl'){
    if(m.msgs&&m.msgs.length)mergeChat(m.msgs);
  }else if(m.t==='rtc'){
    if(m.to&&m.to!==me.id)return;
    if(m.offer){rtcIn.off++;answerOffer(m);}else if(m.answer){rtcIn.ans++;var _st=rtc[rtcKey(m.sid,m.i)];if(_st&&_st.pc){try{_st.pc.setRemoteDescription(new RTCSessionDescription(m.answer));}catch(e){}}}
  }else if(m.t==='ice'){
    if(m.to&&m.to!==me.id)return;
    rtcIn.ice++;addIce(m);
  }else if(m.t==='x'){
    roomClosed();
  }else if(m.t==='c'){
    var cm={n:m.n||'?',x:String(m.x||''),mine:false,at:m.at||now(),mid:m.mid||newMid()};
    if(m.img)cm.img=String(m.img);
    var dup=false;for(var di=0;di<chatLog.length;di++){if(chatLog[di].mid===cm.mid){dup=true;break;}}
    if(dup)return;
    if(m.r)cm.r=m.r;
    chatLog.push(cm);
    if(chatLog.length>100)chatLog.shift();
    renderMsg(cm);
  }
}

/* ---------- presence ---------- */
function prune(){var t=now();for(var k in members){if(t-members[k].t>45000)delete members[k];}}
function renderMembers(){prune();var c=1;for(var k in members){if(k!==me.id)c++;}$('mem-count').textContent=c;}

/* ---------- player abstraction ---------- */
function pReady(){
  if(mode==='yt')return ready;
  return !!(vid&&vid.readyState>=1);
}
function pState(){
  if(mode==='yt'){try{return ytPlayer?ytPlayer.getPlayerState():-1;}catch(e){return -1;}}
  if(!vid)return -1;
  if(vid.ended)return 0;
  if(vid.paused)return 2;
  if(vid.readyState<3)return 3;
  return 1;
}
function pTime(){
  if(mode==='yt'){try{return ytPlayer.getCurrentTime()||0;}catch(e){return 0;}}
  return vid?(vid.currentTime||0):0;
}
function pPlay(){
  if(mode==='yt'){try{ytPlayer.playVideo();}catch(e){}return;}
  if(!vid)return;
  var pr=vid.play();
  if(pr&&pr.catch)pr.catch(function(){showTap();});
}
function pPause(){
  if(mode==='yt'){try{ytPlayer.pauseVideo();}catch(e){}return;}
  try{vid.pause();}catch(e){}
}
function pSeek(t){
  if(mode==='yt'){try{ytPlayer.seekTo(t,true);}catch(e){}return;}
  try{vid.currentTime=t;}catch(e){}
}
function showTap(){if(mode==='yt')return;$('tap-play').classList.remove('hidden');}
function hideTap(){$('tap-play').classList.add('hidden');}
function ytWarn(msg){
  var w=$('ytwarn');if(!w)return;
  $('yw-text').textContent=msg;
  var a=$('yw-open');
  if(curKind==='yt'&&curSrc){a.href='https://www.youtube.com/watch?v='+curSrc;a.classList.remove('hidden');}else{a.classList.add('hidden');}
  w.classList.remove('hidden');
}
function ytWarnHide(){var w=$('ytwarn');if(w)w.classList.add('hidden');}
function ytAllow(){try{var fr=document.getElementById('ytframe');if(fr&&fr.tagName==='IFRAME'){fr.setAttribute('allow','autoplay; encrypted-media; fullscreen; picture-in-picture');}}catch(e){}}
var ytErr=false;
function onYtError(c){
  ytErr=true;
  if(c===2||c===5){ytWarn('لينك يوتيوب ده مش شغال — جرب لينك تاني');}
  else if(c===100){ytWarn('الفيديو ده مش موجود أو اتشال من يوتيوب');}
  else{ytWarn('الفيديو ده مقيد بالعمر، يوتيوب مش بيسمح بتشغيله جوه التطبيقات — افتحه على يوتيوب');}
  try{sys('مش عارف أشغل الفيديو ده جوه التطبيق');}catch(e){}
}
function ytHealth(){
  if(mode!=='yt'||!ytPlayer||ytErr)return;
  try{
    var d=ytPlayer.getDuration?ytPlayer.getDuration():0;
    if(!d||d<=0){ytWarn('لو الفيديو ده مقيد بالعمر، يوتيوب مش بيسمح بتشغيله جوه التطبيقات — افتحه على يوتيوب');}
  }catch(e){}
}

function teardown(){
  try{if(hls){hls.destroy();}}catch(e){}hls=null;
  try{if(vid){vid.pause();vid.removeAttribute('src');vid.load();vid.parentNode&&vid.parentNode.removeChild(vid);}}catch(e){}
  vid=null;
  try{if(ytPlayer&&ytPlayer.destroy){ytPlayer.destroy();}}catch(e){}
  ytPlayer=null;ready=false;
  try{ytWarnHide();}catch(e){}
  var f=$('ytframe');if(f&&f.parentNode)f.parentNode.removeChild(f);
}

function loadSource(kind,src,pos,play){
  curKind=kind;curSrc=src;lastSrcAt=now();
  var sb=$('seekbar'); if(sb)sb.classList.remove('hidden');
  if(code)recordRoom(code,roomTitle());
  localPlay=String(src).indexOf('blob:')===0;
  $('placeholder').classList.add('hidden');
  if(kind==='yt')startYT(src,pos,play);
  else startFile(src,pos,play);
  lastT=pos||0;lastAt=now();dirty=false;
}

function startYT(id,pos,play){
  if(mode!=='yt'){teardown();mode='yt';}
  if(ytPlayer&&ready){
    try{ytPlayer.loadVideoById({videoId:id,startSeconds:pos||0});}catch(e){}
    if(play){setTimeout(function(){pPlay();},600);}else{setTimeout(function(){pPause();},900);}
    return;
  }
  if(ytPlayer)return;
  if(!window.YT||!window.YT.Player){setTimeout(function(){startYT(id,pos,play);},400);return;}
  var host=document.createElement('div');host.id='ytframe';
  $('player-box').insertBefore(host,$('placeholder').nextSibling);
  ytWarnHide();ytErr=false;
  ytPlayer=new YT.Player('ytframe',{
    videoId:id,
    playerVars:{autoplay:play?1:0,start:Math.floor(pos||0),playsinline:1,rel:0,modestbranding:1,hl:'ar',cc_lang_pref:'ar',origin:location.origin},
    events:{
      onReady:function(){ready=true;if(pos>0){try{ytPlayer.seekTo(pos,true);}catch(e){}}
        ytAllow();
        if(play){try{ytPlayer.playVideo();}catch(e){}}
        if(pending){var p=pending;pending=null;applyRemote(p);}
        setTimeout(checkAutoplay,2000);
        setTimeout(ytHealth,9000);},
      onStateChange:function(ev){if(ev.data===1)ytWarnHide();onState(ev.data);},
      onError:function(ev){onYtError(ev.data);}
    }
  });
  ytAllow();
  setTimeout(ytAllow,600);
  setTimeout(ytAllow,2500);
}

function startFile(url,pos,play){
  if(String(url).indexOf('xfer:')===0){
    var _sid=String(url).slice(5);
    var _x=xfers[_sid];
    if(_x&&_x.url){realStartFile(_x.url,pos,play);return;}
    pendingXfer={sid:_sid,pos:pos,play:play};
    sys('الفيديو ده اتبعت من موبايل حد تاني — بستناه…');
    return;
  }
  if(String(url).indexOf('blob:')===0){realStartFile(url,pos,play);return;}
  if(window.SawaBridge){
    try{
      var lu=window.SawaBridge.localUrl(url);
      if(lu){localPlay=true;realStartFile(lu,pos,play);return;}
    }catch(e){}
  }
  get('meta',url).then(function(m){
    if(m&&m.kind==='hls'){
      cachedHlsUrl(url,m).then(function(bu){
        if(bu){localPlay=true;realStartFile(bu,pos,play);}
        else{autoCache('hls',url);realStartFile(url,pos,play);}
      });
      return;
    }
    if(m&&m.kind==='file'){
      get('files',url).then(function(b){
        if(b){localPlay=true;realStartFile(URL.createObjectURL(b),pos,play);}
        else{autoCache('file',url);realStartFile(url,pos,play);}
      });
      return;
    }
    autoCache(/\.m3u8(\?|#|$)/i.test(url)?'hls':'file',url);
    realStartFile(url,pos,play);
  }).catch(function(){realStartFile(url,pos,play);});
}
function realStartFile(url,pos,play){
  if(mode!=='html'||!vid){teardown();mode='html';
    var v=document.createElement('video');
    v.id='vplayer';v.setAttribute('playsinline','');v.setAttribute('controls','');
    v.style.cssText='position:absolute;inset:0;width:100%;height:100%;background:#000';
    $('player-box').insertBefore(v,$('placeholder').nextSibling);
    vid=v;
    v.addEventListener('play',function(){onState(1);});
    v.addEventListener('pause',function(){onState(2);});
    v.addEventListener('seeked',function(){if(now()<suppressUntil)return;pubState();});
    v.addEventListener('error',function(){sys('مش قادر أشغل اللينك ده');});
    v.addEventListener('loadedmetadata',function(){if(pos>0){try{v.currentTime=pos;}catch(e){}}if(play)pPlay();});
  }
  ready=true;
  try{if(hls){hls.destroy();}}catch(e){}hls=null;
  var isHls=/\.m3u8(\?|#|$)/i.test(url);
  if(isHls&&window.Hls&&window.Hls.isSupported()){
    hls=new window.Hls({enableWorker:true});
    hls.loadSource(url);hls.attachMedia(vid);
    hls.on(window.Hls.Events.ERROR,function(e,d){
      if(d&&d.fatal){
        if(d.type==='networkError'){sys('السيرفر رافض يشغل اللينك ده');}
        else{sys('اللينك ده مش شغال');}
      }
    });
  }else{
    vid.src=url;
  }
  if(pos>0){setTimeout(function(){try{vid.currentTime=pos;}catch(e){}},800);}
  if(play){pPlay();setTimeout(checkAutoplay,2500);}
}

function checkAutoplay(){
  if(mode==='yt'){hideTap();return;}
  var st=pState();
  if(st!==1&&st!==3)showTap();else hideTap();
}
function onState(st){
  if(now()<suppressUntil)return;
  if(st===1||st===2){
    pubState();
    lastT=pTime();lastAt=now();
    if(st===1)hideTap();
  }
}
function pubState(){
  if(localPlay)return;
  if(!joinedState)return;
  var body=JSON.stringify({t:'v',kind:curKind,src:curSrc,pos:pTime(),play:pState()===1,at:now(),i:me.id,n:me.name,u:me.id+'-'+(++seq)});
  for(var j=0;j<mq.length;j++){try{if(mq[j].connected)mq[j].publish(topic+'/state',body,{qos:0,retain:true});}catch(e){}}
  for(var k=0;k<HOSTS.length;k++){try{fetch(HOSTS[k]+'/'+topic,{method:'POST',body:body}).catch(function(){});}catch(e){}}
}
function sendState(){if(!pReady()||!curSrc)return;pubState();}

function calcPos(m){
  var skew=now()-(m.at||now());
  var pos=(m.pos||0);
  if(m.play&&Math.abs(skew)<8000)pos+=skew/1000;
  return pos;
}
function applyRemote(m){
  if(!m.src)return;
  joinedState=true;
  if(m.src!==curSrc||m.kind!==curKind){
    if((m.at||0)<lastSrcAt-1500)return;
    pending=null;
    suppressUntil=now()+4000;
    loadSource(m.kind,m.src,m.pos,m.play);
    lastSrcAt=m.at||now();
    var target=calcPos(m),tries=0;
    var iv=setInterval(function(){
      tries++;
      if(pReady()||tries>24){
        clearInterval(iv);
        suppressUntil=now()+1800;
        pSeek(target);
        if(m.play)pPlay();else pPause();
        lastT=target;lastAt=now();dirty=false;
      }
    },250);
    return;
  }
  if(!pReady()){pending=m;return;}
  suppressUntil=now()+1800;
  var pos=calcPos(m);
  if(Math.abs(pTime()-pos)>0.9)pSeek(pos);
  var st=pState();
  if(m.play&&st!==1)pPlay();
  if(!m.play&&st===1)pPause();
  lastT=pos;lastAt=now();dirty=false;
}

function roomClosed(){
  var c=code;
  sys('الغرفة اتقفلت');
  removeRoom(c);
  leaveRoom();
  showHome();
}
function closeRoom(){
  if(!code)return;
  var ok=true;
  try{ok=confirm('تقفل الغرفة؟ مش هتفتح تاني لأي حد معاها الكود.');}catch(e){ok=true;}
  if(!ok)return;
  var c=code;
  var body=JSON.stringify({t:'x',at:now(),i:me.id,n:me.name,u:me.id+'-'+(++seq)});
  for(var j=0;j<mq.length;j++){try{if(mq[j].connected)mq[j].publish(topic+'/state',body,{qos:0,retain:true});}catch(e){}}
  for(var k=0;k<HOSTS.length;k++){try{fetch(HOSTS[k]+'/'+topic,{method:'POST',body:body}).catch(function(){});}catch(e){}}
  removeRoom(c);
  leaveRoom();
  showHome();
}
function seekBy(d){
  if(!curSrc)return;
  var t=Math.max(0,(pTime()||0)+d);
  suppressUntil=now()+1200;
  pSeek(t);
  lastT=t;lastAt=now();dirty=false;
  setTimeout(function(){pubState();},300);
  setTimeout(function(){pubState();},1300);
}

/* ---------- phone video transfer (WebRTC) ---------- */
var xfers={},rtc={},pendingXfer=null,xferDone={},rtcIn={off:0,ans:0,ice:0,err:''};
var RTC_CFG={iceServers:[{urls:'stun:stun.l.google.com:19302'},{urls:'stun:stun1.l.google.com:19302'}]};
var TURN_ENDPOINT='';
var iceReady=null;
function loadIce(){
  if(iceReady)return iceReady;
  iceReady=new Promise(function(res){
    if(!TURN_ENDPOINT){res(RTC_CFG.iceServers);return;}
    fetch(TURN_ENDPOINT).then(function(r){return r.json();}).then(function(d){
      var list=(d&&d.iceServers)||[];
      if(list.length)RTC_CFG.iceServers=RTC_CFG.iceServers.concat(list);
      res(RTC_CFG.iceServers);
    }).catch(function(){res(RTC_CFG.iceServers);});
  });
  return iceReady;
}
function offerTo(pid,sid,file){loadIce().then(function(){offerTo2(pid,sid,file);});}
function answerOffer(m){loadIce().then(function(){answerOffer2(m);});}
function rtcKey(sid,peer){return sid+'@'+peer;}
function newSid(){return 'x'+Date.now().toString(36)+Math.floor(Math.random()*999);}
function peerIds(){var out=[];for(var k in members){if(k!==me.id)out.push(k);}return out;}
function shareLocalVideo(file){
  var sid=newSid();
  var url=URL.createObjectURL(file);
  xfers[sid]={url:url,name:file.name,size:file.size,file:file};
  var peers=peerIds();
  loadSource('file','xfer:'+sid,0,true);
  sys('بشتغل من الموبايل: '+file.name);
  if(!peers.length)return;
  sys('بنقل الفيديو للغرفة ('+fmtSize(file.size)+')…');
  peers.forEach(function(pid){offerTo(pid,sid,file);});
}
function offerXferTo(pid){
  try{
    if(!curSrc||String(curSrc).indexOf('xfer:')!==0)return;
    var sid=String(curSrc).slice(5);
    var x=xfers[sid];
    if(!x||!x.file)return;
    if(rtc[rtcKey(sid,pid)])return;
    if(xferDone[rtcKey(sid,pid)])return;
    sys('بنبعت الفيديو للي دخل جديد…');
    offerTo(pid,sid,x.file);
  }catch(e){}
}
function fmtSize(n){
  try{
    if(n>1024*1024*1024)return (n/1073741824).toFixed(1)+' جيجا';
    if(n>1024*1024)return Math.round(n/1048576)+' ميجا';
    return Math.round(n/1024)+' كيلو';
  }catch(e){return '';}
}
function connPath(pc,cb){
  try{
    pc.getStats(null).then(function(s){
      var pairs={},cands={},sel=null;
      s.forEach(function(r){
        if(r.type==='candidate-pair')pairs[r.id]=r;
        else if(r.type==='local-candidate')cands[r.id]=r;
      });
      for(var k in pairs){if(pairs[k].selected||pairs[k].state==='succeeded'){sel=pairs[k];break;}}
      var t='';
      if(sel&&cands[sel.localCandidateId])t=cands[sel.localCandidateId].candidateType||'';
      cb(t);
    }).catch(function(){cb('');});
  }catch(e){cb('');}
}
function pathName(t){
  if(t==='relay')return 'عن طريق سيرفر TURN';
  if(t==='srflx'||t==='prflx')return 'مباشر (STUN)';
  if(t==='host')return 'مباشر';
  return 'اتصال';
}
function offerTo2(pid,sid,file){
  try{
    var pc=new RTCPeerConnection(RTC_CFG);
    var st={pc:pc,sid:sid,peer:pid,file:file,sent:0,role:'send'};
    rtc[rtcKey(sid,pid)]=st;
    var dc=pc.createDataChannel('f',{ordered:true});
    st.dc=dc;
    dc.binaryType='arraybuffer';
    dc.bufferedAmountLowThreshold=1048576;
    dc.onopen=function(){st.open=true;connPath(pc,function(t){sys('النقل بدأ — '+pathName(t));});streamFile(st);};
    dc.onclose=function(){try{pc.close();}catch(e){}delete rtc[rtcKey(sid,pid)];};
    pc.onicecandidate=function(e){if(e.candidate)pub({t:'ice',to:pid,sid:sid,c:e.candidate});};
    pc.createOffer().then(function(o){return pc.setLocalDescription(o);}).then(function(){
      pub({t:'rtc',to:pid,sid:sid,offer:{type:pc.localDescription.type,sdp:pc.localDescription.sdp},name:file.name,size:file.size,ftype:file.type||'video/mp4'});
    }).catch(function(){});
    setTimeout(function(){
      if(!st.open&&st.sent===0){
        try{delete rtc[rtcKey(sid,pid)];}catch(e){}
        sys('مش قادر أنقل الفيديو للغرفة — جرب تعمل الغرفة على نفس الواي فاي، أو ابعت اللينك بدل الملف.');
      }
    },15000);
  }catch(e){}
}
function streamFile(st){
  var CH=16384;
  function pump(){
    try{
      while(st.sent<st.file.size){
        if(st.dc.bufferedAmount>4194304){
          st.dc.onbufferedamountlow=function(){st.dc.onbufferedamountlow=null;pump();};
          return;
        }
        var end=Math.min(st.sent+CH,st.file.size);
        st.dc.send(st.file.slice(st.sent,end));
        st.sent=end;
        if(st.sent>=st.file.size)xferDone[rtcKey(st.sid,st.peer)]=1;
      }
    }catch(e){}
  }
  pump();
}
function answerOffer2(m){
  try{
    var pc=new RTCPeerConnection(RTC_CFG);
    var st={pc:pc,sid:m.sid,peer:m.i,chunks:[],got:0,size:m.size||0,name:m.name||'فيديو',ftype:m.ftype||'video/mp4',role:'recv'};
    rtc[rtcKey(m.sid,m.i)]=st;
    pc.onicecandidate=function(e){if(e.candidate)pub({t:'ice',to:m.i,sid:m.sid,c:e.candidate});};
    pc.ondatachannel=function(ev){
      var dc=ev.channel;st.dc=dc;dc.binaryType='arraybuffer';
      sys((m.n||'حد')+' بيبعت فيديو ('+fmtSize(st.size)+')…');
      connPath(pc,function(t){if(t)sys('طريق النقل: '+pathName(t));});
      dc.onmessage=function(e){
        try{
          st.chunks.push(e.data);st.got+=(e.data.byteLength||e.data.size||0);
          var pct=st.size?Math.min(100,Math.floor(st.got*100/st.size)):0;
          if(pct>=st.lastPct0+10||pct===100){st.lastPct0=pct;sys('بيتنقل '+pct+'%');}
          if(st.size&&st.got>=st.size)finishXfer(st,m);
        }catch(x){}
      };
    };
    pc.setRemoteDescription(new RTCSessionDescription(m.offer)).then(function(){return pc.createAnswer();}).then(function(ans){return pc.setLocalDescription(ans);}).then(function(){
      pub({t:'rtc',to:m.i,sid:m.sid,answer:{type:pc.localDescription.type,sdp:pc.localDescription.sdp}});
    }).catch(function(){});
  }catch(e){}
}
function finishXfer(st,m){
  if(st.done)return;st.done=true;
  try{
    var blob=new Blob(st.chunks,{type:st.ftype});
    var url=URL.createObjectURL(blob);
    xfers[st.sid]={url:url,name:st.name,size:st.size};
    sys('وصل الفيديو: '+st.name);
    try{st.pc.close();}catch(e){}
    if(pendingXfer&&pendingXfer.sid===st.sid){
      var p=pendingXfer;pendingXfer=null;
      realStartFile(url,p.pos,p.play);
    }
  }catch(e){}
}
function addIce(m){
  var st=rtc[rtcKey(m.sid,m.i)];
  if(st&&st.pc){try{st.pc.addIceCandidate(new RTCIceCandidate(m.c));}catch(e){}}
}

/* ---------- upload a video once, share the link ---------- */
var UP_URL='https://litterbox.'+'catbox'+'.moe/resources/internals/api.php';
function uploadAndShare(file){
  if(!code){sys('ادخل غرفة الأول');return;}
  if(file.size>1024*1024*1024){sys('الملف أكبر من ١ جيجا — الطريقة دي بتقبل لحد ١ جيجا.');return;}
  sys('برفع الفيديو ('+fmtSize(file.size)+')… هيفضل شغال بعد كده ٣ أيام، وأي حد معاه اللينك يقدر يفتحه.');
  var fd=new FormData();
  fd.append('reqtype','fileupload');
  fd.append('time','72h');
  fd.append('userhash','');
  fd.append('fileToUpload',file,file.name||'video.mp4');
  var xhr=new XMLHttpRequest();
  var lastPct=-1;
  xhr.upload.onprogress=function(e){
    if(!e.lengthComputable)return;
    var pct=Math.floor(e.loaded*100/e.total);
    if(pct>=lastPct+10||pct===100){lastPct=pct;sys('بيرفع '+pct+'%');}
  };
  xhr.onload=function(){
    var t=(xhr.responseText||'').trim();
    if(xhr.status===200&&/^https?:\/\//.test(t)){
      sys('اترفع خلاص. اللينك مؤقت (٣ أيام) وأي حد معاه يقدر يفتحه.');
      loadSource('file',t,0,true);
      try{pubState();}catch(e){}
    }else{
      sys('الرفع مشي — جرب تاني، أو استخدم النقل المباشر بين الجهازين.');
    }
  };
  xhr.onerror=function(){sys('الرفع مشي — جرب تاني، أو استخدم النقل المباشر بين الجهازين.');};
  xhr.open('POST',UP_URL,true);
  xhr.send(fd);
}

/* ---------- stickers ---------- */
function loadStickers(){
  return idb().then(function(db){
    return new Promise(function(res){
      if(!db){res([]);return;}
      try{
        var t=db.transaction('stickers','readonly');var st=t.objectStore('stickers');var out=[];
        st.openCursor().onsuccess=function(e){var c=e.target.result;if(c){out.push(c.value);c.continue();}else{res(out);}};
      }catch(e){res([]);}
    });
  });
}
function shrink(file){
  return new Promise(function(res){
    try{
      var fr=new FileReader();
      fr.onload=function(){
        var img=new Image();
        img.onload=function(){
          try{
            var max=320,w=img.width,h=img.height;
            var sc=Math.min(1,max/Math.max(w,h));
            w=Math.round(w*sc);h=Math.round(h*sc);
            var cv=document.createElement('canvas');cv.width=w;cv.height=h;
            cv.getContext('2d').drawImage(img,0,0,w,h);
            var d=cv.toDataURL('image/webp',0.82);
            if(d.indexOf('data:image/webp')!==0)d=cv.toDataURL('image/png');
            res(d);
          }catch(e){res(null);}
        };
        img.onerror=function(){res(null);};
        img.src=fr.result;
      };
      fr.onerror=function(){res(null);};
      fr.readAsDataURL(file);
    }catch(e){res(null);}
  });
}
function guessType(name,type){
  if(type&&/^image\//.test(type))return type;
  var n=String(name||'').toLowerCase();
  if(/\.webp$/.test(n))return 'image/webp';
  if(/\.png$/.test(n))return 'image/png';
  if(/\.jpe?g$/.test(n))return 'image/jpeg';
  if(/\.gif$/.test(n))return 'image/gif';
  if(/\.avif$/.test(n))return 'image/avif';
  if(/\.bmp$/.test(n))return 'image/bmp';
  return type||'';
}
function isImageFile(f){
  return !!(guessType(f.name,f.type)&&/^image\//.test(guessType(f.name,f.type)));
}
function readBuf(file){
  return new Promise(function(res){
    try{var fr=new FileReader();fr.onload=function(){res(fr.result);};fr.onerror=function(){res(null);};fr.readAsArrayBuffer(file);}catch(e){res(null);}
  });
}
function bufB64(buf){
  var u=new Uint8Array(buf),s='',CH=0x8000;
  for(var i=0;i<u.length;i+=CH){s+=String.fromCharCode.apply(null,u.subarray(i,i+CH));}
  return btoa(s);
}
function shrink(file){
  var mt=guessType(file.name,file.type);
  return readBuf(file).then(function(buf){
    if(!buf)return null;
    var blob=new Blob([buf],{type:mt||'application/octet-stream'});
    var url=URL.createObjectURL(blob);
    return new Promise(function(res){
      var img=new Image(),done=false;
      function fb(){
        if(done)return;done=true;
        try{URL.revokeObjectURL(url);}catch(e){}
        if(mt&&/^image\//.test(mt))res('data:'+mt+';base64,'+bufB64(buf));
        else res(null);
      }
      img.onload=function(){
        if(done)return;done=true;
        try{
          var max=320,w=img.width||1,h=img.height||1;
          var sc=Math.min(1,max/Math.max(w,h));
          w=Math.max(1,Math.round(w*sc));h=Math.max(1,Math.round(h*sc));
          var cv=document.createElement('canvas');cv.width=w;cv.height=h;
          cv.getContext('2d').drawImage(img,0,0,w,h);
          var d=cv.toDataURL('image/webp',0.82);
          if(d.indexOf('data:image/webp')!==0)d=cv.toDataURL('image/png');
          try{URL.revokeObjectURL(url);}catch(e){}
          res(d);
        }catch(e){fb();}
      };
      img.onerror=function(){fb();};
      img.src=url;
      setTimeout(function(){if(!done)fb();},8000);
    });
  });
}
function addStickerFiles(files){
  var arr=[];for(var i=0;i<files.length;i++)arr.push(files[i]);
  if(!arr.length)return Promise.resolve();
  var imgs=arr.filter(isImageFile);
  var skipped=arr.filter(function(f){return !isImageFile(f);});
  if(skipped.length){
    sys('مرفض: '+skipped.slice(0,3).map(function(f){return (f.name||'ملف')+(f.type?' ('+f.type+')':'');}).join(', ')+' — مش صورة معروفة');
  }
  if(!imgs.length)return Promise.resolve();
  sys('بيتضاف '+imgs.length+' استيكر…');
  var chain=Promise.resolve(),ok=0,fail=[];
  imgs.forEach(function(f){
    chain=chain.then(function(){
      return shrink(f).then(function(u){
        if(!u){fail.push(f.name||'ملف');return null;}
        var id='st'+Date.now()+Math.floor(Math.random()*9999);
        return put('stickers',id,{id:id,img:u,at:Date.now()}).then(function(r){if(r)ok++;});
      });
    });
  });
  return chain.then(function(){
    if(ok)sys('اتضاف '+ok+' استيكر');
    if(fail.length)sys('مش عارف أقرا: '+fail.slice(0,3).join(', '));
    renderStickers();
  });
}
function renderStickers(){
  loadStickers().then(function(list){
    var box=$('stklist');if(!box)return;
    box.innerHTML='';
    if(!list.length){
      box.innerHTML='<div class="stk-empty">مفيش استيكرات لسه — دوس «إضافة» واختار صور من موبايلك (أو من فولدر استيكرات واتساب).</div>';
      return;
    }
    list.sort(function(a,b){return (a.at||0)-(b.at||0);});
    list.forEach(function(s){
      var d=document.createElement('div');d.className='stk-item';
      var im=document.createElement('img');im.src=s.img;
      im.onclick=function(){sendSticker(s.img);hideStk();};
      var x=document.createElement('button');x.className='stk-del';x.textContent='✕';
      x.onclick=function(ev){ev.stopPropagation();del('stickers',s.id).then(renderStickers);};
      d.appendChild(im);d.appendChild(x);box.appendChild(d);
    });
  });
}
function hideStk(){var p=$('stkpanel');if(p)p.classList.add('hidden');}
function sendSticker(url){
  var m={n:me.name,x:'',img:url,mine:true,at:now(),mid:newMid()};
  if(replyTo)m.r={mid:replyTo.mid,n:replyTo.n,x:replyTo.x||'استيكر'};
  chatLog.push(m);if(chatLog.length>100)chatLog.shift();
  renderMsg(m);saveState();chatPub();
  pub({t:'c',x:'',img:url,mid:m.mid,r:m.r});
  clearReply();
}

/* ---------- chat ---------- */
function addChat(who,text,mine,extra){
  var m={n:who,x:text,mine:!!mine,at:now(),mid:newMid()};
  if(extra&&extra.r)m.r=extra.r;
  chatLog.push(m);
  if(chatLog.length>100)chatLog.shift();
  renderMsg(m);
  saveState();
  return m;
}
function sys(text){
  var d=document.createElement('div');d.className='sys';d.textContent=text;
  var c=$('chat');c.appendChild(d);
  while(c.children.length>200)c.removeChild(c.firstChild);
  c.scrollTop=c.scrollHeight;
}


/* ---------- offline store ---------- */
var DB=null;
function idb(){
  return new Promise(function(res){
    if(DB){res(DB);return;}
    try{
      var r=indexedDB.open('sawa_store',2);
      r.onupgradeneeded=function(){var db=r.result;if(!db.objectStoreNames.contains('files'))db.createObjectStore('files');if(!db.objectStoreNames.contains('meta'))db.createObjectStore('meta');if(!db.objectStoreNames.contains('stickers'))db.createObjectStore('stickers');};
      r.onsuccess=function(){DB=r.result;res(DB);};
      r.onerror=function(){res(null);};
    }catch(e){res(null);}
  });
}
function put(store,key,val){return idb().then(function(db){return new Promise(function(res){if(!db){res(false);return;}try{var t=db.transaction(store,'readwrite');t.objectStore(store).put(val,key);t.oncomplete=function(){res(true);};t.onerror=function(){res(false);};}catch(e){res(false);}});});}
function get(store,key){return idb().then(function(db){return new Promise(function(res){if(!db){res(null);return;}try{var t=db.transaction(store,'readonly');var q=t.objectStore(store).get(key);q.onsuccess=function(){res(q.result||null);};q.onerror=function(){res(null);};}catch(e){res(null);}});});}
function del(store,key){return idb().then(function(db){return new Promise(function(res){if(!db){res(false);return;}try{var t=db.transaction(store,'readwrite');t.objectStore(store).delete(key);t.oncomplete=function(){res(true);};}catch(e){res(false);}});});}
function metas(){return idb().then(function(db){return new Promise(function(res){if(!db){res([]);return;}try{var t=db.transaction('meta','readonly');var st=t.objectStore('meta');var out=[];st.openCursor().onsuccess=function(e){var c=e.target.result;if(c){out.push(c.value);c.continue();}else{res(out);}};}catch(e){res([]);}});});}

function shortName(m){
  try{
    if(m.kind==='hls')return 'بث محفوظ — '+new URL(m.key).host;
    var u=new URL(m.key);var p=u.pathname.split('/').filter(Boolean).pop()||u.host;
    return decodeURIComponent(p);
  }catch(e){return 'فيديو';}
}
function markSaved(url,kind){
  try{
    var a=JSON.parse(localStorage.getItem('sawa_saved')||'[]');
    for(var i=0;i<a.length;i++){if(a[i].url===url)return;}
    a.push({url:url,kind:kind,at:now()});
    localStorage.setItem('sawa_saved',JSON.stringify(a));
  }catch(e){}
}
function bridgeList(){
  var out=[];
  try{
    var a=JSON.parse(localStorage.getItem('sawa_saved')||'[]');
    for(var i=0;i<a.length;i++){
      var st='';
      try{st=window.SawaBridge?window.SawaBridge.status(a[i].url):'';}catch(e){st='';}
      if(st==='done')out.push({key:a[i].url,kind:a[i].kind,title:a[i].url,size:0,at:a[i].at||0,bridge:true});
    }
  }catch(e){}
  return out;
}
function autoCache(kind,url){
  if(!url||/^blob:/.test(url))return;
  if(window.SawaBridge){
    try{window.SawaBridge.cache(url);markSaved(url,kind);}catch(e){}
    return;
  }
  get('meta',url).then(function(m){
    if(m)return;
    var job;
    if(kind==='hls'){job=saveHls(url);}
    else{job=downloadBlob(url).then(function(b){return put('files',url,b).then(function(){return put('meta',url,{key:url,kind:'file',title:url,size:b.size,at:now()});});});}
    job.catch(function(){});
  });
}
function downloadBlob(url){
  return fetch(url).then(function(r){
    if(!r.ok)throw new Error('bad status');
    if(!r.body||!r.body.getReader)return r.blob();
    var reader=r.body.getReader(),chunks=[],got=0,last=0;
    function pump(){
      return reader.read().then(function(res){
        if(res.done)return new Blob(chunks,{type:r.headers.get('content-type')||'video/mp4'});
        chunks.push(res.value);got+=res.value.length;
        last=got;
        return pump();
      });
    }
    return pump();
  });
}
function saveHls(url){
  return fetch(url).then(function(r){return r.text();}).then(function(text){
    var segs=[];
    text.split('\n').forEach(function(l){var t=l.trim();if(t&&t.charAt(0)!=='#')segs.push(new URL(t,url).href);});
    var i=0;
    function next(){
      if(i>=segs.length){return put('meta',url,{key:url,kind:'hls',title:url,size:0,playlist:text,at:now()});}
      var s=segs[i++];
      return get('files',s).then(function(ex){
        if(ex)return;
        return fetch(s).then(function(r){return r.blob();}).then(function(b){return put('files',s,b);});
      }).then(next);
    }
    return next();
  });
}
function cachedHlsUrl(key,m){
  var text=(m&&m.playlist)||'';
  if(!text)return Promise.resolve(null);
  var segs=[];
  text.split('\n').forEach(function(l){var t=l.trim();if(t&&t.charAt(0)!=='#')segs.push(t);});
  var i=0;
  function step(){
    if(i>=segs.length)return Promise.resolve(URL.createObjectURL(new Blob([text],{type:'application/vnd.apple.mpegurl'})));
    var line=segs[i++];
    var abs=new URL(line,key).href;
    return get('files',abs).then(function(b){
      if(b)text=text.split(line).join(URL.createObjectURL(b));
      return step();
    });
  }
  return step().catch(function(){return null;});
}
function playSaved(key){
  if(window.SawaBridge){
    try{
      var lu=window.SawaBridge.localUrl(key);
      if(lu){$('scr-saved').classList.add('hidden');$('scr-room').classList.remove('hidden');loadSource('file',lu,0,true);return;}
    }catch(e){}
  }
  get('meta',key).then(function(m){
    if(!m){sys('مش موجود');return;}
    $('scr-saved').classList.add('hidden');
    $('scr-room').classList.remove('hidden');
    if(m.kind==='file'){
      return get('files',key).then(function(blob){
        if(!blob){sys('الملف مش موجود');return;}
        loadSource('file',URL.createObjectURL(blob),0,true);
      });
    }
    return cachedHlsUrl(key,m).then(function(bu){
      if(bu)loadSource('hls',bu,0,true);
    });
  });
}
function renderSaved(){
  $('scr-start').classList.add('hidden');
  $('scr-saved').classList.remove('hidden');
  Promise.all([metas()]).then(function(r){
    var list=r[0].concat(bridgeList());
    list.sort(function(a,b){return (b.at||0)-(a.at||0);});
    var c=$('savedlist');c.innerHTML='';
    if(!list.length){c.innerHTML='<div class="sys">مفيش حاجة محفوظة</div>';}
    list.forEach(function(m){
      var d=document.createElement('div');d.className='item';
      d.innerHTML='<div class="t">'+esc(shortName(m))+'</div><div class="m">'+esc((m.kind==='hls'?'بث HLS':'فيديو')+(m.size?' • '+(Math.round(m.size/104857.6)/10)+' ميجا':''))+'</div>'+
        '<div class="row"><button class="play">شغّل</button><button class="del">مسح</button></div>';
      d.querySelector('.play').onclick=function(){playSaved(m.key);};
      d.querySelector('.del').onclick=function(){del('meta',m.key).then(function(){renderSaved();});};
      c.appendChild(d);
    });
    if(navigator.storage&&navigator.storage.estimate){
      navigator.storage.estimate().then(function(e){$('saved-size').textContent='المستخدم: '+Math.round((e.usage||0)/1048576)+' ميجا';});
    }
  });
}


/* ---------- local persistence ---------- */
function saveState(){
  try{
    if(!code)return;
    var st={room:code,at:now(),chat:chatLog.slice(-80),pos:Math.round(pTime()||0),play:false,
            src:localPlay?null:curSrc,kind:localPlay?null:curKind};
    localStorage.setItem('sawa_state',JSON.stringify(st));
  }catch(e){}
}
function restoreLocal(){
  var raw='';
  try{raw=localStorage.getItem('sawa_state')||'';}catch(e){return;}
  if(!raw)return;
  var st;
  try{st=JSON.parse(raw);}catch(e){return;}
  if(!st||st.room!==code)return;
  (st.chat||[]).forEach(function(m){chatLog.push(m);addChatNoSave(m.n,m.x,m.mine);});
  if(st.src&&st.kind){
    loadSource(st.kind,st.src,st.pos||0,false);
    sys('رجعت الغرفة زي ما سيبتها');
  }
}
function addChatNoSave(who,text,mine){
  renderMsg({n:who,x:text,mine:mine,at:now(),mid:newMid()});
}


/* ---------- saved rooms + name ---------- */
function getRooms(){
  try{return JSON.parse(localStorage.getItem('sawa_rooms')||'[]');}catch(e){return [];}
}
function saveRooms(a){try{localStorage.setItem('sawa_rooms',JSON.stringify(a.slice(0,5)));}catch(e){}}
function roomTitle(){
  if(!curSrc)return '';
  if(curKind==='yt')return 'يوتيوب: '+curSrc;
  try{var u=new URL(curSrc);return (u.hostname||'')+(u.pathname.length>1?u.pathname:'');}catch(e){return String(curSrc).slice(0,40);}
}
function recordRoom(c,title){
  if(!c)return;
  var a=getRooms(),i;
  for(i=0;i<a.length;i++){if(a[i].code===c){a[i].at=now();if(title)a[i].title=title;if(roomKey)a[i].key=roomKey;break;}}
  if(i>=a.length)a.unshift({code:c,at:now(),title:title||'',key:roomKey||''});
  a.sort(function(x,y){return (y.at||0)-(x.at||0);});
  saveRooms(a);
  try{localStorage.setItem('sawa_last',c);}catch(e){}
}
function removeRoom(c){
  var a=getRooms().filter(function(r){return r.code!==c;});
  saveRooms(a);
  try{if(localStorage.getItem('sawa_last')===c)localStorage.removeItem('sawa_last');}catch(e){}
  try{if(localStorage.getItem('sawa_room')===c)localStorage.removeItem('sawa_room');}catch(e){}
  if(!$('scr-room')||$('scr-room').classList.contains('hidden'))renderRooms();
}
function ago(t){
  var d=Math.max(0,now()-(t||0))/1000;
  if(d<60)return 'الآن';
  if(d<3600)return 'من '+Math.floor(d/60)+' دقيقة';
  if(d<86400)return 'من '+Math.floor(d/3600)+' ساعة';
  return 'من '+Math.floor(d/86400)+' يوم';
}
function showHome(){
  $('scr-start').classList.remove('hidden');
  $('scr-room').classList.add('hidden');
  $('scr-saved').classList.add('hidden');
  try{var ve=document.getElementById('ver');if(ve)ve.textContent='نسخة '+APP_V;}catch(e){}
  var nm='';
  try{nm=localStorage.getItem('sawa_name')||'';}catch(e){}
  if(!nm){$('firstrun').classList.remove('hidden');$('home').classList.add('hidden');return;}
  me.name=nm;
  $('firstrun').classList.add('hidden');
  $('home').classList.remove('hidden');
  $('hi-name').textContent=nm;
  renderRooms();
}
function renderRooms(){
  var a=getRooms();
  var last=$('lastcard'),list=$('roomlist'),sec=$('roomssec');
  last.innerHTML='';list.innerHTML='';
  if(!a.length){sec.classList.add('hidden');return;}
  function card(r,isLast){
    var d=document.createElement('div');
    d.className='card'+(isLast?' last':'');
    d.innerHTML='<div class="c-top"><div class="c-code">'+esc(r.code)+'</div><div class="c-when">'+esc(ago(r.at))+'</div></div>'+
      (r.title?'<div class="c-title">'+esc(r.title)+'</div>':'')+
      '<div class="c-go">'+(isLast?'دوس تدخل آخر جلسة':'دوس تدخل الغرفة')+'</div>';
    d.onclick=function(){enterRoom(r.code,false,r.key||'');};
    var x=document.createElement('button');
    x.className='cardel';x.textContent='✕';
    x.onclick=function(ev){ev.stopPropagation();removeRoom(r.code);renderRooms();};
    d.appendChild(x);
    return d;
  }
  last.appendChild(card(a[0],true));
  if(a.length>1){
    sec.classList.remove('hidden');
    for(var i=1;i<a.length;i++)list.appendChild(card(a[i],false));
  }else{sec.classList.add('hidden');}
}

/* ---------- input parsing ---------- */
function parseInput(u){
  u=String(u||'').trim();
  if(!u)return null;
  var yt=u.match(/(?:youtu\.be\/|[?&]v=|\/embed\/|\/shorts\/|\/live\/)([A-Za-z0-9_-]{11})/);
  if(yt)return {kind:'yt',src:yt[1]};
  if(/^[A-Za-z0-9_-]{11}$/.test(u))return {kind:'yt',src:u};
  if(/^https?:\/\//i.test(u)){
    if(/\.m3u8(\?|#|$)/i.test(u))return {kind:'hls',src:u};
    return {kind:'file',src:u};
  }
  return null;
}

/* ---------- room flow ---------- */
function enterRoom(c,host,key){
  code=c.toUpperCase();
  roomKey=key||roomKeyFor(code)||'';
  if(!roomKey){
    showHome();
    try{$('start-err').textContent='الغرفة دي محتاجة الدعوة الكاملة (اللينك اللي اتبعتلك) — الكود لوحده مش كفاية. اعمل غرفة جديدة وابعت الدعوة.';}catch(e){}
    return;
  }
  topic='sawa-'+code.toLowerCase()+'-'+roomKey;
  isHost=!!host;
  $('code-txt').textContent=code;
  $('scr-start').classList.add('hidden');
  $('scr-room').classList.remove('hidden');
  try{localStorage.setItem('sawa_room',code);localStorage.setItem('sawa_name',me.name);}catch(e){}
  recordRoom(code,roomTitle());
  roomAlive=!!host;
  joinedState=false;
  setTimeout(function(){if(!joinedState)joinedState=true;},6000);
  sub();
  mqttConnect();
  setTimeout(function(){
    try{
      for(var j=0;j<mq.length;j++){try{if(mq[j].connected)mq[j].publish(topic+'/chat','',{qos:0,retain:true});}catch(e){}}
    }catch(e){}
  },2000);
  pub({t:'h'});
  setTimeout(function(){pub({t:'p',h:isHost});},600);
  if(!started){
    started=true;
    setInterval(function(){if(topic)pub({t:'p',h:isHost});renderMembers();},12000);
    setInterval(saveState,5000);
    window.addEventListener('pagehide',saveState);
    document.addEventListener('visibilitychange',function(){if(document.hidden)saveState();});
    setInterval(function(){
      if(!isHost||!curSrc||!pReady())return;
      if(pState()===1)pubState();
    },4000);
    setInterval(function(){
      if(!curSrc||!pReady())return;
      if(now()<suppressUntil){lastT=pTime();lastAt=now();dirty=false;return;}
      var st=pState(),t=pTime();
      if(st===1){
        var exp=lastT+(now()-lastAt)/1000;
        if((lastT>0&&Math.abs(t-exp)>2)||dirty)pubState();
        dirty=false;lastT=t;lastAt=now();
      }else if(st===2){
        if((lastT>0&&Math.abs(t-lastT)>1.5)||dirty)pubState();
        dirty=false;lastT=t;lastAt=now();
      }else{
        var tt=pTime();
        if(lastT>0&&Math.abs(tt-lastT)>2){pubState();lastT=tt;lastAt=now();}
        else dirty=true;
      }
    },600);
  }
  sys('انت في الغرفة '+code);
  restoreLocal();
  var nEl=$('roomnotice'); if(nEl)nEl.classList.add('hidden');
  setTimeout(function(){
    if(!isHost&&!roomAlive&&topic){
      var n=$('roomnotice');
      if(n)n.classList.remove('hidden');
    }
  },9000);
}
function leaveRoom(){
  pub({t:'bye'});
  closeAll();mqttClose();
  topic='';
  try{localStorage.removeItem('sawa_room');}catch(e){}
  showHome();
}

/* ---------- wiring ---------- */
function bind(){
  $('btn-save-name').onclick=function(){
    var n=$('name').value.trim();
    if(!n){$('start-err').textContent='اكتب اسمك الأول';return;}
    me.name=n;
    try{localStorage.setItem('sawa_name',n);}catch(e){}
    $('start-err').textContent='';
    var jc=$('joincode').value.trim().toUpperCase();
    if(jc.length>=5){enterRoom(jc,false);return;}
    showHome();
  };
  $('btn-edit-name').onclick=function(){
    $('editname').classList.toggle('hidden');
    $('name2').value=me.name||'';
  };
  $('btn-save-name2').onclick=function(){
    var n=$('name2').value.trim();
    if(!n)return;
    me.name=n;
    try{localStorage.setItem('sawa_name',n);}catch(e){}
    $('editname').classList.add('hidden');
    showHome();
  };
  $('btn-create').onclick=function(){
    if(!me.name){$('start-err').textContent='اكتب اسمك الأول';return;}
    enterRoom(newCode(),true,newKey());
  };
  $('btn-join').onclick=function(){
    var raw=$('joincode').value;
    if(!me.name){$('start-err').textContent='اكتب اسمك الأول';return;}
    var p=parseRoomInput(raw);
    if(!p){$('start-err').textContent='الكود أو اللينك مش صح';return;}
    $('start-err').textContent='';
    enterRoom(p.code,false,p.key);
  };
  var bl=$('btn-leave'); if(bl)bl.onclick=leaveRoom;
  var b10=$('btn-back10'); if(b10)b10.onclick=function(){seekBy(-10);};
  var ywx=$('yw-x'); if(ywx)ywx.onclick=function(){ytWarnHide();};
  var ber=$('btn-endroom'); if(ber)ber.onclick=closeRoom;
  var f10=$('btn-fwd10'); if(f10)f10.onclick=function(){seekBy(10);};
  var rnNew=$('rn-new'); if(rnNew)rnNew.onclick=function(){leaveRoom();enterRoom(newCode(),true,newKey());};
  var rnOut=$('rn-out'); if(rnOut)rnOut.onclick=function(){leaveRoom();showHome();};
  var bs=$('btn-saved'); if(bs)bs.onclick=renderSaved;
  var bsb=$('btn-saved-back'); if(bsb)bsb.onclick=function(){$('scr-saved').classList.add('hidden');showHome();};
  var bp=$('btn-pick'); if(bp)bp.onclick=function(){$('filepick').click();};
  var fp=$('filepick'); if(fp)fp.addEventListener('change',function(){
    var f=this.files&&this.files[0];
    if(!f)return;
    this.value='';
    if(!code){sys('ادخل غرفة الأول');return;}
    if(!/\.(mp4|webm|m4v|mov|mkv|ogv|3gp)$/i.test(f.name||'')&&!/^video\//.test(f.type||'')){
      sys('الملف ده مش فيديو: '+(f.name||'')+' — اختار ملف فيديو');
      return;
    }
    shareLocalVideo(f);
  });
  var bu=$('btn-upload'),up=$('uploadpick');
  if(bu&&up)bu.onclick=function(){up.value='';up.click();};
  if(up)up.addEventListener('change',function(){
    var f=this.files&&this.files[0];
    this.value='';
    if(!f)return;
    if(!/\.(mp4|webm|m4v|mov|mkv|ogv|3gp)$/i.test(f.name||'')&&!/^video\//.test(f.type||'')){
      sys('الملف ده مش فيديو: '+(f.name||'')+' — اختار ملف فيديو');
      return;
    }
    uploadAndShare(f);
  });
  var bc=$('btn-copy'); if(bc)bc.onclick=function(){
    var inv=inviteLink(code,roomKey);
    try{navigator.clipboard.writeText(inv);}catch(e){}
    var el=$('btn-copy');el.textContent='تم';setTimeout(function(){el.textContent='⧉';},1200);
    sys('الدعوة اتنسخت — ابعتها للي معاك: '+inv);
  };
  $('btn-play').onclick=function(){
    joinedState=true;
    var p=parseInput($('url').value);
    if(!p){sys('اللينك مش صح');return;}
    $('url').value='';$('url').blur();
    pub({t:'v',kind:p.kind,src:p.src,pos:0,play:true,at:now()});
    loadSource(p.kind,p.src,0,true);
    sys('الفيديو اتغير');
  };
  $('btn-tap').onclick=function(){
    joinedState=true;
    pPlay();hideTap();pubState();
  };
  function send(){
    var t=$('msg').value.trim();
    if(!t)return;
    $('msg').value='';
    var m={n:me.name,x:t,mine:true,at:now(),mid:newMid()};
    if(replyTo)m.r={mid:replyTo.mid,n:replyTo.n,x:replyTo.x};
    chatLog.push(m);
    if(chatLog.length>100)chatLog.shift();
    renderMsg(m);
    saveState();
    chatPub();
    pub({t:'c',x:t,mid:m.mid,r:m.r});
    clearReply();
  }
  $('btn-send').onclick=send;
  var bs=$('btn-stk');
  if(bs)bs.onclick=function(){var p=$('stkpanel');if(!p)return;if(p.classList.contains('hidden')){p.classList.remove('hidden');renderStickers();}else{hideStk();}};
  var sa=$('stk-add'),sp=$('stkpick');
  if(sa&&sp)sa.onclick=function(){sp.value='';sp.click();};
  if(sp)sp.onchange=function(){addStickerFiles(sp.files);};
  var sc=$('stk-close');if(sc)sc.onclick=hideStk;
  var wa=$('stk-wa'),hp=$('stkhelp');
  if(wa&&hp)wa.onclick=function(){hp.classList.toggle('hidden');};
  var hok=$('stkhelp-ok');if(hok&&hp)hok.onclick=function(){hp.classList.add('hidden');};
  $('msg').addEventListener('keydown',function(e){if(e.key==='Enter')send();});
  $('url').addEventListener('keydown',function(e){if(e.key==='Enter')$('btn-play').click();});
  var rb=$('rb-close');
  if(rb)rb.onclick=clearReply;
}

function boot(){
  window.onerror=function(msg,src,ln){try{localStorage.setItem('sawa_err',msg+' @'+ln);}catch(e){}};
  try{
    fetch('v.txt?x='+Date.now(),{cache:'no-store'}).then(function(r){return r.text();}).then(function(t){
      var v=parseInt(String(t||'').trim(),10);
      if(v&&v>APP_V){
        try{
          if(!sessionStorage.getItem('sawa_up_'+v)){
            sessionStorage.setItem('sawa_up_'+v,'1');
            location.replace(location.pathname+'?v='+v);
            return;
          }
        }catch(e){}
      }
    }).catch(function(){});
  }catch(e){}
  bind();
  try{
    if('serviceWorker' in navigator){
      navigator.serviceWorker.getRegistrations().then(function(rs){rs.forEach(function(r){try{r.unregister();}catch(e){}});}).catch(function(){});
      if(window.caches&&caches.keys){caches.keys().then(function(ks){ks.forEach(function(k){try{caches.delete(k);}catch(e){}});}).catch(function(){});}
    }
  }catch(e){}
  var nm='';
  try{nm=localStorage.getItem('sawa_name')||'';}catch(e){}
  var sp=new URLSearchParams(location.search);
  var q=sp.get('r')||'';
  var qk=sp.get('k')||'';
  if(q&&q.length>=5)$('joincode').value=q.toUpperCase()+(qk?('-'+qk):'');
  if(nm){
    me.name=nm;
    if(q&&q.length>=5){enterRoom(q.toUpperCase(),false,qk);return;}
    var last='';
    try{last=localStorage.getItem('sawa_last')||'';}catch(e){}
    if(last&&last.length>=5){enterRoom(last,false,roomKeyFor(last));return;}
  }
  showHome();
}

window.__sawa={err:function(c){onYtError(c);},addStk:function(fs){return addStickerFiles(fs);},dbg:function(){return rtcIn;},rtc:function(){var o={};for(var k in rtc){var s=rtc[k];o[k]={role:s.role,state:s.pc?s.pc.connectionState:'-',ice:s.pc?s.pc.iceConnectionState:'-',sent:s.sent,got:s.got};}return o;},stat:function(){return {rx:rxCount,txOk:txOk,txFail:txFail,src:sources.length,mq:mq.length,mqUp:mqUp,mode:mode};},
  st:function(){return pState();},tm:function(){return Math.round(pTime());},src:function(){return curSrc;},k:function(){return curKind;},
  p:function(){return mode==='yt'?ytPlayer:vid;},c:function(){return code;},t:function(){return topic;},saved:function(){renderSaved();},list:function(){return metas();}};

if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',boot);else boot();
})();
