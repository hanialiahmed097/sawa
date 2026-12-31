var CACHE='sawa-v10';
var SHELL=['./','./index.html','./app.js','./style.css','./mqtt.min.js','./hls.min.js','./manifest.json','./icon-192.png'];
self.addEventListener('install',function(e){
  self.skipWaiting();
  e.waitUntil(caches.open(CACHE).then(function(c){return c.addAll(SHELL);}).catch(function(){}));
});
self.addEventListener('activate',function(e){
  e.waitUntil(caches.keys().then(function(ks){
    return Promise.all(ks.filter(function(k){return k!==CACHE;}).map(function(k){return caches.delete(k);}));
  }).then(function(){return self.clients.claim();}));
});
self.addEventListener('fetch',function(e){
  var req=e.request;
  if(req.method!=='GET')return;
  var u=req.url;
  if(u.indexOf(self.location.origin)!==0)return;
  e.respondWith(
    fetch(req,{cache:'no-store'}).then(function(res){
      try{var cp=res.clone();caches.open(CACHE).then(function(c){c.put(req,cp);});}catch(x){}
      return res;
    }).catch(function(){
      return caches.match(req).then(function(r){return r||caches.match('./index.html');});
    })
  );
});
