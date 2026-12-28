var CACHE='sawa-v5';
var FILES=['./','./index.html','./app.js','./style.css','./mqtt.min.js','./hls.min.js','./manifest.json','./icon-192.png'];
self.addEventListener('install',function(e){e.waitUntil(caches.open(CACHE).then(function(c){return c.addAll(FILES);}).then(function(){return self.skipWaiting();}));});
self.addEventListener('activate',function(e){e.waitUntil(caches.keys().then(function(ks){return Promise.all(ks.filter(function(k){return k!==CACHE;}).map(function(k){return caches.delete(k);}));}).then(function(){return self.clients.claim();}));});
self.addEventListener('fetch',function(e){
  var u=e.request.url;
  if(e.request.method!=='GET')return;
  if(u.indexOf(self.location.origin)!==0)return;
  if(u.indexOf('youtube')>=0||u.indexOf('ytimg')>=0)return;
  e.respondWith(caches.match(e.request).then(function(r){
    if(r)return r;
    return fetch(e.request).then(function(res){
      try{var c2=res.clone();caches.open(CACHE).then(function(c){c.put(e.request,c2);});}catch(x){}
      return res;
    }).catch(function(){return caches.match('./index.html');});
  }));
});
