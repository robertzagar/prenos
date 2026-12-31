let curLang = localStorage.getItem('prenos_lang') || 'sl';
function t(key) {
  const dict = (window.I18N && window.I18N[curLang]) || (window.I18N && window.I18N.sl) || {};
  return dict[key] || (window.I18N && window.I18N.sl && window.I18N.sl[key]) || key;
}
function applyLang(lang) {
  if (window.I18N && window.I18N[lang]) curLang = lang;
  localStorage.setItem('prenos_lang', curLang);
  document.documentElement.lang = curLang;
  document.documentElement.dir = curLang === 'ar' ? 'rtl' : 'ltr';
  const sel = document.getElementById('langSelect');
  if (sel) sel.value = curLang;
  const setTxt = (selQ, k) => { const el = document.querySelector(selQ); if (el) el.textContent = t(k); };
  setTxt('#installBtn', 'install');
  setTxt('#desktopCard h2', 'deskTitle');
  setTxt('#desktopCard .sub', 'deskSub');
  setTxt('#mobileCard h2', 'mobTitle');
  setTxt('#scanQrBtn', 'scanBtn');
  setTxt('#stopScanBtn', 'stopCam');
  setTxt('#joinBtn', 'connect');
  setTxt('#disconnectBtn', 'disconnect');
  setTxt('#dropZone strong', 'pickFiles');
  setTxt('#dropZone .sub', 'dropSub');
  setTxt('#sendTextBtn', 'send');
  setTxt('#transferView .card:nth-child(2) h2', 'recvTitle');
  const ji = document.getElementById('joinInput'); if (ji) ji.placeholder = t('codePh');
  const ti = document.getElementById('textInput'); if (ti) ti.placeholder = t('textPh');
  const subEmpty = document.querySelector('#receivedList .sub'); if (subEmpty) subEmpty.textContent = t('noFiles');
  if (!dc || dc.readyState !== 'open') setStatus(false, t('wait'));
}
const BROKERS = ['wss://' + 'broker.emqx' + '.io:8084/mqtt', 'wss://' + 'test.mosquitto' + '.org:8081/mqtt'];
const STUN = {
  iceServers: [
    { urls: 'stun:' + 'stun.l.google' + '.com:19302' },
    {
      urls: ['turn:' + 'openrelay.metered' + '.ca:80', 'turn:' + 'openrelay.metered' + '.ca:443', 'turn:' + 'openrelay.metered' + '.ca:443?transport=tcp'],
      username: 'openrelayproject',
      credential: 'openrelayproject'
    }
  ]
};
const CHUNK_SIZE = 48 * 1024;
const isMobile = /Android|iPhone|iPad|iPod/i.test(navigator.userAgent) || window.matchMedia('(pointer: coarse)').matches;

let client = null, myCode = '', activeRoom = '', isInitiator = false;
let pc = null, dc = null, relayFallback = false, scanStream = null, scanAnim = null;
let pendingIce = [], handshakeLock = false;
let incomingMeta = null, incomingChunks = [], incomingBytes = 0;

function genCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  return Array.from({ length: 6 }, () => chars[Math.floor(Math.random() * chars.length)]).join('');
}

function setStatus(ok, text) {
  const b = document.getElementById('connBadge');
  b.className = 'badge ' + (ok ? 'ok' : 'wait');
  b.textContent = text;
}

function showTransferUI(connected, modeLabel = 'Povezano (P2P)') {
  document.getElementById('pairView').hidden = connected;
  document.getElementById('transferView').hidden = !connected;
  const title = document.getElementById('connModeTitle');
  if (title) title.textContent = modeLabel + ' ✅';
  setStatus(connected, connected ? modeLabel : 'Čakam povezavo');
}

function waitIceComplete(peer, timeoutMs = 1200) {
  return new Promise((resolve) => {
    if (peer.iceGatheringState === 'complete') { resolve(); return; }
    const done = () => { peer.removeEventListener('icegatheringstatechange', check); resolve(); };
    const check = () => { if (peer.iceGatheringState === 'complete') done(); };
    peer.addEventListener('icegatheringstatechange', check);
    setTimeout(done, timeoutMs);
  });
}

function setupMQTT(onReady, brokerIdx = 0) {
  if (client && client.connected) { onReady(); return; }
  if (client) { try { client.end(true); } catch (e) {} }
  const url = BROKERS[brokerIdx % BROKERS.length];
  let settled = false;
  const fallbackTimer = setTimeout(() => { if (!settled) { settled = true; setupMQTT(onReady, brokerIdx + 1); } }, 3500);
  client = mqtt.connect(url, { connectTimeout: 3000, reconnectPeriod: 2000 });
  client.on('connect', () => {
    if (!settled) { settled = true; clearTimeout(fallbackTimer); }
    setStatus(false, isMobile ? 'Pripravljen za sken' : 'Strežnik OK • ' + myCode);
    onReady();
  });
  client.on('message', async (topic, payload) => {
    try {
      const msg = JSON.parse(payload.toString());
      if (msg.from === myCode) return;
      if (msg.type === 'HELLO' && topic.endsWith('/' + myCode)) {
        if (handshakeLock || (dc && dc.readyState === 'open')) return;
        handshakeLock = true; setTimeout(() => { handshakeLock = false; }, 4000);
        activeRoom = myCode; isInitiator = true; relayFallback = false;
        setStatus(false, 'Vzpostavljam povezavo...');
        await startWebRTC(true);
      } else if (msg.type === 'OFFER' && !isInitiator) {
        if (pc && pc.signalingState !== 'stable') return;
        setStatus(false, 'Sprejemam povezavo...');
        await startWebRTC(false);
        await pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
        for (const c of pendingIce) { try { await pc.addIceCandidate(new RTCIceCandidate(c)); } catch (e) {} }
        pendingIce = [];
        const ans = await pc.createAnswer();
        await pc.setLocalDescription(ans);
        await waitIceComplete(pc, 1200);
        pubSignal({ type: 'ANSWER', sdp: pc.localDescription });
      } else if (msg.type === 'ANSWER' && isInitiator && pc) {
        if (pc.signalingState !== 'have-local-offer') return;
        await pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
        for (const c of pendingIce) { try { await pc.addIceCandidate(new RTCIceCandidate(c)); } catch (e) {} }
        pendingIce = [];
      } else if (msg.type === 'ICE' && msg.candidate) {
        if (pc && pc.remoteDescription) { try { await pc.addIceCandidate(new RTCIceCandidate(msg.candidate)); } catch (e) {} }
        else pendingIce.push(msg.candidate);
      } else if (msg.type === 'RELAY_READY') {
        relayFallback = true; stopScanner(); showTransferUI(true, 'Povezano (Oblak)');
      } else if (msg.type === 'RELAY_DATA') {
        handleIncomingPayload(msg.payload);
      }
    } catch (e) { setStatus(false, 'Napaka: ' + (e.message || 'P2P')); }
  });
}

function pubSignal(obj) {
  if (!client || !activeRoom) return;
  obj.from = myCode;
  client.publish('prenos/v1/' + activeRoom, JSON.stringify(obj));
}

async function startWebRTC(initiator) {
  if (pc) { try { pc.close(); } catch (e) {} }
  pendingIce = [];
  pc = new RTCPeerConnection(STUN);
  pc.onicecandidate = (e) => { if (e.candidate) pubSignal({ type: 'ICE', candidate: e.candidate }); };
  pc.onconnectionstatechange = () => {
    if (pc.connectionState === 'connected') { relayFallback = false; showTransferUI(true, 'Povezano (P2P)'); }
    else if (pc.connectionState === 'failed' && !relayFallback && activeRoom) {
      relayFallback = true; pubSignal({ type: 'RELAY_READY' }); stopScanner(); showTransferUI(true, 'Povezano (Oblak)');
    }
  };
  if (initiator) {
    dc = pc.createDataChannel('files', { ordered: true });
    bindDataChannel(dc);
    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    await waitIceComplete(pc, 1200);
    pubSignal({ type: 'OFFER', sdp: pc.localDescription });
  } else {
    pc.ondatachannel = (e) => { dc = e.channel; bindDataChannel(dc); };
  }
}

let expectedTotal = 0, receivedMap = {}, activeTransferId = '', ackResolvers = {};

function handleIncomingPayload(data) {
  if (typeof data === 'string') {
    const msg = JSON.parse(data);
    if (msg.kind === 'TEXT') {
      addReceivedText(msg.text);
    } else if (msg.kind === 'FILE_ACK' && msg.tid) {
      const key = msg.tid + ':' + msg.seq;
      if (ackResolvers[key]) { ackResolvers[key](); delete ackResolvers[key]; }
    } else if (msg.kind === 'FILE_START') {
      activeTransferId = msg.tid || String(Date.now());
      incomingMeta = msg;
      expectedTotal = msg.total || 0;
      receivedMap = {};
      incomingBytes = 0;
      updateProgress(`${t('receiving')}: ${msg.name}`, 0);
      if (relayFallback) pubSignal({ type: 'RELAY_DATA', payload: JSON.stringify({ kind: 'FILE_ACK', tid: activeTransferId, seq: -1 }) });
    } else if (msg.kind === 'FILE_B64' && incomingMeta) {
      if (msg.tid && msg.tid !== activeTransferId) return;
      if (relayFallback) pubSignal({ type: 'RELAY_DATA', payload: JSON.stringify({ kind: 'FILE_ACK', tid: activeTransferId, seq: msg.seq }) });
      if (receivedMap[msg.seq] !== undefined) return;
      const bin = atob(msg.b64), arr = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
      receivedMap[msg.seq] = arr.buffer;
      incomingBytes += arr.byteLength;
      const got = Object.keys(receivedMap).length;
      const pct = expectedTotal > 0 ? Math.min(100, Math.round((got / expectedTotal) * 100)) : 50;
      updateProgress(`${t('receiving')}: ${incomingMeta.name}`, pct);
    } else if (msg.kind === 'FILE_END' && incomingMeta) {
      const ordered = [];
      const count = expectedTotal || Object.keys(receivedMap).length;
      for (let i = 0; i < count; i++) {
        if (receivedMap[i]) ordered.push(receivedMap[i]);
      }
      addReceivedFile(incomingMeta.name, new Blob(ordered, { type: incomingMeta.mime || 'application/octet-stream' }), incomingMeta.mime);
      hideProgress();
      incomingMeta = null;
      receivedMap = {};
    }
  } else if (incomingMeta) {
    const idx = Object.keys(receivedMap).length;
    receivedMap[idx] = data;
    incomingBytes += data.byteLength;
    updateProgress(`${t('receiving')}: ${incomingMeta.name}`, Math.min(100, Math.round((incomingBytes / Math.max(1, incomingMeta.size)) * 100)));
  }
}

function sendRelayWithAck(tid, seq, payloadStr) {
  return new Promise((resolve) => {
    const key = tid + ':' + seq;
    let done = false;
    const finish = () => { if (!done) { done = true; clearInterval(retryInt); delete ackResolvers[key]; resolve(); } };
    ackResolvers[key] = finish;
    pubSignal({ type: 'RELAY_DATA', payload: payloadStr });
    const retryInt = setInterval(() => {
      if (!done) pubSignal({ type: 'RELAY_DATA', payload: payloadStr });
    }, 650);
  });
}

function bindDataChannel(channel) {
  channel.binaryType = 'arraybuffer';
  channel.onopen = () => { relayFallback = false; stopScanner(); showTransferUI(true, t('connP2P')); };
  channel.onmessage = (e) => handleIncomingPayload(e.data);
}

function joinRoom(targetCode) {
  const clean = targetCode.trim().toUpperCase();
  if (clean.length !== 6) return;
  const inp = document.getElementById('joinInput');
  if (inp) inp.value = clean;
  activeRoom = clean; isInitiator = false; relayFallback = false;
  setStatus(false, `${t('connecting')} (${clean})...`);
  setupMQTT(() => {
    client.subscribe('prenos/v1/' + activeRoom, () => {
      pubSignal({ type: 'HELLO' });
      setTimeout(() => {
        if ((!dc || dc.readyState !== 'open') && !relayFallback && activeRoom === clean) {
          relayFallback = true; pubSignal({ type: 'RELAY_READY' }); stopScanner(); showTransferUI(true, t('connCloud'));
        }
      }, 7500);
    });
  });
}

function bufToB64(buf) {
  const bytes = new Uint8Array(buf); let bin = '';
  for (let i = 0; i < bytes.byteLength; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin);
}

async function sendFiles(fileList) {
  const p2pOpen = dc && dc.readyState === 'open';
  if (!p2pOpen && !relayFallback) return;
  for (const file of fileList) {
    const tid = Math.random().toString(36).slice(2, 9);
    const step = p2pOpen ? CHUNK_SIZE : 16 * 1024;
    const total = Math.max(1, Math.ceil(file.size / step));
    const startMsg = JSON.stringify({ kind: 'FILE_START', tid, name: file.name, size: file.size, mime: file.type, total });
    if (p2pOpen) dc.send(startMsg);
    else await sendRelayWithAck(tid, -1, startMsg);

    let offset = 0, seq = 0;
    while (offset < file.size) {
      if (p2pOpen && dc.bufferedAmount > 2 * 1024 * 1024) { await new Promise(r => setTimeout(r, 25)); continue; }
      const buf = await file.slice(offset, offset + step).arrayBuffer();
      if (p2pOpen) {
        dc.send(buf);
      } else {
        const pkt = JSON.stringify({ kind: 'FILE_B64', tid, seq, b64: bufToB64(buf) });
        await sendRelayWithAck(tid, seq, pkt);
      }
      offset += buf.byteLength;
      seq++;
      updateProgress(`${t('sending')}: ${file.name}`, Math.min(100, Math.round((offset / Math.max(1, file.size)) * 100)));
    }
    const endMsg = JSON.stringify({ kind: 'FILE_END', tid });
    if (p2pOpen) dc.send(endMsg);
    else pubSignal({ type: 'RELAY_DATA', payload: endMsg });
  }
  setTimeout(hideProgress, 600);
}

function updateProgress(label, pct) {
  document.getElementById('progressWrap').hidden = false;
  document.getElementById('progressLabel').textContent = label;
  document.getElementById('progressPct').textContent = pct + ' %';
  document.getElementById('progressFill').style.width = pct + '%';
}
function hideProgress() { document.getElementById('progressWrap').hidden = true; }

function addReceivedFile(name, blob, mime) {
  const list = document.getElementById('receivedList');
  if (list.querySelector('.sub')) list.innerHTML = '';
  const url = URL.createObjectURL(blob), item = document.createElement('div');
  item.className = 'recv-item';
  const isImg = (mime || '').startsWith('image/');
  item.innerHTML = `<div style="display:flex;align-items:center;gap:8px;overflow:hidden;">${isImg ? `<img src="${url}">` : '<span>📄</span>'}<span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${name}</span></div><a href="${url}" download="${name}"><button type="button" class="btn-sec" style="padding:6px 10px;font-size:12px;">✅ Shrani znova</button></a>`;
  list.prepend(item);
  const a = document.createElement('a'); a.href = url; a.download = name; a.click();
}

function addReceivedText(text) {
  const list = document.getElementById('receivedList');
  if (list.querySelector('.sub')) list.innerHTML = '';
  const item = document.createElement('div'); item.className = 'recv-item';
  const isUrl = /^https?:\/\//i.test(text.trim());
  item.innerHTML = `<span style="word-break:break-all;">${isUrl ? `<a href="${text}" target="_blank" style="color:#38bdf8;">${text}</a>` : text}</span><button type="button" class="btn-accent" style="padding:6px 10px;font-size:12px;">Kopiraj</button>`;
  item.querySelector('button').onclick = () => navigator.clipboard?.writeText(text);
  list.prepend(item);
}

async function startScanner() {
  const wrap = document.getElementById('scannerWrap'), video = document.getElementById('qrVideo');
  try {
    scanStream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: 'environment' } });
    video.srcObject = scanStream; await video.play(); wrap.hidden = false;
    const tick = () => {
      if (!scanStream) return;
      if (video.readyState === video.HAVE_ENOUGH_DATA && typeof window.nativeScanQR === 'function') {
        window.nativeScanQR(video).then(raw => {
          if (!raw || !scanStream) return;
          let extracted = decodeURIComponent(raw).trim();
          const m = extracted.match(/[?&]code=([A-Z0-9]{6})/i) || (/^[A-Z0-9]{6}$/i.test(extracted) ? [extracted, extracted] : null);
          if (m) { const code6 = m[1].toUpperCase(); stopScanner(); joinRoom(code6); }
        });
      }
      scanAnim = requestAnimationFrame(tick);
    };
    scanAnim = requestAnimationFrame(tick);
  } catch (e) { alert('Kamera ni na voljo. Vpiši 6-mestno kodo ročno.'); }
}

function stopScanner() {
  if (scanAnim) cancelAnimationFrame(scanAnim);
  if (scanStream) { scanStream.getTracks().forEach(t => t.stop()); scanStream = null; }
  document.getElementById('scannerWrap').hidden = true;
}

document.addEventListener('DOMContentLoaded', () => {
  const lSel = document.getElementById('langSelect');
  if (lSel && window.I18N) {
    lSel.innerHTML = Object.entries(window.I18N).map(([k, v]) => `<option value="${k}">${v.native}</option>`).join('');
    lSel.onchange = () => applyLang(lSel.value);
  }
  applyLang(curLang);
  document.getElementById('desktopCard').hidden = isMobile;
  document.getElementById('mobileCard').hidden = !isMobile;
  myCode = genCode();
  document.getElementById('myCodeDisplay').textContent = myCode;
  const shareUrl = `${location.origin}${location.pathname}?code=${myCode}`;
  if (!isMobile && typeof QRCode !== 'undefined') new QRCode(document.getElementById('qrBox'), { text: shareUrl, width: 210, height: 210 });
  setupMQTT(() => { if (!isMobile) client.subscribe('prenos/v1/' + myCode); });

  const urlCode = new URLSearchParams(location.search).get('code');
  if (urlCode && urlCode.length === 6) joinRoom(urlCode);

  document.getElementById('scanQrBtn').onclick = startScanner;
  document.getElementById('stopScanBtn').onclick = stopScanner;
  document.getElementById('joinBtn').onclick = () => joinRoom(document.getElementById('joinInput').value);
  document.getElementById('disconnectBtn').onclick = () => location.href = location.pathname;

  const dz = document.getElementById('dropZone'), fi = document.getElementById('fileInput');
  fi.onchange = () => { if (fi.files.length) sendFiles(fi.files); fi.value = ''; };
  dz.ondragover = (e) => { e.preventDefault(); dz.classList.add('drag'); };
  dz.ondragleave = () => dz.classList.remove('drag');
  dz.ondrop = (e) => { e.preventDefault(); dz.classList.remove('drag'); if (e.dataTransfer?.files?.length) sendFiles(e.dataTransfer.files); };

  document.getElementById('sendTextBtn').onclick = () => {
    const inp = document.getElementById('textInput');
    if (!inp.value.trim()) return;
    const msg = JSON.stringify({ kind: 'TEXT', text: inp.value.trim() });
    if (dc && dc.readyState === 'open') dc.send(msg);
    else if (relayFallback) pubSignal({ type: 'RELAY_DATA', payload: msg });
    inp.value = '';
  };

  let deferredPrompt = null;
  const instBtn = document.getElementById('installBtn');
  window.addEventListener('beforeinstallprompt', (e) => { e.preventDefault(); deferredPrompt = e; instBtn.hidden = false; });
  instBtn.onclick = async () => { if (!deferredPrompt) return; deferredPrompt.prompt(); await deferredPrompt.userChoice; deferredPrompt = null; instBtn.hidden = true; };

  if ('serviceWorker' in navigator) {
    navigator.serviceWorker.register('./sw.js').then(r => r.update());
    navigator.serviceWorker.addEventListener('controllerchange', () => location.reload());
  }
  document.getElementById('appVer').onclick = async () => {
    if ('caches' in window) { const ks = await caches.keys(); await Promise.all(ks.map(k => caches.delete(k))); }
    if ('serviceWorker' in navigator) { const rs = await navigator.serviceWorker.getRegistrations(); await Promise.all(rs.map(r => r.unregister())); }
    location.reload(true);
  };
});
