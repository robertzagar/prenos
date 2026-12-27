const BROKERS = ['wss://' + 'broker.emqx' + '.io:8084/mqtt', 'wss://' + 'test.mosquitto' + '.org:8081/mqtt'];
const STUN = { iceServers: [{ urls: 'stun:' + 'stun.l.google' + '.com:19302' }, { urls: 'stun:' + 'stun1.l.google' + '.com:19302' }] };
const CHUNK_SIZE = 64 * 1024;

let client = null, myCode = '', activeRoom = '', isInitiator = false;
let pc = null, dc = null, scanStream = null, scanAnim = null;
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

function showTransferUI(connected) {
  document.getElementById('pairView').hidden = connected;
  document.getElementById('transferView').hidden = !connected;
  setStatus(connected, connected ? 'Povezano (P2P)' : 'Čakam povezavo');
}

let pendingIce = [];

function waitIceComplete(peer, timeoutMs = 900) {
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
  const fallbackTimer = setTimeout(() => {
    if (!settled) { settled = true; setupMQTT(onReady, brokerIdx + 1); }
  }, 3500);
  client = mqtt.connect(url, { connectTimeout: 3000, reconnectPeriod: 2000 });
  client.on('connect', () => {
    if (!settled) { settled = true; clearTimeout(fallbackTimer); }
    setStatus(false, 'Strežnik OK • ' + myCode);
    onReady();
  });
  client.on('message', async (topic, payload) => {
    try {
      const msg = JSON.parse(payload.toString());
      if (msg.from === myCode) return;
      if (msg.type === 'HELLO' && topic.endsWith('/' + myCode)) {
        activeRoom = myCode; isInitiator = true;
        setStatus(false, 'Pošiljam P2P...');
        await startWebRTC(true);
      } else if (msg.type === 'OFFER' && !isInitiator) {
        setStatus(false, 'Sprejemam P2P...');
        await startWebRTC(false);
        await pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
        for (const c of pendingIce) { try { await pc.addIceCandidate(new RTCIceCandidate(c)); } catch (e) {} }
        pendingIce = [];
        const ans = await pc.createAnswer();
        await pc.setLocalDescription(ans);
        await waitIceComplete(pc, 900);
        pubSignal({ type: 'ANSWER', sdp: pc.localDescription });
      } else if (msg.type === 'ANSWER' && isInitiator && pc) {
        setStatus(false, 'Povezujem P2P...');
        await pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
        for (const c of pendingIce) { try { await pc.addIceCandidate(new RTCIceCandidate(c)); } catch (e) {} }
        pendingIce = [];
      } else if (msg.type === 'ICE' && msg.candidate) {
        if (pc && pc.remoteDescription) {
          try { await pc.addIceCandidate(new RTCIceCandidate(msg.candidate)); } catch (e) {}
        } else {
          pendingIce.push(msg.candidate);
        }
      }
    } catch (e) {
      setStatus(false, 'Napaka: ' + (e.message || 'P2P'));
    }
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
    if (pc.connectionState === 'connected') showTransferUI(true);
    else if (pc.connectionState === 'failed') setStatus(false, 'P2P neuspešen (požarni zid)');
    else if (['disconnected', 'closed'].includes(pc.connectionState)) showTransferUI(false);
  };
  if (initiator) {
    dc = pc.createDataChannel('files', { ordered: true });
    bindDataChannel(dc);
    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    await waitIceComplete(pc, 900);
    pubSignal({ type: 'OFFER', sdp: pc.localDescription });
  } else {
    pc.ondatachannel = (e) => { dc = e.channel; bindDataChannel(dc); };
  }
}

function bindDataChannel(channel) {
  channel.binaryType = 'arraybuffer';
  channel.onopen = () => { stopScanner(); showTransferUI(true); };
  channel.onclose = () => showTransferUI(false);
  channel.onmessage = (e) => {
    if (typeof e.data === 'string') {
      const msg = JSON.parse(e.data);
      if (msg.kind === 'TEXT') addReceivedText(msg.text);
      else if (msg.kind === 'FILE_START') {
        incomingMeta = msg; incomingChunks = []; incomingBytes = 0;
        updateProgress(`Prejemam: ${msg.name}`, 0);
      } else if (msg.kind === 'FILE_END' && incomingMeta) {
        const blob = new Blob(incomingChunks, { type: incomingMeta.mime || 'application/octet-stream' });
        addReceivedFile(incomingMeta.name, blob, incomingMeta.mime);
        hideProgress(); incomingMeta = null; incomingChunks = [];
      }
    } else if (incomingMeta) {
      incomingChunks.push(e.data);
      incomingBytes += e.data.byteLength;
      updateProgress(`Prejemam: ${incomingMeta.name}`, Math.min(100, Math.round((incomingBytes / Math.max(1, incomingMeta.size)) * 100)));
    }
  };
}

function joinRoom(targetCode) {
  const clean = targetCode.trim().toUpperCase();
  if (clean.length !== 6) return;
  const inp = document.getElementById('joinInput');
  if (inp) inp.value = clean;
  activeRoom = clean; isInitiator = false;
  setStatus(false, 'Povezovanje (' + clean + ')...');
  setupMQTT(() => {
    client.subscribe('prenos/v1/' + activeRoom, () => {
      pubSignal({ type: 'HELLO' });
      setTimeout(() => { if (!dc || dc.readyState !== 'open') pubSignal({ type: 'HELLO' }); }, 1500);
    });
  });
}

async function sendFiles(fileList) {
  if (!dc || dc.readyState !== 'open') return;
  for (const file of fileList) {
    dc.send(JSON.stringify({ kind: 'FILE_START', name: file.name, size: file.size, mime: file.type }));
    let offset = 0;
    while (offset < file.size) {
      if (dc.bufferedAmount > 2 * 1024 * 1024) { await new Promise(r => setTimeout(r, 25)); continue; }
      const buf = await file.slice(offset, offset + CHUNK_SIZE).arrayBuffer();
      dc.send(buf);
      offset += buf.byteLength;
      updateProgress(`Pošiljam: ${file.name}`, Math.min(100, Math.round((offset / Math.max(1, file.size)) * 100)));
    }
    dc.send(JSON.stringify({ kind: 'FILE_END' }));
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
  const url = URL.createObjectURL(blob);
  const item = document.createElement('div');
  item.className = 'recv-item';
  const isImg = (mime || '').startsWith('image/');
  item.innerHTML = `<div style="display:flex;align-items:center;gap:8px;overflow:hidden;">${isImg ? `<img src="${url}">` : '<span>📄</span>'}<span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${name}</span></div><a href="${url}" download="${name}"><button type="button" class="btn-primary" style="padding:6px 10px;font-size:12px;">Prenesi</button></a>`;
  list.prepend(item);
  const a = document.createElement('a'); a.href = url; a.download = name; a.click();
}

function addReceivedText(text) {
  const list = document.getElementById('receivedList');
  if (list.querySelector('.sub')) list.innerHTML = '';
  const item = document.createElement('div');
  item.className = 'recv-item';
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
    const canvas = document.createElement('canvas'), ctx = canvas.getContext('2d');
    const tick = () => {
      if (!scanStream) return;
      if (video.readyState === video.HAVE_ENOUGH_DATA && typeof window.nativeScanQR === 'function') {
        window.nativeScanQR(video).then(raw => {
          if (!raw || !scanStream) return;
          let extracted = decodeURIComponent(raw).trim();
          const m = extracted.match(/[?&]code=([A-Z0-9]{6})/i) || (/^[A-Z0-9]{6}$/i.test(extracted) ? [extracted, extracted] : null);
          if (m) extracted = m[1].toUpperCase();
          if (/^[A-Z0-9]{6}$/i.test(extracted)) {
            stopScanner();
            const inp = document.getElementById('joinInput');
            if (inp) inp.value = extracted;
            joinRoom(extracted);
          }
        });
      }
      if (false) {
        if (true) {
          let extracted = '';
          const m = extracted.match(/[?&]code=([A-Z0-9]{6})/i);
          if (m) extracted = m[1].toUpperCase();
          if (/^[A-Z0-9]{6}$/i.test(extracted)) { stopScanner(); joinRoom(extracted); return; }
        }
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
  myCode = genCode();
  document.getElementById('myCodeDisplay').textContent = myCode;
  const shareUrl = `${location.origin}${location.pathname}?code=${myCode}`;
  if (typeof QRCode !== 'undefined') new QRCode(document.getElementById('qrBox'), { text: shareUrl, width: 180, height: 180 });
  setupMQTT(() => client.subscribe('prenos/v1/' + myCode));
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
    if (inp.value.trim() && dc && dc.readyState === 'open') { dc.send(JSON.stringify({ kind: 'TEXT', text: inp.value.trim() })); inp.value = ''; }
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
