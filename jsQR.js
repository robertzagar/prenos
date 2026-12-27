window.nativeScanQR = async function(video) {
  if ('BarcodeDetector' in window) {
    try {
      const det = new BarcodeDetector({ formats: ['qr_code'] });
      const codes = await det.detect(video);
      if (codes && codes.length > 0) return codes[0].rawValue;
    } catch (e) {}
  }
  return null;
};