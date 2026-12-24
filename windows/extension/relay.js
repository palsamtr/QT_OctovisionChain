// Ask the Windows app for a new signal every 2 seconds and pass it to the chart page.
let last = 0;
setInterval(() => chrome.runtime.sendMessage("poll", s => {
  if (s && s.id && s.id !== last && Date.now() / 1000 - s.id < 60) {
    last = s.id;
    window.postMessage({ quantlens: s }, location.origin);
  }
}), 2000);
