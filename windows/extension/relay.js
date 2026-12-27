// Pass each new signal from the Windows app to the chart page.
let last = 0;
function connect() {
  const port = chrome.runtime.connect();
  port.onMessage.addListener(s => {
    if (s && s.id && s.id !== last && Date.now() / 1000 - s.id < 60) {
      last = s.id;
      window.postMessage({ quantlens: s }, location.origin);
    }
  });
  port.onDisconnect.addListener(() => setTimeout(connect, 1000));
}
connect();
