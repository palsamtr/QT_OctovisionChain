// The timer lives here: Chrome slows timers in hidden tabs, which delayed or lost signals.
chrome.runtime.onConnect.addListener(port => {
  const timer = setInterval(() => fetch("http://127.0.0.1:8765/signal")
    .then(r => r.json()).then(s => port.postMessage(s)).catch(() => {}), 1000);
  port.onDisconnect.addListener(() => clearInterval(timer));
});
