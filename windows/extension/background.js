chrome.runtime.onMessage.addListener((msg, sender, reply) => {
  fetch("http://127.0.0.1:8765/signal").then(r => r.json()).then(reply).catch(() => reply(null));
  return true;
});
