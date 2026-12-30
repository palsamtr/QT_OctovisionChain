// Runs inside the TradingView page: pane 1 = signal side, pane 2 = opposite side.
window.addEventListener("message", e => {
  const s = e.source === window && e.data && e.data.quantlens;
  if (!s) return;
  try {
    const api = window.TradingViewApi;
    api.chart(0).setSymbol(s.left);
    if (api.chartsCount() > 1) api.chart(1).setSymbol(s.right);
  } catch (err) {
    alert("QuantLens could not switch the chart: " + err.message);
  }
});

// Read the script's QL values from each pane's legend. Each reading names its own strike and CE/PE,
// so it is matched to the right symbol whatever the pane order.
setInterval(() => {
  try {
    const api = window.TradingViewApi;
    const symbols = [...Array(api.chartsCount()).keys()].map(i => api.chart(i).symbol());
    const readings = [];
    for (const el of document.querySelectorAll('[title="QL code"]')) {
      let box = el;
      while (box && !box.querySelector('[title="QL buy"]')) box = box.parentElement;
      if (!box) continue;
      const num = t => {
        const text = (box.querySelector(`[title="${t}"]`)?.textContent || "").replace(/,/g, "").trim();
        return text ? Number(text) : NaN;
      };
      const code = Math.round(num(num("QL test") ? "QL tcode" : "QL code"));
      const tail = (code % 10 === 1 ? "C" : "P") + Math.floor(code / 10);
      const symbol = symbols.find(s => code > 0 && s.endsWith(tail));
      const r = { symbol, buy: num("QL buy"), price: num("QL price"), sl: num("QL sl"),
        sell: num("QL sell") || 0, last: num("QL last") || 0, test: num("QL test") || 0, clock: num("QL clock") || 0 };
      if (symbol && [r.buy, r.price, r.sl].every(Number.isFinite)) readings.push(r);
    }
    window.postMessage({ quantlensReadings: readings }, location.origin);
  } catch (err) { console.warn("QuantLens BUY watcher:", err.message); }
}, 1000);

// Say on screen whether the panes really changed. One banner, reused.
window.addEventListener("message", e => {
  const s = e.source === window && e.data && e.data.quantlens;
  if (!s) return;
  setTimeout(() => {
    let shown = [];
    try {
      const api = window.TradingViewApi;
      shown = [...Array(api.chartsCount()).keys()].map(i => api.chart(i).symbol());
    } catch (err) { console.warn("QuantLens:", err.message); }
    const tail = t => String(t).split(":").pop();
    const ok = shown.length && tail(shown[0]) === tail(s.left) && (shown.length < 2 || tail(shown[1]) === tail(s.right));
    let box = document.getElementById("ql-toast");
    if (!box) { box = document.createElement("div"); box.id = "ql-toast"; document.body.appendChild(box); }
    box.style.cssText = "position:fixed;top:56px;left:50%;transform:translateX(-50%);z-index:2147483647;pointer-events:none;"
      + "padding:12px 20px;border-radius:8px;font:600 15px system-ui;color:#fff;background:" + (ok ? "#147d6f" : "#c62828");
    box.textContent = ok ? "Chart switched: " + shown.slice(0, 2).map(tail).join("  |  ") : "Chart did NOT switch to " + tail(s.left);
    clearTimeout(box.timer);
    box.timer = setTimeout(() => box.remove(), ok ? 5000 : 15000);
  }, 2000);
});
