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
      const code = Math.round(num("QL code"));
      const tail = (code % 10 === 1 ? "C" : "P") + Math.floor(code / 10);
      const symbol = symbols.find(s => code > 0 && s.endsWith(tail));
      const r = { symbol, buy: num("QL buy"), price: num("QL price"), sl: num("QL sl"),
        sell: num("QL sell") || 0, last: num("QL last") || 0 };
      if (symbol && [r.buy, r.price, r.sl].every(Number.isFinite)) readings.push(r);
    }
    window.postMessage({ quantlensReadings: readings }, location.origin);
  } catch (err) { console.warn("QuantLens BUY watcher:", err.message); }
}, 1000);
