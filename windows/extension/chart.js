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
