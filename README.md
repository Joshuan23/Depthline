# Depthline

An orderflow trading screen that runs in the browser: liquidity heatmap, trade bubbles, absorption, iceberg and stop-run markers, volume profile, CVD, footprint chart, DOM with paper trading, time & sales, and replay.

**Live site:** https://joshuan23.github.io/Depthline/

## Data feeds

| Feed | Cost | What you get |
| --- | --- | --- |
| Alpaca | Free (IEX) or $99/mo (SIP) | Stocks: trades and best bid/ask. No order-book depth. Keys go in Settings → Stock data and stay in your browser. |
| Schwab helper | Free with a Schwab account | Stocks: Nasdaq/NYSE Level 2 book for the full heatmap. Runs `schwab_relay.py` on your computer. |
| Kraken, Binance.US, Binance | Free | Crypto: full order book and trades. |
| Simulation | Free | Practice market with icebergs, absorption and stop runs built in. |

Open **Guide** in the app for setup steps and how to read each tool.

## Schwab helper

```
pip install "schwab-py<2" websockets
python schwab_relay.py --demo     # test with made-up data
python schwab_relay.py            # real Schwab data (set SCHWAB_API_KEY and SCHWAB_APP_SECRET first)
```

Keep `schwab_relay.py` in the same folder as `index.html`, then open the address it prints.

## Notes

- Personal use. Live stock data from Alpaca or Schwab is licensed to you; don't put your keys in files or show the live data to the public.
- Educational tool, not financial advice. The detectors are rules of thumb and give false signals. Paper trading only; no real orders are sent.
