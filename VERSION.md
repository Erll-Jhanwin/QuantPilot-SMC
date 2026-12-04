# QuantPilot SMC release

Version: 2.2.0
Build date: 2026-12-01

This package upgrades the prior QuantPilot BingX paper-trading starter with a multi-timeframe SMC/ICT signal engine, fee-aware 1:3 net risk/reward sizing, a $100 paper account profile, a 5x leverage ceiling, a ten-entry daily limit, five simultaneous paper positions, and a 20-pair USDT market universe. This release adds selectable real-time market charts with strategy confirmation, percentage-based confluence labels, and a paginated row-based market watch.

Validation performed for this package:
- Backend Python compilation: passed.
- Market-watch UI source updated for row selection, live chart refresh, percentage confluence, and 10-row pagination.
- Backend automated tests: 10 passed.
- FastAPI health and risk endpoint smoke test: passed.
- Frontend production build: not verified because npm dependency installation did not complete in the build environment. Run `npm install` then `npm run build` locally.

No exchange VST order was placed. No live trading is implemented.
