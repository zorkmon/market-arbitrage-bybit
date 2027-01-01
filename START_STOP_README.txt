Market Arbitrage — local read-only operation

Create the project .venv and install requirements-lock.txt.
Run: .venv\Scripts\python.exe setup_bybit.py
Start public live market monitoring: .\start_prod_windows.ps1
Stop this local copy: .\stop_prod_windows.ps1
Dashboard: http://127.0.0.1:8091/ ; performance: /performance
The local prod profile is public-data-only. No account credentials required.
Ports 8865/8866 belong to exactly two validation agents. Operator controls refuse
port collisions and use ownership-aware cooperative stop. Stop another local
copy first. Linux files are generic examples requiring explicit deployment review.
Read README.md and docs/RELEASE_STATUS.md for evidence and outstanding limitations.
