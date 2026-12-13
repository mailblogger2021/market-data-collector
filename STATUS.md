# Status - every planned dataset

Run `python check_coverage.py --matrix` for the full list (88 datasets) and `python check_coverage.py`
to see what is actually in YOUR data folder (OK / STALE / NOT YET).

Legend: BUILT = code done + tested on simulated servers | VERIFIED = confirmed on your real account/network
| MANUAL = you drop files in inbox/ | PROXY = free approximation of a paid dataset | PAID = no free source

## Verified on your PC
Angel login, instrument master, 1-minute history (RELIANCE from 2016-10-03), NSE index 1-minute data.

## Built - all items (previously pending items marked NEW)
| Group | Items | Script |
|---|---|---|
| Reference | instrument master, equity list, symbol/name changes, delisted list, index constituents + daily changes, holidays, lot sizes | common, sync_extra |
| Reference | NEW index additions/removals BEFORE today from NSE Indices press-release PDFs (MANUAL inbox, heuristic parser) | sync_more index_hist |
| Prices | NSE EOD stocks (2000+), indices + P/E P/B DY (2005+), 1-min stocks/indices (2016+), split/bonus adjustment, delivery % | sync_all, sync_extra, sync_fundamentals |
| Prices | BSE EOD (Jul-2024+) and NEW BSE EOD before Jul-2024 | sync_extra |
| F&O | NSE EOD all contracts incl. expired, 1-min NFO/BFO(SENSEX/BANKEX)/MCX/CDS live contracts, participant OI/volume, FII stats, ban list, MWPL, PCR/max pain | sync_all, sync_extra |
| F&O | NEW SPAN margin files -> worst-case scan loss per contract; NEW NSE currency + BSE F&O EOD before Jul-2024 | sync_more, sync_extra |
| F&O | NEW expired-contract 1-minute data connector (PAID: Upstox Plus, untested) | upstox_expired.py |
| Live | intraday OI, depth, 1-min bars (3,000 tokens), option chain + IV + Greeks | market_recorder |
| Fundamentals | quarterly results + growth + TTM EPS, all XBRL numbers, company info, annual reports | sync_fundamentals |
| Fundamentals | NEW annual ROE, ROCE, D/E, margins, EBITDA, FCF, CFO/NP, asset turnover (from XBRL, ~FY2017 onward) | sync_more derive |
| Fundamentals | NEW earnings-call transcripts (PDF -> text), NEW credit-rating actions (agency, upgrade/downgrade, ratings) | sync_more filings |
| Fundamentals | NEW EPS surprise PROXY (actual vs naive forecast) - analyst consensus itself is PAID | sync_more derive |
| Ownership | shareholding, insider trades, bulk/block deals, FII/DII cash, short selling, MTF | sync_fundamentals, sync_extra |
| Ownership | NEW shareholding categories (MF / FII / insurance %) via shareholding XBRL (now enabled) | sync_fundamentals |
| Ownership | NEW NSDL FPI daily flows + fortnightly sector-wise FPI holdings | sync_more fpi |
| Ownership | NEW AMFI NAV for every MF scheme (daily + history from 2018) | sync_more mf |
| Ownership | NEW MF monthly portfolios -> holdings by stock (MANUAL: AMC Excel files in inbox) | sync_more mf |
| Events | corporate actions, board meetings, announcements, results filings, IPOs + lock-in dates | sync_fundamentals, sync_extra |
| Rules | price bands, VaR margins, ASM/GSM | sync_extra |
| Macro | US FRED, Yahoo commodities/FX/world indices | sync_extra |
| Macro | NEW RBI repo rate history + Fed/ECB/BoE/BoJ/PBoC (BIS, daily) + every rate-change date | sync_more rates |
| Macro | NEW India IIP, forex reserves, CPI, WPI, exports/imports, unemployment (FRED) + World Bank annual GDP etc. | sync_more macro |
| Macro | NEW monsoon: daily rainfall at 15 farm regions (NASA POWER, 1981+) + all-India % departure | sync_more rainfall |
| Events | GDELT conflict timelines + headlines, PortWatch shipping, news RSS, events calendar | sync_extra |
| Events | NEW news + announcement sentiment (word-list score - PROXY for paid sentiment feeds) | sync_more derive |
| Own trading | orders, signals, daily order book / trades / positions | trade_log, place_order, orders.py |

## Still not fully covered (honest limits)
| Item | Situation |
|---|---|
| Analyst consensus estimates | PAID only. EPS surprise PROXY built instead. |
| Professional news sentiment | PAID only. Simple word-list sentiment built instead. |
| Expired-contract 1-min data | PAID (Upstox Plus). Connector built, untested. Free alternative: daily recording from now on. |
| MF portfolios | Needs AMC Excel files (no single free source) - drop them in inbox/ or add URLs. |
| Index changes before today | Only as complete as the press-release PDFs you put in inbox/. |
| Fundamentals before ~2017 | XBRL starts ~2017; older years need paid data / annual-report PDFs. |
| MOSPI / RBI DBIE direct tables | Covered via FRED + World Bank + BIS; any extra link can be added in more_config.yaml url_tables. |

## Known risks
* Website URLs (NSE, BSE, NSDL, AMFI, BIS, NASA, GDELT, PortWatch) are not confirmed live from your network yet:
  run all `--probe` commands first. Fix any FAIL URL in the yaml files.
* Parsers for SPAN XML, NSDL tables, AMC Excel and press-release PDFs were tested on sample files I made -
  real files may differ; send the probe output / an error and they can be adjusted.
