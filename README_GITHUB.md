# Running the collector on GitHub Actions

## What runs where
| Workflow | When (IST) | Does | Default |
|---|---|---|---|
| Prices | 18:30 Mon-Fri | 1-minute (NSE chart, then Angel), daily bhavcopy, 1-hour bars | ON, 45 min |
| Fundamentals | 20:00 Mon/Wed/Fri | results/XBRL, corporate events, macro, rates, news, AMFI, SPAN | ON, 35 min |
| Live recorder | 09:00 + 12:05 Mon-Fri | WebSocket: intraday OI, depth, option chain + IV | OFF (needs ~8,700 min/month) |
| Backfill | you start it | history: eod / 1m / 1h / fundamentals / extra | manual |
| Unpack | you start it once | unzips repo_upload.zip into the repo | manual |

Data -> GitHub **Releases** `data-YYYY-MM` (archives of new files only). Progress -> branch `ci-state`.
Nothing big goes into git history. On your PC: `python gh/gh_pull.py --build`.

## Setup (once)
1. On your PC, in the collector folder (all fixes applied):  `python gh/make_repo.py`  -> `repo_upload.zip`
2. github.com -> New repository -> **Private** -> create.
3. Code, with git:  unzip repo_upload.zip into an empty clone, commit, push.
   Without git (browser only):
   a. Add file > Create new file > name `.github/workflows/unpack.yml` > paste that file's content > Commit
   b. Open folder `.github/workflows` > Add file > Upload files > the other 4 .yml files from this kit > Commit
   c. Repo root > Add file > Upload files > `repo_upload.zip` > Commit
   d. Actions > "Unpack repo_upload.zip" > Run workflow
4. Settings > Secrets and variables > Actions > **Secrets**: ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PIN,
   ANGEL_TOTP_SECRET (optional FRED_API_KEY)
5. Settings > Actions > General > Workflow permissions: **Read and write**
6. Actions > Backfill > Run (job: backfill_eod) - check the run summary.

## Variables (Settings > Secrets and variables > Actions > Variables)
| Name | Use |
|---|---|
| PRICES_MINUTES / FUNDAMENTALS_MINUTES | change time budgets |
| ENABLE_PRICES / ENABLE_FUNDAMENTALS = false | switch off |
| ENABLE_RECORDER = true | switch the live recorder on |
| RUNNER_LABEL = self-hosted | run on your own PC as a self-hosted runner (free minutes, Indian IP) |

## On your PC
.env: `GH_TOKEN=` (fine-grained token, this repo, Contents: read) and `GH_REPO=owner/repo`
`python gh/gh_pull.py --build`  (or download archives in the browser and `--from-dir`)
Don't run Angel collectors on your PC while Actions uses the same Angel account.

## Limits to know
* GitHub-hosted job max 6 hours; private repo Free plan ~2,000 Linux minutes/month.
* Scheduled runs can start late; GitHub may skip schedules under load.
* NSE / Angel from GitHub's (US) servers is not verified - check the first runs' summaries.
* Release assets < 2 GiB each (the kit splits archives), 1,000 assets per release (it opens data-YYYY-MM-b).
