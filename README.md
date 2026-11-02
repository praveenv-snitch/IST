# Snitch IST Engine → Cloudflare Workers

```
GitHub Actions (daily cron / button)  or  Google Colab
        │  python ist_engine.py
        ├─ pulls store × SKU × size data from Snowflake (key-pair auth)
        ├─ builds index.html (one ~6 MB file, all IST logic runs in the browser)
        └─ PUTs it into Workers KV  ──►  Worker "istengine" serves it  ──►  your URL
```
Every run updates the live site immediately. The Worker is never redeployed for data refreshes.

## Files
| File | What it is |
|---|---|
| `ist_engine.py` | The engine: Snowflake → HTML → Workers KV |
| `requirements.txt` | Python packages |
| `worker/src/index.js` | Worker that serves the page from KV, with an optional password |
| `worker/wrangler.toml` | Worker config (KV binding, optional custom domain) |
| `.github/workflows/refresh.yml` | Daily refresh + Worker deploy |

## Credentials (the same names everywhere)
| Name | Required | Value |
|---|---|---|
| `SNOW_ACCOUNT` | yes | `fs03183.ap-south-1.aws` |
| `SNOW_USER` | yes | Snowflake user that has the key-pair (the same one the DSR uses) |
| `SNOW_PRIVATE_KEY` | yes | The private key: full PEM text (`-----BEGIN PRIVATE KEY-----...`) or base64 of it |
| `SNOW_KEY_PASSPHRASE` | only if the key is encrypted | Key passphrase |
| `SNOW_ROLE` | optional | Role that can read `SNITCH_DB.MAPLEMONK` |
| `SNOW_WH` | optional | Defaults to `SNITCH_WH` |
| `CF_ACCOUNT_ID` | yes | Cloudflare dashboard → right sidebar "Account ID" |
| `CF_API_TOKEN` | yes | Created in step 1 below |
| `CF_KV_NAMESPACE_ID` | yes | Created in step 1 below |

Never put the private key or tokens in the code. They live only in GitHub Secrets or Colab Secrets.

---

## Step 1: Cloudflare (one time, ~5 min)
1. **API token:** Cloudflare dashboard → My Profile → API Tokens → **Create Token** → template **"Edit Cloudflare Workers"** → select your account (and the zone, if you want a custom domain) → Create. Copy the token, because it is shown only once.
2. **KV namespace:** Dashboard → Storage & Databases → **KV** → Create → name it `IST`. Copy its **Namespace ID**.
   (CLI alternative: `cd worker && npx wrangler kv namespace create IST`.)
3. Open `worker/wrangler.toml` and replace `PASTE_KV_NAMESPACE_ID_HERE` with that ID.
4. (Optional) To use a custom domain, uncomment the `routes = ...` line and set your hostname. The domain must be on this Cloudflare account. Otherwise you get `https://istengine.<your-subdomain>.workers.dev`.

## Step 2: GitHub repo (one time)
1. Create a **private** repo (e.g. `istengine`). Push **the contents of this folder** as the repo root, so `.github/` sits at the top level:
   ```bash
   cd istengine
   git init && git add . && git commit -m "IST engine"
   git branch -M main
   git remote add origin https://github.com/<you>/istengine.git
   git push -u origin main
   ```
2. Repo → Settings → Secrets and variables → **Actions** → New repository secret. Add every name from the credentials table, using the same names. For `SNOW_PRIVATE_KEY`, paste the whole PEM, including the BEGIN/END lines.
3. Actions tab → **IST Engine refresh** → **Run workflow**.
   - Job 1 deploys the Worker.
   - Job 2 builds the page and publishes it (~2–4 min).
4. Open the Worker URL (shown in the job-1 log, or in Dashboard → Workers & Pages → istengine).

After that it's **automatic**: the cron refreshes the data every day at 08:00 IST. To change the time, edit the `cron:` line (it's in UTC; `30 2 * * *` = 08:00 IST). Add a second `- cron:` line for twice a day. Use **Run workflow** for an on-demand refresh.

## Step 3 (recommended): password-protect the site
The page contains store-level stock and sales data. Pick one:
- `cd worker && npx wrangler secret put SITE_PASSWORD`, which makes the browser ask for a password (any username).
- Or use Cloudflare **Zero Trust → Access** on the domain (Google login for @snitch emails), which is better for teams.

---

## Option: run from Google Colab (manual refresh, no GitHub needed)
1. Colab → 🔑 **Secrets** (left bar) → add the same names as in the credentials table, and switch on "Notebook access" for each.
2. Cell 1:
   ```python
   !pip install -q pandas pytz requests cryptography "snowflake-connector-python[pandas]"
   ```
3. Cell 2: upload `ist_engine.py` to the Colab files panel, then:
   ```python
   %run ist_engine.py
   ```
   With the `CF_*` secrets set, the live site is updated. Without them you get `index.html` in the files panel; download it and host it anywhere as a static file.

The Worker still has to be deployed once (Step 1 + `cd worker && npx wrangler deploy` from any machine, or the GitHub Action). Colab only pushes the data.

## Option: run locally
```bash
pip install -r requirements.txt
export SNOW_USER=... SNOW_PRIVATE_KEY="$(cat rsa_key.p8)" CF_ACCOUNT_ID=... CF_API_TOKEN=... CF_KV_NAMESPACE_ID=...
python ist_engine.py
```

## Troubleshooting
| Symptom | Fix |
|---|---|
| `Snowflake creds missing` | `SNOW_USER` / `SNOW_PRIVATE_KEY` not set (or Colab secret has notebook access off) |
| `JWT token is invalid` | Public key not registered on that user: `ALTER USER <u> SET RSA_PUBLIC_KEY='...'` |
| `KV publish failed (403)` | Token lacks **Workers KV Storage: Edit**, or wrong account ID |
| `KV publish failed (404)` | Wrong `CF_KV_NAMESPACE_ID` |
| Site says "not been published yet" | Worker is up but the data step hasn't run. Run the workflow |
| Job 1 fails `KV namespace ... not found` | `wrangler.toml` still has the placeholder ID |
