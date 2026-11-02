# =============================================================================
# Snitch IST Engine  ->  interactive HTML (same pattern as fo/new_offline_dsr.py)
# Pulls ONE store x SKU x size base dataset from Snowflake, embeds it as JSON,
# and the HTML re-runs the IST allocation live on every toggle / filter change.
#
#   IST types : Within City (STORE_CLUSTERS)  | Within Cluster (OFFLINE_MASTER.CLUSTER)
#               | Inter Cluster (pan-India)    + zone toggle (STORE_ZONE_MAP: NORTH/SOUTH)
#   Scenarios : S1 NRC cut consolidation | S2 non-performing full set
#               S3 cut-size to active seller | S4 NRC active seller rebalance
#               (ported from ist/ist_query.sql; same for all 3 IST types)
#   Custom IST: separate tab - pick donor/receiver stores (1->many or many->1),
#               optional SKU list = forced plan (S5) between the picked stores.
#   Output    : size-level SKU code + qty per donor -> receiver, downloadable.
# =============================================================================
# pip install -r requirements.txt   (Colab: !pip install -q pandas pytz requests cryptography "snowflake-connector-python[pandas]")
import json, os, base64
from datetime import datetime

# Google Colab: pull creds from Colab Secrets (key icon in the left bar) into env vars
try:
    from google.colab import userdata
    for _k in ["SNOW_ACCOUNT", "SNOW_USER", "SNOW_PRIVATE_KEY", "SNOW_KEY_PASSPHRASE", "SNOW_ROLE", "SNOW_WH",
               "CF_ACCOUNT_ID", "CF_API_TOKEN", "CF_KV_NAMESPACE_ID"]:
        try:
            _v = userdata.get(_k)
            if _v and not os.environ.get(_k):
                os.environ[_k] = _v
        except Exception:
            pass                                   # secret not defined / not shared with this notebook
except ImportError:
    pass

import pandas as pd
import pytz
import snowflake.connector

# ============================
# 1) CONFIGURATION  (env vars / GitHub Actions secrets / Colab Secrets)
# ============================
SNOW_ACCOUNT = os.environ.get("SNOW_ACCOUNT") or "fs03183.ap-south-1.aws"
SNOW_USER    = os.environ.get("SNOW_USER")
SNOW_WH      = os.environ.get("SNOW_WH") or "SNITCH_WH"
SNOW_DB      = os.environ.get("SNOW_DB") or "SNITCH_DB"
SNOW_SCHEMA  = os.environ.get("SNOW_SCHEMA") or "MAPLEMONK"
SNOW_ROLE    = os.environ.get("SNOW_ROLE")   # optional

OUTPUT_FILE  = os.environ.get("IST_OUTPUT", "index.html")
# Cloudflare Workers KV: the Worker (worker/src/index.js) serves the value stored under KV_KEY
CF_ACCOUNT_ID      = os.environ.get("CF_ACCOUNT_ID")
CF_API_TOKEN       = os.environ.get("CF_API_TOKEN")
CF_KV_NAMESPACE_ID = os.environ.get("CF_KV_NAMESPACE_ID")
KV_KEY             = "index.html"

# ============================
# 2) SQL
# ============================
EXCL_BRANCHES = "2,8,9,10,32,33,35,45,46,59,60,74,76,78,93,94,104,120,123,139,146,154,155,157"  # incl. factory outlets
EXCL_MARKETPLACES = """'SNITCH - WH - EMIZA','SNITCH - WH - SR','SNITCH - WH - YELHANKA',
    'SNITCH - WH - YELHANKA 2','SNITCH - MARKET PLACE - SLIKK','SNITCH - WH - B2B',
    'SNITCH - WH - GUJARAT','SNITCH - WH - M P','SNITCH - WH - RAJASTHAN',
    'SNITCH - WH - U.P','SNITCH - SNITCH X'"""

# Normalized category from the SKU prefix (new + legacy codes); falls back to NEW_CATEGORY.
CATEGORY_CASE = """
    CASE
      WHEN s REGEXP '^4(MBL).*'                                  THEN 'BELTS'
      WHEN s REGEXP '^4(MBG).*'                                  THEN 'PLUS TOPWEAR'
      WHEN s REGEXP '^4(SWT|LSWT|BSWT).*'                        THEN 'SWEATSHIRTS'
      WHEN s REGEXP '^4(MSS|MSN|SHS|LSHS|BSHS|SFS|LSFS|BSFS).*'  THEN 'SHIRTS'
      WHEN s REGEXP '^4(SHO).*'                                  THEN 'SHOES'
      WHEN s REGEXP '^4(MSH|SH|LSH|BSH).*'                       THEN 'SHORTS'
      WHEN s REGEXP '^4(MST|RN|LRN|BRN|PL|LPL|BPL).*'            THEN 'T-SHIRTS'
      WHEN s REGEXP '^4(MSR|MTR|TRU).*'                          THEN IFF(s LIKE '4TRU%','INNERWEAR','TROUSERS')
      WHEN s REGEXP '^4(TR|LTR|BTR|CH|LCH|BCH).*'                THEN 'TROUSERS'
      WHEN s REGEXP '^4(MVK|MSD|JE|LJE|BJE).*'                   THEN 'JEANS'
      WHEN s REGEXP '^4(JK|LJK|BJK).*'                           THEN 'JACKETS'
      WHEN s REGEXP '^4(MSW|SW|LSW|BSW).*'                       THEN 'SWEATERS'
      WHEN s REGEXP '^4(HD|LHD|BHD).*'                           THEN 'HOODIES'
      WHEN s REGEXP '^4(OS|LOS|BOS).*'                           THEN 'OVERSHIRT'
      WHEN s REGEXP '^4(BL|LBL|BBL).*'                           THEN 'BLAZERS'
      WHEN s REGEXP '^4(CA|LCA|BCA).*'                           THEN 'CARGO PANTS'
      WHEN s REGEXP '^4(CD|LCD|BCD).*'                           THEN 'COORDS'
      WHEN s REGEXP '^4(MTP|JO|LJO|BJO).*'                       THEN 'JOGGERS & TRACKPANTS'
      WHEN s REGEXP '^4(BX).*'                                   THEN 'BOXERS'
      WHEN s REGEXP '^4(BR).*'                                   THEN 'INNERWEAR'
      WHEN s REGEXP '^4(PY).*'                                   THEN 'PYJAMAS'
      ELSE UPPER(NEW_CATEGORY)
    END"""

PLUS_RE = "^(4MBG|4BRN|4BPL|4BTR|4BCH|4BJE|4BJK|4BSW|4BHD|4BOS|4BSHS|4BSFS|4BSH|4BBL|4BCA|4BSWT|4BCD|4BJO).*"

BASE_SQL = f"""
WITH
opening_inv AS (            -- stock ~30 days ago (STR denominator)
    SELECT UPPER(SKU_GROUP) SKU_GROUP, BRANCH_CODE::INT BC, SUM(INVENTORY) OPEN_INV
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER_DAILY_REPORT_1
    WHERE DATE = (SELECT MIN(DATE) FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER_DAILY_REPORT_1
                  WHERE DATE >= DATEADD(DAY,-30,CURRENT_DATE()))
      AND BRANCH_CODE NOT IN ({EXCL_BRANCHES})
    GROUP BY 1,2
),
inward AS (                 -- last inward per SKU/store (B2B SKU has a size suffix)
    SELECT UPPER(REGEXP_REPLACE(SKU,'-[^-]+$','')) SKU_GROUP, UPPER(TRIM(FINAL_STORE)) STORE,
           MAX(INWARDED_DATE) LAST_INW
    FROM SNITCH_DB.MAPLEMONK.B2B_JOURNEY WHERE INWARDED_DATE IS NOT NULL GROUP BY 1,2
),
s90 AS (                    -- offline sales qty, last 90 days
    SELECT UPPER(SKU_GROUP) SKU_GROUP, BRANCH_CODE::INT BC,
           SUM(COALESCE(TRY_TO_NUMBER(TO_VARCHAR(SUBORDER_QUANTITY)),1)) L90
    FROM SNITCH_DB.MAPLEMONK.STORE_FACT_ITEMS_OFFLINE
    WHERE ORDER_DATE >= DATEADD(DAY,-90,CURRENT_DATE())
      AND COALESCE(DOC_PREFIX,'') NOT IN ('OMS','QCOM')
      AND MARKETPLACE_MAPPED NOT IN ({EXCL_MARKETPLACES})
    GROUP BY 1,2
),
om AS (
    SELECT om.*, UPPER(om.SKU_GROUP) s
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER om
    WHERE COALESCE(om.INVENTORY,0)+COALESCE(om.JIT_QTY,0) > 0
      AND om.BRANCH_CODE NOT IN ({EXCL_BRANCHES})
      AND om.MARKETPLACE_MAPPED NOT IN ({EXCL_MARKETPLACES})
      AND UPPER(om.SKU_GROUP) NOT LIKE 'CB%' AND UPPER(om.SKU_GROUP) NOT LIKE 'NT%'
      AND UPPER(om.SKU_GROUP) NOT LIKE 'N0%' AND UPPER(om.SKU_GROUP) NOT ILIKE '%HANGER%'
      AND UPPER(om.SKU_GROUP) <> 'UNIFORM'
      AND UPPER(COALESCE(om.NEW_CATEGORY,'')) NOT IN ('ACCESSORIES','BAGS','BELTS','LUGGAGE','PERFUMES','SHOES','SUNGLASSES')
      AND UPPER(om.SKU_GROUP) NOT IN (SELECT DISTINCT UPPER(SKU_GROUP) FROM SNITCH_DB.MAPLEMONK.LOGIC_FINAL_ITEM_MASTER
                                      WHERE CATEGORY ILIKE 'NON%TRADING%' AND SKU_GROUP IS NOT NULL)
)
SELECT
    om.BRANCH_CODE::INT                                   AS BC,
    om.s                                                  AS SKU,
    {CATEGORY_CASE}                                       AS CATEGORY,
    IFF(REGEXP_LIKE(om.s,'{PLUS_RE}'),1,0)                AS IS_PLUS,
    COALESCE(om.XS_UNITS,0) +COALESCE(om.JIT_XS_UNITS,0)  AS U_XS,
    COALESCE(om.S_UNITS,0)  +COALESCE(om.JIT_S_UNITS,0)   AS U_S,
    COALESCE(om.M_UNITS,0)  +COALESCE(om.JIT_M_UNITS,0)   AS U_M,
    COALESCE(om.L_UNITS,0)  +COALESCE(om.JIT_L_UNITS,0)   AS U_L,
    COALESCE(om.XL_UNITS,0) +COALESCE(om.JIT_XL_UNITS,0)  AS U_XL,
    COALESCE(om.XXL_UNITS,0)+COALESCE(om.JIT_2XL_UNITS,0) AS U_XXL,
    COALESCE(om.XL3_UNITS,0)+COALESCE(om.JIT_3XL_UNITS,0) AS U_3XL,
    COALESCE(om.XL4_UNITS,0)+COALESCE(om.JIT_4XL_UNITS,0) AS U_4XL,
    COALESCE(om.XL5_UNITS,0)+COALESCE(om.JIT_5XL_UNITS,0) AS U_5XL,
    COALESCE(om.XL6_UNITS,0)+COALESCE(om.JIT_6XL_UNITS,0) AS U_6XL,
    -- on-shelf (store-only) units: what a donor can physically send; JIT still counts for cut/full
    COALESCE(om.XS_UNITS,0)  AS P_XS, COALESCE(om.S_UNITS,0)  AS P_S,  COALESCE(om.M_UNITS,0)   AS P_M,
    COALESCE(om.L_UNITS,0)   AS P_L,  COALESCE(om.XL_UNITS,0) AS P_XL, COALESCE(om.XXL_UNITS,0) AS P_XXL,
    COALESCE(om.XL3_UNITS,0) AS P_3XL, COALESCE(om.XL4_UNITS,0) AS P_4XL,
    COALESCE(om.XL5_UNITS,0) AS P_5XL, COALESCE(om.XL6_UNITS,0) AS P_6XL,
    COALESCE(om.SALES_LAST_30_DAYS,0)                     AS L30,
    COALESCE(s90.L90,0)                                   AS L90,
    ROUND(COALESCE(om.FINAL_ROS,0),3)                     AS ROS,
    -- STR denominator: opening inventory, else inventory + total sales (as ist_query.sql)
    IFF(COALESCE(oi.OPEN_INV,0)>0, oi.OPEN_INV,
        COALESCE(om.INVENTORY,0)+COALESCE(om.TOTAL_SALES,0)) AS STR_DEN,
    IFF(COALESCE(oi.OPEN_INV,0)>0, COALESCE(om.SALES_LAST_30_DAYS,0),
        COALESCE(om.TOTAL_SALES,0))                       AS STR_NUM,
    DATEDIFF(DAY, i.LAST_INW, CURRENT_DATE())             AS INW_DAYS
FROM om
LEFT JOIN opening_inv oi ON oi.SKU_GROUP=om.s AND oi.BC=om.BRANCH_CODE::INT
LEFT JOIN inward i       ON i.SKU_GROUP=om.s AND i.STORE=UPPER(TRIM(om.MARKETPLACE_MAPPED))
LEFT JOIN s90            ON s90.SKU_GROUP=om.s AND s90.BC=om.BRANCH_CODE::INT
"""

STORE_SQL = f"""
SELECT om.BRANCH_CODE::INT BC,
       ANY_VALUE(om.MARKETPLACE_MAPPED)                       STORE_NAME,
       ANY_VALUE(sc.CLUSTER_NAME)                             CITY_CLUSTER,
       ANY_VALUE(sc.STORES_IN_CLUSTER)                        CITY_STORES,
       ANY_VALUE(COALESCE(NULLIF(om.CLUSTER,'None'), z.CLUSTER_NAME)) STATE_CLUSTER,
       ANY_VALUE(UPPER(z.ZONE))                               ZONE,
       ANY_VALUE(COALESCE(sc.PIN_CODE, 0))                    PINCODE
FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER om
LEFT JOIN SNITCH_DB.MAPLEMONK.STORE_ZONE_MAP z  ON z.BRANCH_CODE::INT = om.BRANCH_CODE::INT
LEFT JOIN SNITCH_DB.MAPLEMONK.STORE_CLUSTERS sc ON TRY_TO_NUMBER(sc.BRANCH_CODE) = om.BRANCH_CODE::INT
WHERE om.BRANCH_CODE NOT IN ({EXCL_BRANCHES})
  AND om.MARKETPLACE_MAPPED NOT IN ({EXCL_MARKETPLACES})
GROUP BY 1
"""

# Warehouse pivotal stock + actual size-level SKU codes per SKU group
WH_SQL = """
SELECT UPPER(REGEXP_SUBSTR("Item SkuCode",'^[^-]+-[^-]+')) SKU,
       SUM(IFF(UPPER("SIZE") IN ('S','30'),  "INVENTORY",0)) WH_S,
       SUM(IFF(UPPER("SIZE") IN ('M','32'),  "INVENTORY",0)) WH_M,
       SUM(IFF(UPPER("SIZE") IN ('L','34'),  "INVENTORY",0)) WH_L,
       SUM(IFF(UPPER("SIZE") IN ('XL','36'), "INVENTORY",0)) WH_XL,
       MAX(IFF(REGEXP_SUBSTR("Item SkuCode",'[^-]+$') IN ('28','30','32','34','36','38'),1,0)) NUMERIC_SIZES
FROM SNITCH_DB.MAPLEMONK.UNICOMMERCE_LIVE_INVENTORY
WHERE "Item SkuCode" NOT ILIKE '%DUMMY%'
GROUP BY 1
"""

# ============================
# 3) FETCH
# ============================
def connect():
    if os.environ.get("SNOW_PRIVATE_KEY"):                    # Modal / DSR style key-pair
        from cryptography.hazmat.primitives import serialization
        raw = os.environ["SNOW_PRIVATE_KEY"]
        pw = os.environ.get("SNOW_KEY_PASSPHRASE") or None
        pem = raw.encode() if "-----BEGIN" in raw else base64.b64decode(raw)
        pkey = serialization.load_pem_private_key(pem, password=pw.encode() if pw else None)
        pkb = pkey.private_bytes(encoding=serialization.Encoding.DER,
                                 format=serialization.PrivateFormat.PKCS8,
                                 encryption_algorithm=serialization.NoEncryption())
        return snowflake.connector.connect(
            user=SNOW_USER, account=SNOW_ACCOUNT, private_key=pkb,
            warehouse=SNOW_WH, database=SNOW_DB, schema=SNOW_SCHEMA,
            **({"role": SNOW_ROLE} if SNOW_ROLE else {}))
    # Snowflake workspace / container fallback (OAuth session token)
    tok_path = os.environ.get("SNOWFLAKE_TOKEN_FILE_PATH", "/snowflake/session/token")
    if not os.path.exists(tok_path):
        raise SystemExit("Snowflake creds missing: set SNOW_USER + SNOW_PRIVATE_KEY (env vars / GitHub secrets / Colab Secrets)")
    tok = open(tok_path).read().strip()
    return snowflake.connector.connect(
        host=os.environ.get("SNOWFLAKE_HOST"), account=os.environ.get("SNOWFLAKE_ACCOUNT"),
        authenticator="oauth", token=tok, warehouse=SNOW_WH, database=SNOW_DB, schema=SNOW_SCHEMA,
        **({"role": os.environ["SNOWFLAKE_ROLE"]} if os.environ.get("SNOWFLAKE_ROLE") else {}))

print("Fetching from Snowflake...")
ctx = connect()
try:
    cur = ctx.cursor()
    def q(sql):
        cur.execute(sql)
        return cur.fetch_pandas_all()
    df_base, df_store, df_wh = q(BASE_SQL), q(STORE_SQL), q(WH_SQL)
finally:
    ctx.close()
EXCL_CATS = {'ACCESSORIES','BAGS','BELTS','LUGGAGE','PERFUMES','SHOES','SUNGLASSES'}
df_base = df_base[~df_base["CATEGORY"].isin(EXCL_CATS)].reset_index(drop=True)   # prefix-derived category too
print("  base rows: %d | stores: %d | wh skus: %d" % (len(df_base), len(df_store), len(df_wh)))

# ============================
# 4) COMPACT PAYLOAD  (index tables + flat arrays keep the HTML small)
# ============================
def _s(v): return "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)
def _i(v):
    try: return 0 if pd.isna(v) else int(round(float(v)))
    except (TypeError, ValueError): return 0

df_store = df_store[df_store["BC"].isin(df_base["BC"].unique())].sort_values("BC").reset_index(drop=True)
st_idx = {int(b): i for i, b in enumerate(df_store["BC"])}
stores = [[_i(r.BC), _s(r.STORE_NAME), _s(r.CITY_CLUSTER) or ("BC%d" % r.BC), _i(r.CITY_STORES),
           _s(r.STATE_CLUSTER) or "UNMAPPED", _s(r.ZONE) or "UNMAPPED", _i(r.PINCODE)]
          for r in df_store.itertuples()]

wh = {r.SKU: r for r in df_wh.itertuples()}
cats = sorted(df_base["CATEGORY"].fillna("OTHERS").unique().tolist())
cat_idx = {c: i for i, c in enumerate(cats)}
sku_list = sorted(df_base["SKU"].unique().tolist())
sku_idx = {s: i for i, s in enumerate(sku_list)}
first = df_base.drop_duplicates("SKU").set_index("SKU")
skus = []
for s in sku_list:
    w = wh.get(s)
    skus.append([s, cat_idx[first.at[s, "CATEGORY"] or "OTHERS"], _i(first.at[s, "IS_PLUS"]),
                 _i(w.NUMERIC_SIZES) if w is not None else 0,
                 _i(w.WH_S) if w is not None else 0, _i(w.WH_M) if w is not None else 0,
                 _i(w.WH_L) if w is not None else 0, _i(w.WH_XL) if w is not None else 0])

U = ["U_XS", "U_S", "U_M", "U_L", "U_XL", "U_XXL", "U_3XL", "U_4XL", "U_5XL", "U_6XL"]
P = [u.replace("U_", "P_") for u in U]
rows = []   # [store, sku, u0..u9, l30, l90, ros*1000, strNum, strDen, inwDays(-1 = never), shelf(0 = same as u)]
for r in df_base.itertuples(index=False):
    d = r._asdict()
    u, p = [_i(d[c]) for c in U], [_i(d[c]) for c in P]
    rows.append([st_idx[int(d["BC"])], sku_idx[d["SKU"]], *u,
                 _i(d["L30"]), _i(d["L90"]), _i((d["ROS"] or 0) * 1000), _i(d["STR_NUM"]),
                 _i(d["STR_DEN"]), -1 if pd.isna(d["INW_DAYS"]) else _i(d["INW_DAYS"]),
                 0 if p == u else p])          # sparse: only rows with JIT carry a shelf array

payload = {"stores": stores, "skus": skus, "cats": cats, "rows": rows,
           "built": datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%d %b %Y, %I:%M %p IST")}
data_json = json.dumps(payload, separators=(",", ":"))

# ============================
# 5) HTML
# ============================
HTML = r"""<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Snitch IST Engine</title>
<style>
:root{--bg:#f5f6f8;--card:#fff;--ink:#1d2433;--mute:#6b7385;--line:#e3e6ec;--acc:#111827;--good:#0f9d58;--warn:#e37400;--bad:#d93025;--chip:#eef1f6}
*{box-sizing:border-box}body{margin:0;font:13px/1.4 -apple-system,Segoe UI,Roboto,Arial,sans-serif;background:var(--bg);color:var(--ink)}
header{display:flex;align-items:center;gap:16px;padding:12px 20px;background:var(--acc);color:#fff;position:sticky;top:0;z-index:5}
header h1{font-size:16px;margin:0}header .sub{color:#aab;font-size:12px}header .sp{flex:1}
.btn{border:1px solid var(--line);background:#fff;color:var(--ink);padding:7px 12px;border-radius:8px;cursor:pointer;font-weight:600}
.btn.pri{background:#2563eb;color:#fff;border-color:#2563eb}.btn:hover{filter:brightness(.96)}
.wrap{display:grid;grid-template-columns:330px 1fr;gap:14px;padding:14px 20px}
aside{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px;height:calc(100vh - 82px);overflow:auto;position:sticky;top:66px}
.sec{border-bottom:1px solid var(--line);padding:10px 2px}.sec:last-child{border:0}
.sec h3{margin:0 0 8px;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:var(--mute)}
.seg{display:flex;background:var(--chip);border-radius:9px;padding:3px;gap:3px}
.seg button{flex:1;border:0;background:none;padding:7px 4px;border-radius:7px;cursor:pointer;font-weight:600;color:var(--mute);font-size:12px}
.seg button.on{background:#fff;color:var(--ink);box-shadow:0 1px 2px rgba(0,0,0,.12)}
label.ck{display:flex;align-items:center;gap:7px;padding:3px 0;cursor:pointer}
.tri{display:flex;justify-content:space-between;align-items:center;padding:3px 0}
.tri select,.num input,select.full,input.full{border:1px solid var(--line);border-radius:6px;padding:4px 6px;font-size:12px;background:#fff}
.num{display:flex;align-items:center;gap:7px;padding:3px 0}.num span{flex:1;text-align:left}.num input[type=number]{width:64px;flex:none}.num input[type=checkbox]{margin:0;flex:none}
.ms{border:1px solid var(--line);border-radius:8px;max-height:130px;overflow:auto;padding:4px 6px;margin-top:4px}
.ms label{display:flex;gap:6px;align-items:center;padding:1px 0;font-size:12px}
.msh{display:flex;justify-content:space-between;align-items:center;margin-top:8px;font-weight:600}
.msh a{font-size:11px;color:#2563eb;cursor:pointer;font-weight:400;margin-left:6px}
.tag{display:inline-block;padding:1px 7px;border-radius:10px;font-size:11px;font-weight:600;background:var(--chip)}
.s1{background:#fde7e9;color:#a50e0e}.s2{background:#fef3e0;color:#9a5300}.s3{background:#e6f4ea;color:#0d652d}.s4{background:#e8f0fe;color:#174ea6}
main{min-width:0}
.kpis{display:grid;grid-template-columns:repeat(6,1fr);gap:10px}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:10px 12px}
.kpi .l{color:var(--mute);font-size:11px;text-transform:uppercase;letter-spacing:.05em}.kpi .v{font-size:20px;font-weight:700;margin-top:2px}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;margin-top:12px}
.tabs{display:flex;gap:4px;padding:8px 10px;border-bottom:1px solid var(--line);align-items:center}
.tabs button{border:0;background:none;padding:7px 12px;border-radius:7px;cursor:pointer;font-weight:600;color:var(--mute)}
.tabs button.on{background:var(--chip);color:var(--ink)}.tabs .sp{flex:1}
.tabs input{border:1px solid var(--line);border-radius:7px;padding:6px 9px;width:230px}
.tbl{overflow:auto;max-height:calc(100vh - 290px)}
table{border-collapse:collapse;width:100%;font-size:12px}
th,td{padding:6px 9px;border-bottom:1px solid var(--line);text-align:left;white-space:nowrap}
th{position:sticky;top:0;background:#fafbfc;cursor:pointer;font-size:11px;text-transform:uppercase;color:var(--mute);letter-spacing:.03em}
td.n,th.n{text-align:right}tr:hover td{background:#fafcff}
.foot{padding:8px 12px;color:var(--mute);font-size:12px;display:flex;gap:10px;align-items:center}
pre.sql{margin:0;padding:14px;font:12px/1.5 ui-monospace,Menlo,Consolas,monospace;white-space:pre-wrap;background:#0f172a;color:#e2e8f0;border-radius:0 0 12px 12px;max-height:calc(100vh - 290px);overflow:auto}
.rf{display:flex;flex-wrap:wrap;gap:8px;align-items:center;padding:10px 12px;border-bottom:1px solid var(--line);background:#fafbfc}
.rf label{display:flex;flex-direction:column;font-size:10px;text-transform:uppercase;letter-spacing:.04em;color:var(--mute);gap:2px}
.rf select{border:1px solid var(--line);border-radius:6px;padding:5px 6px;font-size:12px;max-width:210px;background:#fff;color:var(--ink)}
.rf select.act{border-color:#2563eb;background:#eff6ff}.rf .clr{align-self:flex-end}
.note{color:var(--mute);font-size:11px;margin-top:4px}
.busy{opacity:.5;pointer-events:none}
.s5{background:#f3e8ff;color:#6b21a8}
header .seg{background:#1f2937;width:240px}header .seg button{color:#9ca3af}header .seg button.on{background:#fff;color:var(--ink)}
input.full,textarea.full{width:100%;margin-top:4px;font-family:inherit}textarea.full{resize:vertical}
.ms label.hid{display:none}
.empty{padding:40px 20px;text-align:center;color:var(--mute)}
</style></head><body>
<header><h1>Snitch IST Engine</h1>
<div class="seg" id="page"><button data-v="auto" class="on">Auto IST</button><button data-v="custom">Custom IST</button></div>
<span class="sub" id="built"></span><span class="sp"></span>
<button class="btn" id="dlDetail">Download detail CSV</button>
<button class="btn pri" id="dlUpload">Download IST upload</button></header>
<div class="wrap">
<aside id="ctl"></aside>
<main>
  <div class="kpis" id="kpis"></div>
  <div class="card">
    <div class="rf" id="rf"></div>
    <div class="tabs" id="tabs">
      <button data-t="lines" class="on">Transfer lines</button>
      <button data-t="lanes">Donor &rarr; Receiver</button>
      <button data-t="scen">By scenario / group</button>
      <button data-t="sql">Logic (SQL)</button>
      <span class="sp"></span><input id="search" placeholder="Search SKU / store / category...">
    </div>
    <div id="view"></div>
  </div>
</main></div>
<script>
const D = __DATA__;
const SZ = ["XS","S","M","L","XL","XXL","3XL","4XL","5XL","6XL"];
const NUMSZ = ["28","30","32","34","36","38"];
const SET2 = [2,4,6,6,4,2], SET1 = [1,2,3,3,2,1];          // ratio 1:2:3:3:2:1 per set
const SCN = {1:"NRC cut consolidation",2:"Non-performing full set",3:"Cut-size to active seller",4:"NRC active seller rebalance",5:"Custom (forced)"};
const ST = D.stores.map(s=>({bc:s[0],name:s[1],city:s[2],cityN:s[3],clu:s[4],zone:s[5],pin:s[6]}));
const SK = D.skus.map(s=>({code:s[0],cat:s[1],plus:s[2],num:s[3],wh:[s[4],s[5],s[6],s[7]]}));
// rows: [store, sku, u0..u9, l30, l90, ros*1000, strNum, strDen, inwDays]
const R = D.rows.map(r=>({st:r[0],sk:r[1],u:r.slice(2,12),l30:r[12],l90:r[13],ros:r[14]/1000,
  sn:r[15],sd:r[16],str:r[16]>0?r[15]/r[16]:0,inw:r[17],p:r[18]||r.slice(2,12)}));
// u = store+JIT (cut/full status), p = on-shelf only (what a donor can physically send)
R.forEach(r=>{ r.avail=r.u.reduce((a,b)=>a+b,0); r.shelf=r.p.reduce((a,b)=>a+b,0); });

const STIDX = new Map(ST.map((s,i)=>[s.bc,i])), SKIDX = new Map(SK.map((s,i)=>[s.code,i]));
const Z10 = Array(10).fill(0);
// zero-stock row so a custom receiver without the SKU can still be filled
const blankRow = (st,sk)=>({st,sk,u:Z10.slice(),p:Z10.slice(),l30:0,l90:0,ros:0,sn:0,sd:0,str:0,inw:-1,avail:0,shelf:0});

// ---------- state (one per page: Auto IST / Custom IST) ----------
const mkState = page=>({
  page, type:"city", crossZone:false,
  // custom: mode d1 = 1 donor -> many receivers, r1 = many donors -> 1 receiver; dnr/rcv = sets of BCs
  custom:{mode:"d1", dnr:new Set(), rcv:new Set(), q:{dnr:"",rcv:""}, skuTxt:"", skus:null, bad:[]},
  scen:{1:true,2:true,3:true,4:true},
  inwDays:60, remainderR1:true,
  // tri-state filters: "any" | "yes" | "no"
  f:{whCut:"any", cluCut:"any", ecoCut:"any", dnrCut:"any", rcvCut:"any", rcvFull:"any", nrc:"any"},
  rcvStrRule:true, rcvNeedSales:true,
  caps:{maxRcv:{on:false,v:5}, maxDnr:{on:false,v:5}, laneMin:{on:false,v:15},
        lineMin:{on:false,v:1}, lineMax:{on:false,v:10}, skuMax:{on:false,v:20}, rcvMaxUnits:{on:false,v:300}},
  cats:new Set(D.cats.map((_,i)=>i)), sizeType:"all",
  dnrClu:null, rcvClu:null, dnrSt:null, rcvSt:null,   // null = all
  rf:{scn:"",cat:"",grp:"",dnr:"",rcv:"",size:"",full:"",rank:""},   // results filters (subset output, no re-run)
  tab:"lines", q:"", sort:{col:"qty",dir:-1}
});
let SA = mkState("auto"), SC = mkState("custom"), S = SA;
const csReady = ()=> S.custom.dnr.size>0 && S.custom.rcv.size>0;
const CLUS = [...new Set(ST.map(s=>s.clu))].sort();
const CITIES = [...new Set(ST.map(s=>s.city))].sort();

// ---------- helpers ----------
const sum = a=>a.reduce((x,y)=>x+y,0);
const isCutU = (u,plus)=> plus
  ? (u[6]>0)+(u[7]>0)+(u[8]>0)+(u[9]>0) < 3
  : !(((u[1]>0)+(u[2]>0)+(u[3]>0)+(u[4]>0)) >= 3 && ((u[0]>0)+(u[1]>0)+(u[2]>0)+(u[3]>0)+(u[4]>0)+(u[5]>0)) >= 4);
const whRepl = sk=> sk.wh[0]>=3 && sk.wh[1]>=4 && sk.wh[2]>=4 && sk.wh[3]>=3;   // WH can form a pivotal set
const triOk = (mode,val)=> mode==="any" || (mode==="yes")===!!val;
const sizeCode = (sk,i)=> sk.code + "-" + (i<6 && sk.num ? NUMSZ[i] : SZ[i]);
const groupKey = st=>{
  let g = S.type==="city" ? st.city : S.type==="cluster" ? st.clu : "PAN INDIA";
  return S.crossZone ? g : g + " | " + st.zone;
};
// pincode gap as a distance proxy; unknown pincode = neutral (ties fall through to STR / ROS)
const dist = (a,b)=>{ const x=ST[a.st].pin, y=ST[b.st].pin; return x&&y ? Math.abs(x-y) : 50000; };
const fmt = n=>Number(n).toLocaleString("en-IN");

// ecosystem cut: all stores + WH pivotal >= 5 sets (15/20/20/15)
const ECO = (()=>{ const t = SK.map(()=>[0,0,0,0]);
  R.forEach(r=>{ for(let i=0;i<4;i++) t[r.sk][i]+=r.u[i+1]; });
  return SK.map((sk,i)=> !((t[i][0]+sk.wh[0])>=15 && (t[i][1]+sk.wh[1])>=20 && (t[i][2]+sk.wh[2])>=20 && (t[i][3]+sk.wh[3])>=15)); })();

// ============================================================
// ENGINE
// ============================================================
function run(){
  const CU = S.page==="custom", cs = S.custom;
  if(CU && !csReady()) return [];
  const forced = CU && !!cs.skus;           // SKUs entered -> plan them between the picked stores (S5)
  const topN = CU ? Infinity : 3;           // custom: every picked receiver is eligible
  const dnrCluOk = st=> CU || !S.dnrClu || S.dnrClu.has(st.clu) || S.dnrClu.has("city:"+st.city);
  const rcvCluOk = st=> CU || !S.rcvClu || S.rcvClu.has(st.clu) || S.rcvClu.has("city:"+st.city);
  const dnrStOk  = st=> CU ? cs.dnr.has(st.bc) : (!S.dnrSt || S.dnrSt.has(st.bc));
  const rcvStOk  = st=> CU ? cs.rcv.has(st.bc) : (!S.rcvSt || S.rcvSt.has(st.bc));

  // 1) pool rows by (group, sku) under category / size-type conditions
  const pools = new Map();
  for(const r of R){
    const sk = SK[r.sk], st = ST[r.st];
    if(!S.cats.has(sk.cat)) continue;
    if(S.sizeType==="regular" && sk.plus) continue;
    if(S.sizeType==="plus" && !sk.plus) continue;
    if(CU){ if(!cs.dnr.has(st.bc) && !cs.rcv.has(st.bc)) continue; if(forced && !cs.skus.has(r.sk)) continue; }
    else if(S.type==="city" && st.cityN < 2) continue;      // single-store city clusters not eligible
    const g = CU ? "CUSTOM" : groupKey(st), k = g + "#" + r.sk;
    let p = pools.get(k); if(!p){ p={g, sk:r.sk, rows:[]}; pools.set(k,p); }
    p.rows.push(r);
  }
  if(CU) for(const p of pools.values()){     // picked receivers that don't stock the SKU yet
    if(!p.rows.some(r=> cs.dnr.has(ST[r.st].bc) && r.shelf>0)) continue;
    const have = new Set(p.rows.map(r=>r.st));
    cs.rcv.forEach(bc=>{ const i=STIDX.get(bc); if(i!==undefined && !have.has(i)) p.rows.push(blankRow(i,p.sk)); });
  }

  const lines = [];
  const rcvLive = new Map();    // live receiver stock per (store,sku) so later donors see earlier fills
  const liveU = r=>{ const k=r.st+"#"+r.sk; let v=rcvLive.get(k); if(!v){ v=r.u.slice(); rcvLive.set(k,v);} return v; };

  for(const p of pools.values()){
    if(p.rows.length < 2) continue;
    const sk = SK[p.sk], plus = !!sk.plus, repl = whRepl(sk);
    // group (cluster) cut: pivotal sizes summed across the group's stores
    const gs=[0,0,0,0]; p.rows.forEach(r=>{ for(let i=0;i<4;i++) gs[i]+=r.u[i+1]; });
    const grpCut = !(gs[0]>=3 && gs[1]>=4 && gs[2]>=4 && gs[3]>=3);
    if(!triOk(S.f.whCut, !repl) || !triOk(S.f.cluCut, grpCut) || !triOk(S.f.ecoCut, ECO[p.sk])) continue;

    p.rows.forEach(r=>{ r.cut = isCutU(r.u, plus); r.nrc = r.cut && !repl; });
    // sales rank within pool (rank 1 = best seller never donates in S1-S3)
    const bySales = p.rows.slice().sort((a,b)=> b.l30-a.l30 || b.ros-a.ros || b.avail-a.avail || ST[a.st].name.localeCompare(ST[b.st].name));
    bySales.forEach((r,i)=> r.srank=i+1);
    const netStr = sum(p.rows.map(r=>r.sn)) / (sum(p.rows.map(r=>r.sd)) || 1);
    const inwOk = r=> r.inw<0 || r.inw >= S.inwDays;

    const donorOk = r=> r.shelf>0 && inwOk(r) && dnrStOk(ST[r.st]) && dnrCluOk(ST[r.st])
                       && triOk(S.f.dnrCut, r.cut) && triOk(S.f.nrc, r.nrc);
    const rcvBase = r=> rcvStOk(ST[r.st]) && rcvCluOk(ST[r.st]) && triOk(S.f.rcvCut, r.cut);
    const qualified = p.rows.filter(r=> rcvBase(r) && (!S.rcvNeedSales || r.l30>0) && (!S.rcvStrRule || r.str > netStr));

    const jobs = [];   // {scn, donor, receivers[]}
    const rankRcv = (d,list)=> list.filter(r=>r!==d && r.st!==d.st).sort((a,b)=>
        dist(d,a)-dist(d,b) || b.str-a.str || b.ros-a.ros || b.avail-a.avail).slice(0,topN);
    if(forced){                               // S5: every picked donor with shelf stock sends to picked receivers
      for(const d of p.rows) if(d.shelf>0 && dnrStOk(ST[d.st]) && triOk(S.f.dnrCut, d.cut) && triOk(S.f.nrc, d.nrc))
        jobs.push({scn:5,d,rc:rankRcv(d,p.rows.filter(rcvBase))});
    } else {
    for(const d of p.rows){
      if(!donorOk(d) || d.srank===1) continue;
      if(S.scen[1] && d.cut && d.nrc && d.l30===0) jobs.push({scn:1,d,rc:rankRcv(d,qualified)});
      else if(S.scen[2] && !d.cut && d.l30===0 && d.l90===0) jobs.push({scn:2,d,rc:rankRcv(d,qualified)});
      else if(S.scen[3] && d.cut && !d.nrc && d.l30===0) jobs.push({scn:3,d,rc:rankRcv(d,qualified.filter(r=>!r.cut))});
    }
    // S4: NRC cut stores WITH sales: top 50% by stock receive, bottom 50% donate
    if(S.scen[4]){
      const pool4 = p.rows.filter(r=> r.cut && r.nrc && r.l30>0 && r.avail>0 && inwOk(r))
        .sort((a,b)=> b.avail-a.avail || b.l30-a.l30 || ST[a.st].name.localeCompare(ST[b.st].name));
      if(pool4.length>=2){
        const half = Math.ceil(pool4.length*0.5);
        const rc4 = pool4.slice(0,half).filter(rcvBase).slice(0,topN);
        pool4.slice(half).filter(donorOk).forEach(d=> jobs.push({scn:4,d,rc:rc4.filter(r=>r.st!==d.st)}));
      }
    }
    }

    // allocation: R1 2 sets -> R2 2 sets -> R3 1 set -> remainder to R1 (PLUS: all to R1)
    for(const j of jobs){
      if(!j.rc.length) continue;
      const left = j.d.p.slice();
      const give = (rc,ri,qty,i)=>{ if(qty<=0) return; left[i]-=qty; liveU(rc)[i]+=qty;
        lines.push({scn:j.scn,g:p.g,sk:p.sk,i,qty,d:j.d,r:rc,rank:ri+1}); };
      if(plus){ const r1=j.rc[0]; for(let i=0;i<10;i++) give(r1,0,left[i],i); continue; }
      j.rc.forEach((rc,ri)=>{ const tgt = ri<2 ? SET2 : SET1, cur = liveU(rc);
        for(let i=0;i<6;i++) give(rc,ri,Math.min(Math.max(0,tgt[i]-cur[i]), left[i]), i); });
      if(S.remainderR1) for(let i=0;i<6;i++) give(j.rc[0],0,left[i],i);
    }
  }

  // merge duplicate (donor, receiver, sku, size) lines
  const mg = new Map();
  for(const l of lines){ const k=[l.d.st,l.r.st,l.sk,l.i].join("|"); const m=mg.get(k); if(m) m.qty+=l.qty; else mg.set(k,{...l}); }
  let out = [...mg.values()];

  // ---------- constraints ----------
  const C = S.caps;
  if(C.lineMax.on) out.forEach(l=> l.qty=Math.min(l.qty, C.lineMax.v));
  if(C.lineMin.on) out = out.filter(l=> l.qty>=C.lineMin.v);
  if(C.skuMax.on){                                   // max units of one SKU (all sizes) per receiver
    const acc=new Map(); out.sort((a,b)=> a.rank-b.rank || b.qty-a.qty);
    out.forEach(l=>{ const k=l.r.st+"|"+l.sk, u=acc.get(k)||0, q=Math.max(0,Math.min(l.qty,C.skuMax.v-u)); l.qty=q; acc.set(k,u+q); });
    out = out.filter(l=>l.qty>0);
  }
  const laneTot = ()=>{ const t=new Map(); out.forEach(l=>{ const k=l.d.st+"|"+l.r.st; t.set(k,(t.get(k)||0)+l.qty); }); return t; };
  if(C.laneMin.on){ const t=laneTot(); out = out.filter(l=> t.get(l.d.st+"|"+l.r.st) >= C.laneMin.v); }
  const capLanes = (side, n)=>{       // keep top-n counterparties per store by lane qty
    const t=laneTot(), by=new Map();
    t.forEach((q,k)=>{ const [a,b]=k.split("|"), key = side==="d"?a:b; (by.get(key)||by.set(key,[]).get(key)).push([k,q]); });
    const keep=new Set(); by.forEach(arr=> arr.sort((x,y)=>y[1]-x[1]).slice(0,n).forEach(x=>keep.add(x[0])));
    out = out.filter(l=> keep.has(l.d.st+"|"+l.r.st));
  };
  if(C.maxRcv.on) capLanes("d", C.maxRcv.v);
  if(C.maxDnr.on) capLanes("r", C.maxDnr.v);
  if(C.rcvMaxUnits.on){
    const acc=new Map(); out.sort((a,b)=> a.rank-b.rank || b.qty-a.qty);
    out.forEach(l=>{ const u=acc.get(l.r.st)||0, q=Math.max(0,Math.min(l.qty,C.rcvMaxUnits.v-u)); l.qty=q; acc.set(l.r.st,u+q); });
    out = out.filter(l=>l.qty>0);
  }

  // ---------- post-transfer: does receiver become full size? ----------
  const post = new Map();
  out.forEach(l=>{ const k=l.r.st+"#"+l.sk; let v=post.get(k); if(!v){ v=l.r.u.slice(); post.set(k,v);} v[l.i]+=l.qty; });
  out.forEach(l=>{ l.full = !isCutU(post.get(l.r.st+"#"+l.sk), !!SK[l.sk].plus); });
  if(S.f.rcvFull!=="any") out = out.filter(l=> triOk(S.f.rcvFull, l.full));
  return out;
}

// ============================================================
// UI
// ============================================================
const $ = s=>document.querySelector(s);
const esc = s=>String(s).replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
let OUT = [], OUT_ALL = [];
const sizeLbl = l=> l.i<6 && SK[l.sk].num ? NUMSZ[l.i] : SZ[l.i];
const RF = [ ["scn","Scenario", l=>"S"+l.scn+" "+SCN[l.scn]], ["cat","Category", l=>D.cats[SK[l.sk].cat]],
  ["grp","Group", l=>l.g], ["dnr","Donor store", l=>ST[l.d.st].name.replace(/^SNITCH - /,"")],
  ["rcv","Receiver store", l=>ST[l.r.st].name.replace(/^SNITCH - /,"")], ["size","Size", sizeLbl],
  ["rank","Receiver rank", l=>"R"+l.rank], ["full","Rcv becomes full", l=>l.full?"Yes":"No"] ];
function applyRF(){
  const act = RF.filter(([k])=>S.rf[k]);
  OUT = act.length ? OUT_ALL.filter(l=> act.every(([k,,f])=> f(l)===S.rf[k])) : OUT_ALL.slice();
  OUT.ms = OUT_ALL.ms;
}
function buildRF(){
  // options + unit counts come from the output after the OTHER result filters (cascading)
  $("#rf").innerHTML = RF.map(([k,lbl,f])=>{
    const others = RF.filter(([k2])=>k2!==k && S.rf[k2]);
    const m=new Map(); OUT_ALL.forEach(l=>{ if(others.every(([k2,,f2])=>f2(l)===S.rf[k2])){ const v=f(l); m.set(v,(m.get(v)||0)+l.qty); } });
    if(S.rf[k] && !m.has(S.rf[k])) m.set(S.rf[k],0);
    const opts=[...m.entries()].sort((a,b)=> k==="size"||k==="rank"||k==="scn" ? String(a[0]).localeCompare(String(b[0]),undefined,{numeric:true}) : b[1]-a[1]);
    return `<label>${lbl}<select data-rf="${k}" class="${S.rf[k]?"act":""}"><option value="">All</option>${opts.map(([v,q])=>`<option value="${esc(v)}" ${S.rf[k]===v?"selected":""}>${esc(v)} (${fmt(q)})</option>`).join("")}</select></label>`;
  }).join("") + `<button class="btn clr" id="rfClear">Clear result filters</button>`;
  $("#rf").querySelectorAll("[data-rf]").forEach(x=>x.onchange=()=>{ S.rf[x.dataset.rf]=x.value; applyRF(); buildRF(); render(); });
  $("#rfClear").onclick=()=>{ Object.keys(S.rf).forEach(k=>S.rf[k]=""); applyRF(); buildRF(); render(); };
}

function triRow(key,label){
  return `<div class="tri"><span>${label}</span><select data-f="${key}">
    ${["any","yes","no"].map(v=>`<option value="${v}" ${S.f[key]===v?"selected":""}>${v==="any"?"Any":v==="yes"?"Yes":"No"}</option>`).join("")}</select></div>`;
}
function capRow(key,label){ const c=S.caps[key];
  return `<div class="num"><input type="checkbox" data-cap="${key}" ${c.on?"checked":""}><span>${label}</span><input type="number" min="0" data-capv="${key}" value="${c.v}"></div>`; }
function msBox(id,items,sel){   // items: [value,label]
  return `<div class="ms" id="${id}">${items.map(([v,l])=>`<label><input type="checkbox" value="${esc(v)}" ${!sel||sel.has(v)?"checked":""}>${esc(l)}</label>`).join("")}</div>`;
}
const storeItems = ()=> ST.slice().sort((a,b)=>a.name.localeCompare(b.name)).map(s=>[s.bc, s.name.replace(/^SNITCH - /,"")+" ("+s.bc+")"]);
// custom store picker: the "1" side is single-select; stores picked on the other side are hidden
function csBox(side){
  const cs=S.custom, single=(side==="dnr")===(cs.mode==="d1"), sel=cs[side], other=cs[side==="dnr"?"rcv":"dnr"], q=cs.q[side].toLowerCase();
  return storeItems().filter(([bc])=>!other.has(bc)).map(([bc,l])=>`<label class="${q&&!l.toLowerCase().includes(q)?"hid":""}"><input type="${single?"radio":"checkbox"}" name="cs_${side}" value="${bc}" ${sel.has(bc)?"checked":""}>${esc(l)}</label>`).join("");
}
function customSec(){
  const cs=S.custom, d1=cs.mode==="d1";
  const pick=(side,lbl,multi)=>`<div class="msh">${lbl}<span><span class="note" id="cn_${side}"></span>${multi?`<a data-call="${side}">all shown</a>`:""}<a data-cclr="${side}">clear</a></span></div>
    <input class="full" data-cq="${side}" placeholder="Search store / BC..." value="${esc(cs.q[side])}">
    <div class="ms" id="cs_${side}">${csBox(side)}</div>`;
  return `<div class="sec"><h3>Custom IST</h3>
    <div class="seg" id="cmode">${[["d1","1 Donor &rarr; Many Rcv"],["r1","Many Donors &rarr; 1 Rcv"]].map(([v,l])=>`<button data-v="${v}" class="${cs.mode===v?"on":""}">${l}</button>`).join("")}</div>
    ${pick("dnr", d1?"Donor store":"Donor stores", !d1)}
    ${pick("rcv", d1?"Receiver stores":"Receiver store", d1)}
    <div class="msh">SKUs (optional)<span><a id="cSkuClr">clear</a></span></div>
    <textarea class="full" id="cSku" rows="3" placeholder="SKU groups, comma / newline separated. Empty = all SKUs (scenarios decide).">${esc(cs.skuTxt)}</textarea>
    <div class="note" id="cSkuNote"></div><div class="note" id="cStat"></div></div>`;
}
function csNotes(){
  const cs=S.custom; if(!$("#cStat")) return;
  $("#cn_dnr").textContent=cs.dnr.size+" picked "; $("#cn_rcv").textContent=cs.rcv.size+" picked ";
  $("#cSkuNote").textContent = cs.skus
    ? `${cs.skus.size} SKU(s) matched${cs.bad.length?" · not found: "+cs.bad.slice(0,8).join(", ")+(cs.bad.length>8?" ...":""):""} · forced plan (S5), scenario rules skipped`
    : "No SKUs entered: scenarios S1-S4 decide what moves between the picked stores.";
  $("#cStat").textContent = csReady() ? `${cs.dnr.size} donor(s) → ${cs.rcv.size} receiver(s)` : "Pick at least 1 donor and 1 receiver.";
}
function parseSkus(txt){
  const cs=S.custom, toks=txt.toUpperCase().split(/[\s,;]+/).filter(Boolean), hit=new Set(), bad=[];
  toks.forEach(t=>{ let i=SKIDX.get(t); if(i===undefined && t.includes("-")) i=SKIDX.get(t.replace(/-[^-]+$/,""));   // strip size suffix
    if(i===undefined) bad.push(t); else hit.add(i); });
  cs.skuTxt=txt; cs.skus=toks.length?hit:null; cs.bad=bad;
}
function buildControls(){
  const CU = S.page==="custom";
  const stItems = storeItems();
  const cluItems = [...CLUS.map(c=>[c,"Cluster: "+c]), ...CITIES.map(c=>["city:"+c,"City: "+c])];
  $("#ctl").innerHTML = (CU ? customSec() : `
  <div class="sec"><h3>IST type</h3>
    <div class="seg" id="type">${[["city","Within City"],["cluster","Within Cluster"],["inter","Inter Cluster"]].map(([v,l])=>`<button data-v="${v}" class="${S.type===v?"on":""}">${l}</button>`).join("")}</div>
    <div class="note" id="typeNote"></div>
    <label class="ck" style="margin-top:8px"><input type="checkbox" id="crossZone" ${S.crossZone?"checked":""}> Allow IST across zones (North &harr; South)</label></div>`) + `
  <div class="sec"><h3>Scenarios</h3>
    ${CU?`<div class="note" style="margin:0 0 6px">Used when no SKUs are entered.</div>`:""}
    ${[1,2,3,4].map(n=>`<label class="ck"><input type="checkbox" data-scn="${n}" ${S.scen[n]?"checked":""}><span class="tag s${n}">S${n}</span> ${SCN[n]}</label>`).join("")}
    <div class="num"><span>Donor last inward older than (days)</span><input type="number" id="inwDays" value="${S.inwDays}"></div>
    <label class="ck"><input type="checkbox" id="remR1" ${S.remainderR1?"checked":""}> Send remainder to R1</label></div>
  <div class="sec"><h3>Cut filters</h3>
    ${triRow("whCut","WH cut (WH can't form pivotal set)")}
    ${triRow("cluCut","Cluster cut (group can't form set)")}
    ${triRow("ecoCut","Ecosystem cut (stores + WH &lt; 5 sets)")}
    ${triRow("nrc","Donor is NRC")}
    ${triRow("dnrCut","Donor is cut")}
    ${triRow("rcvCut","Receiver is cut")}
    ${triRow("rcvFull","Receiver becomes full size")}
    <label class="ck"><input type="checkbox" id="rcvStr" ${S.rcvStrRule?"checked":""}> Receiver STR &gt; group STR</label>
    <label class="ck"><input type="checkbox" id="rcvSales" ${S.rcvNeedSales?"checked":""}> Receiver has L30 sales</label></div>
  <div class="sec"><h3>Constraints (apply only when ticked)</h3>
    ${capRow("maxRcv","Max receivers per donor")}
    ${capRow("maxDnr","Max donors per receiver")}
    ${capRow("laneMin","Min units per donor&rarr;receiver")}
    ${capRow("lineMin","Min qty per SKU-size line")}
    ${capRow("lineMax","Max qty per SKU-size line")}
    ${capRow("skuMax","Max qty per SKU per receiver")}
    ${capRow("rcvMaxUnits","Max units into a receiver")}</div>
  <div class="sec"><h3>Conditions</h3>
    <div class="tri"><span>Size type</span><select id="sizeType">
      ${[["all","All"],["regular","Regular only"],["plus","Plus only"]].map(([v,l])=>`<option value="${v}" ${S.sizeType===v?"selected":""}>${l}</option>`).join("")}</select></div>
    <div class="msh">Categories<span><a data-all="msCat">all</a><a data-none="msCat">none</a></span></div>
    ${msBox("msCat", D.cats.map((c,i)=>[i,c]), S.cats)}
    ${CU?"":`<div class="msh">Donor clusters / cities<span><a data-all="msDC">all</a><a data-none="msDC">none</a></span></div>${msBox("msDC",cluItems,S.dnrClu)}
    <div class="msh">Receiver clusters / cities<span><a data-all="msRC">all</a><a data-none="msRC">none</a></span></div>${msBox("msRC",cluItems,S.rcvClu)}
    <div class="msh">Donor stores<span><a data-all="msDS">all</a><a data-none="msDS">none</a></span></div>${msBox("msDS",stItems,S.dnrSt)}
    <div class="msh">Receiver stores<span><a data-all="msRS">all</a><a data-none="msRS">none</a></span></div>${msBox("msRS",stItems,S.rcvSt)}`}
    <button class="btn" id="reset" style="margin-top:10px;width:100%">Reset ${CU?"Custom IST":"all"}</button></div>`;
  wire();
}
function readMs(id, num){ const box=$("#"+id), all=[...box.querySelectorAll("input")], on=all.filter(x=>x.checked).map(x=>num?+x.value:x.value);
  return on.length===all.length ? null : new Set(on); }
function wireCustom(){
  const cs=S.custom, oth=s=> s==="dnr"?"rcv":"dnr";
  const redraw=s=>{ $("#cs_"+s).innerHTML=csBox(s); };
  $("#cmode").querySelectorAll("button").forEach(b=>b.onclick=()=>{ if(cs.mode===b.dataset.v) return; cs.mode=b.dataset.v;
    const one = cs.mode==="d1" ? cs.dnr : cs.rcv; if(one.size>1){ const f=[...one][0]; one.clear(); one.add(f); }   // single side keeps first pick
    buildControls(); recompute(); });
  ["dnr","rcv"].forEach(s=>{
    $("#cs_"+s).onchange=()=>{ cs[s]=new Set([...$("#cs_"+s).querySelectorAll("input:checked")].map(x=>+x.value)); redraw(oth(s)); csNotes(); recompute(); };
    $(`[data-cq="${s}"]`).oninput=e=>{ cs.q[s]=e.target.value; redraw(s); };
    $(`[data-cclr="${s}"]`).onclick=()=>{ cs[s].clear(); redraw("dnr"); redraw("rcv"); csNotes(); recompute(); };
    const all=$(`[data-call="${s}"]`); if(all) all.onclick=()=>{
      $("#cs_"+s).querySelectorAll("label:not(.hid) input").forEach(x=>cs[s].add(+x.value)); redraw(s); redraw(oth(s)); csNotes(); recompute(); };
  });
  let st; $("#cSku").oninput=e=>{ clearTimeout(st); st=setTimeout(()=>{ parseSkus(e.target.value); csNotes(); recompute(); },400); };
  $("#cSkuClr").onclick=()=>{ $("#cSku").value=""; parseSkus(""); csNotes(); recompute(); };
  csNotes();
}
function wire(){
  const c=$("#ctl"), CU=S.page==="custom";
  if(CU) wireCustom();
  else {
    c.querySelectorAll("#type button").forEach(b=>b.onclick=()=>{ S.type=b.dataset.v; buildControls(); recompute(); });
    $("#crossZone").onchange=e=>{S.crossZone=e.target.checked; recompute();};
  }
  c.querySelectorAll("[data-scn]").forEach(x=>x.onchange=()=>{S.scen[x.dataset.scn]=x.checked; recompute();});
  $("#inwDays").onchange=e=>{S.inwDays=+e.target.value||0; recompute();};
  $("#remR1").onchange=e=>{S.remainderR1=e.target.checked; recompute();};
  c.querySelectorAll("[data-f]").forEach(x=>x.onchange=()=>{S.f[x.dataset.f]=x.value; recompute();});
  $("#rcvStr").onchange=e=>{S.rcvStrRule=e.target.checked; recompute();};
  $("#rcvSales").onchange=e=>{S.rcvNeedSales=e.target.checked; recompute();};
  c.querySelectorAll("[data-cap]").forEach(x=>x.onchange=()=>{S.caps[x.dataset.cap].on=x.checked; recompute();});
  c.querySelectorAll("[data-capv]").forEach(x=>x.onchange=()=>{S.caps[x.dataset.capv].v=+x.value||0; if(S.caps[x.dataset.capv].on) recompute();});
  $("#sizeType").onchange=e=>{S.sizeType=e.target.value; recompute();};
  const msRead=()=>{ const cs=readMs("msCat",true); S.cats = cs || new Set(D.cats.map((_,i)=>i));
    if(!CU){ S.dnrClu=readMs("msDC"); S.rcvClu=readMs("msRC"); S.dnrSt=readMs("msDS",true); S.rcvSt=readMs("msRS",true); } recompute(); };
  ["msCat","msDC","msRC","msDS","msRS"].forEach(id=>{ const b=$("#"+id); if(b) b.onchange=msRead; });
  c.querySelectorAll("[data-all],[data-none]").forEach(a=>a.onclick=()=>{ const id=a.dataset.all||a.dataset.none;
    $("#"+id).querySelectorAll("input").forEach(x=>x.checked=!!a.dataset.all); msRead(); });
  $("#reset").onclick=()=>{ if(CU) SC=mkState("custom"); else SA=mkState("auto"); setPage(S.page); };
  if(!CU) $("#typeNote").textContent = {city:"Stores in the same city / geo-cluster (STORE_CLUSTERS). Single-store cities are excluded.",
    cluster:"Stores in the same OFFLINE_MASTER cluster.", inter:"Any store to any store (pan-India)."}[S.type];
}
// Auto IST / Custom IST pages keep separate settings + results view
function setPage(pg){
  S = pg==="custom" ? SC : SA;
  $("#page").querySelectorAll("button").forEach(b=>b.classList.toggle("on",b.dataset.v===pg));
  $("#tabs").querySelectorAll("button").forEach(x=>x.classList.toggle("on",x.dataset.t===S.tab));
  $("#search").value = S.q;
  buildControls(); recompute();
}

function recompute(){
  document.body.classList.add("busy");
  setTimeout(()=>{ const t=performance.now(); OUT_ALL = run(); OUT_ALL.ms = Math.round(performance.now()-t);
    applyRF(); buildRF(); document.body.classList.remove("busy"); render(); }, 10);
}

function kpis(){
  const units=sum(OUT.map(l=>l.qty)), d=new Set(OUT.map(l=>l.d.st)), r=new Set(OUT.map(l=>l.r.st)),
        s=new Set(OUT.map(l=>l.sk)), lanes=new Set(OUT.map(l=>l.d.st+"|"+l.r.st));
  const full = new Set(OUT.filter(l=>l.full).map(l=>l.r.st+"#"+l.sk)).size, rs=new Set(OUT.map(l=>l.r.st+"#"+l.sk)).size;
  $("#kpis").innerHTML = [["Units",fmt(units)],["Lines (SKU-size)",fmt(OUT.length)],["Styles",fmt(s.size)],
    ["Donors / Receivers",d.size+" / "+r.size],["Lanes",fmt(lanes.size)],["Receiver full-size",rs?Math.round(full*100/rs)+"%":"-"]]
    .map(([l,v])=>`<div class="kpi"><div class="l">${l}</div><div class="v">${v}</div></div>`).join("");
}
const COLS = [["scn","Scn"],["dbc","Donor BC"],["dst","Donor store"],["rbc","Rcv BC"],["rst","Receiver store"],
  ["code","SKU code"],["qty","Qty",1],["cat","Category"],["rank","R#",1],["dsz","Donor shelf sizes"],["rsz","Rcv sizes"],["full","Rcv full?"],["g","Group"]];
const szStr = (u,sk)=> u.map((v,i)=>v>0?(i<6&&sk.num?NUMSZ[i]:SZ[i])+":"+v:null).filter(Boolean).join(" ");
function lineRow(l){ const sk=SK[l.sk], d=ST[l.d.st], r=ST[l.r.st];
  return {scn:l.scn,g:l.g,dbc:d.bc,dst:d.name,rbc:r.bc,rst:r.name,code:sizeCode(sk,l.i),cat:D.cats[sk.cat],qty:l.qty,rank:l.rank,
          dsz:szStr(l.d.p,sk),rsz:szStr(l.r.u,sk),full:l.full?"Yes":"No"}; }
function sortRows(rows){ const {col,dir}=S.sort; return rows.sort((a,b)=> (a[col]>b[col]?1:a[col]<b[col]?-1:0)*dir); }
function table(cols,rows,limit){
  const shown = rows.slice(0,limit||rows.length);
  return `<div class="tbl"><table><thead><tr>${cols.map(([k,l,n])=>`<th data-col="${k}" class="${n?"n":""}">${l}${S.sort.col===k?(S.sort.dir<0?" &darr;":" &uarr;"):""}</th>`).join("")}</tr></thead>
  <tbody>${shown.map(r=>`<tr>${cols.map(([k,,n])=>`<td class="${n?"n":""}">${k==="scn"?`<span class="tag s${r[k]}">S${r[k]}</span>`:esc(r[k])}</td>`).join("")}</tr>`).join("")}</tbody></table></div>
  <div class="foot">${fmt(rows.length)} rows${rows.length>shown.length?` (showing first ${fmt(shown.length)} &mdash; downloads include all)`:""} &middot; computed in ${OUT.ms} ms</div>`;
}
function filtered(rows){ const q=S.q.trim().toLowerCase(); if(!q) return rows;
  return rows.filter(r=>Object.values(r).some(v=>String(v).toLowerCase().includes(q))); }

function render(){
  kpis();
  const v=$("#view");
  if(S.page==="custom" && !csReady() && S.tab!=="sql"){
    v.innerHTML = `<div class="empty">Pick donor and receiver stores in the <b>Custom IST</b> panel to build a plan.</div>`; return; }
  if(S.tab==="lines") v.innerHTML = table(COLS, sortRows(filtered(OUT.map(lineRow))), 1500);
  else if(S.tab==="lanes"){
    const m=new Map(); OUT.forEach(l=>{ const k=l.d.st+"|"+l.r.st; let a=m.get(k);
      if(!a){ a={dbc:ST[l.d.st].bc,dst:ST[l.d.st].name,rbc:ST[l.r.st].bc,rst:ST[l.r.st].name,g:l.g,qty:0,lines:0,skus:new Set()}; m.set(k,a);} a.qty+=l.qty; a.lines++; a.skus.add(l.sk); });
    const rows=[...m.values()].map(a=>({...a,skus:a.skus.size}));
    v.innerHTML = table([["g","Group"],["dbc","Donor BC"],["dst","Donor store"],["rbc","Rcv BC"],["rst","Receiver store"],["skus","Styles",1],["lines","Lines",1],["qty","Units",1]], sortRows(filtered(rows)));
  } else if(S.tab==="scen"){
    const m=new Map(); OUT.forEach(l=>{ const k=l.g+"|"+l.scn; let a=m.get(k);
      if(!a){ a={g:l.g,scn:l.scn,reason:SCN[l.scn],qty:0,lines:0,d:new Set(),r:new Set(),s:new Set()}; m.set(k,a);} a.qty+=l.qty; a.lines++; a.d.add(l.d.st); a.r.add(l.r.st); a.s.add(l.sk); });
    const rows=[...m.values()].map(a=>({g:a.g,scn:a.scn,reason:a.reason,dn:a.d.size,rc:a.r.size,skus:a.s.size,lines:a.lines,qty:a.qty}));
    v.innerHTML = table([["g","Group"],["scn","Scn"],["reason","Reason"],["dn","Donors",1],["rc","Receivers",1],["skus","Styles",1],["lines","Lines",1],["qty","Units",1]], sortRows(filtered(rows)));
  } else v.innerHTML = `<pre class="sql">${esc(sqlText())}</pre>`;
  v.querySelectorAll("th[data-col]").forEach(th=>th.onclick=()=>{ const c=th.dataset.col;
    S.sort = S.sort.col===c ? {col:c,dir:-S.sort.dir} : {col:c,dir:-1}; render(); });
}

// Equivalent SQL for the current toggles (for audit / re-running in a worksheet)
function sqlText(){
  if(S.page==="custom") return customSqlText();
  const part = (S.type==="city"?"sc.CLUSTER_NAME":S.type==="cluster"?"om.CLUSTER":"'PAN INDIA'") + (S.crossZone?"":", z.ZONE");
  const tri=(m,expr)=> m==="any"?null:(m==="yes"?expr:"NOT ("+expr+")");
  const w=[ S.type==="city"?"sc.STORES_IN_CLUSTER >= 2":null,
    tri(S.f.whCut,"WH_CUT"), tri(S.f.cluCut,"GROUP_CUT"), tri(S.f.ecoCut,"ECOSYSTEM_CUT"),
    S.cats.size<D.cats.length?"CATEGORY IN ("+[...S.cats].map(i=>"'"+D.cats[i]+"'").join(", ")+")":null,
    S.sizeType!=="all"?"IS_PLUS = "+(S.sizeType==="plus"?1:0):null].filter(Boolean);
  const dw=[`(INW_DAYS IS NULL OR INW_DAYS >= ${S.inwDays})`,"SALES_RANK > 1  -- S1-S3 only",
    tri(S.f.dnrCut,"IS_CUT"), tri(S.f.nrc,"IS_NRC"),
    S.dnrClu?"donor cluster/city IN ("+[...S.dnrClu].map(x=>"'"+x+"'").join(", ")+")":null,
    S.dnrSt?"donor BRANCH_CODE IN ("+[...S.dnrSt].join(", ")+")":null].filter(Boolean);
  const rw=[S.rcvNeedSales?"L30 > 0":null, S.rcvStrRule?"STR > GROUP_STR  -- SUM(L30)/SUM(opening inv) over PARTITION BY ("+part+", SKU)":null,
    tri(S.f.rcvCut,"IS_CUT"), S.rcvClu?"receiver cluster/city IN ("+[...S.rcvClu].map(x=>"'"+x+"'").join(", ")+")":null,
    S.rcvSt?"receiver BRANCH_CODE IN ("+[...S.rcvSt].join(", ")+")":null].filter(Boolean);
  const caps=Object.entries(S.caps).filter(([,c])=>c.on).map(([k,c])=>"--   "+k+" = "+c.v);
  return `-- IST type      : ${({city:"WITHIN CITY",cluster:"WITHIN CLUSTER",inter:"INTER CLUSTER"})[S.type]}  | cross-zone: ${S.crossZone?"ALLOWED":"BLOCKED"}
-- Scenarios     : ${[1,2,3,4].filter(n=>S.scen[n]).map(n=>"S"+n).join(", ")||"none"}
-- Pool partition: PARTITION BY (${part}, SKU_GROUP)

WITH pool AS (
  SELECT b.*, s.STORE_NAME, ${part} AS GRP,
         ROW_NUMBER() OVER (PARTITION BY ${part}, b.SKU ORDER BY L30 DESC, ROS DESC, AVAIL DESC) AS SALES_RANK
  FROM ist_base b JOIN stores s USING (BC)
  ${w.length?"WHERE "+w.join("\n    AND "):""}
),
donors AS (            -- S1: IS_CUT AND IS_NRC AND L30 = 0
  SELECT * FROM pool   -- S2: NOT IS_CUT AND L30 = 0 AND L90 = 0
  WHERE ${dw.join("\n    AND ")}   -- S3: IS_CUT AND NOT IS_NRC AND L30 = 0 (receiver must be full set)
),                     -- S4: IS_CUT AND IS_NRC AND L30 > 0, bottom 50% by stock donate to top-3 of top 50%
receivers AS (
  SELECT * FROM pool
  ${rw.length?"WHERE "+rw.join("\n    AND "):""}
)
-- Per donor: rank receivers by |pincode diff| ASC, STR DESC, ROS DESC, stock DESC; take top 3
-- Gap-fill ratio XS:1 S:2 M:3 L:3 XL:2 XXL:1 -> R1 2 sets, R2 2 sets, R3 1 set${S.remainderR1?", remainder to R1":""}
-- PLUS SKUs: all units to R1
-- Constraints applied after allocation:
${caps.length?caps.join("\n"):"--   none"}
${S.f.rcvFull!=="any"?"-- Keep lines where receiver becomes full size = "+S.f.rcvFull.toUpperCase():""}`;
}
function customSqlText(){
  const cs=S.custom, tri=(m,expr)=> m==="any"?null:(m==="yes"?expr:"NOT ("+expr+")");
  const caps=Object.entries(S.caps).filter(([,c])=>c.on).map(([k,c])=>"--   "+k+" = "+c.v);
  const forced=!!cs.skus, skuList=forced?[...cs.skus].map(i=>"'"+SK[i].code+"'").join(", "):"";
  const w=[`BC IN (${[...cs.dnr,...cs.rcv].join(", ")||"-"})`, forced?`SKU IN (${skuList||"-"})`:null,
    tri(S.f.whCut,"WH_CUT"), tri(S.f.cluCut,"GROUP_CUT"), tri(S.f.ecoCut,"ECOSYSTEM_CUT"),
    S.cats.size<D.cats.length?"CATEGORY IN ("+[...S.cats].map(i=>"'"+D.cats[i]+"'").join(", ")+")":null,
    S.sizeType!=="all"?"IS_PLUS = "+(S.sizeType==="plus"?1:0):null].filter(Boolean);
  const dw=[`BC IN (${[...cs.dnr].join(", ")||"-"})`, "SHELF > 0",
    forced?null:`(INW_DAYS IS NULL OR INW_DAYS >= ${S.inwDays})`, forced?null:"SALES_RANK > 1  -- S1-S3 only",
    tri(S.f.dnrCut,"IS_CUT"), tri(S.f.nrc,"IS_NRC")].filter(Boolean);
  const rw=[`BC IN (${[...cs.rcv].join(", ")||"-"})  -- incl. receivers with zero stock of the SKU`,
    !forced&&S.rcvNeedSales?"L30 > 0":null, !forced&&S.rcvStrRule?"STR > GROUP_STR  -- over the picked stores, per SKU":null,
    tri(S.f.rcvCut,"IS_CUT")].filter(Boolean);
  return `-- IST type      : CUSTOM  | ${cs.mode==="d1"?"1 DONOR -> MANY RECEIVERS":"MANY DONORS -> 1 RECEIVER"}
-- Donor BCs     : ${[...cs.dnr].join(", ")||"none"}
-- Receiver BCs  : ${[...cs.rcv].join(", ")||"none"}
-- SKUs          : ${forced?cs.skus.size+" entered -> FORCED (S5): every picked donor with shelf stock sends; S1-S4 / rank-1 / L30 / STR / inward gates skipped":"none entered -> scenarios "+([1,2,3,4].filter(n=>S.scen[n]).map(n=>"S"+n).join(", ")||"none")}
-- Pool partition: PARTITION BY (SKU_GROUP)  -- picked stores only, no geography

WITH pool AS (
  SELECT b.*, s.STORE_NAME, 'CUSTOM' AS GRP,
         ROW_NUMBER() OVER (PARTITION BY b.SKU ORDER BY L30 DESC, ROS DESC, AVAIL DESC) AS SALES_RANK
  FROM ist_base b JOIN stores s USING (BC)
  WHERE ${w.join("\n    AND ")}
),
donors AS (SELECT * FROM pool WHERE ${dw.join("\n    AND ")}),
receivers AS (SELECT * FROM pool WHERE ${rw.join("\n    AND ")})
-- Per donor: rank ALL picked receivers by |pincode diff| ASC, STR DESC, ROS DESC, stock DESC
-- Gap-fill ratio XS:1 S:2 M:3 L:3 XL:2 XXL:1 -> R1 2 sets, R2 2 sets, R3+ 1 set${S.remainderR1?", remainder to R1":""}
-- PLUS SKUs: all units to R1
-- Constraints applied after allocation:
${caps.length?caps.join("\n"):"--   none"}
${S.f.rcvFull!=="any"?"-- Keep lines where receiver becomes full size = "+S.f.rcvFull.toUpperCase():""}`;
}

// ---------- downloads ----------
function csv(rows,cols){ const e=v=>{ v=String(v??""); return /[",\n]/.test(v)?'"'+v.replace(/"/g,'""')+'"':v; };
  return [cols.map(c=>c[1]).join(","), ...rows.map(r=>cols.map(c=>e(r[c[0]])).join(","))].join("\n"); }
function save(name,text){ const a=document.createElement("a"); a.href=URL.createObjectURL(new Blob([text],{type:"text/csv"})); a.download=name; a.click(); setTimeout(()=>URL.revokeObjectURL(a.href),2000); }
const stamp = ()=> new Date().toISOString().slice(0,10);
// IST upload format - PLACEHOLDER: change columns here once the final format is shared
const UPLOAD_COLS = [["code","SKU Code"],["qty","Quantity"],["dbc","From Branch Code"],["dst","From Store"],["rbc","To Branch Code"],["rst","To Store"]];
const fileTag = ()=> S.page==="custom" ? "custom" : S.type;
$("#dlUpload").onclick=()=> save(`ist_upload_${fileTag()}_${stamp()}.csv`, csv(OUT.map(lineRow).sort((a,b)=>a.dbc-b.dbc||a.rbc-b.rbc||a.code.localeCompare(b.code)), UPLOAD_COLS));
$("#dlDetail").onclick=()=> save(`ist_detail_${fileTag()}_${stamp()}.csv`, csv(OUT.map(lineRow), COLS));
$("#page").onclick=e=>{ const b=e.target.closest("button[data-v]"); if(b && b.dataset.v!==S.page) setPage(b.dataset.v); };

$("#tabs").onclick=e=>{ const b=e.target.closest("button[data-t]"); if(!b) return; S.tab=b.dataset.t;
  $("#tabs").querySelectorAll("button").forEach(x=>x.classList.toggle("on",x===b)); S.sort={col:"qty",dir:-1}; render(); };
let qt; $("#search").oninput=e=>{ clearTimeout(qt); qt=setTimeout(()=>{ S.q=e.target.value; render(); },200); };
$("#built").textContent = "Data as of " + D.built + " · " + fmt(R.length) + " store-SKU rows";
buildControls(); recompute();
</script></body></html>"""

html_out = HTML.replace("__DATA__", data_json.replace("</", "<\\/"))
with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
    f.write(html_out)
print("Built %s (%.1f MB)" % (OUTPUT_FILE, len(html_out) / 1e6))

# ============================
# 6) PUBLISH TO CLOUDFLARE WORKERS KV  (Worker serves it instantly, no redeploy)
# ============================
if CF_ACCOUNT_ID and CF_API_TOKEN and CF_KV_NAMESPACE_ID:
    import requests
    print("Publishing to Workers KV...")
    url = ("https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/%s/values/%s"
           % (CF_ACCOUNT_ID.strip(), CF_KV_NAMESPACE_ID.strip(), KV_KEY))
    resp = requests.put(url, data=html_out.encode("utf-8"), timeout=120,
                        headers={"Authorization": "Bearer " + CF_API_TOKEN.strip(),
                                 "Content-Type": "text/html; charset=utf-8"})
    if resp.status_code != 200 or not resp.json().get("success"):
        raise SystemExit("KV publish failed (%s): %s" % (resp.status_code, resp.text[:500]))
    print("[OK] KV %s/%s updated - live on the Worker now" % (CF_KV_NAMESPACE_ID.strip(), KV_KEY))
else:
    print("KV publish skipped (CF_ACCOUNT_ID / CF_API_TOKEN / CF_KV_NAMESPACE_ID not set) - %s is a static file you can host anywhere" % OUTPUT_FILE)
