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
#               optional SKU list = forced plan (S6) between the picked stores.
#   Output    : size-level SKU code + qty per donor -> receiver, downloadable.
# =============================================================================
# pip install -r requirements.txt   (Colab: !pip install -q pandas pytz requests cryptography "snowflake-connector-python[pandas]")
import json, os, base64, io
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

# Category = OFFLINE_MASTER.NEW_CATEGORY as stored (most common value per style).
# Only when that is blank: SKU-prefix mapping (MP- marketplace copies use their base style code).
# Still unknown -> left out of IST (counted in Analysis), so there is no OTHERS bucket.
CATEGORY_CASE = """
    CASE
      WHEN b REGEXP '^4(MBL).*'                                  THEN 'BELTS'
      WHEN b REGEXP '^4(MBG).*'                                  THEN 'PLUS TOPWEAR'
      WHEN b REGEXP '^4(SWT|LSWT|BSWT).*'                        THEN 'SWEATSHIRTS'
      WHEN b REGEXP '^4(MSS|MSN|SHS|LSHS|BSHS|SFS|LSFS|BSFS).*'  THEN 'SHIRTS'
      WHEN b REGEXP '^4(SHO).*'                                  THEN 'SHOES'
      WHEN b REGEXP '^4(MSH|SH|LSH|BSH).*'                       THEN 'SHORTS'
      WHEN b REGEXP '^4(MST|RN|LRN|BRN|PL|LPL|BPL).*'            THEN 'T-SHIRTS'
      WHEN b REGEXP '^4(MSR|MTR|TRU).*'                          THEN IFF(b LIKE '4TRU%','INNERWEAR','TROUSERS')
      WHEN b REGEXP '^4(TR|LTR|BTR|CH|LCH|BCH).*'                THEN 'TROUSERS'
      WHEN b REGEXP '^4(MVK|MSD|JE|LJE|BJE).*'                   THEN 'JEANS'
      WHEN b REGEXP '^4(JK|LJK|BJK).*'                           THEN 'JACKETS'
      WHEN b REGEXP '^4(MSW|SW|LSW|BSW).*'                       THEN 'SWEATERS'
      WHEN b REGEXP '^4(HD|LHD|BHD).*'                           THEN 'HOODIES'
      WHEN b REGEXP '^4(MOS).*'                                  THEN 'OVERSHIRT'
      WHEN b REGEXP '^4(MSK).*'                                  THEN 'JACKETS'
      WHEN b REGEXP '^4(OS|LOS|BOS).*'                           THEN 'OVERSHIRT'
      WHEN b REGEXP '^4(BL|LBL|BBL).*'                           THEN 'BLAZERS'
      WHEN b REGEXP '^4(CA|LCA|BCA).*'                           THEN 'CARGO PANTS'
      WHEN b REGEXP '^4(CD|LCD|BCD).*'                           THEN 'COORDS'
      WHEN b REGEXP '^4(MTP|JO|LJO|BJO).*'                       THEN 'JOGGERS & TRACKPANTS'
      WHEN b REGEXP '^4(BX).*'                                   THEN 'BOXERS'
      WHEN b REGEXP '^4(BR).*'                                   THEN 'INNERWEAR'
      WHEN b REGEXP '^4(PY).*'                                   THEN 'PYJAMAS'
      ELSE NULL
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
inward AS (                 -- FIRST (oldest) B2B inward per SKU/store; B2B SKU has a size suffix.
    SELECT UPPER(REGEXP_REPLACE(SKU,'-[^-]+$','')) SKU_GROUP, UPPER(TRIM(FINAL_STORE)) STORE,   -- replen inwards also land here,
           MIN(INWARDED_DATE) FIRST_INW                                                       -- so MAX would reset on every replen
    FROM SNITCH_DB.MAPLEMONK.B2B_JOURNEY WHERE INWARDED_DATE IS NOT NULL GROUP BY 1,2
),
-- B2B_JOURNEY holds ~60 days only, so also take the first day the store had stock of the style
-- (daily report, from Dec 2024) and FIRST_ORDER_DATE; inward date = the OLDEST of the three
first_inv AS (
    SELECT UPPER(SKU_GROUP) SKU_GROUP, BRANCH_CODE::INT BC, MIN(DATE) FIRST_INV_DT
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER_DAILY_REPORT_1
    WHERE INVENTORY > 0 AND BRANCH_CODE NOT IN ({EXCL_BRANCHES})
    GROUP BY 1,2
),
first_order AS (
    SELECT f.SKU_GROUP, f.BC, f.FIRST_INV_DT, MIN(d.FIRST_ORDER_DATE) FIRST_ORDER_DT
    FROM first_inv f
    JOIN SNITCH_DB.MAPLEMONK.OFFLINE_MASTER_DAILY_REPORT_1 d
      ON UPPER(d.SKU_GROUP)=f.SKU_GROUP AND d.BRANCH_CODE::INT=f.BC AND d.DATE=f.FIRST_INV_DT
    GROUP BY 1,2,3
),
last_sale AS (              -- most recent offline sale per SKU/store (any window can be derived)
    SELECT UPPER(SKU_GROUP) SKU_GROUP, BRANCH_CODE::INT BC, MAX(ORDER_DATE) LAST_SALE
    FROM SNITCH_DB.MAPLEMONK.STORE_FACT_ITEMS_OFFLINE
    WHERE COALESCE(DOC_PREFIX,'') NOT IN ('OMS','QCOM')
      AND MARKETPLACE_MAPPED NOT IN ({EXCL_MARKETPLACES})
    GROUP BY 1,2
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
),
style_cat AS (              -- one category per style: master value first, prefix only if blank
    SELECT s, COALESCE(nc, {CATEGORY_CASE}) CATEGORY
    FROM (SELECT s, MODE(UPPER(NULLIF(TRIM(NEW_CATEGORY),''))) nc,
                 CASE WHEN s LIKE 'MP-4%' THEN SUBSTR(s,4) WHEN s LIKE 'MP-%' THEN '4M'||SUBSTR(s,4) ELSE s END b
          FROM om GROUP BY 1)
)
SELECT
    om.BRANCH_CODE::INT                                   AS BC,
    om.s                                                  AS SKU,
    sc.CATEGORY                                           AS CATEGORY,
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
    IFF(i.FIRST_INW IS NULL AND fo.FIRST_INV_DT IS NULL AND fo.FIRST_ORDER_DT IS NULL, NULL,
        DATEDIFF(DAY, LEAST(COALESCE(i.FIRST_INW::DATE, '9999-12-31'::DATE), COALESCE(fo.FIRST_INV_DT, '9999-12-31'::DATE),
                            COALESCE(fo.FIRST_ORDER_DT, '9999-12-31'::DATE)), CURRENT_DATE())) AS INW_DAYS,
    -- which source gave the oldest date: 0 B2B first inward, 1 first order date, 2 first-stock day, -1 none
    CASE WHEN i.FIRST_INW IS NULL AND fo.FIRST_INV_DT IS NULL AND fo.FIRST_ORDER_DT IS NULL THEN -1
         WHEN i.FIRST_INW IS NOT NULL AND i.FIRST_INW::DATE <= LEAST(COALESCE(fo.FIRST_INV_DT,'9999-12-31'), COALESCE(fo.FIRST_ORDER_DT,'9999-12-31')) THEN 0
         WHEN fo.FIRST_ORDER_DT IS NOT NULL AND fo.FIRST_ORDER_DT <= COALESCE(fo.FIRST_INV_DT,'9999-12-31') THEN 1
         ELSE 2 END                                       AS INW_SRC,
    DATEDIFF(DAY, ls.LAST_SALE, CURRENT_DATE())           AS LAST_SALE_DAYS
FROM om
JOIN style_cat sc        ON sc.s = om.s
LEFT JOIN opening_inv oi ON oi.SKU_GROUP=om.s AND oi.BC=om.BRANCH_CODE::INT
LEFT JOIN inward i       ON i.SKU_GROUP=om.s AND i.STORE=UPPER(TRIM(om.MARKETPLACE_MAPPED))
LEFT JOIN first_order fo ON fo.SKU_GROUP=om.s AND fo.BC=om.BRANCH_CODE::INT
LEFT JOIN last_sale ls   ON ls.SKU_GROUP=om.s AND ls.BC=om.BRANCH_CODE::INT
LEFT JOIN s90            ON s90.SKU_GROUP=om.s AND s90.BC=om.BRANCH_CODE::INT
"""

# Size-level offline sales, last 30 days (for size STR in receiver ranking)
SIZE_SQL = f"""
SELECT BRANCH_CODE::INT BC, UPPER(SKU_GROUP) SKU, UPPER(REGEXP_SUBSTR(SKU,'[^-]+$')) SZ,
       SUM(COALESCE(TRY_TO_NUMBER(TO_VARCHAR(SUBORDER_QUANTITY)),1)) QTY
FROM SNITCH_DB.MAPLEMONK.STORE_FACT_ITEMS_OFFLINE
WHERE ORDER_DATE >= DATEADD(DAY,-30,CURRENT_DATE())
  AND COALESCE(DOC_PREFIX,'') NOT IN ('OMS','QCOM')
  AND MARKETPLACE_MAPPED NOT IN ({EXCL_MARKETPLACES})
GROUP BY 1,2,3
"""

# Store fill rate = apparel inventory (same exclusions as the IST base) / base stock (GS_SHEET3)
FILL_SQL = f"""
WITH inv AS (SELECT BRANCH_CODE::INT BC, SUM(COALESCE(INVENTORY,0)) INV
             FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER
             WHERE BRANCH_CODE NOT IN ({EXCL_BRANCHES})
               AND UPPER(COALESCE(NEW_CATEGORY,'')) NOT IN ('ACCESSORIES','BAGS','BELTS','LUGGAGE','PERFUMES','SHOES','SUNGLASSES')
               AND UPPER(SKU_GROUP) NOT LIKE 'CB%' AND UPPER(SKU_GROUP) NOT LIKE 'NT%'
               AND UPPER(SKU_GROUP) NOT LIKE 'N0%' AND UPPER(SKU_GROUP) NOT ILIKE '%HANGER%'
             GROUP BY 1),
     bs  AS (SELECT TRY_TO_NUMBER(STORE_CODE) BC, MAX(TRY_TO_NUMBER(TO_VARCHAR(BASE_STOCK))) BASE_STOCK
             FROM SNITCH_DB.MAPLEMONK.GS_SHEET3 GROUP BY 1)
SELECT inv.BC, inv.INV, bs.BASE_STOCK FROM inv LEFT JOIN bs ON bs.BC = inv.BC
"""

STORE_SQL = f"""
SELECT om.BRANCH_CODE::INT BC,
       ANY_VALUE(om.MARKETPLACE_MAPPED)                       STORE_NAME,
       ANY_VALUE(sc.CLUSTER_NAME)                             CITY_CLUSTER,
       ANY_VALUE(sc.STORES_IN_CLUSTER)                        CITY_STORES,
       ANY_VALUE(COALESCE(NULLIF(om.CLUSTER,'None'), z.CLUSTER_NAME)) STATE_CLUSTER,
       ANY_VALUE(UPPER(z.ZONE))                               ZONE,
       ANY_VALUE(COALESCE(sc.PIN_CODE, 0))                    PINCODE,
       -- ownership model is the 2nd token of the store name: SNITCH - COCO - JAYANAGAR
       ANY_VALUE(UPPER(TRIM(SPLIT_PART(om.MARKETPLACE_MAPPED,'-',2)))) STORE_TYPE,
       MODE(UPPER(TRIM(NULLIF(om.STATE,''))))                 STATE
FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER om
LEFT JOIN SNITCH_DB.MAPLEMONK.STORE_ZONE_MAP z  ON z.BRANCH_CODE::INT = om.BRANCH_CODE::INT
LEFT JOIN SNITCH_DB.MAPLEMONK.STORE_CLUSTERS sc ON TRY_TO_NUMBER(sc.BRANCH_CODE) = om.BRANCH_CODE::INT
WHERE om.BRANCH_CODE NOT IN ({EXCL_BRANCHES})
  AND om.MARKETPLACE_MAPPED NOT IN ({EXCL_MARKETPLACES})
GROUP BY 1
"""

# Styles currently on display (front office) per store. LOCATION_WISE_INV_NEW is a LIVE snapshot (not historical):
# SKU group = size SKU without the last '-' part; any size in FRONT_OFFICE = on display
DISP_SQL = """
SELECT DISTINCT TRY_TO_NUMBER(BRANCH_CODE) BC, UPPER(REGEXP_REPLACE(SKU,'-[^-]+$','')) SKU
FROM SNITCH_DB.MAPLEMONK.LOCATION_WISE_INV_NEW
WHERE UPPER(SIMPLIFIED_LOCATION) = 'FRONT_OFFICE' AND COALESCE(INVENTORY_TOTAL,0) > 0
  AND SNAPSHOT_DATE = (SELECT MAX(SNAPSHOT_DATE) FROM SNITCH_DB.MAPLEMONK.LOCATION_WISE_INV_NEW)
"""

# Category fill per store = store inventory of the category / (BASE_STOCK x CATEGORY_MIX) from GS_SHEET3.
# Category per style uses the same rule as BASE_SQL, so it lines up with GS_SHEET3's category names.
CATFILL_SQL = f"""
WITH om AS (
    SELECT BRANCH_CODE::INT BC, UPPER(SKU_GROUP) s, NEW_CATEGORY, COALESCE(INVENTORY,0) INV
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER
    WHERE BRANCH_CODE NOT IN ({EXCL_BRANCHES}) AND MARKETPLACE_MAPPED NOT IN ({EXCL_MARKETPLACES})
),
style_cat AS (              -- same per-style category rule as BASE_SQL (master value first, prefix if blank)
    SELECT s, COALESCE(nc, {CATEGORY_CASE}) CAT
    FROM (SELECT s, MODE(UPPER(NULLIF(TRIM(NEW_CATEGORY),''))) nc,
                 CASE WHEN s LIKE 'MP-4%' THEN SUBSTR(s,4) WHEN s LIKE 'MP-%' THEN '4M'||SUBSTR(s,4) ELSE s END b
          FROM om GROUP BY 1)
),
c AS (SELECT om.BC, sc.CAT, SUM(om.INV) INV FROM om JOIN style_cat sc USING (s) GROUP BY 1, 2),
g AS (SELECT TRY_TO_NUMBER(STORE_CODE) BC, UPPER(TRIM(CATEGORY)) CAT,
             MAX(TRY_TO_NUMBER(TO_VARCHAR(BASE_STOCK))) BASE_STOCK,
             MAX(TRY_TO_NUMBER(TO_VARCHAR(CATEGORY_MIX),10,4)) MIX
      FROM SNITCH_DB.MAPLEMONK.GS_SHEET3 GROUP BY 1, 2)
SELECT g.BC, g.CAT, COALESCE(c.INV,0) INV, g.BASE_STOCK, g.MIX
FROM g LEFT JOIN c ON c.BC = g.BC AND c.CAT = g.CAT
WHERE g.BASE_STOCK > 0 AND g.MIX > 0
"""

# Store x style pairs that must not be sent to that store
EXCL_LIST_SQL = """
SELECT DISTINCT TRY_CAST("Branch code" AS INT) BC, UPPER(TRIM("SKU GROUP")) SKU
FROM SNITCH_DB.MAPLEMONK.EXCLUDE_LIST
WHERE TRY_CAST("Branch code" AS INT) IS NOT NULL AND "SKU GROUP" IS NOT NULL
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
    df_size, df_fill, df_disp = q(SIZE_SQL), q(FILL_SQL), q(DISP_SQL)
    df_catfill, df_excl = q(CATFILL_SQL), q(EXCL_LIST_SQL)
finally:
    ctx.close()
EXCL_CATS = {'ACCESSORIES','BAGS','BELTS','LUGGAGE','PERFUMES','SHOES','SUNGLASSES'}
df_base = df_base[~df_base["CATEGORY"].isin(EXCL_CATS)].reset_index(drop=True)   # prefix-derived category too
_nocat = df_base["CATEGORY"].isna()
uncat = {"styles": int(df_base.loc[_nocat, "SKU"].nunique()), "rows": int(_nocat.sum()),
         "eg": sorted(df_base.loc[_nocat, "SKU"].unique().tolist())[:30]}
df_base = df_base[~_nocat].reset_index(drop=True)          # no category anywhere -> not planned (shown in Analysis)
print("  uncategorised styles left out: %d" % uncat["styles"])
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
STORE_TYPES = {"COCO", "FOCO", "FICO", "COFO", "FOFO"}
fill = {}                      # BC -> fill rate % (apparel inventory / base stock); missing = unknown
for r in df_fill.itertuples():
    inv, base = float(r.INV or 0), float(r.BASE_STOCK) if r.BASE_STOCK is not None and not pd.isna(r.BASE_STOCK) else 0
    if base > 0:
        fill[int(r.BC)] = int(round(inv * 100 / base))
stores = [[_i(r.BC), _s(r.STORE_NAME), _s(r.CITY_CLUSTER) or ("BC%d" % r.BC), _i(r.CITY_STORES),
           _s(r.STATE_CLUSTER) or "UNMAPPED", _s(r.ZONE) or "UNMAPPED", _i(r.PINCODE), fill.get(int(r.BC), -1),
           _s(r.STORE_TYPE) if _s(r.STORE_TYPE) in STORE_TYPES else "UNKNOWN", _s(r.STATE) or "UNKNOWN"]
          for r in df_store.itertuples()]

wh = {r.SKU: r for r in df_wh.itertuples()}
cats = sorted(df_base["CATEGORY"].unique().tolist())
cat_idx = {c: i for i, c in enumerate(cats)}
sku_list = sorted(df_base["SKU"].unique().tolist())
sku_idx = {s: i for i, s in enumerate(sku_list)}
first = df_base.drop_duplicates("SKU").set_index("SKU")
skus = []
for s in sku_list:
    w = wh.get(s)
    skus.append([s, cat_idx[first.at[s, "CATEGORY"]], _i(first.at[s, "IS_PLUS"]),
                 _i(w.NUMERIC_SIZES) if w is not None else 0,
                 _i(w.WH_S) if w is not None else 0, _i(w.WH_M) if w is not None else 0,
                 _i(w.WH_L) if w is not None else 0, _i(w.WH_XL) if w is not None else 0])

U = ["U_XS", "U_S", "U_M", "U_L", "U_XL", "U_XXL", "U_3XL", "U_4XL", "U_5XL", "U_6XL"]
P = [u.replace("U_", "P_") for u in U]
# size label -> slot 0..9 (alpha and numeric share slots, same as the units columns)
SZ_SLOT = {"XS": 0, "S": 1, "M": 2, "L": 3, "XL": 4, "XXL": 5, "2XL": 5, "3XL": 6, "4XL": 7, "5XL": 8, "6XL": 9,
           "28": 0, "30": 1, "32": 2, "34": 3, "36": 4, "38": 5, "40": 6, "42": 7, "44": 8, "46": 9}
size_sales = {}
for r in df_size.itertuples():
    slot = SZ_SLOT.get(_s(r.SZ))
    if slot is None:
        continue
    a = size_sales.setdefault((int(r.BC), r.SKU), [0] * 10)
    a[slot] += _i(r.QTY)
disp = {(int(r.BC), r.SKU) for r in df_disp.itertuples() if r.BC is not None and not pd.isna(r.BC)}
print("  store-styles on display (front office, live): %d" % len(disp))
def _days(v): return -1 if v is None or pd.isna(v) else max(0, _i(v))   # -1 = unknown / never
rows = []   # [store, sku, u0..u9, l30, l90, ros*1000, strNum, strDen, inwDays, shelf(0 = same as u),
            #  lastSaleDays, inwSrc(0 B2B,1 first order,2 first stock,-1 none), sizeSales30(0 = none), onDisplay(1/0)]
for r in df_base.itertuples(index=False):
    d = r._asdict()
    u, p = [_i(d[c]) for c in U], [_i(d[c]) for c in P]
    rows.append([st_idx[int(d["BC"])], sku_idx[d["SKU"]], *u,
                 _i(d["L30"]), _i(d["L90"]), _i((d["ROS"] or 0) * 1000), _i(d["STR_NUM"]),
                 _i(d["STR_DEN"]), _days(d["INW_DAYS"]),
                 0 if p == u else p,           # sparse: only rows with JIT carry a shelf array
                 _days(d["LAST_SALE_DAYS"]), _i(d["INW_SRC"]),
                 size_sales.get((int(d["BC"]), d["SKU"]), 0),
                 1 if (int(d["BC"]), d["SKU"]) in disp else 0])

# category fill % per store, aligned to `cats` (-1 = no mix / base stock -> unknown, allowed)
catfill = [[-1] * len(cats) for _ in stores]
for r in df_catfill.itertuples():
    si, ci = st_idx.get(_i(r.BC)), cat_idx.get(_s(r.CAT))
    target = float(r.BASE_STOCK) * float(r.MIX)
    if si is not None and ci is not None and target > 0:
        catfill[si][ci] = int(round(float(r.INV or 0) * 100 / target))
# EXCLUDE_LIST as [store index, [sku indexes]] - only pairs the page knows
excl_map = {}
for r in df_excl.itertuples():
    si, ki = st_idx.get(_i(r.BC)), sku_idx.get(_s(r.SKU))
    if si is not None and ki is not None:
        excl_map.setdefault(si, []).append(ki)
excl = [[si, sorted(set(v))] for si, v in sorted(excl_map.items())]
print("  category fill cells known: %d | exclude-list pairs loaded: %d"
      % (sum(v >= 0 for row in catfill for v in row), sum(len(v) for _, v in excl)))

payload = {"stores": stores, "skus": skus, "cats": cats, "rows": rows, "uncat": uncat,
           "catfill": catfill, "excl": excl,
           "built": datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%d %b %Y, %I:%M %p IST")}
data_json = json.dumps(payload, separators=(",", ":"))

# ============================
# 5) HTML
# ============================
HTML = r"""<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Snitch IST Engine</title>__FAVICON__
<style>
:root{--bg:#f3f5f9;--card:#fff;--ink:#141a26;--mute:#667085;--line:#e4e7ee;--line2:#eef0f5;--acc:#0b0f19;--chip:#eef1f7;--pri:#2f5bea;--pri2:#eaf0ff;--ok:#12805c;--wn:#b45309;
  --r:12px;--r2:8px;--sh:0 1px 2px rgba(16,24,40,.05),0 1px 3px rgba(16,24,40,.06);--sh2:0 8px 24px rgba(16,24,40,.10);--h:30px}
*{box-sizing:border-box}
body{margin:0;font:13px/1.45 Inter,-apple-system,"Segoe UI",Roboto,Arial,sans-serif;background:var(--bg);color:var(--ink);-webkit-font-smoothing:antialiased}
::-webkit-scrollbar{width:9px;height:9px}::-webkit-scrollbar-thumb{background:#cfd5e1;border-radius:9px;border:2px solid transparent;background-clip:padding-box}
header{display:flex;align-items:center;gap:18px;padding:0 22px;height:58px;background:linear-gradient(90deg,#0b0f19,#161d2e);color:#fff;position:sticky;top:0;z-index:5;box-shadow:0 1px 0 rgba(255,255,255,.06),0 4px 14px rgba(0,0,0,.18)}
header h1{font-size:16px;margin:0}header .sub{color:#98a2b3;font-size:12px}header .sp{flex:1}
header h1.brand{display:flex;align-items:center;gap:12px;white-space:nowrap}
header h1.brand img{height:22px;width:auto;display:block}
header h1.brand .bar{display:block;width:1px;height:22px;background:rgba(255,255,255,.35);font-style:normal}
header h1.brand .wm{font-weight:800;letter-spacing:.16em}
header h1.brand span:last-child{font-weight:600;letter-spacing:.02em;font-size:15px}
.btn{border:1px solid var(--line);background:#fff;color:var(--ink);height:var(--h);padding:0 13px;border-radius:var(--r2);cursor:pointer;font-weight:600;font-size:12px;box-shadow:var(--sh);transition:background .15s,border-color .15s,box-shadow .15s}
.btn:hover{border-color:#cdd3df;background:#f8f9fc}
.btn.pri{background:var(--pri);color:#fff;border-color:var(--pri)}.btn.pri:hover{background:#2449c9;border-color:#2449c9}
.btn.full{width:100%;height:36px}
header .btn{background:rgba(255,255,255,.08);color:#fff;border-color:rgba(255,255,255,.16);box-shadow:none}header .btn:hover{background:rgba(255,255,255,.16)}
.wrap{display:grid;grid-template-columns:340px 1fr;gap:16px;padding:16px 22px}
aside{height:calc(100vh - 90px);overflow:auto;position:sticky;top:74px;display:flex;flex-direction:column;gap:10px;padding-right:4px}
details.cd{background:var(--card);border:1px solid var(--line);border-radius:var(--r);padding:0 14px;box-shadow:var(--sh);position:relative}
details.cd[open]{border-color:#dfe4ee}
details.cd>summary{list-style:none;cursor:pointer;padding:12px 0;font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:#344054;font-weight:700;display:flex;align-items:center;gap:8px}
details.cd>summary::before{content:"";width:6px;height:6px;border-radius:2px;background:var(--pri)}
details.cd>summary::-webkit-details-marker{display:none}
details.cd>summary::after{content:"▾";font-size:12px;margin-left:auto;color:var(--mute);transition:transform .15s}details.cd:not([open])>summary::after{transform:rotate(-90deg)}
details.cd>.bd{padding:0 0 14px;border-top:1px solid var(--line2);padding-top:10px}
.seg{display:flex;background:var(--chip);border-radius:9px;padding:3px;gap:3px}
.seg button{flex:1;border:0;background:none;height:28px;padding:0 6px;border-radius:7px;cursor:pointer;font-weight:600;color:var(--mute);font-size:12px;transition:all .15s}
.seg button:hover{color:var(--ink)}
.seg button.on{background:#fff;color:var(--ink);box-shadow:0 1px 2px rgba(16,24,40,.12)}
header .seg{background:rgba(255,255,255,.08);width:240px}header .seg button{color:#98a2b3}header .seg button:hover{color:#fff}header .seg button.on{background:#fff;color:var(--ink)}
label.ck{display:flex;align-items:center;gap:8px;padding:4px 0;cursor:pointer}
input[type=checkbox]{accent-color:var(--pri);width:15px;height:15px;margin:0;cursor:pointer}
.row{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:4px 0}
.row select,.row input[type=number],input.full,textarea.full,.num input[type=number],.rf select,.tabs input{border:1px solid var(--line);border-radius:var(--r2);height:var(--h);padding:0 8px;font-size:12px;background:#fff;color:var(--ink);font-family:inherit;transition:border-color .15s,box-shadow .15s}
textarea.full{height:auto;padding:6px 8px}
.row select:focus,.row input:focus,input.full:focus,textarea.full:focus,.num input:focus,.rf select:focus,.tabs input:focus{outline:0;border-color:var(--pri);box-shadow:0 0 0 3px rgba(47,91,234,.15)}
.row input[type=number]{width:72px}
input.full,textarea.full{width:100%;margin-top:5px}textarea.full{resize:vertical}
.num{display:flex;align-items:center;gap:8px;padding:4px 0}.num span{flex:1}.num input[type=number]{width:66px}
.ms{border:1px solid var(--line);border-radius:var(--r2);max-height:140px;overflow:auto;padding:4px 8px;margin-top:5px;background:#fcfcfe}
.ms label{display:flex;gap:7px;align-items:center;padding:2px 0;font-size:12px}.ms label:hover{color:var(--pri)}.ms label.hid,.ms label.geoHid{display:none}
.msh{display:flex;justify-content:space-between;align-items:center;margin-top:10px;font-weight:600}
.msh a{font-size:11px;color:var(--pri);cursor:pointer;font-weight:600;margin-left:8px}.msh a:hover{text-decoration:underline}
.sub2{font-size:10.5px;color:var(--mute);text-transform:uppercase;letter-spacing:.07em;margin:12px 0 3px;font-weight:700}
.tag{display:inline-flex;align-items:center;height:20px;padding:0 8px;border-radius:999px;font-size:11px;font-weight:600;background:var(--chip);white-space:nowrap}
.s1{background:#fdecee;color:#a3132b}.s2{background:#fff3e2;color:#9a4f00}.s3{background:#e5f6ee;color:#0b6b46}.s4{background:#e9efff;color:#1d3fae}.s5{background:#e6f7f9;color:#0e6370}.s6{background:#f3eaff;color:#6b21a8}
.p1{background:#fff4ea;color:#9a3412}.p2{background:#e6f8fb;color:#145e73}.p3{background:#eef1f6;color:#334155}
[data-tip]{cursor:help}[data-tip] .i{color:#98a2b3;font-size:11px;margin-left:4px}
#tip{position:fixed;z-index:50;max-width:320px;background:#101828;color:#f9fafb;padding:9px 11px;border-radius:9px;font-size:12px;line-height:1.5;pointer-events:none;display:none;box-shadow:var(--sh2)}
main{min-width:0}
.kpis{display:grid;grid-template-columns:repeat(6,1fr);gap:12px}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:var(--r);padding:12px 14px;box-shadow:var(--sh);position:relative;overflow:hidden}
.kpi::before{content:"";position:absolute;left:0;top:0;bottom:0;width:3px;background:var(--pri)}
.kpi:nth-child(2)::before{background:#12805c}.kpi:nth-child(3)::before{background:#d97706}.kpi:nth-child(4)::before{background:#7c3aed}.kpi:nth-child(5)::before{background:#0891b2}.kpi:nth-child(6)::before{background:#e11d48}
.kpi .l{color:var(--mute);font-size:10.5px;text-transform:uppercase;letter-spacing:.07em;font-weight:600}.kpi .v{font-size:22px;font-weight:700;margin-top:4px;letter-spacing:-.01em;font-variant-numeric:tabular-nums}
.card{background:var(--card);border:1px solid var(--line);border-radius:var(--r);margin-top:14px;box-shadow:var(--sh);overflow:hidden}
.tabs{display:flex;gap:4px;padding:8px 12px;border-bottom:1px solid var(--line);align-items:center;background:#fff}
.tabs button{border:0;background:none;height:30px;padding:0 13px;border-radius:var(--r2);cursor:pointer;font-weight:600;color:var(--mute);font-size:12.5px;transition:all .15s}
.tabs button:hover{color:var(--ink);background:#f6f7fa}
.tabs button.on{background:var(--pri2);color:var(--pri)}.tabs .sp{flex:1}
.tabs input{width:240px}
.tbl{overflow:auto;max-height:calc(100vh - 300px)}
table{border-collapse:separate;border-spacing:0;width:100%;font-size:12px}
th,td{padding:7px 10px;border-bottom:1px solid var(--line2);text-align:left;white-space:nowrap}
th{position:sticky;top:0;z-index:1;background:#f8f9fc;cursor:pointer;font-size:10.5px;text-transform:uppercase;color:var(--mute);letter-spacing:.05em;font-weight:700;border-bottom:1px solid var(--line)}
th:hover{color:var(--ink)}
tbody tr:nth-child(even) td{background:#fcfcfe}
td.n,th.n{text-align:right;font-variant-numeric:tabular-nums}tr:hover td{background:#f3f6ff}
.foot{padding:9px 14px;color:var(--mute);font-size:12px;border-top:1px solid var(--line2);background:#fcfcfe}
.rf{display:flex;flex-wrap:wrap;gap:10px;align-items:flex-end;padding:10px 14px;border-bottom:1px solid var(--line);background:#f9fafc}
.rf label{display:flex;flex-direction:column;font-size:10px;text-transform:uppercase;letter-spacing:.06em;color:var(--mute);gap:3px;font-weight:600}
.rf select{max-width:200px}
.rf select.act{border-color:var(--pri);background:var(--pri2)}.rf .clr{align-self:flex-end}
.note{color:var(--mute);font-size:11.5px;margin-top:5px}.warn{color:var(--wn);font-weight:600}
.busy{opacity:.5;pointer-events:none}
.empty{padding:48px 20px;text-align:center;color:var(--mute)}
.doc{padding:18px 22px;max-height:calc(100vh - 300px);overflow:auto;line-height:1.65}
.doc h4{margin:22px 0 8px;font-size:13px;padding-left:9px;border-left:3px solid var(--pri);line-height:1.3}.doc h4:first-child{margin-top:0}
.doc table{margin:6px 0 12px;white-space:normal;border:1px solid var(--line);border-radius:var(--r2);overflow:hidden}.doc td,.doc th{white-space:normal;vertical-align:top}
.doc tr:last-child td{border-bottom:0}
.doc ul{margin:4px 0 10px;padding-left:20px}.doc code{background:var(--chip);padding:1px 6px;border-radius:5px;font-size:12px}
tr.gx td{cursor:pointer}tr.gx td:first-child::before{content:"▸";display:inline-block;width:14px;color:var(--mute);transition:transform .15s}
tr.gx.open td{background:var(--pri2)}tr.gx.open td:first-child::before{content:"▾";color:var(--pri)}
tr.gsub>td{padding:0 0 0 24px;background:#fbfcff !important;cursor:default}
tr.gsub table{margin:6px 0 10px;border:1px solid var(--line);border-radius:var(--r2);width:auto;min-width:70%}
tr.gsub th{position:static;cursor:default}
table.geo tr.geoG{cursor:pointer}table.geo tr.geoG td{font-weight:600}table.geo tr.geoG.open td{background:var(--chip)}
table.geo .car{display:inline-block;width:14px;color:var(--pri)}table.geo tr.geoS>td{padding:0 0 8px 22px;background:#fbfcfe}
table.geo table.sub{font-size:11.5px;border-left:2px solid var(--pri)}table.geo table.sub th{position:static;cursor:default}
</style></head><body>
<div id="tip"></div>
<header><h1 class="brand">__LOGO__<span>IST Engine</span></h1>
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
      <button data-t="lanes">Store pairs</button>
      <button data-t="scen">By scenario</button>
      <button data-t="ana">Analysis</button>
      <button data-t="logic">Logic</button>
      <span class="sp"></span><input id="search" placeholder="Search SKU / store / category...">
    </div>
    <div id="view"></div>
  </div>
</main></div>
<script>
const D = __DATA__;
const SZ = ["XS","S","M","L","XL","XXL","3XL","4XL","5XL","6XL"];
const NUMSZ = ["28","30","32","34","36","38"];
const SET1 = [1,2,3,3,2,1,0,0,0,0], SETP = [0,0,0,0,0,0,1,1,1,1];   // 1 set = ratio 1:2:3:3:2:1 | plus: 1 each 3XL-6XL
const SCN = {1:"NRC cut consolidation",2:"Dead full set",3:"Cut size to active seller",4:"NRC active seller rebalance",5:"Colour family",6:"Custom (forced)"};
const SCN_TIP = {
  1:"Broken size set, not selling, and the warehouse can't refill it (NRC). Its sizes go to stores where they complete a broken set.",
  2:"Complete size set that hasn't sold for a long time. The set is moved to a store that sells the style.",
  3:"Broken size set, not selling, but the warehouse CAN refill it. The leftover sizes go to stores that sell the style.",
  4:"Broken + NRC but still selling in several stores of the group. The weaker half (by stock) sends sizes to the stronger half so they become full.",
  6:"Custom IST with SKUs entered: every picked donor sends those SKUs to the picked receivers; scenario rules are skipped.",
  5:"Colour family: a store that sells the SKU family (any colour, last 30 days) but lacks this colour, or has a broken set of it, gets the colour up to 1 full set from a store in the group that holds it."};
const PH = {1:"Fill cut",2:"Strengthen",3:"Fill cut + Strengthen"};
const phOf = l=> l.q1===l.qty ? 1 : l.q1===0 ? 2 : 3;      // a merged row can hold both phases
// label of a (merged) row: which parts it holds - Fill cut (q1), Strengthen (rest), Exhaust (q3)
const phLbl = l=> [l.q1>0?PH[1]:null, l.qty-l.q1-(l.q3||0)>0?PH[2]:null, l.q3>0?"Exhaust":null].filter(Boolean).join(" + ");
// strengthen target: X x the ideal set, rounded UP to whole units, split over the sizes by the set ratio
function depthTarget(SET, X){
  const tot = sum(SET), want = Math.ceil(X*tot - 1e-9), raw = SET.map(v=>v*X), t = raw.map(Math.floor);
  let rest = want - sum(t);
  SET.map((v,i)=>[raw[i]-t[i], v, i]).filter(x=>x[1]>0).sort((a,b)=> b[0]-a[0] || b[1]-a[1] || a[2]-b[2])
    .forEach(([,,i])=>{ if(rest>0){ t[i]++; rest--; } });
  return {size:t, total:want};
}
const EXH = {off:"Off", push:"Push leftovers out", aon:"All-or-nothing"};
const exhTip = ()=> "Selected: "+EXH_TIP[S.exhaust]+"  |  Options: "+Object.keys(EXH).filter(k=>k!==S.exhaust).map(k=>EXH_TIP[k]).join("  ");
const EXH_TIP = {
  off:"Off: units no receiver can take stay with the donor (normal behaviour).",
  push:"Push leftovers out: after Fill cut and Strengthen, the donor's remaining set-size units of the style go round-robin to its same ranked receivers (depth cap and fill limits ignored; exclude list, store-pair rules and Max caps still apply) until none are left. A donor with no receiver keeps its stock.",
  aon:"All-or-nothing: a donor's style is planned only if every set-size unit can be placed within all the rules. Otherwise all its lines for that style are dropped and the plan is re-run so other donors can use those receivers."};
const ST = D.stores.map(s=>({bc:s[0],name:s[1],city:s[2],cityN:s[3],clu:s[4],zone:s[5],pin:s[6],fill:s[7]??-1,type:s[8]||"UNKNOWN",state:s[9]||"UNKNOWN"}));
// ---------- store ownership types ----------
// CO = company operated (company bills the end customer): COCO, FOCO, FICO. FO = franchise operated: COFO, FOFO.
const TYPES = ["COCO","FOCO","COFO","FOFO"];
const coOp = t=> t==="COCO"||t==="FOCO"||t==="FICO";
const tNorm = t=> t==="FICO" ? "FOCO" : t;                       // FICO is treated like FOCO (same billing)
const pairKeyT = (a,b)=>{ const x=tNorm(a), y=tNorm(b); return TYPES.indexOf(x)<=TYPES.indexOf(y) ? x+"-"+y : y+"-"+x; };
// difficulty: 1 COCO-COCO | 2 company-operated pair | 3 company-operated -> franchise-operated | 4 franchise-operated donor
const xferLevel = (dt,rt)=> dt==="UNKNOWN"||rt==="UNKNOWN" ? 0 : dt==="COCO"&&rt==="COCO" ? 1 : coOp(dt)&&coOp(rt) ? 2 : coOp(dt) ? 3 : 4;
const PAIRS = (()=>{ const a=[]; TYPES.forEach((x,i)=>TYPES.slice(i).forEach(y=>a.push(x+"-"+y))); return a; })();
// a pair type's group = its company-operated -> franchise direction (as in the finance table);
// the reverse of a level-3 pair (franchise -> company) needs a purchase return, i.e. level 4
const pairLevel = k=>{ const [x,y]=k.split("-"); return Math.min(xferLevel(x,y), xferLevel(y,x)); };
const LEVEL = {0:"Unknown store type",1:"1 · Easy",2:"2 · Moderate",3:"3 · Difficult",4:"4 · Very difficult"};
const sameState = (a,b)=> a.state!=="UNKNOWN" && a.state===b.state;
const stateKnown = (a,b)=> a.state!=="UNKNOWN" && b.state!=="UNKNOWN";
const ssLbl = (a,b)=> !stateKnown(a,b) ? "Unknown" : sameState(a,b) ? "Yes" : "No";
function xferDoc(d,r){                                           // compliance treatment for one store pair
  if(!stateKnown(d,r)) return "Store state unknown - check same-state vs inter-state treatment manually";
  const lv=xferLevel(d.type,r.type), ss=sameState(d,r), eway="E-way bill if goods > ₹50,000";
  if(lv===1) return ss ? "Delivery Challan @ COGS+25%, no GST impact; "+eway : "Tax invoice @ COGS+25% + E-invoice; "+eway;
  if(lv===2) return ss ? "Delivery Challan @ COGS, no GST impact; "+eway : "Tax invoice @ COGS+25% + E-invoice; "+eway;
  if(lv===3) return ss ? "Tax invoice Brand → Franchise @ agreed billing value (e.g. MRP-18% / MRP-35%)"
                       : "Tax invoice Brand → Brand (receiver state) @ Cost+25%, then Brand → Franchise @ agreed billing value";
  if(lv===4){ const pr="Purchase return Franchise → Brand in the purchase state (Brand CN, Franchise DN)";
    const tail = coOp(r.type) ? "" : ss ? ", then Brand → Franchise tax invoice @ agreed billing value"
                                        : ", Brand → Brand (receiver state) @ Cost+25%, then Brand → Franchise @ agreed billing value";
    return pr + (coOp(r.type) && !ss ? ", then Brand → Brand (receiver state) @ Cost+25%" : "") + tail; }
  return "Store type unknown - check manually";
}
const SK = D.skus.map(s=>({code:s[0],cat:s[1],plus:s[2],num:s[3],wh:[s[4],s[5],s[6],s[7]]}));
// colour family = SKU code without its last "-xx" part (4SFS0035-01 -> 4SFS0035)
const FAMS = new Map(); SK.forEach((k,i)=>{ k.fam = k.code.replace(/-[^-]+$/,""); (FAMS.get(k.fam)||FAMS.set(k.fam,[]).get(k.fam)).push(i); });
SK.forEach(k=> k.multi = FAMS.get(k.fam).length > 1);
// rows: [store, sku, u0..u9, l30, l90, ros*1000, strNum, strDen, inwDays, shelf, lastSaleDays, inwSrc, sizeSales30, onDisplay]
const R = D.rows.map(r=>({st:r[0],sk:r[1],u:r.slice(2,12),l30:r[12],l90:r[13],ros:r[14]/1000,
  sn:r[15],sd:r[16],str:r[16]>0?r[15]/r[16]:0,inw:r[17],p:r[18]||r.slice(2,12),lsd:r[19]??-1,isrc:r[20]??-1,zs:r[21]||null,disp:r[22]===1}));
// u = store+JIT (decides cut/full), p = on-shelf only (what a donor can physically send)
R.forEach(r=>{ r.avail=r.u.reduce((a,b)=>a+b,0); r.shelf=r.p.reduce((a,b)=>a+b,0); });
const STIDX = new Map(ST.map((s,i)=>[s.bc,i])), SKIDX = new Map(SK.map((s,i)=>[s.code,i]));
const Z10 = Array(10).fill(0);
const blankRow = (st,sk)=>({st,sk,u:Z10.slice(),p:Z10.slice(),l30:0,l90:0,ros:0,sn:0,sd:0,str:0,inw:-1,lsd:-1,isrc:-1,zs:null,disp:false,avail:0,shelf:0,blank:true});
const CITIES = [...new Set(ST.map(s=>s.city))].sort(), CLUS = [...new Set(ST.map(s=>s.clu))].sort();
// category fill % per store x category (stock / (BASE_STOCK x CATEGORY_MIX)); -1 = no mix -> unknown, allowed
const CF = D.catfill || [];
const catFill = (st,cat)=> CF[st] && CF[st][cat]!=null ? CF[st][cat] : -1;
// EXCLUDE_LIST: style must not be sent to that store
const EXCL = new Set(); (D.excl||[]).forEach(([s,ks])=> ks.forEach(k=> EXCL.add(s*100000+k)));
const isExcl = (st,sk)=> EXCL.has(st*100000+sk);
const FAML = new Map();       // store|family -> L30 units over all colours of the family
R.forEach(r=>{ if(r.l30>0){ const k=r.st+"|"+SK[r.sk].fam; FAML.set(k,(FAML.get(k)||0)+r.l30); } });
const famL = (st,sk)=> FAML.get(st+"|"+SK[sk].fam)||0;

// ---------- state (one per page) ----------
const mkState = page=>({
  page, type:"city", crossZone:false,
  custom:{mode:"d1", dnr:new Set(), rcv:new Set(), q:{dnr:"",rcv:""}, skuTxt:"", skus:null, bad:[]},
  dirty:false, ran:false,                                   // custom: run only on button
  scen:{1:true,2:true,3:true,4:true,5:false},
  win:30, win2:90, inwDays:60,                              // no-sale windows (S1/S3/S4, S2) + inward age
  f:{whCut:"any", cluCut:"any", ecoCut:"any", dnrCut:"any", rcvCut:"any", rcvFull:"any", nrc:"any", dnrDisp:"any"},
  rcvStrRule:true, rcvNeedSales:true, s3Full:false,
  alloc:{n:3, m:0, strengthen:true, fillMax:115, catMax:100, depth:2},   // depth = strengthen cap, x ideal set
  exhaust:"off",                                            // off | push | aon
  useExcl:true,                                             // respect EXCLUDE_LIST for receivers
  colour:{donors:"idle"},                                   // S5 colour family donors: idle | extra
  dnrExcl:true,                                             // respect EXCLUDE_LIST for donors (listed styles never donate)
  ptypes:new Set([...PAIRS,"UNKNOWN"]),                     // allowed store-type pairs (all by default)
  caps:{rcvStyle:{on:false,v:3}, dnrStyle:{on:false,v:3}, laneMin:{on:false,v:15}, laneMax:{on:false,v:200}, laneRows:{on:false,v:2}, styleMin:{on:false,v:3},
        lineMin:{on:false,v:1}, lineMax:{on:false,v:10}, skuMax:{on:false,v:20}, rcvMaxUnits:{on:false,v:300}},
  cats:new Set(D.cats.map((_,i)=>i)), sizeType:"all",
  geo:{dnrCity:null,dnrClu:null,dnrSt:null,rcvCity:null,rcvClu:null,rcvSt:null},   // null = all
  rf:{scn:"",ph:"",cat:"",grp:"",dnr:"",rcv:"",size:"",rank:"",lvl:""},
  tab:"lines", q:"", sort:{col:"qty",dir:-1}
});
let SA = mkState("auto"), SC = mkState("custom"), S = SA;
const csReady = ()=> S.custom.dnr.size>0 && S.custom.rcv.size>0;

// ---------- helpers ----------
const sum = a=>a.reduce((x,y)=>x+y,0);
const isCutU = (u,plus)=> plus
  ? (u[6]>0)+(u[7]>0)+(u[8]>0)+(u[9]>0) < 3
  : !(((u[1]>0)+(u[2]>0)+(u[3]>0)+(u[4]>0)) >= 3 && ((u[0]>0)+(u[1]>0)+(u[2]>0)+(u[3]>0)+(u[4]>0)+(u[5]>0)) >= 4);
const whRepl = sk=> sk.wh[0]>=3 && sk.wh[1]>=4 && sk.wh[2]>=4 && sk.wh[3]>=3;
const triOk = (mode,val)=> mode==="any" || (mode==="yes")===!!val;
const noSale = (r,w)=> r.lsd<0 || r.lsd>=w;                  // no offline sale in the last w days (never sold = true)
const sizeLblI = (sk,i)=> i<6 && sk.num ? NUMSZ[i] : SZ[i];
const sizeCode = (sk,i)=> sk.code + "-" + sizeLblI(sk,i);
const groupKey = st=>{ const g = S.type==="city" ? st.city : S.type==="cluster" ? st.clu : "PAN INDIA"; return S.crossZone ? g : g + " | " + st.zone; };
const pairOk = (a,b)=> a.type==="UNKNOWN"||b.type==="UNKNOWN" ? S.ptypes.has("UNKNOWN") : S.ptypes.has(pairKeyT(a.type,b.type));
const dist = (a,b)=>{ const x=ST[a.st].pin, y=ST[b.st].pin; return x&&y ? Math.abs(x-y) : 50000; };
const fmt = n=>Number(n).toLocaleString("en-IN");
const pct = (a,b)=> b ? Math.round(a*100/b)+"%" : "-";
const geoOk = (st,side)=>{ const g=S.geo; return (!g[side+"City"]||g[side+"City"].has(st.city)) && (!g[side+"Clu"]||g[side+"Clu"].has(st.clu)) && (!g[side+"St"]||g[side+"St"].has(st.bc)); };
const ECO = (()=>{ const t = SK.map(()=>[0,0,0,0]);
  R.forEach(r=>{ for(let i=0;i<4;i++) t[r.sk][i]+=r.u[i+1]; });
  return SK.map((sk,i)=> !((t[i][0]+sk.wh[0])>=15 && (t[i][1]+sk.wh[1])>=20 && (t[i][2]+sk.wh[2])>=20 && (t[i][3]+sk.wh[3])>=15)); })();

// ============================================================
// ENGINE
// ============================================================
function run(){
  const CU = S.page==="custom", cs = S.custom, A = S.alloc, C = S.caps;
  const forced = CU && !!cs.skus;                 // SKUs entered -> plan them between the picked stores (S6)
  const N = CU || !A.n ? Infinity : A.n;          // receivers per donor STORE (all styles)
  const M = CU || !A.m ? Infinity : A.m;          // donors per receiver STORE (all styles)
  const NS = C.rcvStyle.on ? C.rcvStyle.v : Infinity, MS = C.dnrStyle.on ? C.dnrStyle.v : Infinity;   // same, per style
  const dnrStOk = st=> CU ? cs.dnr.has(st.bc) : geoOk(st,"dnr");
  const rcvStOk = st=> CU ? cs.rcv.has(st.bc) : geoOk(st,"rcv");
  const empty = ()=> Object.assign([], {stats:{fun:{}, cutBefore:0, pools:0, poolsSmall:0, passes:0, blocked:0, typeBlocked:0, exclRcv:0, exclDnr:0, p2Store:new Set(), p2Cat:new Set(), exhOk:0, exhLeft:0, pushed:0, aonDropped:0}});
  if(CU && !csReady()) return empty();

  // 1) pool rows by (group, sku)
  const pools = new Map(), GS = new Map(), COL = !!S.scen[5] && !forced;   // GS: group -> stores
  for(const r of R){
    const sk = SK[r.sk], st = ST[r.st];
    if(!S.cats.has(sk.cat)) continue;
    if(S.sizeType==="regular" && sk.plus) continue;
    if(S.sizeType==="plus" && !sk.plus) continue;
    if(CU){ if(!cs.dnr.has(st.bc) && !cs.rcv.has(st.bc)) continue; if(forced && !cs.skus.has(r.sk)) continue; }
    else if(S.type==="city" && st.cityN < 2) continue;        // single-store cities have nobody to swap with
    const g = CU ? "CUSTOM" : groupKey(st), k = g + "#" + r.sk;
    let p = pools.get(k); if(!p){ p={g, sk:r.sk, rows:[]}; pools.set(k,p); }
    p.rows.push(r); (GS.get(g)||GS.set(g,new Set()).get(g)).add(r.st);
  }
  // colour family: stores of the group that sell the family but don't stock this colour join as blank receivers
  if(COL) for(const p of pools.values()){ if(!SK[p.sk].multi || !p.rows.some(r=> r.shelf>0)) continue;
    const have = new Set(p.rows.map(r=>r.st));
    GS.get(p.g).forEach(st=>{ if(!have.has(st) && famL(st,p.sk)>0) p.rows.push(Object.assign(blankRow(st,p.sk),{fam:true})); });
  }
  if(CU) for(const p of pools.values()){           // picked receivers that don't stock the SKU yet
    if(!p.rows.some(r=> cs.dnr.has(ST[r.st].bc) && r.shelf>0)) continue;
    const have = new Set(p.rows.map(r=>r.st));
    cs.rcv.forEach(bc=>{ const i=STIDX.get(bc); if(i!==undefined && !have.has(i)) p.rows.push(blankRow(i,p.sk)); });
  }

  // 2) one full planning pass. blk = store pairs / pair-styles / pair-lines blocked by min rules of earlier passes.
  //    Max caps are enforced while giving, so units over a cap flow on to the next ranked receiver.
  const plan = blk=>{
    const stats = {fun:{}, cutBefore:0, pools:0, poolsSmall:0, typeBlocked:0, exclRcv:0, exclDnr:0, colRcv:0, p2Store:new Set(), p2Cat:new Set(), exhOk:0, exhLeft:0, pushed:0};
    const leftKeys = [];          // donor|style that still hold set-size units after allocation
    const fi = k=> stats.fun[k]=(stats.fun[k]||0)+1;
    const lines = [];
    const live = new Map();     // live receiver stock per (store,sku): later donors see earlier fills
    const liveU = r=>{ const k=r.st+"#"+r.sk; let v=live.get(k); if(!v){ v=r.u.slice(); live.set(k,v);} return v; };
    const cnt = new Map(), add = (k,q)=> cnt.set(k,(cnt.get(k)||0)+q), got = k=> cnt.get(k)||0;
    // store-pair limits: donor -> receiver stores and receiver -> donor stores, overall (N, M) and per style (NS, MS)
    const links = new Map(), lk = k=> links.get(k) || links.set(k,new Set()).get(k);
    const fits = (k,x,max)=>{ const s=links.get(k); return max===Infinity || !s || s.has(x) || s.size < max; };
    const pairFree = (d,r,sk)=> fits("D|"+d,r,N) && fits("R|"+r,d,M) && fits("DS|"+d+"|"+sk,r,NS) && fits("RS|"+r+"|"+sk,d,MS);
    const link = (d,r,sk)=>{ lk("D|"+d).add(r); lk("R|"+r).add(d); lk("DS|"+d+"|"+sk).add(r); lk("RS|"+r+"|"+sk).add(d); };
    const room = (d,r,sk,i)=>{ let m = Infinity;            // units still allowed on this donor -> receiver -> size
      if(C.lineMax.on)     m = Math.min(m, C.lineMax.v     - got("L|"+d+"|"+r+"|"+sk+"|"+i));
      if(C.skuMax.on)      m = Math.min(m, C.skuMax.v      - got("K|"+r+"|"+sk));
      if(C.rcvMaxUnits.on) m = Math.min(m, C.rcvMaxUnits.v - got("R|"+r));
      if(C.laneMax.on)     m = Math.min(m, C.laneMax.v     - got("P|"+d+"|"+r));
      return Math.max(0, m); };

    const stages = [];     // per style: phase 1 / 2 / 3 run for ALL styles in turn, so fill cut gets store slots first
    for(const p of pools.values()){
      if(p.rows.length < 2){ stats.poolsSmall++; continue; }
      const sk = SK[p.sk], plus = !!sk.plus, repl = whRepl(sk), SET = plus ? SETP : SET1;
      const gs=[0,0,0,0]; p.rows.forEach(r=>{ for(let i=0;i<4;i++) gs[i]+=r.u[i+1]; });
      const grpCut = !(gs[0]>=3 && gs[1]>=4 && gs[2]>=4 && gs[3]>=3);
      if(!triOk(S.f.whCut, !repl) || !triOk(S.f.cluCut, grpCut) || !triOk(S.f.ecoCut, ECO[p.sk])) continue;
      stats.pools++;
      p.rows.forEach(r=>{ r.cut = isCutU(r.u, plus); r.nrc = r.cut && !repl; if(r.cut && !r.blank) stats.cutBefore++; });
      // style-level store rank: sell-through first (then L30, ROS, stock)
      p.rows.slice().sort((a,b)=> b.str-a.str || b.l30-a.l30 || b.ros-a.ros || b.avail-a.avail || ST[a.st].name.localeCompare(ST[b.st].name))
        .forEach((r,i)=> r.srank=i+1);
      const netStr = sum(p.rows.map(r=>r.sn)) / (sum(p.rows.map(r=>r.sd)) || 1);
      const inwOk = r=> r.inw<0 || r.inw >= S.inwDays;
      const dnrBase = r=> dnrStOk(ST[r.st]) && !(S.dnrExcl && isExcl(r.st, p.sk)) && triOk(S.f.dnrCut, r.cut) && triOk(S.f.nrc, r.nrc) && triOk(S.f.dnrDisp, r.disp);
      const listed = r=> S.useExcl && isExcl(r.st, p.sk);
      if(S.dnrExcl) stats.exclDnr += p.rows.filter(r=> dnrStOk(ST[r.st]) && r.shelf>0 && isExcl(r.st, p.sk)).length;
      if(S.useExcl) stats.exclRcv += p.rows.filter(r=> rcvStOk(ST[r.st]) && listed(r)).length;
      const rcvBase = r=> rcvStOk(ST[r.st]) && triOk(S.f.rcvCut, r.cut) && !listed(r);
      const qualified = forced ? p.rows.filter(rcvBase)
        : p.rows.filter(r=> !r.fam && rcvBase(r) && (!S.rcvNeedSales || r.l30>0) && (!S.rcvStrRule || r.str > netStr));

      // donors per scenario (each donor gets one scenario)
      const jobs = [];
      if(forced){
        for(const d of p.rows) if(d.shelf>0 && dnrBase(d)){ fi("6_ok"); jobs.push({scn:6,d,pool:qualified}); }
      } else {
        for(const d of p.rows){
          if(d.blank) continue;
          const s = S.scen[1] && d.cut && d.nrc && noSale(d,S.win) ? 1
                  : S.scen[2] && !d.cut && noSale(d,S.win2) ? 2
                  : S.scen[3] && d.cut && !d.nrc && noSale(d,S.win) ? 3 : 0;
          if(!s) continue;
          fi(s+"_cond"); if(!dnrBase(d)) continue;
          fi(s+"_flt");  if(!(d.shelf>0)) continue;
          fi(s+"_shelf"); if(!inwOk(d)) continue;
          fi(s+"_inw");  if(d.srank===1) continue;
          fi(s+"_ok");
          jobs.push({scn:s, d, pool: s===3 && S.s3Full ? qualified.filter(r=>!r.cut) : qualified});
        }
        if(S.scen[4]){       // still-selling NRC cut stores: top half by stock receive, bottom half donate
          const pool4 = p.rows.filter(r=> !r.blank && r.cut && r.nrc && !noSale(r,S.win) && r.avail>0 && inwOk(r))
            .sort((a,b)=> b.avail-a.avail || b.l30-a.l30 || ST[a.st].name.localeCompare(ST[b.st].name));
          if(pool4.length>=2){
            const half = Math.ceil(pool4.length*0.5), rc4 = pool4.slice(0,half).filter(rcvBase);
            pool4.slice(half).forEach(d=>{ fi("4_cond"); if(dnrBase(d)){ fi("4_flt"); if(d.shelf>0){ fi("4_shelf"); fi("4_inw"); fi("4_ok"); jobs.push({scn:4,d,pool:rc4}); } } });
          }
        }
        // S5 colour family: receivers sell the family and lack this colour (or hold a broken set of it)
        if(COL && sk.multi){
          const rc6 = p.rows.filter(r=> (r.blank || r.cut) && famL(r.st,p.sk)>0 && rcvBase(r));
          if(rc6.length){ stats.colRcv += rc6.filter(r=>r.blank).length;
            const busy = new Set(jobs.map(j=>j.d));
            for(const d of p.rows){ if(d.blank || busy.has(d)) continue;
              const idle = noSale(d,S.win); if(!idle && S.colour.donors!=="extra") continue;
              fi("5_cond"); if(!dnrBase(d)) continue; fi("5_flt"); if(!(d.shelf>0)) continue; fi("5_shelf"); if(!inwOk(d)) continue; fi("5_inw"); fi("5_ok");
              jobs.push({scn:5, d, pool:rc6, keep:!idle}); } }
        }
      }
      for(let x=jobs.length-1; x>=0; x--) if(blk.dnr.has(jobs[x].d.st+"|"+p.sk)) jobs.splice(x,1);   // all-or-nothing drops
      if(!jobs.length) continue;
      jobs.sort((a,b)=> a.scn-b.scn || b.d.shelf-a.d.shelf);

      // allocation
      jobs.forEach(j=>{ j.left = j.keep ? j.d.p.map((v,i)=> Math.max(0, Math.min(v, j.d.u[i]-SET[i]))) : j.d.p.slice(); j.used=[]; });
      const give = (j,rc,i,q,ph)=>{
        const d=j.d.st, r=rc.st;
        if(blk.line.has(d+"|"+r+"|"+p.sk+"|"+i)) return 0;
        if(!pairFree(d,r,p.sk)) return 0;
        q = Math.min(q, j.left[i], room(d,r,p.sk,i)); if(q<=0) return 0;
        link(d,r,p.sk);
        j.left[i]-=q; liveU(rc)[i]+=q;
        add("L|"+d+"|"+r+"|"+p.sk+"|"+i,q); add("K|"+r+"|"+p.sk,q); add("R|"+r,q); add("P|"+d+"|"+r,q);
        let k=j.used.indexOf(rc); if(k<0){ j.used.push(rc); k=j.used.length-1; }
        lines.push({scn:j.scn,ph,g:p.g,sk:p.sk,i,qty:q,d:j.d,r:rc,rank:k+1}); return q; };
      // ranking: 1) missing sizes this donor can fill  2) size ROS of those sizes (30d size sales / 30)
      //          3) distance | tie: style STR, then L30
      const sizeRos = (r,idx)=>{ let s=0; idx.forEach(i=>{ s += r.zs ? r.zs[i] : 0; }); return s/30; };
      const rank = (j,list,fillMode)=> list.map(r=>{ const cur=liveU(r), idx=[];
          for(let i=0;i<10;i++) if(SET[i] && j.left[i]>0 && (!fillMode || cur[i]<SET[i])) idx.push(i);
          return {r, n: fillMode?idx.length:0, s:sizeRos(r,idx), dd:dist(j.d,r)}; })
        .filter(x=> !fillMode || x.n>0)
        .sort((a,b)=> b.n-a.n || (j.scn===5 ? famL(b.r.st,p.sk)-famL(a.r.st,p.sk) : 0) || b.s-a.s || a.dd-b.dd || b.r.str-a.r.str || b.r.l30-a.r.l30).map(x=>x.r);
      const other = (j,r)=>{ if(r===j.d || r.st===j.d.st) return false;
        if(!pairOk(ST[j.d.st], ST[r.st])){ stats.typeBlocked++; return false; }
        const k=j.d.st+"|"+r.st; return !blk.lane.has(k) && !blk.style.has(k+"|"+p.sk); };

      stages.push({ ph1:()=>{
      // Phase 1 - fill cut: top each cut receiver up to 1 set with the sizes it is missing
      for(const j of jobs){
        const cand = rank(j, j.pool.filter(r=> other(j,r) && isCutU(liveU(r),plus) && pairFree(j.d.st,r.st,p.sk)), true);
        for(const rc of cand){ const cur=liveU(rc); for(let i=0;i<10;i++) if(SET[i]) give(j,rc,i, Math.max(0,SET[i]-cur[i]), 1); }
      }
      }, ph2:()=>{
      // Phase 2 - strengthen: +1 set per receiver per round, R1..RN, back to R1, until each receiver reaches
      //           the depth target (X x ideal set, rounded up) or the donor runs out. X <= 1 = no strengthening.
      const DT = depthTarget(SET, A.depth);
      if(A.strengthen && A.depth > 1) for(const j of jobs){
        if(!sum(j.left) || j.scn===5) continue;                            // colour family: 1 set only
        const ok = r=>{ if(!other(j,r) || isCutU(liveU(r),plus)) return false;
          if(forced) return true;                                          // custom forced SKUs skip the phase-2 gates
          if(!(r.l30>0)) return false;
          const k = r.st+"#"+p.sk, sf = ST[r.st].fill, cf = catFill(r.st, sk.cat);
          if(!(sf<0 || sf < A.fillMax)){ stats.p2Store.add(k); return false; }   // store over its fill limit
          if(!(cf<0 || cf < A.catMax)){ stats.p2Cat.add(k); return false; }      // style's category over its fill limit
          return true; };
        const keep = j.used.filter(ok);
        const fresh = rank(j, j.pool.filter(r=> ok(r) && !j.used.includes(r) && pairFree(j.d.st,r.st,p.sk)), false);
        const list = [...keep, ...fresh]; if(!list.length) continue;
        const lvl = list.map(r=>{ const cur=liveU(r); let m=Infinity; for(let i=0;i<10;i++) if(SET[i]) m=Math.min(m, Math.floor(cur[i]/SET[i])); return m; });
        const setUnits = cur=> cur.reduce((a,v,i)=> a+(SET[i]?v:0), 0);
        for(let t=1; t<=200; t++){
          let moved = 0;
          list.forEach((rc,ri)=>{ const cur=liveU(rc);
            for(let i=0;i<10;i++) if(SET[i]){
              const room2 = DT.total - setUnits(cur); if(room2<=0) break;           // receiver reached its depth
              moved += give(j,rc,i, Math.min(room2, Math.max(0, Math.min(DT.size[i], (lvl[ri]+t)*SET[i]) - cur[i])), 2); } });
          if(!moved && t > Math.ceil(A.depth)+1) break;                           // everyone at depth / caps reached
          if(!j.left.some((v,i)=> v>0 && SET[i])) break;                          // donor empty
        }
      }
      }, ph3:()=>{
      // Exhaust - push leftovers out: remaining set-size units go unit by unit, round-robin, to the donor's ranked receivers
      if(S.exhaust==="push") for(const j of jobs){ if(j.scn===5) continue;
        const rcv = j.used.filter(r=> !blk.lane.has(j.d.st+"|"+r.st) && !blk.style.has(j.d.st+"|"+r.st+"|"+p.sk));
        if(!rcv.length) continue;
        for(let i=0;i<10;i++) if(SET[i]){
          let idle = 0, ri = 0;
          while(j.left[i]>0 && idle < rcv.length){ const q = give(j, rcv[ri % rcv.length], i, 1, 3); stats.pushed += q; idle = q ? 0 : idle+1; ri++; }
        }
      }
      for(const j of jobs) if(j.used.length && j.scn!==5){ const left = j.left.some((v,i)=> v>0 && SET[i]);
        if(left){ stats.exhLeft++; leftKeys.push(j.d.st+"|"+p.sk); } else stats.exhOk++; }
      }});
    }
    stages.forEach(g=>g.ph1()); stages.forEach(g=>g.ph2()); stages.forEach(g=>g.ph3());
    // merge duplicate (donor, receiver, sku, size) lines: one upload row, q1 keeps the Fill-cut part
    const mg = new Map();
    for(const l of lines){ const k=[l.d.st,l.r.st,l.sk,l.i].join("|"); const m=mg.get(k), q1=l.ph===1?l.qty:0, q3=l.ph===3?l.qty:0;
      if(m){ m.qty+=l.qty; m.q1+=q1; m.q3+=q3; m.ph=Math.min(m.ph,l.ph);} else mg.set(k,{...l,q1,q3,ph:Math.min(l.ph,2)}); }
    const out = [...mg.values()]; out.stats = stats; out.leftKeys = leftKeys; return out;
  };

  // 3) min rules: block what fails and re-plan, so freed stock goes to the next receivers
  const fails = out=>{
    const f = {lane:[], style:[], line:[], dnr: S.exhaust==="aon" ? (out.leftKeys||[]) : []};
    const tot = keyf=>{ const t=new Map(); out.forEach(l=>{ const k=keyf(l); t.set(k,(t.get(k)||0)+l.qty); }); return t; };
    if(C.lineMin.on) out.forEach(l=>{ if(l.qty < C.lineMin.v) f.line.push(l.d.st+"|"+l.r.st+"|"+l.sk+"|"+l.i); });
    if(C.styleMin.on) tot(l=>l.d.st+"|"+l.r.st+"|"+l.sk).forEach((q,k)=>{ if(q < C.styleMin.v) f.style.push(k); });
    if(C.laneMin.on) tot(l=>l.d.st+"|"+l.r.st).forEach((q,k)=>{ if(q < C.laneMin.v) f.lane.push(k); });
    if(C.laneRows.on){ const n=new Map(); out.forEach(l=>{ const k=l.d.st+"|"+l.r.st; n.set(k,(n.get(k)||0)+1); });
      n.forEach((c,k)=>{ if(c < C.laneRows.v) f.lane.push(k); }); }
    return f; };
  const blk = {lane:new Set(), style:new Set(), line:new Set(), dnr:new Set()};
  const nBlk = ()=> blk.lane.size+blk.style.size+blk.line.size+blk.dnr.size;
  let out = plan(blk), pass = 1;
  for(; pass < 12; pass++){
    const f = fails(out), n0 = nBlk();
    f.lane.forEach(k=>blk.lane.add(k)); f.style.forEach(k=>blk.style.add(k)); f.line.forEach(k=>blk.line.add(k)); f.dnr.forEach(k=>blk.dnr.add(k));
    if(nBlk() === n0) break;                                         // nothing new failed -> plan is final
    out = plan(blk);
  }
  { const f = fails(out);                                           // safety net if the loop hit its limit
    const L=new Set(f.lane), Y=new Set(f.style), I=new Set(f.line), X=new Set(f.dnr);
    if(L.size||Y.size||I.size||X.size){ const st=out.stats; out = out.filter(l=>{ const k=l.d.st+"|"+l.r.st;
      return !L.has(k) && !Y.has(k+"|"+l.sk) && !I.has(k+"|"+l.sk+"|"+l.i) && !X.has(l.d.st+"|"+l.sk); }); out.stats=st;
      if(X.size){ st.exhLeft -= X.size; st.aonExtra = X.size; } } }
  const stats = out.stats; stats.passes = pass; stats.blocked = blk.lane.size+blk.style.size+blk.line.size;
  stats.aonDropped = blk.dnr.size + (stats.aonExtra||0);

  // ---------- does the receiver end up full size? ----------
  const post = new Map();
  out.forEach(l=>{ const k=l.r.st+"#"+l.sk; let v=post.get(k); if(!v){ v=l.r.u.slice(); post.set(k,v);} v[l.i]+=l.qty; });
  out.forEach(l=>{ const plus=!!SK[l.sk].plus; l.wasCut = isCutU(l.r.u,plus); l.full = !isCutU(post.get(l.r.st+"#"+l.sk), plus); });
  if(S.f.rcvFull!=="any"){ out = out.filter(l=> triOk(S.f.rcvFull, l.full)); out.stats = stats; }
  return out;
}

// ============================================================
// UI
// ============================================================
const $ = s=>document.querySelector(s);
const esc = s=>String(s).replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const tipA = t=> `data-tip="${esc(t)}"`;
const nm = st=> st.name.replace(/^SNITCH - /,"");
let OUT = [], OUT_ALL = [];
OUT_ALL.stats = {fun:{},cutBefore:0,pools:0,poolsSmall:0};

// tooltips: one floating box for every [data-tip]
document.addEventListener("mouseover", e=>{ const t=e.target.closest("[data-tip]"), b=$("#tip");
  if(!t){ b.style.display="none"; return; } b.textContent=t.dataset.tip; b.style.display="block"; });
document.addEventListener("mousemove", e=>{ const b=$("#tip"); if(b.style.display!=="block") return;
  const x=Math.min(e.clientX+14, innerWidth-b.offsetWidth-8), y=Math.min(e.clientY+14, innerHeight-b.offsetHeight-8);
  b.style.left=x+"px"; b.style.top=y+"px"; });

// result filters (subset output, no re-run). "full" is the same setting as Receiver rules -> Receiver becomes full size
const RF = [ ["scn","Scenario", l=>"S"+l.scn+" "+SCN[l.scn]], ["ph","Phase", phLbl], ["cat","Category", l=>D.cats[SK[l.sk].cat]],
  ["grp","Group", l=>l.g], ["dnr","Donor store", l=>nm(ST[l.d.st])], ["rcv","Receiver store", l=>nm(ST[l.r.st])],
  ["size","Size", l=>sizeLblI(SK[l.sk],l.i)], ["rank","Receiver rank", l=>"R"+l.rank],
  ["lvl","Transfer level", l=>LEVEL[xferLevel(ST[l.d.st].type,ST[l.r.st].type)]] ];
function applyRF(){
  const act = RF.filter(([k])=>S.rf[k]);
  OUT = act.length ? OUT_ALL.filter(l=> act.every(([k,,f])=> f(l)===S.rf[k])) : OUT_ALL.slice();
  OUT.ms = OUT_ALL.ms;
}
function buildRF(){
  const sel = RF.map(([k,lbl,f])=>{
    const others = RF.filter(([k2])=>k2!==k && S.rf[k2]);
    const m=new Map(); OUT_ALL.forEach(l=>{ if(others.every(([k2,,f2])=>f2(l)===S.rf[k2])){ const v=f(l); m.set(v,(m.get(v)||0)+l.qty); } });
    if(S.rf[k] && !m.has(S.rf[k])) m.set(S.rf[k],0);
    const opts=[...m.entries()].sort((a,b)=> ["size","rank","scn","ph","lvl"].includes(k) ? String(a[0]).localeCompare(String(b[0]),undefined,{numeric:true}) : b[1]-a[1]);
    return `<label>${lbl}<select data-rf="${k}" class="${S.rf[k]?"act":""}"><option value="">All</option>${opts.map(([v,q])=>`<option value="${esc(v)}" ${S.rf[k]===v?"selected":""}>${esc(v)} (${fmt(q)})</option>`).join("")}</select></label>`;
  }).join("");
  const full = `<label ${tipA("Same setting as Receiver rules > Receiver becomes full size. Changing it re-runs the plan.")}>Rcv becomes full<select id="rfFull" class="${S.f.rcvFull!=="any"?"act":""}">${[["any","All"],["yes","Yes"],["no","No"]].map(([v,l])=>`<option value="${v}" ${S.f.rcvFull===v?"selected":""}>${l}</option>`).join("")}</select></label>`;
  $("#rf").innerHTML = sel + full + `<button class="btn clr" id="rfClear">Clear result filters</button>`;
  $("#rf").querySelectorAll("[data-rf]").forEach(x=>x.onchange=()=>{ S.rf[x.dataset.rf]=x.value; applyRF(); buildRF(); render(); });
  $("#rfFull").onchange=e=>{ S.f.rcvFull=e.target.value; const s=$('[data-f="rcvFull"]'); if(s) s.value=S.f.rcvFull; recompute(); };
  $("#rfClear").onclick=()=>{ Object.keys(S.rf).forEach(k=>S.rf[k]=""); applyRF(); buildRF(); render(); };
}

// ---------- sidebar building blocks ----------
const card = (id,title,body,open=true,tip)=> `<details class="cd" id="cd_${id}" ${open?"open":""}><summary ${tip?tipA(tip):""}>${title}</summary><div class="bd">${body}</div></details>`;
function triRow(key,label,tip){
  return `<div class="row" ${tip?tipA(tip):""}><span>${label}${tip?'<span class="i">ⓘ</span>':""}</span><select data-f="${key}">
    ${["any","yes","no"].map(v=>`<option value="${v}" ${S.f[key]===v?"selected":""}>${v==="any"?"Any":v==="yes"?"Yes":"No"}</option>`).join("")}</select></div>`;
}
function capRow(key,label,tip){ const c=S.caps[key];
  return `<div class="num" ${tip?tipA(tip):""}><input type="checkbox" data-cap="${key}" ${c.on?"checked":""}><span>${label}${tip?'<span class="i">ⓘ</span>':""}</span><input type="number" min="0" data-capv="${key}" value="${c.v}"></div>`; }
function msBox(id,items,sel,search){   // items: [value,label]
  return (search?`<input class="full" data-ms="${id}" placeholder="Search...">`:"") +
    `<div class="ms" id="${id}">${items.map(([v,l])=>`<label><input type="checkbox" value="${esc(v)}" ${!sel||sel.has(v)?"checked":""}>${esc(l)}</label>`).join("")}</div>`;
}
const msHead = (id,label)=> `<div class="msh">${label}<span><a data-all="${id}">all</a><a data-none="${id}">none</a></span></div>`;
const storeItems = ()=> ST.slice().sort((a,b)=>a.name.localeCompare(b.name)).map(s=>[s.bc, nm(s)+" ("+s.bc+")"]);
const winList = `<datalist id="winList">${[5,7,15,30,45,60,90].map(v=>`<option value="${v}">`).join("")}</datalist>`;

// custom store picker: the "1" side is single-select; stores picked on the other side are hidden
function csBox(side){
  const cs=S.custom, single=(side==="dnr")===(cs.mode==="d1"), sel=cs[side], other=cs[side==="dnr"?"rcv":"dnr"], q=cs.q[side].toLowerCase();
  return storeItems().filter(([bc])=>!other.has(bc)).map(([bc,l])=>`<label class="${q&&!l.toLowerCase().includes(q)?"hid":""}"><input type="${single?"radio":"checkbox"}" name="cs_${side}" value="${bc}" ${sel.has(bc)?"checked":""}>${esc(l)}</label>`).join("");
}
function customCard(){
  const cs=S.custom, d1=cs.mode==="d1";
  const pick=(side,lbl,multi)=>`<div class="msh">${lbl}<span><span class="note" id="cn_${side}"></span>${multi?`<a data-call="${side}">all shown</a>`:""}<a data-cclr="${side}">clear</a></span></div>
    <input class="full" data-cq="${side}" placeholder="Search store / BC..." value="${esc(cs.q[side])}">
    <div class="ms" id="cs_${side}">${csBox(side)}</div>`;
  return card("custom","Custom IST",`
    <div class="seg" id="cmode">${[["d1","1 Donor &rarr; Many Rcv"],["r1","Many Donors &rarr; 1 Rcv"]].map(([v,l])=>`<button data-v="${v}" class="${cs.mode===v?"on":""}">${l}</button>`).join("")}</div>
    ${pick("dnr", d1?"Donor store":"Donor stores", !d1)}
    ${pick("rcv", d1?"Receiver stores":"Receiver store", d1)}
    <div class="msh">SKUs (optional)<span><a id="cSkuClr">clear</a></span></div>
    <textarea class="full" id="cSku" rows="3" placeholder="SKU groups, comma / newline separated. Empty = all SKUs (scenarios decide).">${esc(cs.skuTxt)}</textarea>
    <div class="note" id="cSkuNote"></div><div class="note" id="cStat"></div>
    <button class="btn pri full" id="runIST" style="margin-top:8px">Run IST</button>
    <div class="note" id="dirtyNote"></div>`);
}
function csNotes(){
  const cs=S.custom; if(!$("#cStat")) return;
  $("#cn_dnr").textContent=cs.dnr.size+" picked "; $("#cn_rcv").textContent=cs.rcv.size+" picked ";
  $("#cSkuNote").textContent = cs.skus
    ? `${cs.skus.size} SKU(s) matched${cs.bad.length?" · not found: "+cs.bad.slice(0,8).join(", ")+(cs.bad.length>8?" ...":""):""} · forced plan (S6), scenario rules skipped`
    : "No SKUs entered: scenarios S1-S4 decide what moves between the picked stores.";
  $("#cStat").textContent = csReady() ? `${cs.dnr.size} donor(s) → ${cs.rcv.size} receiver(s)` : "Pick at least 1 donor and 1 receiver.";
  const dn=$("#dirtyNote"); if(dn){ dn.className = S.dirty ? "note warn" : "note"; dn.textContent = S.dirty ? "Settings changed - press Run IST to update the plan." : (S.ran ? "Plan is up to date." : ""); }
}
function parseSkus(txt){
  const cs=S.custom, toks=txt.toUpperCase().split(/[\s,;]+/).filter(Boolean), hit=new Set(), bad=[];
  toks.forEach(t=>{ let i=SKIDX.get(t); if(i===undefined && t.includes("-")) i=SKIDX.get(t.replace(/-[^-]+$/,""));   // strip size suffix
    if(i===undefined) bad.push(t); else hit.add(i); });
  cs.skuTxt=txt; cs.skus=toks.length?hit:null; cs.bad=bad;
}

function buildControls(){
  const CU = S.page==="custom", A=S.alloc;
  const typeCard = card("type","IST type",`
    <div class="seg" id="type">${[["city","Within City"],["cluster","Within Cluster"],["inter","Inter Cluster"]].map(([v,l])=>`<button data-v="${v}" class="${S.type===v?"on":""}">${l}</button>`).join("")}</div>
    <div class="note" id="typeNote"></div>
    <label class="ck" style="margin-top:8px" ${tipA("Off: North and South stores are never paired. On: any zone can send to any zone.")}><input type="checkbox" id="crossZone" ${S.crossZone?"checked":""}> Allow IST across zones (North &harr; South)<span class="i">ⓘ</span></label>`);
  const scenCard = card("scen","Scenarios (who donates)",`
    ${CU?`<div class="note" style="margin:0 0 6px">Used when no SKUs are entered.</div>`:""}
    ${[1,2,3,4,5].map(n=>`<label class="ck" ${tipA(SCN_TIP[n])}><input type="checkbox" data-scn="${n}" ${S.scen[n]?"checked":""}><span class="tag s${n}">S${n}</span> ${SCN[n]}<span class="i">ⓘ</span></label>`).join("")}
    ${winList}
    <div class="row" ${tipA("S1 & S3: donor has had no offline sale of the style in the last N days. S4 uses the opposite: a sale within N days.")}><span>No sales in last (days) · S1, S3, S4<span class="i">ⓘ</span></span><input type="number" min="1" list="winList" id="win" value="${S.win}"></div>
    <div class="row" ${tipA("S2 (full set): donor has had no offline sale of the style in the last N days.")}><span>No sales in last (days) · S2<span class="i">ⓘ</span></span><input type="number" min="1" list="winList" id="win2" value="${S.win2}"></div>
    <div class="row" ${tipA("Donor must have first received the style at least N days ago, so new arrivals get time to sell. Inward = the OLDEST of: first B2B inward, first day the store had stock, first order date. Replen inwards don't reset it.")}><span>Donor first inward older than (days)<span class="i">ⓘ</span></span><input type="number" min="0" list="winList" id="inwDays" value="${S.inwDays}"></div>
    <div class="row" ${tipA("S5 Colour family only. Non-selling only: a store gives a colour only if it hasn't sold it in the S1/S3 no-sale window. Also selling stores with extra: selling stores may give too, but keep 1 full size set of the colour.")}><span>Colour donors · S5<span class="i">ⓘ</span></span><select id="colDnr">
      <option value="idle" ${S.colour.donors==="idle"?"selected":""}>Non-selling only</option><option value="extra" ${S.colour.donors==="extra"?"selected":""}>Also selling with extra</option></select></div>`);
  const prodCard = card("prod","Product & style",`
    <div class="row"><span>Size type</span><select id="sizeType">
      ${[["all","All"],["regular","Regular only"],["plus","Plus only"]].map(([v,l])=>`<option value="${v}" ${S.sizeType===v?"selected":""}>${l}</option>`).join("")}</select></div>
    ${triRow("whCut","WH cut","Warehouse can't form a pivotal set (S≥3, M≥4, L≥4, XL≥3).")}
    ${triRow("cluCut","Group cut","All stores of the group together can't form one pivotal set.")}
    ${triRow("ecoCut","Ecosystem cut","All stores + WH together hold fewer than 5 pivotal sets (S 15, M 20, L 20, XL 15).")}
    ${msHead("msCat","Categories")}${msBox("msCat", D.cats.map((c,i)=>[i,c]), S.cats)}`, false);
  const dnrCard = card("dnr","Donor rules",`
    ${triRow("dnrCut","Donor is cut","Yes = only broken-set donors; No = only full-set donors.")}
    ${triRow("nrc","Donor is NRC","NRC = broken set the warehouse can't refill.")}
    ${triRow("dnrDisp","SKU is currently on display","Yes = donor has the style on display (any size in FRONT_OFFICE, LOCATION_WISE_INV_NEW); No = not on display (back of house only). Live snapshot, not historical.")}
    <div class="row" ${tipA(exhTip())}><span>Exhaust donor style<span class="i">ⓘ</span></span><select id="exhaust">
      ${Object.entries(EXH).map(([v,l])=>`<option value="${v}" title="${esc(EXH_TIP[v])}" ${S.exhaust===v?"selected":""}>${l}</option>`).join("")}</select></div>
    <label class="ck" ${tipA("EXCLUDE_LIST (store × style, refreshed daily): a style listed for a store is never donated from that store.")}><input type="checkbox" id="dnrExcl" ${S.dnrExcl?"checked":""}> Respect exclude list (donors)<span class="i">ⓘ</span></label>`, false);
  const rcvCard = card("rcv","Receiver rules",`
    ${triRow("rcvCut","Receiver is cut","Yes = only send to broken-set stores; No = only to full-set stores.")}
    ${triRow("rcvFull","Receiver becomes full size","Keep only lines where the receiver ends with a full size set (Yes) or still broken (No). Same as the result filter above the table.")}
    <label class="ck" ${tipA("Receiver's sell-through (L30 sales / opening stock) must beat the group's for this style.")}><input type="checkbox" id="rcvStr" ${S.rcvStrRule?"checked":""}> Receiver STR &gt; group STR<span class="i">ⓘ</span></label>
    <label class="ck" ${tipA("Receiver must have sold the style in the last 30 days.")}><input type="checkbox" id="rcvSales" ${S.rcvNeedSales?"checked":""}> Receiver has L30 sales<span class="i">ⓘ</span></label>
    <label class="ck" ${tipA("S3 only: send only to stores that already hold a full size set.")}><input type="checkbox" id="s3Full" ${S.s3Full?"checked":""}> S3: receiver must already be full<span class="i">ⓘ</span></label>
    <label class="ck" ${tipA("EXCLUDE_LIST (store × style, refreshed daily): never send a listed style to that store.")}><input type="checkbox" id="useExcl" ${S.useExcl?"checked":""}> Respect exclude list (receivers)<span class="i">ⓘ</span></label>`, false);
  const allocCard = card("alloc","Allocation (how units are split)",`
    ${CU?"":`<div class="sub2">Store level (all styles together)</div>
    <div class="row" ${tipA("A donor store sends to at most N different receiver stores in total, across all its styles. Any = no limit. Receivers are ranked by 1) missing sizes the donor can fill, 2) size ROS of those sizes, 3) distance; tie: style STR. For a per-style limit use Constraints.")}><span>Receivers per donor store<span class="i">ⓘ</span></span>
      <div class="seg" id="nRcv" style="width:200px">${[0,1,2,3,4,5].map(n=>`<button data-v="${n}" class="${A.n===n?"on":""}">${n||"Any"}</button>`).join("")}</div></div>
    <div class="row" ${tipA("A receiver store gets stock from at most N different donor stores in total, across all styles. Any = no limit. For a per-style limit use Constraints.")}><span>Donors per receiver store<span class="i">ⓘ</span></span>
      <div class="seg" id="mDnr" style="width:200px">${[0,1,2,3,4,5].map(n=>`<button data-v="${n}" class="${A.m===n?"on":""}">${n||"Any"}</button>`).join("")}</div></div>`}
    <label class="ck" ${tipA("After broken sets are made full, leftover units strengthen full sets: only stores that sold the SKU and whose fill rate is below the limit.")}><input type="checkbox" id="strengthen" ${A.strengthen?"checked":""}> Phase 2: strengthen full sets<span class="i">ⓘ</span></label>
    <div class="row" ${tipA("Fill rate = store apparel inventory / base stock (GS_SHEET3). Stores at or above this are not strengthened. Unknown base stock = allowed.")}><span>&nbsp;&nbsp;only if store fill rate below (%)<span class="i">ⓘ</span></span><input type="number" min="0" id="fillMax" value="${A.fillMax}"></div>
    <div class="row" ${tipA("Category fill = store stock of the style's category / (base stock × category mix, GS_SHEET3). 100% = the planned share of that category is met. A full set is strengthened only while its category is below this. Categories without a mix = allowed. Use a high number (e.g. 999) to switch off.")}><span>&nbsp;&nbsp;only if category fill rate below (%)<span class="i">ⓘ</span></span><input type="number" min="0" id="catMax" value="${A.catMax}"></div>
    <div class="row" ${tipA("Strengthen cap. Ideal set = 12 units (XS 1, S 2, M 3, L 3, XL 2, XXL 1; plus styles 1 each of 3XL–6XL). Each full-set store is topped up to X × the ideal set, rounded up to whole units: 2 = two full sets (24 units), 1.2 = 14.4 → 15 units. Only the units still missing are sent, +1 set per round R1 → RN, then back to R1. 1 or less = no strengthening.")}><span>&nbsp;&nbsp;max depth in full-set stores (× ideal set)<span class="i">ⓘ</span></span><input type="number" min="0" step="0.1" id="depth" value="${A.depth}"></div>`);
  const capCard = card("caps","Constraints (apply only when ticked)",`
    <div class="sub2">Store × style level</div>
    ${capRow("rcvStyle","Max receivers per donor store × style","One style in one donor store goes to at most N receiver stores. The store-level limit is in Allocation.")}
    ${capRow("dnrStyle","Max donors per receiver store × style","One style in one receiver store comes from at most N donor stores. The store-level limit is in Allocation.")}
    <div class="sub2">Units &amp; rows</div>
    ${capRow("styleMin","Min units per style per donor → receiver","One style sent from a donor to a receiver needs at least N units, counted one way only (A → B and B → A are separate). Below that it is blocked and re-planned.")}
    ${capRow("laneMin","Min units per donor → receiver","Total units one donor sends to one receiver must be at least N, counted one way only (A → B and B → A are separate). Below that the shipment is blocked and re-planned.")}
    ${capRow("laneMax","Max units per donor → receiver","One donor sends at most N units to one receiver (one way); the rest goes to the next receiver.")}
    ${capRow("laneRows","Min SKU-size rows per donor → receiver","One donor → receiver shipment (one way) needs at least N SKU-size rows; otherwise it is blocked and re-planned.")}
    ${capRow("lineMin","Min qty per SKU-size line","Size lines below N units are blocked (also stops 1-unit XS/XXL fills).")}
    ${capRow("lineMax","Max qty per SKU-size line","Caps each size line at N units.")}
    ${capRow("skuMax","Max qty per SKU per receiver","Caps all sizes of one style into one receiver.")}
    ${capRow("rcvMaxUnits","Max units into a receiver","Caps the total units a receiver gets.")}`, false,
    "Max limits apply while allocating. Min limits block what fails and re-run the plan.");
  const tcount = (()=>{ const m={}; ST.forEach(s=>m[s.type]=(m[s.type]||0)+1); return m; })();
  const ptCard = card("ptype","Store-type transfers",`
    <div class="note" style="margin:0 0 6px">Applies to every IST type. Untick a pair to block it; stock is re-allocated to allowed stores. Stores: ${TYPES.concat(["UNKNOWN"]).filter(x=>tcount[x]).map(x=>x+" "+tcount[x]).join(" · ")}</div>
    ${[1,2,3,4].map(lv=>{ const ks=PAIRS.filter(k=>pairLevel(k)===lv); return ks.length ? `<div class="sub2">${LEVEL[lv]}</div>`+
        ks.map(k=>`<label class="ck" ${tipA(k.replace("-"," ↔ ")+": "+xferDoc({type:k.split("-")[0],state:"X"},{type:k.split("-")[1],state:"X"}).split(";")[0]+(lv===3?". Reverse direction is level 4 (purchase return).":"."))}><input type="checkbox" data-pt="${k}" ${S.ptypes.has(k)?"checked":""}> ${k.replace("-"," ↔ ")}<span class="i">ⓘ</span></label>`).join("") : ""; }).join("")}
    ${tcount.UNKNOWN?`<label class="ck"><input type="checkbox" data-pt="UNKNOWN" ${S.ptypes.has("UNKNOWN")?"checked":""}> Pairs with an unknown store type</label>`:""}
    <div class="msh"><span></span><span><a id="ptAll">all</a><a id="ptNone">none</a></span></div>`, false,
    "Ownership model from the store name: COCO / FOCO = company operated, COFO / FOFO = franchise operated.");
  const g=S.geo, st=storeItems();
  const geoCard = side=> card(side+"Geo", side==="dnr"?"Donor geography":"Receiver geography",`
    ${msHead(side+"Clu","Clusters")}${msBox("ms_"+side+"Clu", CLUS.map(c=>[c,c]), g[side+"Clu"])}
    ${msHead(side+"City","Cities")}${msBox("ms_"+side+"City", CITIES.map(c=>[c,c]), g[side+"City"])}
    ${msHead(side+"St","Stores")}${msBox("ms_"+side+"St", st, g[side+"St"], true)}`, false,
    "Pick clusters first: the city and store lists then only show what is inside them (and stores only those of the ticked cities). A store must match all three ticks.");
  $("#ctl").innerHTML = (CU ? customCard() : typeCard) + ptCard + scenCard + allocCard + rcvCard + dnrCard + capCard + prodCard
    + (CU ? "" : geoCard("dnr") + geoCard("rcv"))
    + `<button class="btn full" id="reset">Reset ${CU?"Custom IST":"Auto IST"}</button>`;
  wire();
  if(!CU){ narrowGeo("dnr"); narrowGeo("rcv"); }
}
// cascade the geography lists: ticked clusters -> only their cities and stores are shown;
// ticked cities -> only their stores. Nothing ticked / all ticked = show everything.
const CITY_CLU = (()=>{ const m=new Map(); ST.forEach(s=> (m.get(s.city)||m.set(s.city,new Set()).get(s.city)).add(s.clu)); return m; })();
function narrowGeo(side){
  const clu=S.geo[side+"Clu"], city=S.geo[side+"City"];
  const cluOn = c=> !clu || !clu.size || clu.has(c), cityOn = c=> !city || !city.size || city.has(c);
  const box=id=> $("#ms_"+side+id);
  if(!box("City")) return;
  box("City").querySelectorAll("label").forEach(l=>{ const v=l.querySelector("input").value;
    l.classList.toggle("geoHid", ![...(CITY_CLU.get(v)||[])].some(cluOn)); });
  box("St").querySelectorAll("label").forEach(l=>{ const st=ST[STIDX.get(+l.querySelector("input").value)];
    l.classList.toggle("geoHid", !st || !cluOn(st.clu) || !cityOn(st.city)); });
}
function readMs(id, num){ const box=$("#"+id), all=[...box.querySelectorAll("input")], on=all.filter(x=>x.checked).map(x=>num?+x.value:x.value);
  return on.length===all.length ? null : new Set(on); }
function wireCustom(){
  const cs=S.custom, oth=s=> s==="dnr"?"rcv":"dnr";
  const redraw=s=>{ $("#cs_"+s).innerHTML=csBox(s); };
  $("#cmode").querySelectorAll("button").forEach(b=>b.onclick=()=>{ if(cs.mode===b.dataset.v) return; cs.mode=b.dataset.v;
    const one = cs.mode==="d1" ? cs.dnr : cs.rcv; if(one.size>1){ const f=[...one][0]; one.clear(); one.add(f); }
    buildControls(); recompute(); });
  ["dnr","rcv"].forEach(s=>{
    $("#cs_"+s).onchange=()=>{ cs[s]=new Set([...$("#cs_"+s).querySelectorAll("input:checked")].map(x=>+x.value)); redraw(oth(s)); recompute(); };
    $(`[data-cq="${s}"]`).oninput=e=>{ cs.q[s]=e.target.value; redraw(s); };
    $(`[data-cclr="${s}"]`).onclick=()=>{ cs[s].clear(); redraw("dnr"); redraw("rcv"); recompute(); };
    const all=$(`[data-call="${s}"]`); if(all) all.onclick=()=>{
      $("#cs_"+s).querySelectorAll("label:not(.hid) input").forEach(x=>cs[s].add(+x.value)); redraw(s); redraw(oth(s)); recompute(); };
  });
  let st; $("#cSku").oninput=e=>{ clearTimeout(st); st=setTimeout(()=>{ parseSkus(e.target.value); recompute(); },400); };
  $("#cSkuClr").onclick=()=>{ $("#cSku").value=""; parseSkus(""); recompute(); };
  $("#runIST").onclick=()=> recompute(true);
  csNotes();
}
function wire(){
  const c=$("#ctl"), CU=S.page==="custom", on=(id,ev,fn)=>{ const x=$("#"+id); if(x) x[ev]=fn; };
  if(CU) wireCustom();
  else {
    c.querySelectorAll("#type button").forEach(b=>b.onclick=()=>{ S.type=b.dataset.v; buildControls(); recompute(); });
    on("crossZone","onchange",e=>{S.crossZone=e.target.checked; recompute();});
    [["nRcv","n"],["mDnr","m"]].forEach(([id,k])=> c.querySelectorAll("#"+id+" button").forEach(b=>b.onclick=()=>{ S.alloc[k]=+b.dataset.v; c.querySelectorAll("#"+id+" button").forEach(x=>x.classList.toggle("on",x===b)); recompute(); }));
    $("#typeNote").textContent = {city:"Stores in the same city / geo-cluster (STORE_CLUSTERS). Single-store cities are skipped.",
      cluster:"Stores in the same OFFLINE_MASTER cluster.", inter:"Any store to any store (pan-India)."}[S.type];
  }
  c.querySelectorAll("[data-scn]").forEach(x=>x.onchange=()=>{S.scen[x.dataset.scn]=x.checked; recompute();});
  const numIn=(id,set)=> on(id,"onchange",e=>{ set(Math.max(0,+e.target.value||0)); recompute(); });
  numIn("win",v=>S.win=Math.max(1,v)); numIn("win2",v=>S.win2=Math.max(1,v)); numIn("inwDays",v=>S.inwDays=v); numIn("fillMax",v=>S.alloc.fillMax=v); numIn("catMax",v=>S.alloc.catMax=v);
  c.querySelectorAll("[data-f]").forEach(x=>x.onchange=()=>{S.f[x.dataset.f]=x.value; recompute();});
  on("rcvStr","onchange",e=>{S.rcvStrRule=e.target.checked; recompute();});
  on("rcvSales","onchange",e=>{S.rcvNeedSales=e.target.checked; recompute();});
  on("s3Full","onchange",e=>{S.s3Full=e.target.checked; recompute();});
  on("useExcl","onchange",e=>{S.useExcl=e.target.checked; recompute();});
  on("dnrExcl","onchange",e=>{S.dnrExcl=e.target.checked; recompute();});
  on("colDnr","onchange",e=>{ S.colour.donors=e.target.value; recompute(); });
  on("strengthen","onchange",e=>{S.alloc.strengthen=e.target.checked; recompute();});
  on("depth","onchange",e=>{ S.alloc.depth=Math.max(0, parseFloat(e.target.value)||0); recompute(); });
  on("exhaust","onchange",e=>{ S.exhaust=e.target.value; e.target.closest("[data-tip]").dataset.tip=exhTip(); recompute(); });
  c.querySelectorAll("[data-cap]").forEach(x=>x.onchange=()=>{S.caps[x.dataset.cap].on=x.checked; recompute();});
  c.querySelectorAll("[data-capv]").forEach(x=>x.onchange=()=>{S.caps[x.dataset.capv].v=+x.value||0; if(S.caps[x.dataset.capv].on) recompute();});
  on("sizeType","onchange",e=>{S.sizeType=e.target.value; recompute();});
  c.querySelectorAll("[data-pt]").forEach(x=>x.onchange=()=>{ x.checked ? S.ptypes.add(x.dataset.pt) : S.ptypes.delete(x.dataset.pt); recompute(); });
  const ptSet = v=>{ c.querySelectorAll("[data-pt]").forEach(x=>{ x.checked=v; v ? S.ptypes.add(x.dataset.pt) : S.ptypes.delete(x.dataset.pt); }); recompute(); };
  on("ptAll","onclick",()=>ptSet(true)); on("ptNone","onclick",()=>ptSet(false));
  const msRead=()=>{ const cs=readMs("msCat",true); S.cats = cs || new Set(D.cats.map((_,i)=>i));
    if(!CU) ["dnr","rcv"].forEach(s=>{ S.geo[s+"City"]=readMs("ms_"+s+"City"); S.geo[s+"Clu"]=readMs("ms_"+s+"Clu"); S.geo[s+"St"]=readMs("ms_"+s+"St",true); narrowGeo(s); });
    recompute(); };
  c.querySelectorAll(".ms[id^=ms]").forEach(b=> b.onchange=msRead);
  c.querySelectorAll("[data-all],[data-none]").forEach(a=>a.onclick=()=>{ const id=a.dataset.all||a.dataset.none, box=$("#"+(id==="msCat"?id:"ms_"+id));
    box.querySelectorAll("label:not(.hid):not(.geoHid) input").forEach(x=>x.checked=!!a.dataset.all); msRead(); });
  c.querySelectorAll("[data-ms]").forEach(inp=> inp.oninput=()=>{ const q=inp.value.toLowerCase();
    $("#"+inp.dataset.ms).querySelectorAll("label").forEach(l=> l.classList.toggle("hid", !!q && !l.textContent.toLowerCase().includes(q))); });
  $("#reset").onclick=()=>{ if(CU) SC=mkState("custom"); else SA=mkState("auto"); setPage(S.page); };
}
function setPage(pg){
  S = pg==="custom" ? SC : SA;
  $("#page").querySelectorAll("button").forEach(b=>b.classList.toggle("on",b.dataset.v===pg));
  $("#tabs").querySelectorAll("button").forEach(x=>x.classList.toggle("on",x.dataset.t===S.tab));
  $("#search").value = S.q;
  buildControls();
  if(S.page==="custom"){      // show the last Custom run (or nothing yet); never the Auto output
    OUT_ALL = S.lastOut || Object.assign([], {stats:{fun:{},cutBefore:0,pools:0,poolsSmall:0}, ms:0});
    applyRF(); buildRF(); csNotes(); render();
  } else recompute(true);
}

// Auto IST re-runs on every change. Custom IST only re-runs when "Run IST" is pressed.
function recompute(force){
  if(S.page==="custom" && force!==true){ if(S.ran || csReady()) S.dirty = true; csNotes(); render(); return; }
  document.body.classList.add("busy");
  setTimeout(()=>{ const t=performance.now(); OUT_ALL = run(); OUT_ALL.ms = Math.round(performance.now()-t);
    if(S.page==="custom"){ S.ran=true; S.dirty=false; S.lastOut=OUT_ALL; }
    applyRF(); buildRF(); csNotes(); document.body.classList.remove("busy"); render(); }, 10);
}

function kpis(){
  const units=sum(OUT.map(l=>l.qty)), d=new Set(OUT.map(l=>l.d.st)), r=new Set(OUT.map(l=>l.r.st)),
        s=new Set(OUT.map(l=>l.sk)), lanes=new Set(OUT.map(l=>l.d.st+"|"+l.r.st));
  const cutR=new Set(OUT.filter(l=>l.wasCut).map(l=>l.r.st+"#"+l.sk)), fixed=new Set(OUT.filter(l=>l.wasCut&&l.full).map(l=>l.r.st+"#"+l.sk));
  $("#kpis").innerHTML = [
    ["Units",fmt(units),"Total pieces moved."],
    ["SKU-size rows",fmt(OUT.length),"One row per donor → receiver → SKU size (e.g. 4MSS123-M). This is the upload file row count."],
    ["Styles",fmt(s.size),"Distinct styles (SKU groups) moved."],
    ["Donors / Receivers",d.size+" / "+r.size,"Distinct stores sending / receiving."],
    ["Store pairs",fmt(lanes.size),"Distinct donor → receiver store combinations, i.e. separate shipments."],
    ["Cut → full",cutR.size?pct(fixed.size,cutR.size)+" ("+fmt(fixed.size)+")":"-","Of the broken-set receivers that get stock, how many end with a full size set."]]
    .map(([l,v,t])=>`<div class="kpi" ${tipA(t)}><div class="l">${l} <span class="i">ⓘ</span></div><div class="v">${v}</div></div>`).join("");
}
const COLS = [["scn","Scn"],["ph","Phase"],["dbc","Donor BC"],["dst","Donor store"],["rbc","Rcv BC"],["rst","Receiver store"],
  ["code","SKU code"],["qty","Qty",1],["cat","Category"],["rank","R#",1],["dsz","Donor shelf sizes"],["rsz","Rcv sizes (before)"],["full","Rcv full?"],["ddisp","Donor on display?"],["g","Group"],
  ["dty","Donor type"],["rty","Rcv type"],["lvl","Transfer level"],["ss","Same state?"],["dstate","Donor state"],["rstate","Rcv state"],["doc","Document / treatment"]];
const szStr = (u,sk)=> u.map((v,i)=>v>0?sizeLblI(sk,i)+":"+v:null).filter(Boolean).join(" ");
function lineRow(l){ const sk=SK[l.sk], d=ST[l.d.st], r=ST[l.r.st];
  return {scn:l.scn,ph:phLbl(l),g:l.g,dbc:d.bc,dst:d.name,rbc:r.bc,rst:r.name,code:sizeCode(sk,l.i),cat:D.cats[sk.cat],qty:l.qty,rank:l.rank,
          dsz:szStr(l.d.p,sk),rsz:szStr(l.r.u,sk),full:l.full?"Yes":"No",ddisp:l.d.disp?"Yes":"No",
          dty:d.type,rty:r.type,lvl:LEVEL[xferLevel(d.type,r.type)],ss:ssLbl(d,r),dstate:d.state,rstate:r.state,doc:xferDoc(d,r)}; }
function sortRows(rows){ const {col,dir}=S.sort; return rows.sort((a,b)=> (a[col]>b[col]?1:a[col]<b[col]?-1:0)*dir); }
function table(cols,rows,limit){
  const shown = rows.slice(0,limit||rows.length);
  const cell=(k,v)=> k==="scn"?`<span class="tag s${v}">S${v}</span>`: k==="ph"?`<span class="tag ${v===PH[2]?"p2":v==="Exhaust"?"p3":"p1"}">${esc(v)}</span>`: esc(v);
  return `<div class="tbl"><table><thead><tr>${cols.map(([k,l,n])=>`<th data-col="${k}" class="${n?"n":""}">${l}${S.sort.col===k?(S.sort.dir<0?" &darr;":" &uarr;"):""}</th>`).join("")}</tr></thead>
  <tbody>${shown.map(r=>`<tr>${cols.map(([k,,n])=>`<td class="${n?"n":""}">${cell(k,r[k])}</td>`).join("")}</tr>`).join("")}</tbody></table></div>
  <div class="foot">${fmt(rows.length)} rows${rows.length>shown.length?` (showing first ${fmt(shown.length)} &mdash; downloads include all)`:""} &middot; computed in ${OUT.ms??0} ms</div>`;
}
const stbl = (head,rows,numFrom=1)=> `<table><thead><tr>${head.map((h,i)=>`<th class="${i>=numFrom?"n":""}">${h}</th>`).join("")}</tr></thead><tbody>${rows.map(r=>`<tr>${r.map((v,i)=>`<td class="${i>=numFrom?"n":""}">${v}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
function filtered(rows){ const q=S.q.trim().toLowerCase(); if(!q) return rows;
  return rows.filter(r=>Object.values(r).some(v=>String(v).toLowerCase().includes(q))); }

function render(){
  kpis();
  const v=$("#view");
  if(S.page==="custom" && !S.ran && !["logic","ana"].includes(S.tab)){
    v.innerHTML = `<div class="empty">${csReady()?"Press <b>Run IST</b> in the Custom IST panel to build the plan.":"Pick donor and receiver stores in the <b>Custom IST</b> panel, then press <b>Run IST</b>."}</div>`; return; }
  if(S.tab==="lines") v.innerHTML = table(COLS, sortRows(filtered(OUT.map(lineRow))), 1500);
  else if(S.tab==="lanes"){
    const m=new Map(); OUT.forEach(l=>{ const k=l.d.st+"|"+l.r.st; let a=m.get(k);
      if(!a){ const D_=ST[l.d.st], R_=ST[l.r.st]; a={dbc:D_.bc,dst:D_.name,rbc:R_.bc,rst:R_.name,g:l.g,qty:0,lines:0,skus:new Set(),
        pt:D_.type+" → "+R_.type,lvl:LEVEL[xferLevel(D_.type,R_.type)],ss:ssLbl(D_,R_),doc:xferDoc(D_,R_)}; m.set(k,a);} a.qty+=l.qty; a.lines++; a.skus.add(l.sk); });
    v.innerHTML = table([["g","Group"],["dbc","Donor BC"],["dst","Donor store"],["rbc","Rcv BC"],["rst","Receiver store"],["pt","Types"],["lvl","Transfer level"],["ss","Same state?"],["skus","Styles",1],["lines","SKU-size rows",1],["qty","Units",1],["doc","Document / treatment"]],
      sortRows(filtered([...m.values()].map(a=>({...a,skus:a.skus.size})))));
  } else if(S.tab==="scen"){
    const m=new Map(); OUT.forEach(l=>{ const k=l.g+"|"+l.scn; let a=m.get(k);
      if(!a){ a={g:l.g,scn:l.scn,reason:SCN[l.scn],qty:0,lines:0,d:new Set(),r:new Set(),s:new Set()}; m.set(k,a);} a.qty+=l.qty; a.lines++; a.d.add(l.d.st); a.r.add(l.r.st); a.s.add(l.sk); });
    v.innerHTML = table([["g","Group"],["scn","Scn"],["reason","Reason"],["dn","Donors",1],["rc","Receivers",1],["skus","Styles",1],["lines","SKU-size rows",1],["qty","Units",1]],
      sortRows(filtered([...m.values()].map(a=>({g:a.g,scn:a.scn,reason:a.reason,dn:a.d.size,rc:a.r.size,skus:a.s.size,lines:a.lines,qty:a.qty})))));
  } else if(S.tab==="ana") v.innerHTML = `<div class="doc">${analysisHTML()}</div>`;
  else v.innerHTML = `<div class="doc">${logicHTML()}</div>`;
  v.querySelectorAll(".tbl th[data-col]").forEach(th=>th.onclick=()=>{ const c=th.dataset.col;
    S.sort = S.sort.col===c ? {col:c,dir:-S.sort.dir} : {col:c,dir:-1}; render(); });
}

// ---------- Logic tab: plain-English description of the current settings ----------
function logicHTML(){
  const CU=S.page==="custom", cs=S.custom, A=S.alloc, on=[1,2,3,4,5].filter(n=>S.scen[n]);
  const tri=(m,y,n)=> m==="any"?null:(m==="yes"?y:n);
  const caps=[["rcvStyle","one style of a donor store goes to at most %v receiver stores"],["dnrStyle","one style of a receiver store comes from at most %v donor stores"],["styleMin","one style from a donor to a receiver (one way) needs at least %v units"],
    ["laneMin","a donor → receiver shipment (one way; A → B and B → A are separate) needs at least %v units"],["laneMax","a donor→receiver shipment carries at most %v units"],
    ["laneRows","a donor→receiver shipment needs at least %v SKU-size rows"],["lineMin","each size line needs at least %v units"],["lineMax","each size line is capped at %v units"],
    ["skuMax","a receiver gets at most %v units of one style"],["rcvMaxUnits","a receiver gets at most %v units in total"]]
    .filter(([k])=>S.caps[k].on).map(([k,t])=>t.replace("%v",S.caps[k].v));
  const where = CU ? `<b>Custom IST</b>, ${cs.mode==="d1"?"1 donor → many receivers":"many donors → 1 receiver"}. Donors: ${[...cs.dnr].join(", ")||"none picked"}. Receivers: ${[...cs.rcv].join(", ")||"none picked"}.`
    : `<b>${({city:"Within City",cluster:"Within Cluster",inter:"Inter Cluster (pan-India)"})[S.type]}</b>. Stores are only paired inside the same ${S.type==="city"?"city":S.type==="cluster"?"cluster":"country"}${S.crossZone?"; North and South can be mixed":", and North and South are kept apart"}.${S.type==="city"?" Cities with a single store are skipped.":""}`;
  const forced = CU && cs.skus;
  const dn = forced ? [`Only the ${cs.skus.size} SKU(s) you entered. Every picked donor that has them on the shelf sends them (scenario S6). Scenario, sales, inward and top-seller rules are skipped.`]
   : [ on.length ? null : "<span class='warn'>No scenario is ticked, so nothing moves.</span>",
     S.scen[1]?`<span class="tag s1">S1</span> Broken set the warehouse can't refill, with no sale in the last <b>${S.win}</b> days.`:null,
     S.scen[2]?`<span class="tag s2">S2</span> Full set with no sale in the last <b>${S.win2}</b> days.`:null,
     S.scen[3]?`<span class="tag s3">S3</span> Broken set the warehouse can refill, with no sale in the last <b>${S.win}</b> days${S.s3Full?"; it only sends to stores that already hold a full set":""}.`:null,
     S.scen[4]?`<span class="tag s4">S4</span> Broken set the warehouse can't refill but which sold in the last <b>${S.win}</b> days in 2+ stores of the group: the lower half by stock sends to the upper half.`:null,
     `Every donor must have the units <b>on the shelf</b> (JIT stock can't be sent) and its <b>first</b> inward of the style must be at least <b>${S.inwDays}</b> days old (replen inwards don't reset it).`,
     "In S1–S3 the group's best store for the style (highest STR) never gives stock.",
     tri(S.f.dnrCut,"Only donors with a broken set.","Only donors with a full set."), tri(S.f.nrc,"Only NRC donors.","Only non-NRC donors."),
     tri(S.f.dnrDisp,"Only donors that have the style on display right now (front office, live data).","Only donors that don't have the style on display right now (live data)."),
     !CU && (S.geo.dnrCity||S.geo.dnrClu||S.geo.dnrSt) ? "Donors are limited to the cities / clusters / stores ticked in Donor geography." : null ].filter(Boolean);
  if(S.scen[5] && !forced) dn.unshift(`<span class="tag s5">S5</span> <b>Colour family</b>: a store that sold any colour of a SKU family in the last 30 days but doesn't stock this colour, or holds a broken set of it, gets the colour from a store in the group that has it. Missing colour = 1 full set; broken colour = the units needed to make a full set. Donors: ${S.colour.donors==="extra"?"non-selling stores give all their shelf units; selling stores only what is above 1 full set":"only stores with no sale of the colour in the last <b>"+S.win+"</b> days"}. Receivers are ranked by family sales (last 30 days), then distance. No strengthen or exhaust push for S5. Done after S1–S4, so it uses donors those didn't.`);
  dn.push(S.dnrExcl ? "Styles on EXCLUDE_LIST for a store are never donated from that store." : "EXCLUDE_LIST is ignored for donors (switched off).");
  const rc = [ forced ? "Any picked receiver (sales and STR rules are skipped)." : null,
     !forced && S.rcvNeedSales ? "Receiver must have sold the style in the last 30 days." : null,
     !forced && S.rcvStrRule ? "Receiver's sell-through must be higher than the group's for that style." : null,
     S.useExcl ? "Styles on EXCLUDE_LIST for a store are never sent to that store." : "EXCLUDE_LIST is ignored (switched off).",
     tri(S.f.rcvCut,"Only receivers with a broken set.","Only receivers with a full set."),
     !CU && (S.geo.rcvCity||S.geo.rcvClu||S.geo.rcvSt) ? "Receivers are limited to the ticked Receiver geography." : null ].filter(Boolean);
  const pr = [`Products: ${S.cats.size===D.cats.length?"all categories":S.cats.size+" of "+D.cats.length+" categories"}, ${({all:"regular and plus sizes",regular:"regular sizes only",plus:"plus sizes only"})[S.sizeType]}.`,
     tri(S.f.whCut,"Only styles the warehouse can't refill.","Only styles the warehouse can refill."),
     tri(S.f.cluCut,"Only styles the group can't form a set of.","Only styles the group can form a set of."),
     tri(S.f.ecoCut,"Only styles with fewer than 5 sets in stores + WH.","Only styles with 5+ sets in stores + WH.")].filter(Boolean);
  const li = a=> a.length ? `<ul>${a.map(x=>`<li>${x}</li>`).join("")}</ul>` : "<ul><li>No extra rule.</li></ul>";
  return `<h4>1. Where</h4><p>${where}</p>
  <h4>2. Which styles</h4>${li(pr)}
  <h4>3. Who gives stock (donors)</h4>${li(dn)}
  <h4>4. Who can receive</h4>${li(rc)}
  <h4>5. How receivers are ranked</h4><p>Stores are ranked for the <b>style</b> by STR (sell-through), and for the <b>sizes</b> by ROS.</p>
  <ol><li>Most missing sizes this donor can fill</li><li>Highest size ROS for those sizes (size sales in the last 30 days ÷ 30)</li><li>Nearest store (pincode gap)</li></ol><p>Tie-breaker: the receiver's style STR, then its last-30-day sales of the style. ${CU?"All picked receivers are used.":`Store level: each donor store sends to ${A.n?"at most <b>"+A.n+"</b>":"any number of"} receiver store(s), and each receiver store gets from ${A.m?"at most <b>"+A.m+"</b>":"any number of"} donor store(s), across all styles. A donor's first styles decide which stores it supplies; later styles go to those same stores.`}</p>
  <h4>6. How units are split</h4><ol>
    <li><b>Phase 1 – Fill cut:</b> each broken-set receiver, in rank order, gets only the sizes it is missing, up to 1 set (XS 1 : S 2 : M 3 : L 3 : XL 2 : XXL 1; plus sizes 1 each of 3XL–6XL).</li>
    <li>${A.strengthen && A.depth>1 ? `<b>Phase 2 – Strengthen:</b> leftover units go to full-set receivers ${forced?"(no extra rule for forced SKUs)":`that sold the SKU in the last 30 days, whose store fill rate is below <b>${A.fillMax}%</b> and whose fill of that style's category is below <b>${A.catMax}%</b>`}. Each is topped up to <b>${A.depth}× the ideal set</b> (${depthTarget(SET1,A.depth).total} units for a regular style, ${depthTarget(SETP,A.depth).total} for a plus style), +1 set per round, R1 → last ranked receiver, then back to R1, until every receiver reaches that depth or the donor runs out.`
       : A.strengthen ? `<b>Phase 2 – Strengthen does nothing</b> because the max depth is ${A.depth}× (1× or less = full-set stores keep the stock they have).` : "<b>Phase 2 is off:</b> units left after Phase 1 stay with the donor."}</li>
    <li>${S.exhaust==="push" ? "<b>Exhaust – push leftovers out:</b> any set-size units still with the donor go one by one, round-robin, to the same ranked receivers (depth cap and fill limits ignored) until none are left. A donor with no receiver keeps its stock."
       : S.exhaust==="aon" ? "<b>Exhaust – all-or-nothing:</b> a donor's style is kept only if every set-size unit found a receiver; otherwise all its lines for that style are dropped and the plan is re-run."
       : "Anything that no eligible receiver can take stays with the donor (exhaust is off)."}</li></ol>
  <h4>7. Limits</h4>${li(caps.map(c=>c[0].toUpperCase()+c.slice(1)+"."))}
  ${caps.length?`<p class="note">Max limits are applied while allocating, so extra units go to the next ranked receiver. Min limits block the failing pair / style / line and the whole plan is re-run (${OUT_ALL.stats?.passes||1} pass(es), ${fmt(OUT_ALL.stats?.blocked||0)} blocked), so freed stock is re-allocated instead of just being dropped.</p>`:""}
  <h4>8. Store-type transfers</h4>${li([S.ptypes.size===PAIRS.length+1?"All store-type pairs are allowed.":"Allowed: "+PAIRS.filter(k=>S.ptypes.has(k)).map(k=>k.replace("-"," ↔ ")).join(", ")+(S.ptypes.has("UNKNOWN")?", unknown-type stores":"")+". Blocked pairs are skipped while allocating."])}
  ${complianceHTML(S.type==="inter" && !CU)}
  ${S.f.rcvFull!=="any"?`<p>Only lines where the receiver ${S.f.rcvFull==="yes"?"ends with a full set":"is still broken afterwards"} are kept.</p>`:""}`;
}

// collapsible compliance notes (open by default for Inter Cluster)
function complianceHTML(open){
  const rows = [
    ["1 · Easy","COCO → COCO","Delivery Challan @ COGS+25%. No GST impact.","Tax invoice @ COGS+25%. E-invoice mandatory."],
    ["2 · Moderate","COCO ↔ FOCO / FICO","Delivery Challan @ COGS. No GST impact.","Tax invoice @ COGS+25%. E-invoice mandatory."],
    ["3 · Difficult","COCO / FOCO / FICO → COFO / FOFO","Tax invoice Brand → Franchise @ pre-agreed billing value (e.g. MRP-18% or MRP-35%).",
      "Tax invoice Brand → Brand in the franchise's state @ Cost+25% (e.g. Karnataka → Gujarat), then Brand → Franchise @ pre-agreed billing value."],
    ["4 · Very difficult","COFO / FOFO → COFO / FOFO","Purchase return Franchise → Brand in the state it was bought from (Brand raises Credit Note, Franchise raises Debit Note), then Brand → Franchise tax invoice @ pre-agreed billing value.",
      "Purchase return as in same state, then Brand → Brand in the receiving franchise's state @ Cost+25% (e.g. Gujarat → Maharashtra), then Brand → Franchise @ pre-agreed billing value."]];
  return `<details class="cd" ${open?"open":""} style="margin-top:14px"><summary>Inter-state / store-type transfer rules (finance &amp; compliance)</summary><div class="bd">
    <p class="note">CO = company operated (company bills the customer): COCO, FOCO, FICO. FO = franchise operated (franchise bills the customer): COFO, FOFO. Level 1 is the easiest to fulfil, 4 the hardest.
    E-way bill is mandatory for goods above ₹50,000 in every case. A franchise-operated store sending to a company-operated store is treated as level 4 (it needs a purchase return first).</p>
    ${stbl(["Level","Transfer","Within same state","Inter state"],rows,9)}</div></details>`;
}

// ---------- Analysis tab ----------
function analysisHTML(){
  const st=OUT_ALL.stats||{fun:{}}, F=st.fun, CU=S.page==="custom";
  const by=n=> OUT_ALL.filter(l=>l.scn===n);
  const scs = CU && S.custom.skus ? [6] : [1,2,3,4].concat(S.scen[5]?[5]:[]);
  const funnel = scs.map(n=>{ const o=by(n);
    return [`<span class="tag s${n}">S${n}</span> ${SCN[n]}`, fmt(F[n+"_cond"]??F[n+"_ok"]??0), fmt(F[n+"_flt"]??F[n+"_ok"]??0), fmt(F[n+"_shelf"]??F[n+"_ok"]??0),
      fmt(F[n+"_inw"]??F[n+"_ok"]??0), n>=4?"n/a":fmt(F[n+"_ok"]??0), fmt(new Set(o.map(l=>l.d.st+"#"+l.sk)).size),
      fmt(new Set(o.map(l=>l.d.st)).size), fmt(new Set(o.map(l=>l.r.st)).size), fmt(sum(o.map(l=>l.qty)))]; });
  const rk=new Map(); OUT_ALL.forEach(l=>{ const k=l.r.st+"#"+l.sk; const a=rk.get(k)||{cut:l.wasCut,full:false,ph2:false}; a.full=a.full||l.full; a.ph2=a.ph2||l.qty-l.q1-(l.q3||0)>0; rk.set(k,a); });
  const vals=[...rk.values()], cutRcv=vals.filter(a=>a.cut), nowFull=cutRcv.filter(a=>a.full).length;
  const ph=[1,2,3].map(p=>{ const q=l=> p===1 ? l.q1 : p===3 ? (l.q3||0) : l.qty-l.q1-(l.q3||0), o=OUT_ALL.filter(l=>q(l)>0);
    return [`<span class="tag p${p}">${p===3?"Exhaust":PH[p]}</span>`, fmt(new Set(o.map(l=>l.r.st+"#"+l.sk)).size), fmt(sum(o.map(q)))]; });
  // geography for the current IST type
  const gm=new Map(); ST.forEach(s=>{ const g = CU ? "CUSTOM" : groupKey(s); const a=gm.get(g)||{n:0,z:new Set(),single:false,st:[]}; a.n++; a.z.add(s.zone); a.st.push(s); if(S.type==="city"&&s.cityN<2) a.single=true; gm.set(g,a); });
  // click a group row to list its stores (state kept in GEO_OPEN across live re-renders)
  const geoTbl = `<table class="geo"><thead><tr><th>Group</th><th>Zone</th><th class="n">Stores</th><th>Status</th></tr></thead><tbody>${[...gm.entries()].sort((a,b)=>b[1].n-a[1].n).map(([g,a])=>{ const op=GEO_OPEN.has(g);
    const stat = a.single? "<span class='warn'>Ignored: single-store city</span>" : a.n<2 ? "<span class='warn'>Ignored: only 1 store</span>" : [...a.z].includes("UNMAPPED") ? "Considered (zone unmapped)" : "Considered";
    const sub = a.st.slice().sort((x,y)=>x.bc-y.bc).map(s=>`<tr><td>${esc(s.bc)}</td><td>${esc(s.name)}</td><td>${esc(s.city)}</td><td>${esc(s.clu)}</td><td>${esc(s.zone)}</td><td>${esc(s.type)}</td><td class="n">${s.fill>=0?fmt(Math.round(s.fill))+"%":"–"}</td></tr>`).join("");
    return `<tr class="geoG${op?" open":""}" data-g="${esc(g)}"><td><span class="car">${op?"▾":"▸"}</span>${esc(g)}</td><td>${esc([...a.z].join(", "))}</td><td class="n">${a.n}</td><td>${stat}</td></tr>`
      + `<tr class="geoS"${op?"":" hidden"}><td colspan="4"><table class="sub"><thead><tr><th>Branch code</th><th>Store</th><th>City</th><th>Cluster</th><th>Zone</th><th>Type</th><th class="n">Fill</th></tr></thead><tbody>${sub}</tbody></table></td></tr>`; }).join("")}</tbody></table>`;
  const src=[0,0,0,0]; R.forEach(r=> src[r.isrc+1]++);
  return `<h4>Scenario funnel (current settings)</h4>
  <p class="note">Columns "Meet condition" to "In final plan" count <b>donor store-styles</b> (one style in one donor store); each keeps only what passed the previous column. "Donor stores" and "Receiver stores" count distinct stores, and "Units" is the total units in the final plan.</p>
  ${stbl(["Scenario","Meet condition","Pass donor filters","Have shelf stock","First inward ≥ "+S.inwDays+"d","Not group top store","In final plan","Donor stores","Receiver stores","Units"],funnel)}
  <h4>Cut sizes: before vs after</h4>
  ${stbl(["Measure","Count"],[["Broken-set store-SKUs in the groups considered (before IST)",fmt(st.cutBefore||0)],
     ["Broken-set receivers that get stock",fmt(cutRcv.length)],["…of which become a full size set",fmt(nowFull)+" ("+pct(nowFull,cutRcv.length)+")"],
     ["…still broken after IST",fmt(cutRcv.length-nowFull)],["Full-set receivers strengthened",fmt(vals.filter(a=>!a.cut&&a.ph2).length)],
     ["Receiver store-SKUs skipped: on EXCLUDE_LIST",S.useExcl?fmt(st.exclRcv||0):"off"],
     ["Donor store-SKUs skipped: on EXCLUDE_LIST",S.dnrExcl?fmt(st.exclDnr||0):"off"],
     ["Colour family: store-colours missing (store sells the family, a group store holds it)",S.scen[5]?fmt(st.colRcv||0):"off"],
     ["Colour family: of those, received the colour",S.scen[5]?fmt(new Set(OUT_ALL.filter(l=>l.scn===5&&l.r.blank).map(l=>l.r.st+"#"+l.sk)).size):"off"],
     ["Phase 2 receivers skipped: store fill ≥ "+S.alloc.fillMax+"%",fmt(st.p2Store?.size||0)],
     ["Phase 2 receivers skipped: category fill ≥ "+S.alloc.catMax+"%",fmt(st.p2Cat?.size||0)],
     ["Donor styles fully moved out (set sizes)",fmt(st.exhOk||0)],["Donor styles still holding stock",fmt(Math.max(0,st.exhLeft||0))],
     ["Units pushed out (exhaust)",S.exhaust==="push"?fmt(st.pushed||0):"off"],["Donor styles dropped (all-or-nothing)",S.exhaust==="aon"?fmt(st.aonDropped||0):"off"],
     ["Style groups considered / skipped (fewer than 2 stores)",fmt(st.pools||0)+" / "+fmt(st.poolsSmall||0)]])}
  ${stbl(["Phase","Receiver store-SKUs","Units"],ph)}
  <h4>Category fill by category (all stores)</h4>
  <p class="note">Store stock of the category ÷ (base stock × category mix). Strengthen (phase 2) only goes to stores below ${S.alloc.catMax}% for the style's category.</p>
  ${stbl(["Category","Stores with a mix","Avg fill","Stores below "+S.alloc.catMax+"%"], D.cats.map((c,ci)=>{
      const v=ST.map((_,si)=>catFill(si,ci)).filter(x=>x>=0);
      return [esc(c), v.length?fmt(v.length):"-", v.length?Math.round(sum(v)/v.length)+"%":"no mix (allowed)", v.length?fmt(v.filter(x=>x<S.alloc.catMax).length):"-"]; }))}
  <h4>Scenarios compared</h4>
  ${stbl(["","S1","S2","S3","S4"],[
    ["Donor size set","Broken","Full","Broken","Broken"],["Warehouse can refill?","No (NRC)","Any","Yes","No (NRC)"],
    ["Donor sales","None in "+S.win+"d","None in "+S.win2+"d","None in "+S.win+"d","Sold in "+S.win+"d"],
    ["Group top store (STR) protected","Yes","Yes","Yes","No"],["Receivers","Qualified","Qualified","Qualified"+(S.s3Full?", full set only":""),"Upper half by stock of the S4 stores"],
    ["Goal","Complete broken sets elsewhere","Move dead sets","Move leftover sizes to sellers","Consolidate broken sets into the stronger stores"]],5)}
  <h4>Inward date source (all store-SKUs)</h4>
  <p class="note">Inward date = the oldest of the three sources below; the table shows which one gave it.</p>
  ${stbl(["Oldest date came from","Store-styles"],[["B2B_JOURNEY first inward (last ~60 days only)",fmt(src[1])],["FIRST_ORDER_DATE",fmt(src[2])],["First day the store had stock (daily report)",fmt(src[3])],["Unknown (treated as old enough)",fmt(src[0])]])}
  <h4>Categories</h4>
  <p class="note">From OFFLINE_MASTER.NEW_CATEGORY (most common value per style); SKU prefix only when blank. ${D.uncat&&D.uncat.styles?`<span class="warn">${fmt(D.uncat.styles)} style(s) have no category anywhere and are left out:</span> ${esc(D.uncat.eg.join(", "))}${D.uncat.styles>D.uncat.eg.length?" …":""}`:"Every style has a category."}</p>
  ${stbl(["Category","Styles","Store-styles"],D.cats.map((c,i)=>[esc(c),fmt(SK.filter(s=>s.cat===i).length),fmt(R.filter(r=>SK[r.sk].cat===i).length)]))}
  <h4>Store-type transfers in this plan</h4>
  ${(()=>{ const m=new Map(); OUT_ALL.forEach(l=>{ const d=ST[l.d.st], r=ST[l.r.st], k=d.type+" → "+r.type+"|"+({Yes:"Same state",No:"Inter state",Unknown:"State unknown"})[ssLbl(d,r)];
      const a=m.get(k)||{lv:xferLevel(d.type,r.type),pairs:new Set(),q:0}; a.pairs.add(l.d.st+"|"+l.r.st); a.q+=l.qty; m.set(k,a); });
    const rows=[...m.entries()].sort((a,b)=>a[1].lv-b[1].lv||b[1].q-a[1].q).map(([k,a])=>{ const [pt,ss]=k.split("|"); return [pt,ss,LEVEL[a.lv],fmt(a.pairs.size),fmt(a.q)]; });
    return rows.length ? stbl(["Types","State","Level","Store pairs","Units"],rows,3) : "<p class='note'>No transfers.</p>"; })()}
  <h4>Geography (${CU?"Custom":({city:"Within City",cluster:"Within Cluster",inter:"Inter Cluster"})[S.type]})</h4>
  <p class="note">Click a group to see its stores; click again to collapse.</p><div class="tbl" style="max-height:420px">${geoTbl}</div>
  <h4>Formulas</h4>
  ${stbl(["Term","Formula"],[
    ["Cut (regular)","NOT ( at least 3 of S/M/L/XL in stock AND at least 4 of XS–XXL in stock ). Stock = shelf + JIT."],
    ["Cut (plus)","Fewer than 3 of 3XL/4XL/5XL/6XL in stock."],
    ["WH can refill (pivotal set)","Warehouse S ≥ 3, M ≥ 4, L ≥ 4, XL ≥ 3."],["NRC","Cut AND warehouse can't refill."],
    ["Group cut","Sum over the group's stores: NOT (S ≥ 3, M ≥ 4, L ≥ 4, XL ≥ 3)."],
    ["Ecosystem cut","All stores + WH: NOT (S ≥ 15, M ≥ 20, L ≥ 20, XL ≥ 15)."],
    ["Shelf stock","Store units excluding JIT. Only shelf units can be sent."],
    ["STR (style)","Last-30-day sales ÷ opening stock 30 days ago (if missing: total sales ÷ (inventory + total sales))."],
    ["Group STR","Sum of sales ÷ sum of opening stock over the group's stores for the style."],
    ["Size ROS","Size sales in the last 30 days ÷ 30, summed over the sizes being sent (ranks receivers for sizes)."],
    ["ROS","FINAL_ROS from OFFLINE_MASTER (rate of sale)."],
    ["Fill rate","Store apparel inventory ÷ BASE_STOCK (GS_SHEET3) × 100."],
    ["Category fill","Store stock of the category ÷ (BASE_STOCK × CATEGORY_MIX) × 100 (GS_SHEET3). 100% = planned category share met; no mix = allowed."],
    ["Strengthen depth","Target in a full-set store = ⌈X × ideal set⌉ units (ideal = 12 regular, 4 plus), split by the 1:2:3:3:2:1 ratio. 2× = 24, 1.2× = 15. X ≤ 1 = no strengthening."],
    ["Exclude list","SNITCH_DB.MAPLEMONK.EXCLUDE_LIST (Branch code × SKU GROUP): listed styles are never sent to that store."],
    ["Distance","|pincode difference| between the two stores (unknown pincode = neutral)."],
    ["1 set","XS 1, S 2, M 3, L 3, XL 2, XXL 1 (12 units). Plus: 1 each of 3XL–6XL."],
    ["Inward date","Oldest of: first B2B inward, first day the store had stock of the style, FIRST_ORDER_DATE. Replen inwards don't reset it."],
    ["Store type","2nd part of the store name (SNITCH - COCO - …). State from OFFLINE_MASTER.STATE."],
    ["No sales in N days","Days since the last offline sale ≥ N (never sold counts as no sales)."],
    ["On display","Store has any size of the style in FRONT_OFFICE (LOCATION_WISE_INV_NEW, SKU group = SKU code without the last '-' part). Live snapshot at build time, not historical."],
    ["Group top store","Rank 1 in the group for the style by STR, then L30 sales, then ROS, then stock."]],1)}`;
}

const GEO_OPEN = new Set();
document.addEventListener("click", e=>{ const tr=e.target.closest("tr.geoG"); if(!tr) return; const g=tr.dataset.g, op=!GEO_OPEN.has(g);
  op ? GEO_OPEN.add(g) : GEO_OPEN.delete(g); tr.classList.toggle("open",op); tr.querySelector(".car").textContent=op?"▾":"▸"; tr.nextElementSibling.hidden=!op; });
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
buildControls(); recompute(true);
</script></body></html>"""

# ---- branding: favicon + Snitch logo from assets/ next to this script (embedded, so the Worker needs no change)
def _asset(stem, exts, trim=False):
    here = os.path.dirname(os.path.abspath(globals().get("__file__", "ist_engine.py")))
    mime = {".png": "image/png", ".svg": "image/svg+xml", ".ico": "image/x-icon", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".webp": "image/webp"}
    for folder in ("assets", "assests"):          # "assests" = common typo, accepted with a warning
        for e in exts:
            p = os.path.join(here, folder, stem + e)
            if not os.path.exists(p):
                continue
            if folder != "assets":
                print("  WARNING: found %s in '%s/' - rename the folder to 'assets/'" % (stem + e, folder))
            with open(p, "rb") as fh:
                raw = fh.read()
            if trim and e != ".svg":
                raw, e = _trim_logo(raw, e)
            return "data:%s;base64,%s" % (mime[e], base64.b64encode(raw).decode())
    return None

def _trim_logo(raw, ext):
    # crop to the wordmark: drop the plain background border (colour of the corner pixel), keep a small pad
    try:
        from PIL import Image, ImageChops
        im = Image.open(io.BytesIO(raw)).convert("RGBA")
        bg = Image.new("RGBA", im.size, im.getpixel((0, 0)))
        diff = ImageChops.difference(im, bg).convert("L").point(lambda v: 255 if v > 40 else 0)
        box = diff.getbbox()
        if not box:
            return raw, ext
        pad = max(2, (box[3] - box[1]) // 8)
        box = (max(0, box[0] - pad), max(0, box[1] - pad), min(im.width, box[2] + pad), min(im.height, box[3] + pad))
        out = io.BytesIO(); im.crop(box).save(out, "PNG")
        print("  logo trimmed %dx%d -> %dx%d" % (im.width, im.height, box[2] - box[0], box[3] - box[1]))
        return out.getvalue(), ".png"
    except Exception as ex:
        print("  logo trim skipped (%s) - using the image as is" % ex)
        return raw, ext
_fav, _logo = _asset("favicon", [".png", ".ico", ".svg"]), _asset("snitch-logo", [".png", ".svg", ".webp", ".jpg", ".jpeg"], trim=True)
print("  branding: favicon %s | logo %s" % ("embedded" if _fav else "missing (assets/favicon.png)",
                                            "embedded" if _logo else "missing (assets/snitch-logo.png) -> text wordmark"))
HTML = (HTML.replace("__FAVICON__", '<link rel="icon" href="%s">' % _fav if _fav else "")
            .replace("__LOGO__", '<img src="%s" alt="Snitch"><i class="bar"></i>' % _logo if _logo else '<span class="wm">SNITCH</span><i class="bar"></i>'))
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
