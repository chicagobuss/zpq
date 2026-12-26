-- The seven-query family's small inputs (query_tests.zig). Regenerate with DuckDB 2.0.1 from this directory:
--   duckdb -no-agent < fixtures.sql
-- Shapes follow the TPC-DS tables the family reads: several row groups in each fact, NULL and unmatched keys,
-- DECIMAL(7,2) money, an INTEGER quantity beside a BIGINT one, and a store and an item with a NULL name.
COPY (SELECT i::BIGINT AS d_date_sk, (1999 + i // 366)::BIGINT AS d_year, (1 + (i // 30) % 12)::BIGINT AS d_moy,
        (1 + ((i // 30) % 12) // 3)::BIGINT AS d_qoy FROM range(1, 1099) t(i))
  TO 'date_dim.parquet' (FORMAT parquet);
COPY (SELECT i::BIGINT AS s_store_sk, CASE WHEN i = 5 THEN NULL ELSE 'store-' || chr(64 + i::INT) END AS s_store_id
        FROM range(1, 8) t(i))
  TO 'store.parquet' (FORMAT parquet);
COPY (SELECT i::BIGINT AS i_item_sk, CAST((i * 397) % 120 + 0.25 AS DECIMAL(7,2)) AS i_current_price,
        CASE WHEN i = 7 THEN NULL ELSE 'cat-' || (i % 4) END AS i_category FROM range(1, 26) t(i))
  TO 'item.parquet' (FORMAT parquet);
COPY (SELECT CASE WHEN i % 97 = 0 THEN NULL ELSE 1 + (i * 7919) % 1200 END::BIGINT AS ss_sold_date_sk,
        CASE WHEN i % 89 = 0 THEN NULL ELSE 1 + (i * 31) % 9 END::BIGINT AS ss_store_sk,
        (1 + (i * 13) % 30)::BIGINT AS ss_item_sk, (1 + (i * 17) % 100)::BIGINT AS ss_quantity,
        CASE WHEN i % 53 = 0 THEN NULL ELSE CAST((i * 2731) % 99999 / 100.0 AS DECIMAL(7,2)) END AS ss_ext_sales_price,
        CAST(((i * 911) % 20000 - 9000) / 100.0 AS DECIMAL(7,2)) AS ss_net_profit,
        CAST((i * 613) % 50000 / 100.0 AS DECIMAL(7,2)) AS ss_net_paid FROM range(1, 5001) t(i))
  TO 'store_sales.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
COPY (SELECT CASE WHEN i % 71 = 0 THEN NULL ELSE 1 + (i * 6007) % 1200 END::BIGINT AS ws_sold_date_sk,
        (1 + (i * 5) % 12)::BIGINT AS ws_web_site_sk, (1 + (i * 11) % 30)::BIGINT AS ws_item_sk,
        (1 + (i * 19) % 100)::INTEGER AS ws_quantity,
        CAST((i * 1999) % 88888 / 100.0 AS DECIMAL(7,2)) AS ws_ext_sales_price,
        CASE WHEN i % 61 = 0 THEN NULL ELSE CAST(((i * 419) % 30000 - 12000) / 100.0 AS DECIMAL(7,2)) END AS ws_net_profit,
        CAST((i * 877) % 40000 / 100.0 AS DECIMAL(7,2)) AS ws_net_paid FROM range(1, 4401) t(i))
  TO 'web_sales.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
COPY (SELECT (1 + (i * 4513) % 1200)::BIGINT AS cs_sold_date_sk, (1 + (i * 23) % 100)::BIGINT AS cs_quantity,
        CAST((i * 3571) % 77777 / 100.0 AS DECIMAL(7,2)) AS cs_ext_sales_price FROM range(1, 2501) t(i))
  TO 'catalog_sales.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
COPY (SELECT (1 + (i * 37) % 9)::BIGINT AS sr_store_sk, (1 + (i * 5501) % 1200)::BIGINT AS sr_returned_date_sk,
        CASE WHEN i % 43 = 0 THEN NULL ELSE CAST((i * 1543) % 30000 / 100.0 AS DECIMAL(7,2)) END AS sr_return_amt
        FROM range(1, 2101) t(i))
  TO 'store_returns.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
-- Dimensions with duplicate and NULL keys: `promo` spans three row groups, `tag` is the smaller of the two.
COPY (SELECT CASE WHEN i % 11 = 0 THEN NULL ELSE 1 + i % 1500 END::BIGINT AS p_sk, 'p' || (i % 7) AS p_name
        FROM range(1, 4501) t(i))
  TO 'promo.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
COPY (SELECT CASE WHEN i % 13 = 0 THEN NULL ELSE 1 + i % 30 END::BIGINT AS t_sk, 't' || (i % 4) AS t_tag
        FROM range(1, 91) t(i))
  TO 'tag.parquet' (FORMAT parquet);
-- TPC-H's tables for Q3, Q5 and Q10, with its column types (DATE, INTEGER nation and region keys, DECIMAL(15,2)
-- money): `lineitem` is the largest and spans three row groups, and is never written first in those queries.
COPY (SELECT i::INTEGER AS r_regionkey, ['AFRICA', 'AMERICA', 'ASIA', 'EUROPE', 'MIDDLE EAST'][i + 1] AS r_name
        FROM range(0, 5) t(i))
  TO 'region.parquet' (FORMAT parquet);
COPY (SELECT i::INTEGER AS n_nationkey, 'N-' || i AS n_name, (i % 5)::INTEGER AS n_regionkey FROM range(0, 25) t(i))
  TO 'nation.parquet' (FORMAT parquet);
COPY (SELECT i::BIGINT AS s_suppkey, 'Supplier#' || i AS s_name, ((i * 7) % 25)::INTEGER AS s_nationkey
        FROM range(1, 21) t(i))
  TO 'supplier.parquet' (FORMAT parquet);
COPY (SELECT i::BIGINT AS c_custkey, 'C#' || i AS c_name, 'a' || (i * 31) % 97 AS c_address,
        ((i * 11) % 25)::INTEGER AS c_nationkey, '10-' || (100 + i) AS c_phone,
        CAST(((i * 7919) % 1100000 - 100000) / 100.0 AS DECIMAL(15,2)) AS c_acctbal,
        ['AUTOMOBILE', 'BUILDING', 'FURNITURE', 'HOUSEHOLD', 'MACHINERY'][1 + i % 5] AS c_mktsegment,
        'c' || i AS c_comment FROM range(1, 151) t(i))
  TO 'customer.parquet' (FORMAT parquet);
COPY (SELECT i::BIGINT AS o_orderkey, (1 + (i * 37) % 160)::BIGINT AS o_custkey,
        (DATE '1992-01-01' + ((i * 13) % 2400)::INTEGER) AS o_orderdate, (i % 2)::INTEGER AS o_shippriority
        FROM range(1, 1501) t(i))
  TO 'orders.parquet' (FORMAT parquet);
COPY (SELECT (1 + (i * 7) % 1600)::BIGINT AS l_orderkey, (1 + (i * 3) % 22)::BIGINT AS l_suppkey,
        CAST((i * 2731) % 9999999 / 100.0 AS DECIMAL(15,2)) AS l_extendedprice,
        CAST((i % 11) / 100.0 AS DECIMAL(15,2)) AS l_discount, ['A', 'N', 'R'][1 + i % 3] AS l_returnflag,
        (DATE '1992-01-01' + ((i * 17) % 2500)::INTEGER) AS l_shipdate FROM range(1, 6001) t(i))
  TO 'lineitem.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
-- One key in every type a join key takes (hash_op.zig), each a function of `k`: `kf` streams over three row groups,
-- `kd` has duplicate, NULL and unmatched keys, and `kd2` is the smaller build a second step joins. The unsigned
-- columns sit above their signed type's range, `w8` and `z0` hold `u4` and `i4` in another type, and `d4` is `de`
-- at another scale.
CREATE MACRO key_cols(k, i) AS TABLE SELECT k::BIGINT AS k, (i % 3)::BIGINT AS p, 'key-' || k AS s,
        ('b' || k)::BLOB AS bl, ('00000000-0000-0000-0000-' || lpad(k::VARCHAR, 12, '0'))::UUID AS uu,
        CAST(k + 0.25 AS DECIMAL(9,2)) AS de, CAST(k + 0.25 AS DECIMAL(18,4)) AS d4,
        CAST(k + 0.25 AS DECIMAL(38,4)) AS d38, (k % 200)::UTINYINT AS u1, (40000 + k)::USMALLINT AS u2,
        (3000000000 + k)::UINTEGER AS u4, (18000000000000000000 + k)::UBIGINT AS u8, k::INTEGER AS i4,
        (3000000000 + k)::BIGINT AS w8, k::DECIMAL(6,0) AS z0, (DATE '2000-01-01' + k::INTEGER) AS dt,
        (TIME '00:00:00' + to_seconds(k)) AS t, (TIMESTAMP '2000-01-01 00:00:00' + to_minutes(k)) AS ts;
COPY (SELECT c.*, (i % 1000)::BIGINT AS v FROM range(1, 5001) t(i),
        key_cols(CASE WHEN i % 41 = 0 THEN NULL ELSE (i * 37) % 280 END, i) c ORDER BY i)
  TO 'kf.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048);
COPY (SELECT c.*, 'g' || (i % 5) AS g FROM range(1, 601) t(i),
        key_cols(CASE WHEN i % 29 = 0 THEN NULL ELSE i % 200 END, i) c ORDER BY i)
  TO 'kd.parquet' (FORMAT parquet);
COPY (SELECT c.*, 'h' || (i % 4) AS h FROM range(1, 301) t(i), key_cols((i * 3) % 450, i) c ORDER BY i)
  TO 'kd2.parquet' (FORMAT parquet);
