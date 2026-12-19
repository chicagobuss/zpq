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
