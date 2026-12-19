-- Regenerate Plan-lane bind fixtures. Run from this directory with pinned DuckDB 2.0.1:
--   ~/.cache/zpq-duckdb2/bin-2.0.1/duckdb < fixtures.sql
-- Family tables use the sf10 column names and DuckDB types; two rows each. Parquet physical and logical types match that copy.
-- int_widens and empty_widen are the same shapes with INTEGER beside BIGINT.

CREATE TABLE store_sales (
  ss_sold_date_sk BIGINT,
  ss_sold_time_sk BIGINT,
  ss_item_sk BIGINT,
  ss_customer_sk BIGINT,
  ss_cdemo_sk BIGINT,
  ss_hdemo_sk BIGINT,
  ss_addr_sk BIGINT,
  ss_store_sk BIGINT,
  ss_promo_sk BIGINT,
  ss_ticket_number BIGINT,
  ss_quantity BIGINT,
  ss_wholesale_cost DECIMAL(7,2),
  ss_list_price DECIMAL(7,2),
  ss_sales_price DECIMAL(7,2),
  ss_ext_discount_amt DECIMAL(7,2),
  ss_ext_sales_price DECIMAL(7,2),
  ss_ext_wholesale_cost DECIMAL(7,2),
  ss_ext_list_price DECIMAL(7,2),
  ss_ext_tax DECIMAL(7,2),
  ss_coupon_amt DECIMAL(7,2),
  ss_net_paid DECIMAL(7,2),
  ss_net_paid_inc_tax DECIMAL(7,2),
  ss_net_profit DECIMAL(7,2)
);
INSERT INTO store_sales VALUES (10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
INSERT INTO store_sales VALUES (11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
COPY store_sales TO 'store_sales.parquet' (FORMAT PARQUET);
DROP TABLE store_sales;

CREATE TABLE store_returns (
  sr_returned_date_sk BIGINT,
  sr_return_time_sk BIGINT,
  sr_item_sk BIGINT,
  sr_customer_sk BIGINT,
  sr_cdemo_sk BIGINT,
  sr_hdemo_sk BIGINT,
  sr_addr_sk BIGINT,
  sr_store_sk BIGINT,
  sr_reason_sk BIGINT,
  sr_ticket_number BIGINT,
  sr_return_quantity BIGINT,
  sr_return_amt DECIMAL(7,2),
  sr_return_tax DECIMAL(7,2),
  sr_return_amt_inc_tax DECIMAL(7,2),
  sr_fee DECIMAL(7,2),
  sr_return_ship_cost DECIMAL(7,2),
  sr_refunded_cash DECIMAL(7,2),
  sr_reversed_charge DECIMAL(7,2),
  sr_store_credit DECIMAL(7,2),
  sr_net_loss DECIMAL(7,2)
);
INSERT INTO store_returns VALUES (10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
INSERT INTO store_returns VALUES (11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
COPY store_returns TO 'store_returns.parquet' (FORMAT PARQUET);
DROP TABLE store_returns;

CREATE TABLE web_sales (
  ws_sold_date_sk BIGINT,
  ws_sold_time_sk BIGINT,
  ws_ship_date_sk BIGINT,
  ws_item_sk BIGINT,
  ws_bill_customer_sk BIGINT,
  ws_bill_cdemo_sk BIGINT,
  ws_bill_hdemo_sk BIGINT,
  ws_bill_addr_sk BIGINT,
  ws_ship_customer_sk BIGINT,
  ws_ship_cdemo_sk BIGINT,
  ws_ship_hdemo_sk BIGINT,
  ws_ship_addr_sk BIGINT,
  ws_web_page_sk BIGINT,
  ws_web_site_sk BIGINT,
  ws_ship_mode_sk BIGINT,
  ws_warehouse_sk BIGINT,
  ws_promo_sk BIGINT,
  ws_order_number BIGINT,
  ws_quantity BIGINT,
  ws_wholesale_cost DECIMAL(7,2),
  ws_list_price DECIMAL(7,2),
  ws_sales_price DECIMAL(7,2),
  ws_ext_discount_amt DECIMAL(7,2),
  ws_ext_sales_price DECIMAL(7,2),
  ws_ext_wholesale_cost DECIMAL(7,2),
  ws_ext_list_price DECIMAL(7,2),
  ws_ext_tax DECIMAL(7,2),
  ws_coupon_amt DECIMAL(7,2),
  ws_ext_ship_cost DECIMAL(7,2),
  ws_net_paid DECIMAL(7,2),
  ws_net_paid_inc_tax DECIMAL(7,2),
  ws_net_paid_inc_ship DECIMAL(7,2),
  ws_net_paid_inc_ship_tax DECIMAL(7,2),
  ws_net_profit DECIMAL(7,2)
);
INSERT INTO web_sales VALUES (10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
INSERT INTO web_sales VALUES (11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
COPY web_sales TO 'web_sales.parquet' (FORMAT PARQUET);
DROP TABLE web_sales;

CREATE TABLE catalog_sales (
  cs_sold_date_sk BIGINT,
  cs_sold_time_sk BIGINT,
  cs_ship_date_sk BIGINT,
  cs_bill_customer_sk BIGINT,
  cs_bill_cdemo_sk BIGINT,
  cs_bill_hdemo_sk BIGINT,
  cs_bill_addr_sk BIGINT,
  cs_ship_customer_sk BIGINT,
  cs_ship_cdemo_sk BIGINT,
  cs_ship_hdemo_sk BIGINT,
  cs_ship_addr_sk BIGINT,
  cs_call_center_sk BIGINT,
  cs_catalog_page_sk BIGINT,
  cs_ship_mode_sk BIGINT,
  cs_warehouse_sk BIGINT,
  cs_item_sk BIGINT,
  cs_promo_sk BIGINT,
  cs_order_number BIGINT,
  cs_quantity BIGINT,
  cs_wholesale_cost DECIMAL(7,2),
  cs_list_price DECIMAL(7,2),
  cs_sales_price DECIMAL(7,2),
  cs_ext_discount_amt DECIMAL(7,2),
  cs_ext_sales_price DECIMAL(7,2),
  cs_ext_wholesale_cost DECIMAL(7,2),
  cs_ext_list_price DECIMAL(7,2),
  cs_ext_tax DECIMAL(7,2),
  cs_coupon_amt DECIMAL(7,2),
  cs_ext_ship_cost DECIMAL(7,2),
  cs_net_paid DECIMAL(7,2),
  cs_net_paid_inc_tax DECIMAL(7,2),
  cs_net_paid_inc_ship DECIMAL(7,2),
  cs_net_paid_inc_ship_tax DECIMAL(7,2),
  cs_net_profit DECIMAL(7,2)
);
INSERT INTO catalog_sales VALUES (10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
INSERT INTO catalog_sales VALUES (11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.00);
COPY catalog_sales TO 'catalog_sales.parquet' (FORMAT PARQUET);
DROP TABLE catalog_sales;

CREATE TABLE date_dim (
  d_date_sk BIGINT,
  d_date_id VARCHAR,
  d_date DATE,
  d_month_seq BIGINT,
  d_week_seq BIGINT,
  d_quarter_seq BIGINT,
  d_year BIGINT,
  d_dow BIGINT,
  d_moy BIGINT,
  d_dom BIGINT,
  d_qoy BIGINT,
  d_fy_year BIGINT,
  d_fy_quarter_seq BIGINT,
  d_fy_week_seq BIGINT,
  d_day_name VARCHAR,
  d_quarter_name VARCHAR,
  d_holiday VARCHAR,
  d_weekend VARCHAR,
  d_following_holiday VARCHAR,
  d_first_dom BIGINT,
  d_last_dom BIGINT,
  d_same_day_ly BIGINT,
  d_same_day_lq BIGINT,
  d_current_day VARCHAR,
  d_current_week VARCHAR,
  d_current_month VARCHAR,
  d_current_quarter VARCHAR,
  d_current_year VARCHAR
);
INSERT INTO date_dim VALUES (10, 'r0', DATE '2000-08-01', 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 'r0', 'r0', 'r0', 'r0', 'r0', 10, 10, 10, 10, 'r0', 'r0', 'r0', 'r0', 'r0');
INSERT INTO date_dim VALUES (11, 'r1', DATE '2000-08-01', 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 'r1', 'r1', 'r1', 'r1', 'r1', 11, 11, 11, 11, 'r1', 'r1', 'r1', 'r1', 'r1');
COPY date_dim TO 'date_dim.parquet' (FORMAT PARQUET);
DROP TABLE date_dim;

CREATE TABLE item (
  i_item_sk BIGINT,
  i_item_id VARCHAR,
  i_rec_start_date DATE,
  i_rec_end_date DATE,
  i_item_desc VARCHAR,
  i_current_price DECIMAL(7,2),
  i_wholesale_cost DECIMAL(7,2),
  i_brand_id BIGINT,
  i_brand VARCHAR,
  i_class_id BIGINT,
  i_class VARCHAR,
  i_category_id BIGINT,
  i_category VARCHAR,
  i_manufact_id BIGINT,
  i_manufact VARCHAR,
  i_size VARCHAR,
  i_formulation VARCHAR,
  i_color VARCHAR,
  i_units VARCHAR,
  i_container VARCHAR,
  i_manager_id BIGINT,
  i_product_name VARCHAR
);
INSERT INTO item VALUES (10, 'r0', DATE '2000-08-01', DATE '2000-08-01', 'r0', 1.00, 1.00, 10, 'r0', 10, 'r0', 10, 'r0', 10, 'r0', 'r0', 'r0', 'r0', 'r0', 'r0', 10, 'r0');
INSERT INTO item VALUES (11, 'r1', DATE '2000-08-01', DATE '2000-08-01', 'r1', 1.00, 1.00, 11, 'r1', 11, 'r1', 11, 'r1', 11, 'r1', 'r1', 'r1', 'r1', 'r1', 'r1', 11, 'r1');
COPY item TO 'item.parquet' (FORMAT PARQUET);
DROP TABLE item;

CREATE TABLE store (
  s_store_sk BIGINT,
  s_store_id VARCHAR,
  s_rec_start_date DATE,
  s_rec_end_date DATE,
  s_closed_date_sk BIGINT,
  s_store_name VARCHAR,
  s_number_employees BIGINT,
  s_floor_space BIGINT,
  s_hours VARCHAR,
  s_manager VARCHAR,
  s_market_id BIGINT,
  s_geography_class VARCHAR,
  s_market_desc VARCHAR,
  s_market_manager VARCHAR,
  s_division_id BIGINT,
  s_division_name VARCHAR,
  s_company_id BIGINT,
  s_company_name VARCHAR,
  s_street_number VARCHAR,
  s_street_name VARCHAR,
  s_street_type VARCHAR,
  s_suite_number VARCHAR,
  s_city VARCHAR,
  s_county VARCHAR,
  s_state VARCHAR,
  s_zip VARCHAR,
  s_country VARCHAR,
  s_gmt_offset DECIMAL(5,2),
  s_tax_percentage DECIMAL(5,2)
);
INSERT INTO store VALUES (10, 'r0', DATE '2000-08-01', DATE '2000-08-01', 10, 'r0', 10, 10, 'r0', 'r0', 10, 'r0', 'r0', 'r0', 10, 'r0', 10, 'r0', 'r0', 'r0', 'r0', 'r0', 'r0', 'r0', 'r0', 'r0', 'r0', 1.00, 1.00);
INSERT INTO store VALUES (11, 'r1', DATE '2000-08-01', DATE '2000-08-01', 11, 'r1', 11, 11, 'r1', 'r1', 11, 'r1', 'r1', 'r1', 11, 'r1', 11, 'r1', 'r1', 'r1', 'r1', 'r1', 'r1', 'r1', 'r1', 'r1', 'r1', 1.00, 1.00);
COPY store TO 'store.parquet' (FORMAT PARQUET);
DROP TABLE store;

-- int_widens: ss_quantity INTEGER, ws_quantity BIGINT
COPY (SELECT * REPLACE (CAST(ss_quantity AS INTEGER) AS ss_quantity) FROM 'store_sales.parquet') TO 'int_widens_store_sales.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM 'web_sales.parquet') TO 'int_widens_web_sales.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM 'date_dim.parquet') TO 'int_widens_date_dim.parquet' (FORMAT PARQUET);

-- empty_widen: ss_net_profit INTEGER, ws_net_profit BIGINT, ws_item_sk < 0 on the empty arm
COPY (SELECT * REPLACE (CAST(ss_net_profit AS INTEGER) AS ss_net_profit) FROM 'store_sales.parquet') TO 'empty_widen_store_sales.parquet' (FORMAT PARQUET);
COPY (SELECT * REPLACE (CAST(ws_net_profit AS BIGINT) AS ws_net_profit, CAST(-1 AS BIGINT) AS ws_item_sk) FROM 'web_sales.parquet') TO 'empty_widen_web_sales.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM 'date_dim.parquet') TO 'empty_widen_date_dim.parquet' (FORMAT PARQUET);
