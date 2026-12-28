-- ============================================================================
-- ADS 应用层：每日活跃用户数（DAU）与新增用户数（DNU）
-- DNU 口径：注册日期=当日 且 当日有有效行为的用户（DNU <= DAU）
-- ============================================================================
CREATE DATABASE IF NOT EXISTS ecom_ads;
USE ecom_ads;

DROP TABLE IF EXISTS ads_dau_dnu;
CREATE TABLE ads_dau_dnu (
    dt          STRING COMMENT '统计日期',
    dau         BIGINT COMMENT '日活跃用户数',
    dnu         BIGINT COMMENT '日新增用户数',
    total_pv    BIGINT COMMENT '日总行为PV',
    pay_users   BIGINT COMMENT '日支付用户数',
    pay_amount  DECIMAL(14,2) COMMENT '日支付金额估算',
    etl_time    TIMESTAMP
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE ads_dau_dnu
SELECT
    s.dt,
    COUNT(DISTINCT s.user_id) AS dau,
    COUNT(DISTINCT IF(s.is_new_user = 1, s.user_id, NULL)) AS dnu,
    SUM(s.view_cnt + s.click_cnt + s.cart_cnt + s.order_cnt + s.pay_cnt) AS total_pv,
    COUNT(DISTINCT IF(s.pay_cnt > 0, s.user_id, NULL)) AS pay_users,
    SUM(s.pay_amount) AS pay_amount,
    CURRENT_TIMESTAMP() AS etl_time
FROM ecom_dws.dws_user_daily_summary s
GROUP BY s.dt
ORDER BY s.dt;
