-- ============================================================================
-- ADS 应用层：各品类点击率、转化率、复购率
--   CTR      = click_cnt / view_cnt
--   CVR      = pay_cnt / click_cnt
--   复购率   = 当日下单用户中，截止当日累计支付次数>=2 的用户占比
-- ============================================================================
USE ecom_ads;

DROP TABLE IF EXISTS ads_category_metrics;
CREATE TABLE ads_category_metrics (
    dt               STRING,
    category_id      STRING,
    category_name    STRING,
    view_cnt         BIGINT,
    click_cnt        BIGINT,
    order_cnt        BIGINT,
    pay_cnt          BIGINT,
    click_rate       DECIMAL(10,4) COMMENT '点击率 CTR',
    conversion_rate  DECIMAL(10,4) COMMENT '转化率 CVR',
    repurchase_rate  DECIMAL(10,4) COMMENT '复购率',
    order_user_cnt   BIGINT COMMENT '当日该品类下单用户数',
    repurchase_user_cnt BIGINT COMMENT '其中累计支付>=2次的用户数',
    pay_amount       DECIMAL(14,2),
    etl_time         TIMESTAMP
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE ads_category_metrics
WITH daily_order_user AS (
    -- 当日各品类下单用户集合
    SELECT dt, category_id, user_id
    FROM ecom_dwd.dwd_user_behavior_wide
    WHERE event_type = 'order'
    GROUP BY dt, category_id, user_id
),
repurchase AS (
    SELECT r.dt, r.category_id, r.user_id
    FROM ecom_dws.dws_user_product_repurchase r
    JOIN daily_order_user o
      ON r.dt = o.dt AND r.category_id = o.category_id AND r.user_id = o.user_id
    WHERE r.is_repurchase = 1
    GROUP BY r.dt, r.category_id, r.user_id
)
SELECT
    c.dt,
    c.category_id,
    c.category_name,
    c.view_cnt,
    c.click_cnt,
    c.order_cnt,
    c.pay_cnt,
    ROUND(c.click_cnt / GREATEST(c.view_cnt, 1), 4) AS click_rate,
    ROUND(c.pay_cnt / GREATEST(c.click_cnt, 1), 4) AS conversion_rate,
    ROUND(COUNT(DISTINCT rp.user_id) / GREATEST(COUNT(DISTINCT o.user_id), 1), 4) AS repurchase_rate,
    COUNT(DISTINCT o.user_id) AS order_user_cnt,
    COUNT(DISTINCT rp.user_id) AS repurchase_user_cnt,
    c.pay_amount,
    CURRENT_TIMESTAMP() AS etl_time
FROM ecom_dws.dws_category_daily_summary c
LEFT JOIN daily_order_user o
       ON c.dt = o.dt AND c.category_id = o.category_id
LEFT JOIN repurchase rp
       ON c.dt = rp.dt AND c.category_id = rp.category_id
GROUP BY c.dt, c.category_id, c.category_name, c.view_cnt, c.click_cnt,
         c.order_cnt, c.pay_cnt, c.pay_amount;
