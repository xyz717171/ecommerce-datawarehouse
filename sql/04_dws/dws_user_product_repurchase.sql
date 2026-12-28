-- ============================================================================
-- DWS 汇总层：用户 × 品类 复购特征（截止当日累计支付次数）
-- 复购定义：同一用户在同一品类累计支付次数 >= 2
-- ============================================================================
USE ecom_dws;

DROP TABLE IF EXISTS dws_user_product_repurchase;
CREATE TABLE dws_user_product_repurchase (
    user_id           STRING,
    category_id       STRING,
    category_name     STRING,
    order_cnt         BIGINT COMMENT '截止当日累计下单次数',
    pay_cnt           BIGINT COMMENT '截止当日累计支付次数',
    first_pay_dt      STRING,
    last_pay_dt       STRING,
    is_repurchase     INT COMMENT 'pay_cnt>=2 记为 1'
)
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dws_user_product_repurchase PARTITION (dt='${biz_date}')
SELECT
    user_id,
    category_id,
    MAX(category_name) AS category_name,
    SUM(IF(event_type='order', 1, 0)) AS order_cnt,
    SUM(IF(event_type='pay', 1, 0))   AS pay_cnt,
    MIN(IF(event_type='pay', dt, NULL)) AS first_pay_dt,
    MAX(IF(event_type='pay', dt, NULL)) AS last_pay_dt,
    IF(SUM(IF(event_type='pay', 1, 0)) >= 2, 1, 0) AS is_repurchase
FROM ecom_dwd.dwd_user_behavior_wide
WHERE dt <= '${biz_date}'
  AND event_type IN ('order', 'pay')
GROUP BY user_id, category_id;
