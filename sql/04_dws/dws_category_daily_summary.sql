-- ============================================================================
-- DWS 轻度汇总层：品类 × 日 粒度聚合
-- 指标口径：
--   exposure_pv = view_cnt（浏览曝光次数）
--   click_pv    = click_cnt
--   CTR         = click_cnt / view_cnt
--   CVR         = pay_cnt / click_cnt
-- ============================================================================
USE ecom_dws;

DROP TABLE IF EXISTS dws_category_daily_summary;
CREATE TABLE dws_category_daily_summary (
    category_id      STRING,
    category_name    STRING,
    view_cnt         BIGINT,
    click_cnt        BIGINT,
    cart_cnt         BIGINT,
    order_cnt        BIGINT,
    pay_cnt          BIGINT,
    click_user_cnt   BIGINT COMMENT '点击去重用户数',
    order_user_cnt   BIGINT COMMENT '下单去重用户数',
    pay_user_cnt     BIGINT COMMENT '支付去重用户数',
    pay_amount       DECIMAL(14,2)
)
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dws_category_daily_summary PARTITION (dt='${biz_date}')
SELECT
    category_id,
    MAX(category_name) AS category_name,
    SUM(IF(event_type='view', 1, 0))  AS view_cnt,
    SUM(IF(event_type='click', 1, 0)) AS click_cnt,
    SUM(IF(event_type='cart', 1, 0))  AS cart_cnt,
    SUM(IF(event_type='order', 1, 0)) AS order_cnt,
    SUM(IF(event_type='pay', 1, 0))   AS pay_cnt,
    COUNT(DISTINCT IF(event_type='click', user_id, NULL)) AS click_user_cnt,
    COUNT(DISTINCT IF(event_type='order', user_id, NULL)) AS order_user_cnt,
    COUNT(DISTINCT IF(event_type='pay', user_id, NULL))   AS pay_user_cnt,
    SUM(IF(event_type='pay', price, 0)) AS pay_amount
FROM ecom_dwd.dwd_user_behavior_wide
WHERE dt = '${biz_date}'
GROUP BY category_id;
