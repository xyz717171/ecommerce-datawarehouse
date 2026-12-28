-- ============================================================================
-- DWS 轻度汇总层：用户 × 日 粒度聚合（DAU / DNU / 转化汇总的上游）
-- ============================================================================
CREATE DATABASE IF NOT EXISTS ecom_dws;
USE ecom_dws;

DROP TABLE IF EXISTS dws_user_daily_summary;
CREATE TABLE dws_user_daily_summary (
    user_id          STRING COMMENT '用户ID',
    view_cnt         BIGINT COMMENT '浏览次数',
    click_cnt        BIGINT COMMENT '点击次数',
    cart_cnt         BIGINT COMMENT '加购次数',
    order_cnt        BIGINT COMMENT '下单次数',
    pay_cnt          BIGINT COMMENT '支付次数',
    pay_amount       DECIMAL(14,2) COMMENT '支付金额（按商品标价估算）',
    first_event_time TIMESTAMP COMMENT '当日首次行为时间',
    last_event_time  TIMESTAMP COMMENT '当日末次行为时间',
    is_new_user      INT COMMENT '是否新增用户',
    device_type      STRING COMMENT '当日主要终端'
)
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dws_user_daily_summary PARTITION (dt='${biz_date}')
SELECT
    user_id,
    SUM(IF(event_type='view', 1, 0))  AS view_cnt,
    SUM(IF(event_type='click', 1, 0)) AS click_cnt,
    SUM(IF(event_type='cart', 1, 0))  AS cart_cnt,
    SUM(IF(event_type='order', 1, 0)) AS order_cnt,
    SUM(IF(event_type='pay', 1, 0))   AS pay_cnt,
    SUM(IF(event_type='pay', price, 0)) AS pay_amount,
    MIN(event_time) AS first_event_time,
    MAX(event_time) AS last_event_time,
    MAX(is_new_user) AS is_new_user,
    MAX(device_type) AS device_type
FROM ecom_dwd.dwd_user_behavior_wide
WHERE dt = '${biz_date}'
GROUP BY user_id;
