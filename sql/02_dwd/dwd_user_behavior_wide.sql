-- ============================================================================
-- DWD 宽表：行为明细 + 用户/商品/品类维度退化（星型模型打宽）
-- 维表为小表，使用 MAPJOIN / Broadcast 避免大表 shuffle
-- ============================================================================
USE ecom_dwd;

DROP TABLE IF EXISTS dwd_user_behavior_wide;
CREATE TABLE dwd_user_behavior_wide (
    event_id          STRING,
    user_id           STRING,
    user_name         STRING,
    register_date     STRING,
    gender            STRING,
    age               INT,
    city              STRING,
    device_type       STRING,
    is_new_user       INT COMMENT '注册日=行为日则1，否则0',
    product_id        STRING,
    product_name      STRING,
    brand             STRING,
    price             DECIMAL(10,2),
    category_id       STRING,
    category_name     STRING,
    parent_id         STRING,
    event_type        STRING,
    event_time        TIMESTAMP,
    event_ts          BIGINT,
    hh                INT,
    page_duration_ms  BIGINT,
    session_id        STRING,
    client_ip         STRING,
    source            STRING,
    page_no           INT,
    is_hot_item       INT
)
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dwd_user_behavior_wide PARTITION (dt='${biz_date}')
SELECT /*+ MAPJOIN(u) MAPJOIN(p) MAPJOIN(c) */
    f.event_id,
    f.user_id,
    u.user_name,
    u.register_date,
    u.gender,
    u.age,
    f.city,
    f.device_type,
    IF(u.register_date = f.dt, 1, 0) AS is_new_user,
    f.product_id,
    p.product_name,
    p.brand,
    p.price,
    f.category_id,
    c.category_name,
    c.parent_id,
    f.event_type,
    f.event_time,
    f.event_ts,
    HOUR(f.event_time) AS hh,
    f.page_duration_ms,
    f.session_id,
    f.client_ip,
    f.source,
    f.page_no,
    f.is_hot_item
FROM ecom_dwd.dwd_user_behavior_detail f
LEFT JOIN ecom_dim.dim_user u
       ON f.user_id = u.user_id AND u.dt = '${biz_date}'
LEFT JOIN ecom_dim.dim_product p
       ON f.product_id = p.product_id AND p.dt = '${biz_date}'
LEFT JOIN ecom_dim.dim_category c
       ON f.category_id = c.category_id AND c.dt = '${biz_date}'
WHERE f.dt = '${biz_date}';
