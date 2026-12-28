-- ============================================================================
-- DWS 汇总层：用户留存中间表（注册队列 × 活跃日期）
-- 仅保留用户首次活跃日期与后续活跃日期的差值，供 ADS 层计算次日/7日留存
-- ============================================================================
USE ecom_dws;

DROP TABLE IF EXISTS dws_user_retention_daily;
CREATE TABLE dws_user_retention_daily (
    user_id        STRING,
    register_date  STRING COMMENT '注册日期（留存队列）',
    active_date    STRING COMMENT '活跃日期',
    day_diff       INT COMMENT 'active_date - register_date，0 表示新增当日'
)
PARTITIONED BY (dt STRING COMMENT '活跃日期分区')
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dws_user_retention_daily PARTITION (dt='${biz_date}')
SELECT
    a.user_id,
    u.register_date,
    a.dt AS active_date,
    DATEDIFF(a.dt, u.register_date) AS day_diff
FROM (
    SELECT DISTINCT user_id
    FROM ecom_dwd.dwd_user_behavior_detail
    WHERE dt = '${biz_date}'
) a
JOIN ecom_dim.dim_user u
  ON a.user_id = u.user_id AND u.dt = '${biz_date}'
WHERE u.register_date <= '${biz_date}';
