-- ============================================================================
-- ADS 应用层：用户留存率（次日留存 D1、7日留存 D7 及 D1~D7 队列矩阵）
-- 分母 = 当日新增用户数（队列规模），分子 = 队列用户在注册后第 N 天活跃的人数
-- ============================================================================
USE ecom_ads;

DROP TABLE IF EXISTS ads_user_retention;
CREATE TABLE ads_user_retention (
    cohort_date   STRING COMMENT '注册日期（队列）',
    cohort_size   BIGINT COMMENT '新增用户数',
    d1_cnt        BIGINT COMMENT '次日留存人数',
    d1_rate       DECIMAL(10,4) COMMENT '次日留存率',
    d7_cnt        BIGINT COMMENT '7日留存人数',
    d7_rate       DECIMAL(10,4) COMMENT '7日留存率',
    d2_rate       DECIMAL(10,4),
    d3_rate       DECIMAL(10,4),
    d4_rate       DECIMAL(10,4),
    d5_rate       DECIMAL(10,4),
    d6_rate       DECIMAL(10,4),
    etl_time      TIMESTAMP
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE ads_user_retention
WITH cohort AS (
    SELECT register_date AS cohort_date, COUNT(DISTINCT user_id) AS cohort_size
    FROM ecom_dim.dim_user
    WHERE dt = '${biz_date}'
    GROUP BY register_date
),
active AS (
    SELECT register_date AS cohort_date,
           COUNT(DISTINCT IF(day_diff = 1, user_id, NULL)) AS d1_cnt,
           COUNT(DISTINCT IF(day_diff = 2, user_id, NULL)) AS d2_cnt,
           COUNT(DISTINCT IF(day_diff = 3, user_id, NULL)) AS d3_cnt,
           COUNT(DISTINCT IF(day_diff = 4, user_id, NULL)) AS d4_cnt,
           COUNT(DISTINCT IF(day_diff = 5, user_id, NULL)) AS d5_cnt,
           COUNT(DISTINCT IF(day_diff = 6, user_id, NULL)) AS d6_cnt,
           COUNT(DISTINCT IF(day_diff = 7, user_id, NULL)) AS d7_cnt
    FROM ecom_dws.dws_user_retention_daily
    WHERE day_diff BETWEEN 1 AND 7
    GROUP BY register_date
)
SELECT
    c.cohort_date,
    c.cohort_size,
    COALESCE(a.d1_cnt, 0) AS d1_cnt,
    ROUND(COALESCE(a.d1_cnt, 0) / GREATEST(c.cohort_size, 1), 4) AS d1_rate,
    COALESCE(a.d7_cnt, 0) AS d7_cnt,
    ROUND(COALESCE(a.d7_cnt, 0) / GREATEST(c.cohort_size, 1), 4) AS d7_rate,
    ROUND(COALESCE(a.d2_cnt, 0) / GREATEST(c.cohort_size, 1), 4) AS d2_rate,
    ROUND(COALESCE(a.d3_cnt, 0) / GREATEST(c.cohort_size, 1), 4) AS d3_rate,
    ROUND(COALESCE(a.d4_cnt, 0) / GREATEST(c.cohort_size, 1), 4) AS d4_rate,
    ROUND(COALESCE(a.d5_cnt, 0) / GREATEST(c.cohort_size, 1), 4) AS d5_rate,
    ROUND(COALESCE(a.d6_cnt, 0) / GREATEST(c.cohort_size, 1), 4) AS d6_rate,
    CURRENT_TIMESTAMP() AS etl_time
FROM cohort c
LEFT JOIN active a ON c.cohort_date = a.cohort_date
ORDER BY c.cohort_date;
