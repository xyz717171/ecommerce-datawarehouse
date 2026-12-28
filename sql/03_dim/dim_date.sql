-- ============================================================================
-- DIM 维度层：日期维度表（静态维表，覆盖 2025~2030 年）
-- ============================================================================
USE ecom_dim;

DROP TABLE IF EXISTS dim_date;
CREATE TABLE dim_date (
    dt           STRING COMMENT '日期 yyyy-MM-dd',
    year         INT,
    quarter      INT,
    month        INT,
    day          INT,
    week_of_year INT,
    day_of_week  INT COMMENT '1=周一 ... 7=周日',
    is_weekend   INT COMMENT '1=周末, 0=工作日'
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- 使用 Hive 内置 repeat/date_sub 生成 2025-01-01 ~ 2030-12-31
INSERT OVERWRITE TABLE dim_date
SELECT dt,
       year(dt),
       quarter(dt),
       month(dt),
       day(dt),
       weekofyear(dt),
       date_format(dt, 'u'),
       IF(date_format(dt, 'u') IN ('6', '7'), 1, 0)
FROM (
    SELECT date_sub('2030-12-31', pos) AS dt
    FROM (SELECT posexplode(split(space(2191), ' ')) AS (pos, x)) t
) s;
