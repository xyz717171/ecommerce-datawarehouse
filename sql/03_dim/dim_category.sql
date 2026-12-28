-- ============================================================================
-- DIM 维度层：品类维度表（小维表，供 Map/Broadcast Join 使用）
-- ============================================================================
USE ecom_dim;

DROP TABLE IF EXISTS dim_category;
CREATE TABLE dim_category (
    category_id    STRING COMMENT '品类ID，主键',
    category_name  STRING COMMENT '品类名称',
    parent_id      STRING COMMENT '父品类ID，0 表示一级品类'
)
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dim_category PARTITION (dt='2026-12-28')
SELECT category_id, category_name, parent_id
FROM ecom_ods.ods_category_info
WHERE dt = '2026-12-28';
