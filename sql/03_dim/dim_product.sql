-- ============================================================================
-- DIM 维度层：商品维度表（每日快照分区）
-- ============================================================================
USE ecom_dim;

DROP TABLE IF EXISTS dim_product;
CREATE TABLE dim_product (
    product_id    STRING COMMENT '商品ID，主键',
    product_name  STRING COMMENT '商品名称',
    category_id   STRING COMMENT '所属品类ID，外键关联 dim_category',
    brand         STRING COMMENT '品牌',
    price         DECIMAL(10,2) COMMENT '标价',
    shelf_date    STRING COMMENT '上架日期'
)
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dim_product PARTITION (dt='2026-12-28')
SELECT product_id, product_name, category_id, brand, price, shelf_date
FROM ecom_ods.ods_product_info
WHERE dt = '2026-12-28';
