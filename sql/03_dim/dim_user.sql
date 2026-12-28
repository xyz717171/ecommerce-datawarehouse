-- ============================================================================
-- DIM 维度层：用户维度表（缓慢变化维 SCD1，每日快照分区）
-- ============================================================================
CREATE DATABASE IF NOT EXISTS ecom_dim;
USE ecom_dim;

DROP TABLE IF EXISTS dim_user;
CREATE TABLE dim_user (
    user_id        STRING COMMENT '用户ID，主键',
    user_name      STRING COMMENT '用户昵称',
    register_date  STRING COMMENT '注册日期 yyyy-MM-dd，用于计算新增与留存队列',
    gender         STRING COMMENT '性别 M/F/UNKNOWN',
    age            INT    COMMENT '年龄',
    city           STRING COMMENT '所在城市',
    device_type    STRING COMMENT '常用终端'
)
PARTITIONED BY (dt STRING COMMENT '快照日期')
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

INSERT OVERWRITE TABLE dim_user PARTITION (dt='2026-12-28')
SELECT user_id, user_name, register_date, gender, age, city, device_type
FROM ecom_ods.ods_user_info
WHERE dt = '2026-12-28';
