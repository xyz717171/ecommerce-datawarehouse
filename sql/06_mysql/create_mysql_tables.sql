-- ============================================================================
-- MySQL 应用库建表脚本（Spark SQL / Sqoop 导出目标）
-- ============================================================================
CREATE DATABASE IF NOT EXISTS ecommerce_ads DEFAULT CHARACTER SET utf8mb4;
USE ecommerce_ads;

DROP TABLE IF EXISTS ads_dau_dnu;
CREATE TABLE ads_dau_dnu (
    dt          DATE NOT NULL,
    dau         BIGINT NOT NULL COMMENT '日活跃用户数',
    dnu         BIGINT NOT NULL COMMENT '日新增用户数',
    total_pv    BIGINT NOT NULL COMMENT '总行为PV',
    pay_users   BIGINT NOT NULL COMMENT '支付用户数',
    pay_amount  DECIMAL(14,2) NOT NULL DEFAULT 0,
    etl_time    DATETIME NOT NULL,
    PRIMARY KEY (dt)
) ENGINE=InnoDB COMMENT='每日活跃与新增用户报表';

DROP TABLE IF EXISTS ads_category_metrics;
CREATE TABLE ads_category_metrics (
    dt                  DATE NOT NULL,
    category_id         VARCHAR(16) NOT NULL,
    category_name       VARCHAR(64) NOT NULL,
    view_cnt            BIGINT NOT NULL,
    click_cnt           BIGINT NOT NULL,
    order_cnt           BIGINT NOT NULL,
    pay_cnt             BIGINT NOT NULL,
    click_rate          DECIMAL(10,4) NOT NULL,
    conversion_rate     DECIMAL(10,4) NOT NULL,
    repurchase_rate     DECIMAL(10,4) NOT NULL,
    order_user_cnt      BIGINT NOT NULL,
    repurchase_user_cnt BIGINT NOT NULL,
    pay_amount          DECIMAL(14,2) NOT NULL,
    etl_time            DATETIME NOT NULL,
    PRIMARY KEY (dt, category_id)
) ENGINE=InnoDB COMMENT='品类点击率/转化率/复购率报表';

DROP TABLE IF EXISTS ads_user_retention;
-- 留存字段允许 NULL：队列的 D+n 日期若超出数据观测窗口则不计算，置 NULL 而非 0
CREATE TABLE ads_user_retention (
    cohort_date  DATE NOT NULL,
    cohort_size  BIGINT NOT NULL,
    d1_cnt       BIGINT NULL,
    d1_rate      DECIMAL(10,4) NULL,
    d7_cnt       BIGINT NULL,
    d7_rate      DECIMAL(10,4) NULL,
    d2_rate      DECIMAL(10,4) NULL,
    d3_rate      DECIMAL(10,4) NULL,
    d4_rate      DECIMAL(10,4) NULL,
    d5_rate      DECIMAL(10,4) NULL,
    d6_rate      DECIMAL(10,4) NULL,
    etl_time     DATETIME NOT NULL,
    PRIMARY KEY (cohort_date)
) ENGINE=InnoDB COMMENT='用户留存率报表（未到期队列的留存字段为 NULL）';
