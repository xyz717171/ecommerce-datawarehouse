# 任务一：基于 Hadoop/Spark 生态的电商用户行为离线数仓设计与分析

本项目模拟企业级电商离线数据仓库，覆盖 **数据生成 → 采集落地 → ODS/DWD/DWS/ADS 分层建模 → Spark SQL ETL 与指标计算 → MySQL 导出 → 调度 → ECharts 可视化** 的完整链路。

## 目录结构

| 目录 | 说明 |
| --- | --- |
| `data-generator/` | 10 万+ 用户行为 JSON 日志生成器、维度数据生成器、Kafka 推送脚本 |
| `sql/` | Hive 分层 DDL（01_ods / 02_dwd / 03_dim / 04_dws / 05_ads / 06_mysql） |
| `spark/` | Spark SQL 作业（Scala Maven 工程 + PySpark 等价实现），含数据倾斜优化 |
| `scheduler/` | DolphinScheduler 工作流定义、Azkaban job 依赖链、Linux crontab 脚本 |
| `visualization/` | ECharts 离线报表看板（使用真实计算产出的数据） |
| `collect/` | Flume 采集至 HDFS 配置、Kafka Topic 初始化脚本、Sqoop 维度快照导入脚本 |
| `scripts/` | 日志按日拆分、集群一键部署、本地无集群端到端验证 |
| `data/` | 生成器产出的原始数据与维度 CSV |
| `output/` | 本地验证产出的 ADS 结果 CSV、MySQL INSERT 脚本、看板数据 |
| `docs/` | 数仓设计文档（ER 图、分层架构图、表字典）、ETL 规则、性能优化、部署手册 |
| `report/` | 结课报告：`结课报告.docx`（最终版，含运行截图与图表）、`结课报告.md`/`.html`（文字稿）、`screenshots/`（终端与看板截图） |

## 技术栈

- 数据采集与存储：Flume（spooldir → File Channel → HDFS）/ Kafka、HDFS
- 数据仓库：Hive（ORC + Snappy，按 `dt` 分区，星型模型）
- 计算引擎：Spark 3.3.2（Spark SQL / AQE / Broadcast Join / 加盐两阶段聚合）
- 调度：DolphinScheduler 3.2 / Azkaban
- 结果导出：MySQL 8.0（JDBC）
- 可视化：ECharts 5

## 快速开始

> **Windows 一键运行**：双击项目根目录的 `启动-任务1-电商数仓.bat`，会自动检查/生成数据、跑完本地验证并打开看板（需已安装 Python 3）。看板已内置本地 `visualization/echarts.min.js`，断网也能正常显示图表。

### 1. 本地零集群验证（推荐先跑，验证全链路逻辑）

```bash
cd D:/dsj/任务1
python data-generator/generate_behavior_logs.py --target-events 120000
python scripts/run_local_verify.py
```

会在 `output/` 下产出 `ads_dau_dnu.csv`、`ads_category_metrics.csv`、`ads_user_retention.csv`、`mysql_inserts.sql`、`dashboard_data.json`，可直接用浏览器打开 `visualization/index.html` 查看报表。

### 2. 集群完整运行

```bash
# 1) 启动 Hadoop / Hive / Spark / MySQL
# 2) 生成数据并按事件日期拆分（14 天 -> data/raw/behavior_logs/dt=YYYY-MM-DD/）
python data-generator/generate_behavior_logs.py --target-events 120000
python scripts/split_logs_by_date.py

# 3) 一键：维度快照装载 -> Flume 采集到 HDFS -> Hive 分层 ETL -> Hive/Spark ADS -> MySQL
#    （未安装 Flume 时自动降级为 hdfs dfs -put；HIVE/FLUME_HOME/HDFS_URI 等可用环境变量覆盖）
bash scripts/deploy_hadoop.sh all        # 或指定单日：bash scripts/deploy_hadoop.sh 2026-12-28

# 4) 配置 DolphinScheduler / Azkaban 定时调度（配置见 scheduler/）
```

`deploy_hadoop.sh` 会按日期递增顺序执行 Hive SQL，避免复购/留存依赖历史分区时数据缺失；所有 Hive 建表语句为幂等 `IF NOT EXISTS`，DWD/DWS 按 `dt` 分区覆盖写，重复调度不会丢历史分区。Spark 全链路（`OdsToDwdJob` → `DwdToDwsJob` → `AdsMetricsJob`）也可单独提交，见 `docs/部署与运行手册.md`。

详细步骤见 `docs/部署与运行手册.md`。
