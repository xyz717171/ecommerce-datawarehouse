@echo off
chcp 65001 >nul
setlocal
title 任务1 - 电商离线数仓（本地一键运行）
cd /d "%~dp0"

where python >nul 2>nul
if errorlevel 1 (
  echo [错误] 没有找到 python，请先安装 Python 3 并勾选 "Add python.exe to PATH"。
  pause
  exit /b 1
)

if not exist "data\raw\behavior_logs.jsonl" (
  echo [1/2] 正在生成 12 万条用户行为日志，请稍候...
  python "data-generator\generate_behavior_logs.py" --target-events 120000
  if errorlevel 1 (
    echo [错误] 数据生成失败。
    pause
    exit /b 1
  )
) else (
  echo [1/2] 检测到已有日志 data\raw\behavior_logs.jsonl，跳过生成。
  echo       如需重新生成，删除该文件后再运行本脚本即可。
)

echo [2/2] 正在执行 ODS / DWD / DWS / ADS 分层清洗与指标计算（本地模拟）...
python "scripts\run_local_verify.py"
if errorlevel 1 (
  echo [错误] 验证脚本执行失败。
  pause
  exit /b 1
)

echo.
echo 运行完成，正在用默认浏览器打开看板 visualization\index.html ...
start "" "%~dp0visualization\index.html"
echo.
echo 看板已打开。如需重新查看运行结果，按任意键关闭本窗口。
pause >nul
exit /b 0
