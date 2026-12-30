@echo off
chcp 65001 > nul
title LAB 12 - DISTRIBUTED FILE SYSTEM (NFS / HDFS)
cd /d "%~dp0"
echo ====================================================================
echo   DANG CHAY DEMO DFS (VFS SERVER + 3 CLIENT SOCKET)
echo ====================================================================
echo.
python run_demo.py
echo.
echo ====================================================================
echo   DANG CHAY BO KIEM THU TU DONG (UNIT TESTS)
echo ====================================================================
echo.
python test_lab12.py
echo.
echo ====================================================================
echo   HOAN TAT. NHAN PHIM BAT KY DE DONG CUA SO.
echo ====================================================================
pause > nul
