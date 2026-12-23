@echo off
setlocal
cd /d "%~dp0..\.." || exit /b 1
set "SPARK=energia-analytics-spark-iceberg-1"
set "OUT=documentacao\parte_II\evidencias"
set "ID=%RANDOM%_%RANDOM%"
set "LOG=%TEMP%\energia_17_%ID%.log"
set "RESULT=%OUT%\17_benchmark_energia_%ID%.txt"
if not exist "%OUT%" mkdir "%OUT%"
if exist "%RESULT%" exit /b 1
docker exec %SPARK% test -r /opt/work/jobs/energia_benchmark.py
if errorlevel 1 (
  echo Check Docker, the Spark container and the jobs mount.
  exit /b 1
)
echo Running Spark. Full local log: "%LOG%"
docker exec %SPARK% spark-submit --master local[2] --conf spark.ui.showConsoleProgress=false /opt/work/jobs/energia_benchmark.py > "%LOG%" 2>&1
if errorlevel 1 goto failed
findstr /B /C:"BD17 SUCCESS" "%LOG%" >nul
if errorlevel 1 goto failed
findstr /B /C:"BD17 " "%LOG%" > "%RESULT%"
if errorlevel 1 goto failed
git rev-parse HEAD >> "%RESULT%"
git hash-object src/analytics/jobs/energia_benchmark.py >> "%RESULT%"
docker exec %SPARK% java -version >> "%RESULT%" 2>&1
docker exec %SPARK% sh -c "nproc; head -1 /proc/meminfo; grep -m1 'model name' /proc/cpuinfo" >> "%RESULT%" 2>&1
type "%RESULT%"
echo Evidence: "%RESULT%"
exit /b 0
:failed
echo Failed. Review "%LOG%" locally.
findstr /I /C:"Traceback" /C:"ValueError:" /C:"RuntimeError:" /C:"AnalysisException:" "%LOG%"
exit /b 1
