@echo off
setlocal
cd /d %~dp0
if "%JAVA_HOME%"=="" (
  echo JAVA_HOME is required. Set it to a Java 17 installation.
  exit /b 1
)
python scripts\profile_data.py --raw-dir data\raw --report-path reports\source_profile.csv --master local[*] || exit /b 1
python scripts\run_member2.py --raw-dir data\raw --cleaned-root data\cleaned --rejected-root data\rejected --reports-dir reports --master local[*] || exit /b 1
python -m pytest tests\test_quality.py tests\test_cleaning.py -q || exit /b 1
python scripts\run_member3.py --raw-dir data\raw --cleaned-root data\cleaned --rejected-root data\rejected --data-root data --reports-dir reports --master local[*] || exit /b 1
python -m pytest tests\test_integration.py -q || exit /b 1
