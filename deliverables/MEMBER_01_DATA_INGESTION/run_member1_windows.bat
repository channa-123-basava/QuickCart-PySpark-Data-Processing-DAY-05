@echo off
setlocal
pushd "%~dp0..\.."
set "SPARK_HOME="
echo Running Member 1 against approved shared input files...
python "%~dp0CODE\member1_ingestion.py" --report-dir "%~dp0REPORTS\windows_rerun"
if errorlevel 1 goto failed
echo Running Member 1 focused tests...
python "%~dp0TESTS\test_member1.py"
if errorlevel 1 goto failed
echo MEMBER 1 WINDOWS RERUN PASSED
popd
exit /b 0
:failed
echo MEMBER 1 RERUN FAILED. Review the error before pushing.
popd
exit /b 1
