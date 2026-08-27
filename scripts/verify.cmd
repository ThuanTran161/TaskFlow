@echo off
setlocal
pushd "%~dp0.." || exit /b 1
if exist ".tools\jdk-21.0.13.1+2\bin\javac.exe" set "JAVA_HOME=%CD%\.tools\jdk-21.0.13.1+2"
if exist ".tools\apache-maven-3.9.11\bin\mvn.cmd" set "PATH=%CD%\.tools\apache-maven-3.9.11\bin;%PATH%"
call mvn -B -ntp "-Dmaven.repo.local=%CD%\.tools\repository" clean verify
set "result=%ERRORLEVEL%"
popd
exit /b %result%
