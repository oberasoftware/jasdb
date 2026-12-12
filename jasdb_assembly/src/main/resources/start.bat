@echo off
SETLOCAL enabledelayedexpansion
set DBCLASSPATH=
for /R ./lib %%a in (*.jar) do (
  set DBCLASSPATH=%%a;!DBCLASSPATH!
)

if not defined JAVA_HOME (
  echo Unable to start JASDB, JAVA_HOME must be set
  GOTO :END
) else (
  GOTO :START
)
 
:START
set DBCLASSPATH=%DBCLASSPATH%;./configuration/

"%JAVA_HOME%/bin/java" -cp %DBCLASSPATH% -Dcom.sun.management.jmxremote.host=127.0.0.1 -Djava.rmi.server.hostname=127.0.0.1 -Dcom.sun.management.jmxremote.rmi.port=9999 -Dcom.sun.management.jmxremote.port=9999 -Dcom.sun.management.jmxremote.ssl=false -Dcom.sun.management.jmxremote.authenticate=false -Xmx1024m com.oberasoftware.jasdb.service.JasDBMain

:END
