$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $scriptDir

mvn -gs maven-settings.xml -s maven-settings.xml spring-boot:run "-Dspring-boot.run.addResources=true"
