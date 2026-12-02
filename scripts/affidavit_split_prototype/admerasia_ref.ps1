$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$ref = Get-Content 'C:\Work Temp\Billing\ref_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $k = 0
  foreach ($ws in $wb.Worksheets) {
    if (-not $ws.Name.StartsWith('Admerasia')) { continue }
    if ([string]$ws.Range('I5').Value2 -ne 'Estimate' -or [string]$ws.Range('I10').Value2 -ne 'Contract Number') { throw "$($ws.Name): header layout" }
    $c = [string]$ws.Range('L10').Value2; $v = $ref.$c
    if (-not $v) { throw "$($ws.Name): no customer ref for contract $c" }
    $old = [string]$ws.Range('L5').Value2
    $ws.Range('L5').NumberFormat = '@'; $ws.Range('L5').Value2 = [string]$v; $k++
    Write-Output ("{0,-31} contract {1}  L5: {2,-10} => {3}" -f $ws.Name, $c, $old, $v)
  }
  $wb.Save(); $wb.Close($false); Write-Output "SAVED ($k tabs)"
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
