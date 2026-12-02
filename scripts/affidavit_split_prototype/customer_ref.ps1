$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$m = Get-Content 'C:\Work Temp\Billing\ref_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $stop = $wb.Worksheets.Item('DD AHA').Index; $done = 0
  for ($i = 4; $i -lt $stop; $i++) {
    $ws = $wb.Worksheets.Item($i); $re = 0; $rc = 0; $prod = $false
    for ($r = 1; $r -le 20; $r++) { $v = [string]$ws.Cells($r, 9).Value2; if ($v -eq 'Estimate') { $re = $r }; if ($v -eq 'Contract Number') { $rc = $r }; if ([string]$ws.Cells($r, 1).Value2 -eq 'Bill Code') { $prod = ('PRD','SVC' -contains [string]$ws.Cells($r + 1, 14).Value2); break } }
    if ($re -eq 0 -or $rc -eq 0) { continue }
    $c = [string]$ws.Cells($rc, 12).Value2
    $e = $m | Where-Object { $_.contract -eq $c -and [bool]$_.prod -eq $prod } | Select-Object -First 1
    if ($null -eq $e) { continue }
    $cell = $ws.Cells($re, 12); $now = [string]$cell.Value2
    if (-not $cell.HasFormula -and $now -ne '') { Write-Output ("{0,-31} {1}: skipped, you typed [{2}] (Etere: {3})" -f $ws.Name, $c, $now, $e.ref); continue }
    $cell.NumberFormat = '@'; $cell.Value2 = [string]$e.ref; $done++
    Write-Output ("{0,-31} {1}: {2,-10} => {3}" -f $ws.Name, $c, $now, $e.ref)
  }
  $wb.Save(); $wb.Close($false); Write-Output "SAVED ($done tabs)"
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
