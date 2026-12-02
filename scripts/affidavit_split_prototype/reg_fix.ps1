$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'book is open elsewhere' }
  foreach ($t in 'McHale Media', 'Ideas Multi WFSP') {
    $ws = $wb.Worksheets.Item($t); $k = 0
    for ($r = 13; [string]$ws.Cells($r, 9).Value2 -ne 'Subtotals'; $r++) {
      $in = $ws.Range("A${r}:AC$r").Interior
      if ($in.Pattern -eq 1) { $in.ThemeColor = 4; $in.TintAndShade = 0.799981688894314; $k++ }
    }
    Write-Output "${t}: $k rows set to light blue"
  }
  foreach ($t in 'Imprenta PGE- TSQ4 DONT MAIL', 'Imprenta 3185') {
    $ws = $wb.Worksheets.Item($t); $pk = 0
    for ($r = 13; [string]$ws.Cells($r, 9).Value2 -ne 'Subtotals'; $r++) { if ([string]$ws.Cells($r, 14).Value2 -eq 'PKG') { $pk = $r } }
    if ($pk -eq 0) { throw "$t no PKG line" }
    if ($pk -ne 13) { [void]$ws.Rows($pk).Cut(); [void]$ws.Rows(13).Insert(-4121) }
    $in = $ws.Range('A13:AC13').Interior; $in.Pattern = 1; $in.ThemeColor = 4; $in.TintAndShade = 0.799981688894314
    $f = 13; while ([string]$ws.Cells($f, 9).Value2 -ne 'Subtotals') { $f++ }
    $ws.Range("L$f").Formula = "=SUM(L13:L$($f-1))"; $ws.Range("P$f").Formula = "=SUM(P13:P$($f-1))"
    Write-Output "${t}: PKG line moved from row $pk to row 13; footer row $f L=$($ws.Range("L$f").Value2) P=$($ws.Range("P$f").Value2) L10=$($ws.Range('L10').Value2) L5=$($ws.Range('L5').Value2)"
  }
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
