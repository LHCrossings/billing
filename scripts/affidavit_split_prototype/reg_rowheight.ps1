$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$tabs = Get-Content 'C:\Work Temp\Billing\rh_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $k = 0; $rows = 0
  foreach ($t in $tabs) {
    $ws = $wb.Worksheets.Item([string]$t)
    $lbl = 0; for ($r = 1; $r -le 40; $r++) { if ([string]$ws.Cells($r, 1).Value2 -eq 'Bill Code') { $lbl = $r; break } }
    $f = $ws.Range("I$($lbl+1):I9000").Find('Subtotals', [Type]::Missing, -4163, 1)
    if ($lbl -eq 0 -or $null -eq $f) { throw "$t layout" }
    $ws.Rows("$($lbl+1):$($f.Row-1)").RowHeight = 45; $k++; $rows += $f.Row - 1 - $lbl
  }
  $h = @(); foreach ($t in 'Tatari Redfin','TAC - DD AHA','MA 4Imprint 15') { $h += "$t=$($wb.Worksheets.Item($t).Rows(20).RowHeight)" }
  Write-Output "set 45 on $rows rows in $k tabs | Worldlink row heights: $($h -join ', ')"
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
