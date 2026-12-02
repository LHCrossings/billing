$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $ws = $wb.Worksheets.Item('Impact Mktg BVFL')
  $f = $ws.Range('I13:I9000').Find('Subtotals', [Type]::Missing, -4163, 1)
  $last = $f.Row - 1
  $pt = $wb.Worksheets.Item('FORD TALLY').PivotTables(1)
  Write-Output "source before: $($pt.SourceData)"
  $pt.SourceData = "'Impact Mktg BVFL'!R12C1:R${last}C29"
  [void]$pt.RefreshTable()
  Write-Output "source now: $($pt.SourceData) | affidavit footer: L=$($ws.Range("L$($f.Row)").Value2) P=$($ws.Range("P$($f.Row)").Value2)"
  $t = $wb.Worksheets.Item('FORD TALLY'); $r = $pt.TableRange1
  for ($i = 1; $i -le $r.Rows.Count; $i++) { Write-Output ("  {0,-70} {1,6} {2,10}" -f [string]$r.Cells($i,1).Value2, [string]$r.Cells($i,2).Value2, [string]$r.Cells($i,3).Value2) }
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
