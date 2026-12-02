# IW Group Lexus tabs: fill the yellow BONUS SPOTS / PAID SPOTS box below the comments
# with counts of the lines in the tab (col N = BNS / COM).
$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $k = 0
  foreach ($ws in $wb.Worksheets) {
    if ($ws.Name -notlike 'IW Group Lexus*') { continue }
    $lbl = 0; for ($r = 1; $r -le 40; $r++) { if ([string]$ws.Cells($r, 1).Value2 -eq 'Bill Code') { $lbl = $r; break } }
    $f = $ws.Range("I$($lbl+1):I9000").Find('Subtotals', [Type]::Missing, -4163, 1)
    if ($lbl -eq 0 -or $null -eq $f) { throw "$($ws.Name) layout" }
    $a = $lbl + 1; $b = $f.Row - 1
    $bn = $ws.Range("O$($f.Row):O$($f.Row+40)").Find('BONUS SPOTS', [Type]::Missing, -4163, 1)
    $pd = $ws.Range("O$($f.Row):O$($f.Row+40)").Find('PAID SPOTS', [Type]::Missing, -4163, 1)
    if ($null -eq $bn -or $null -eq $pd) { throw "$($ws.Name): tally box not found" }
    $ob = $ws.Cells($bn.Row, 16).Formula; $op = $ws.Cells($pd.Row, 16).Formula
    $ws.Cells($bn.Row, 16).Formula = "=COUNTIF(N${a}:N$b,`"BNS`")"
    $ws.Cells($pd.Row, 16).Formula = "=COUNTIF(N${a}:N$b,`"COM`")"
    $nb = [int]$ws.Cells($bn.Row, 16).Value2; $np = [int]$ws.Cells($pd.Row, 16).Value2; $n = $b - $a + 1
    if ($nb + $np -ne $n) { throw "$($ws.Name): bonus $nb + paid $np is not $n lines" }
    $k++
    Write-Output ("{0}: lines {1} | bonus {2} (was {3}) | paid {4} (was {5})" -f $ws.Name, $n, $nb, $ob, $np, $op)
  }
  $wb.Save(); $wb.Close($false); Write-Output "SAVED ($k tabs)"
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
