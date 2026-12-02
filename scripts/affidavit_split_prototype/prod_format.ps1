# Production (PROD) tabs: each line gets the cell formats of the SAMPLE PRODUCTION INVOICE line,
# cols D E F G I J are cleared, row height stays 45. Pink (demand billed) tabs are not changed.
$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
function Lbl($ws) { for ($r = 1; $r -le 40; $r++) { if ([string]$ws.Cells($r, 1).Value2 -eq 'Bill Code') { return $r } }; return 0 }
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $smp = $wb.Worksheets.Item('SAMPLE PRODUCTION INVOICE'); $sl = Lbl $smp
  if ($sl -eq 0 -or [string]$smp.Cells($sl + 1, 14).Value2 -ne 'PRD') { throw 'sample line not found' }
  $src = $smp.Range("A$($sl+1):AC$($sl+1)")
  $k = 0
  foreach ($ws in $wb.Worksheets) {
    if ($ws.Name -notmatch 'PROD' -or $ws.Name -like 'SAMPLE*') { continue }
    if ($ws.Tab.Color -eq 16711935) { Write-Output "$($ws.Name): pink, not changed"; continue }
    $lbl = Lbl $ws; $f = $ws.Range("I$($lbl+1):I9000").Find('Subtotals', [Type]::Missing, -4163, 1)
    if ($lbl -eq 0 -or $null -eq $f) { throw "$($ws.Name) layout" }
    $a = $lbl + 1; $b = $f.Row - 1
    if ($b -lt $a) { Write-Output "$($ws.Name): no lines"; continue }
    for ($r = $a; $r -le $b; $r++) { $t = [string]$ws.Cells($r, 14).Value2; if ($t -notin 'PRD','SVC') { throw "$($ws.Name) row ${r}: type '$t' is not production" } }
    [void]$src.Copy()
    [void]$ws.Range("A${a}:AC$b").PasteSpecial(-4122)
    [void]$ws.Range("D${a}:G$b").ClearContents(); [void]$ws.Range("I${a}:J$b").ClearContents()
    $ws.Rows("${a}:$b").RowHeight = 45
    [void]$ws.Activate(); [void]$ws.Range('A1').Select()
    $k++
    Write-Output ("{0}: rows {1}-{2} | B={3} | U fmt={4} | h={5} | P total={6}" -f $ws.Name, $a, $b, $ws.Cells($a, 2).Text, $ws.Cells($a, 21).NumberFormat, $ws.Rows($a).RowHeight, $ws.Cells($f.Row, 16).Value2)
  }
  $wb.Save(); $wb.Close($false); Write-Output "SAVED ($k tabs)"
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
