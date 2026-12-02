# EDI invoice tabs: spot rows at row height 15. PROD tabs and RPM Muckleshoot stay at 45.
$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$tabs = 'BVK UCD','Crispin Bay Area AQMD','Daviselen DC McD 73','Daviselen DC McD 74',
  'Daviselen SoCal Toyota 1514','Daviselen SoCal Toyota 1515','Daviselen SoCal Toyota 1516','Daviselen SoCal Toyota 1517',
  'Daviselen 3184','HL Toyota 13938-SF','HL Toyota 13938-CV','HL Toyota 13937-SF','HL Toyota 13937-CV',
  'opAD 3178','TCAA Toyota 9716','TCAA Toyota FHM','TCAA Toyota Diwali'
$keep45 = 'RPM Muckleshoot','HL Toyota PROD'
function Span($ws) {
  $lbl = 0; for ($r = 1; $r -le 40; $r++) { if ([string]$ws.Cells($r, 1).Value2 -eq 'Bill Code') { $lbl = $r; break } }
  $f = $ws.Range("I$($lbl+1):I9000").Find('Subtotals', [Type]::Missing, -4163, 1)
  if ($lbl -eq 0 -or $null -eq $f) { throw "$($ws.Name) layout" }
  return @(($lbl + 1), ($f.Row - 1))
}
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $names = @{}; foreach ($w in $wb.Worksheets) { $names[$w.Name] = 1 }
  foreach ($t in $tabs + $keep45) { if (-not $names.ContainsKey($t)) { throw "tab not found: $t" } }
  $rows = 0
  foreach ($t in $tabs) {
    $ws = $wb.Worksheets.Item($t); $s = Span $ws
    if ($s[1] -ge $s[0]) { $ws.Rows("$($s[0]):$($s[1])").RowHeight = 15; $rows += $s[1] - $s[0] + 1 }
  }
  Write-Output "set 15 on $rows rows in $($tabs.Count) tabs"
  foreach ($t in $keep45) { $ws = $wb.Worksheets.Item($t); $s = Span $ws; Write-Output "$t rows $($s[0])-$($s[1]) height $($ws.Rows($s[0]).RowHeight)" }
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
