$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$m = Get-Content 'C:\Work Temp\Billing\est_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  foreach ($e in $m) {
    $ws = $wb.Worksheets.Item([string]$e.tab); $c = $ws.Cells([int]$e.row, 12)
    if (-not $c.HasFormula) { Write-Output "$($e.tab): skipped, you already changed it to [$($c.Value2)]"; continue }
    $now = [string]$c.Value2
    if ($null -eq $e.val) { $c.MergeArea.ClearContents() | Out-Null }
    elseif ($e.num) { $c.Value2 = $e.val }
    else { $c.NumberFormat = '@'; $c.Value2 = [string]$e.val }
    Write-Output ("{0,-30} {1,-10} => {2}" -f $e.tab, $now, $e.val)
  }
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
