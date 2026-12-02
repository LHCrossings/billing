$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - WL TEST.xlsm'
$plan = Get-Content 'C:\Work Temp\Billing\wl_comments_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'book is open elsewhere (read-only)' }
  foreach ($p in $plan) {
    $ws = $wb.Worksheets.Item($p.tab); $r = [int]$p.row
    if ($ws.Range("B$($r-1)").Value2 -ne 'COMMENTS') { throw "$($p.tab): COMMENTS label not at row $($r-1)" }
    $old = $ws.Range("B$r").Value2
    $ws.Range("B$r").Value2 = [string]$p.text
    Write-Output "$($p.tab): [$old] => [$($p.text)]"
  }
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
