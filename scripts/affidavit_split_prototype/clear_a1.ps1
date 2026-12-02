# Clear cell A1 on every affidavit tab (a tab with 'Affidavit' in B1). A1 is hidden and must be empty.
$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611.xlsm'
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $act = $wb.ActiveSheet.Name
  $k = 0; $seen = 0; $c = @{}
  foreach ($ws in $wb.Worksheets) {
    if ($ws.Name -in 'SCRATCH','MASTER','CLEANED','FORD TALLY') { continue }
    if ([string]$ws.Range('B1').Value2 -ne 'Affidavit') { continue }
    $seen++
    $v = [string]$ws.Range('A1').Value2
    if ($v -ne '') {
      [void]$ws.Range('A1').MergeArea.ClearContents(); $k++
      if (-not $c.ContainsKey($v)) { $c[$v] = @() }; $c[$v] += $ws.Name
    }
  }
  foreach ($e in $c.GetEnumerator()) { Write-Output ("{0} tabs had '{1}': {2}" -f $e.Value.Count, $e.Key, ($e.Value -join ', ')) }
  $left = 0; foreach ($ws in $wb.Worksheets) { if ([string]$ws.Range('B1').Value2 -eq 'Affidavit' -and [string]$ws.Range('A1').Value2 -ne '') { $left++ } }
  Write-Output "affidavit tabs: $seen | cleared: $k | A1 still filled: $left | active sheet: $act"
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
