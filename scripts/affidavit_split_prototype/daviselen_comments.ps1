# Daviselen tabs: comments box = Etere contract note, one piece per line (split at semicolons and line breaks).
# cm_tmp.json maps tab name -> list of lines (made in Python from CONTRATTITESTATA.NOTE).
$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$m = Get-Content 'C:\Work Temp\Billing\cm_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $k = 0
  foreach ($p in $m.PSObject.Properties) {
    $ws = $wb.Worksheets.Item($p.Name)
    $cm = $ws.Range('B13:B2000').Find('COMMENTS', [Type]::Missing, -4163, 1)
    if ($null -eq $cm) { throw "$($ws.Name): no COMMENTS label" }
    $cell = $ws.Cells($cm.Row + 1, 2)
    $old = ([string]$cell.Value2) -replace "`n", ' | '
    $cell.Value2 = (@($p.Value) -join "`n"); $cell.WrapText = $true; $k++
    Write-Output ("{0}`n  old: {1}`n  new: {2}" -f $ws.Name, $old, (@($p.Value) -join ' | '))
  }
  $wb.Save(); $wb.Close($false); Write-Output "SAVED ($k tabs)"
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
