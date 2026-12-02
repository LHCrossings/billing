$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$m = Get-Content 'C:\Work Temp\Billing\cm_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'BOOK IS OPEN IN EXCEL - close it first' }
  $k = 0
  foreach ($ws in $wb.Worksheets) {
    if (-not $ws.Name.StartsWith('Admerasia')) { continue }
    $c = [string]$ws.Range('L10').Value2; $lines = $m.$c
    if (-not $lines) { throw "$($ws.Name): no note for $c" }
    $cm = $ws.Range('B13:B2000').Find('COMMENTS', [Type]::Missing, -4163, 1)
    if ($null -eq $cm) { throw "$($ws.Name): no COMMENTS label" }
    $cell = $ws.Cells($cm.Row + 1, 2)
    $cell.Value2 = (@($lines) -join "`n"); $cell.WrapText = $true; $k++
    Write-Output ("{0,-31} {1}: {2}" -f $ws.Name, $c, (@($lines) -join ' | '))
  }
  $wb.Save(); $wb.Close($false); Write-Output "SAVED ($k tabs)"
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
