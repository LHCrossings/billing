$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - WL TEST.xlsm'
$plan = Get-Content 'C:\Work Temp\Billing\wl_plan_tmp.json' -Raw | ConvertFrom-Json
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  $xl.Calculation = -4135; $xl.ScreenUpdating = $false
  $scr = $wb.Worksheets.Item('SCRATCH')
  $names = @($wb.Worksheets | ForEach-Object { $_.Name })
  foreach ($p in $plan) {
    if ($names -notcontains $p.tab) {
      if ($p.tab -ne 'Tatari Lectric 60') { throw "missing tab $($p.tab)" }
      $src = $wb.Worksheets.Item('Tatari Lectric 30')
      $src.Copy([Type]::Missing, $src)
      $wb.Worksheets.Item($src.Index + 1).Name = $p.tab
      Write-Output "created tab $($p.tab)"
    }
  }
  foreach ($p in $plan) {
    $ws = $wb.Worksheets.Item($p.tab)
    if ($ws.Range('D13').Value2 -ne 'COPY LIST') { throw "$($p.tab): row 13 is not the empty footer" }
    $n = [int]$p.n; $last = 12 + $n
    [void]$ws.Rows("13:$last").Insert(-4121)
    [void]$scr.Range("A$($p.first):AC$($p.last)").Copy($ws.Range('A13'))
    $f = $last + 1
    if ($ws.Range("D$f").Value2 -ne 'COPY LIST') { throw "$($p.tab): footer not at row $f" }
    $ws.Range("L$f").Formula = "=SUM(L13:L$last)"
    $ws.Range("P$f").Formula = "=SUM(P13:P$last)"
    $ws.Range('L5').Formula = '=O13'
    $ws.Range('L10').Formula = '=AB13'
    Write-Output "$($p.contract) -> $($p.tab): $n rows"
  }
  foreach ($t in 'MA Affordable 15','MA Affordable 30') { $wb.Worksheets.Item($t).Delete(); Write-Output "deleted tab $t" }
  $xl.Calculation = -4105; $xl.Calculate()
  $wb.Save(); $wb.Close($false)
  Write-Output 'SAVED'
} finally {
  $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl)
}
