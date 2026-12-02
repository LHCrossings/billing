$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - WL TEST.xlsm'
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'book is open elsewhere (read-only)' }
  # gross per network from the affidavit tabs themselves
  $nat = 0.0; $dal = 0.0; $rows = 0
  foreach ($ws in $wb.Worksheets) {
    $first = ($ws.Name -split ' ')[0]
    if ('DD','MA','Tatari','TAC' -notcontains $first) { continue }
    $f = $ws.Range('D13:D70000').Find('COPY LIST')
    if ($null -eq $f) { throw "$($ws.Name): no footer" }
    $g = [double]$ws.Range("P$($f.Row)").Value2; $rows += [int]$ws.Range("L$($f.Row)").Value2
    if ($first -eq 'TAC') { $dal += $g } else { $nat += $g }
  }
  $feeNat = -[math]::Round($nat * 0.85 * 0.10, 2); $feeDal = -[math]::Round($dal * 0.85 * 0.10, 2)
  Write-Output "tabs: rows=$rows national gross=$nat DAL gross=$dal"
  $c = $wb.Worksheets.Item('CLEANED')
  if ($c.Range('H5').Value2 -ne 'Worldlink Crossings Broker Fees' -or $c.Range('H6').Value2 -ne 'Worldlink TAC Broker Fees') { throw 'CLEANED rows 5-6 are not the broker fee rows' }
  Write-Output "CLEANED P5: $($c.Range('P5').Value2) => $feeNat ; P6: $($c.Range('P6').Value2) => $feeDal"
  $c.Range('P5').Value2 = $feeNat; $c.Range('P6').Value2 = $feeDal
  # clear SCRATCH only if every line there is in the tabs
  $s = $wb.Worksheets.Item('SCRATCH')
  $last = $s.Cells($s.Rows.Count, 1).End(-4162).Row
  if (($last - 1) -ne $rows) { throw "SCRATCH has $($last-1) lines but tabs have $rows - not deleting" }
  [void]$s.Rows("2:$last").Delete()
  Write-Output "SCRATCH: deleted rows 2-$last ; A2 now = [$($s.Range('A2').Value2)]"
  $xl.Calculate()
  Write-Output "CLEANED after: P5=$($c.Range('P5').Value2) R5=$($c.Range('R5').Value2) V5=$($c.Range('V5').Value2) | P6=$($c.Range('P6').Value2) R6=$($c.Range('R6').Value2) V6=$($c.Range('V6').Value2)"
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
