$ErrorActionPreference = 'Stop'
$book = 'C:\Work Temp\Billing\Master Billing Sheet 2611 - REG TEST.xlsm'
$d = Get-Content 'C:\Work Temp\Billing\reg_plan_tmp.json' -Raw | ConvertFrom-Json
$plan = @($d.plan); $N = [int]$d.N; $total = [int]$d.total
$M = [Type]::Missing
$xl = New-Object -ComObject Excel.Application
$xl.Visible = $false; $xl.DisplayAlerts = $false; $xl.AutomationSecurity = 3; $xl.EnableEvents = $false
function Blue($rng) { $rng.Interior.Pattern = 1; $rng.Interior.ThemeColor = 3; $rng.Interior.TintAndShade = 0.799981688894314 }
function HdrRow($ws, $lbl, $text) { for ($r = 1; $r -lt $lbl; $r++) { if ([string]$ws.Cells($r, 9).Value2 -eq $text) { return $r } }; return 0 }
try {
  $wb = $xl.Workbooks.Open($book, 0, $false)
  if ($wb.ReadOnly) { throw 'book is open elsewhere' }
  $xl.Calculation = -4135; $xl.ScreenUpdating = $false
  $mst = $wb.Worksheets.Item('MASTER'); $s = $wb.Worksheets.Item('SCRATCH')
  if ([string]$s.Range('A2').Value2 -ne '') { throw 'SCRATCH is not empty' }
  if ([string]$mst.Range("A$N").Value2 -eq '' -or [string]$mst.Range("A$($N+1)").Value2 -ne '') { throw "MASTER last row is not $N" }
  # ---- stage eligible lines in SCRATCH, sorted
  [void]$mst.Range("A2:AC$N").Copy($s.Range('A2'))
  $r = $s.Range("A2:AC$N"); [void]$r.Copy(); [void]$r.PasteSpecial(-4163);
  $arr = New-Object 'object[,]' ($N - 1), 1
  for ($i = 0; $i -lt ($N - 1); $i++) { $arr[$i, 0] = [double]$d.ranks[$i] }
  $s.Range("AE2:AE$N").Value2 = $arr
  $s.Sort.SortFields.Clear(); [void]$s.Sort.SortFields.Add($s.Range("AE2:AE$N"), 0, 1)
  $s.Sort.SetRange($s.Range("A2:AE$N")); $s.Sort.Header = 2; $s.Sort.Apply(); $s.Sort.SortFields.Clear()
  [void]$s.Rows("$($total+2):$N").Delete(); $s.Range("AE1:AE$($total+1)").ClearContents() | Out-Null
  foreach ($p in $plan) {
    $a1 = ([string]$s.Range("A$($p.first)").Value2).Trim(); $a2 = ([string]$s.Range("A$($p.last)").Value2).Trim()
    if ($a1 -ne $p.A -or $a2 -ne $p.A) { throw "SCRATCH block for $($p.A) is wrong: [$a1] [$a2]" }
    if ($p.contract -and ([string]$s.Range("AB$($p.first)").Value2).Trim() -ne $p.contract) { throw "SCRATCH contract mismatch $($p.contract)" }
  }
  Write-Output "SCRATCH staged: $total lines"
  # ---- pass 1: sheets
  $sheets = @{}
  for ($i = 0; $i -lt $plan.Count; $i++) { if (-not $plan[$i].new) { $sheets[$i] = $wb.Worksheets.Item($plan[$i].tab) } }
  for ($i = 0; $i -lt $plan.Count; $i++) {
    $p = $plan[$i]; if (-not $p.new) { continue }
    $src = $wb.Worksheets.Item($p.copy_from)
    $after = $null; for ($j = $i - 1; $j -ge 0; $j--) { if ($sheets.ContainsKey($j)) { $after = $sheets[$j]; break } }
    if ($null -eq $after) { $after = $src }
    $src.Copy($M, $after); $new = $wb.Worksheets.Item($after.Index + 1); $new.Name = "zznew$i"; $new.Tab.ColorIndex = -4142
    $sheets[$i] = $new
  }
  # ---- pass 2: fill
  for ($i = 0; $i -lt $plan.Count; $i++) {
    $p = $plan[$i]; $ws = $sheets[$i]; $n = [int]$p.n
    $lbl = 0; for ($r = 1; $r -le 40; $r++) { if ([string]$ws.Cells($r, 1).Value2 -eq 'Bill Code') { $lbl = $r; break } }
    if ($lbl -eq 0) { throw "$($ws.Name): no label row" }
    $f = $ws.Range("I$($lbl+1):I9000").Find('Subtotals', $M, -4163, 1)
    if ($null -eq $f) { throw "$($ws.Name): no footer" }
    $rc = HdrRow $ws $lbl 'Contract Number'; $re = HdrRow $ws $lbl 'Estimate'; $rm = HdrRow $ws $lbl 'Market'; $rb = HdrRow $ws $lbl 'Billing Type'; $ra = HdrRow $ws $lbl 'Advertiser'
    $fc = ($rc -gt 0) -and $ws.Cells($rc, 12).HasFormula; $fe = ($re -gt 0) -and $ws.Cells($re, 12).HasFormula
    # Insert the new rows FIRST, then delete last month's rows. A range that points at the lines
    # (the FORD TALLY pivot source, a filter range) then grows and shrinks with them. Delete-first
    # collapses such a range to the label row and the pivot breaks.
    $a = $lbl + 1; $b = $lbl + $n; $ft = $b + 1; $oldn = $f.Row - 1 - $lbl
    [void]$ws.Rows("${a}:$b").Insert(-4121)
    [void]$s.Range("A$($p.first):AC$($p.last)").Copy($ws.Range("A$a"))
    if ($oldn -gt 0) { [void]$ws.Rows("$($b+1):$($b+$oldn)").Delete() }
    if ([string]$ws.Range("I$ft").Value2 -ne 'Subtotals') { throw "$($ws.Name): footer not at row $ft" }
    $ws.Range("A${a}:AC$b").Interior.Pattern = -4142
    if ($p.markets.Count -gt 1) {
      $r0 = $a; for ($k = 0; $k -lt $p.mkrun.Count; $k++) { $r1 = $r0 + [int]$p.mkrun[$k] - 1; if ($k % 2 -eq 1) { Blue $ws.Range("A${r0}:AC$r1") }; $r0 = $r1 + 1 }
    } elseif ($p.pkg_first) { Blue $ws.Range("A${a}:AC$a") }
    $ws.Range("L$ft").Formula = "=SUM(L${a}:L$b)"; $ws.Range("P$ft").Formula = "=SUM(P${a}:P$b)"
    if ($rc -gt 0 -and ($p.contract -or $fc)) { $ws.Cells($rc, 12).Formula = "=AB$a" }
    if ($re -gt 0) { if ($p.est -or $fe) { $ws.Cells($re, 12).Formula = "=O$a" } elseif ($p.new) { $ws.Cells($re, 12).Value2 = '' } }
    if ($p.new -or $p.how -ne 'same contract') {
      if ($rm -gt 0) { $ws.Cells($rm, 12).Value2 = ($p.markets -join ', ') }
      if ($rb -gt 0 -and $p.billtype) { $ws.Cells($rb, 12).Value2 = [string]$p.billtype }
    }
    if ($p.hdr -eq 'advertiser' -or $p.hdr -eq 'blank') { if ($ra -gt 0) { $ws.Cells($ra, 12).Value2 = [string]$p.advertiser } }
    if ($p.hdr -eq 'blank') {
      $ws.Range('A1').Value2 = ''
      for ($r = 3; $r -le $lbl - 2; $r++) { for ($c = 4; $c -le 7; $c++) { $cell = $ws.Cells($r, $c); if ([string]$cell.Formula -ne '') { try { $cell.MergeArea.ClearContents() | Out-Null } catch {} } } }
      $ws.Range('D3').Value2 = [string]$p.client
      $cm = $ws.Range("B${ft}:B$($ft+40)").Find('COMMENTS', $M, -4163, 1)
      if ($null -ne $cm) { $ws.Cells($cm.Row + 1, 2).Value2 = '' }
    }
    if ($p.dal) { $ws.Range('F1').Value2 = 'AFFIDAVIT OF PERFORMANCE - THE ASIAN CHANNEL' }
  }
  Write-Output "filled $($plan.Count) tabs"
  # ---- stale tabs, names, SCRATCH
  foreach ($t in $d.delete) { $wb.Worksheets.Item($t).Delete() }
  Write-Output "deleted $(@($d.delete).Count) stale tabs"
  for ($i = 0; $i -lt $plan.Count; $i++) { if ($plan[$i].final -and -not $plan[$i].new) { $sheets[$i].Name = "zzren$i" } }
  for ($i = 0; $i -lt $plan.Count; $i++) { if ($plan[$i].final) { $sheets[$i].Name = [string]$plan[$i].final } }
  [void]$s.Rows("2:$($total+1)").Delete()
  $xl.Calculation = -4105; $xl.Calculate()
  $wb.Save(); $wb.Close($false); Write-Output 'SAVED'
} finally { $xl.Quit(); [void][Runtime.InteropServices.Marshal]::ReleaseComObject($xl) }
