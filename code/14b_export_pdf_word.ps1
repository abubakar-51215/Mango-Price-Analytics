param([string]$Docx, [string]$Pdf)
$word = New-Object -ComObject Word.Application
$word.Visible = $false
try {
    $doc = $word.Documents.Open($Docx)
    $pages = $doc.ComputeStatistics(2)
    $words = $doc.ComputeStatistics(0)
    $doc.SaveAs([ref]$Pdf, [ref]17)
    $doc.Close([ref]0)
    Write-Output "PAGES=$pages WORDS=$words"
} finally {
    $word.Quit()
}
