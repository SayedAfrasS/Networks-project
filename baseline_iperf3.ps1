param(
    [string]$ServerIP = "127.0.0.1",
    [int]$Duration = 10
)

Write-Host "Checking if iperf3 is installed..."
$iperf = Get-Command iperf3 -ErrorAction SilentlyContinue

if (-not $iperf) {
    Write-Host "iperf3 is not installed or not in PATH."
    Write-Host "Please install iperf3 (e.g., via Chocolatey: choco install iperf3)"
    Write-Host "Or download it from https://iperf.fr/iperf-download.php"
    exit 1
}

Write-Host "Running TCP baseline test to $ServerIP ..."
iperf3 -c $ServerIP -t $Duration -i 1 | Tee-Object -FilePath "baseline_tcp.txt"

Write-Host "Running UDP baseline test to $ServerIP (10 Mbps)..."
iperf3 -c $ServerIP -t $Duration -i 1 -u -b 10M | Tee-Object -FilePath "baseline_udp.txt"

Write-Host "Baseline tests complete. Check baseline_tcp.txt and baseline_udp.txt"