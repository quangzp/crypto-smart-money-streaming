$ErrorActionPreference = "Continue"
$cs = Get-CimInstance Win32_ComputerSystem
$os = Get-CimInstance Win32_OperatingSystem
"## Host RAM"
("- Total: {0:N1} GB" -f ($cs.TotalPhysicalMemory / 1GB))
("- Free:  {0:N1} GB" -f ($os.FreePhysicalMemory * 1KB / 1GB))
"- Logical CPUs: $($cs.NumberOfLogicalProcessors)"
"## Docker VM"
docker info --format "- VM Total Memory: {{.MemTotal}}"
"- Containers (docker stats --no-stream):"
docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}"
"## kubectl top"
kubectl top node
kubectl top pods -A --sort-by=memory
