"""Read-only resource measurements for the local WSL/Docker benchmark."""
import base64
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess

GIB = 1024 ** 3
WINDOWS = Path("/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe")
WIN_PROBE = r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$root = Join-Path $env:LOCALAPPDATA 'Docker\wsl'
foreach ($name in @('settings-store.json', 'settings.json')) {
  $file = Join-Path $env:APPDATA "Docker\$name"
  if (Test-Path $file) {
    $configured = (Get-Content -Raw $file | ConvertFrom-Json).diskImageLocation
    if ($configured) { $root = $configured; break }
  }
}
$vhd = Get-ChildItem -LiteralPath $root -Recurse -Filter '*data*.vhdx' | Select-Object -First 1
if (!$vhd) { throw "Docker data VHD was not found under $root" }
$drive = [System.IO.DriveInfo]::new($vhd.PSDrive.Root)
$os = Get-CimInstance Win32_OperatingSystem
$page = Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory -ErrorAction SilentlyContinue
[pscustomobject]@{
  available = [long]$os.FreePhysicalMemory * 1024
  disk_free = $drive.AvailableFreeSpace
  backing_drive = $vhd.PSDrive.Root
  pages_input_per_second = $page.PagesInputPersec
} | ConvertTo-Json -Compress
"""


def windows():
    if not WINDOWS.exists():
        raise RuntimeError("This resource plan requires WSL and Windows host measurements")
    encoded = base64.b64encode(WIN_PROBE.encode("utf-16-le")).decode()
    result = subprocess.run([str(WINDOWS), "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                            capture_output=True, text=True, errors="replace", timeout=9)
    if result.returncode:
        raise OSError(f"Windows resource probe failed: {result.stdout} {result.stderr}")
    return json.loads(result.stdout)


def vm(root):
    memory = {line.split(":")[0]: int(line.split()[1]) * 1024 for line in
              Path("/proc/meminfo").read_text().splitlines() if line.split(":")[0] in
              {"MemTotal", "MemAvailable", "SwapTotal", "SwapFree"}}
    cpu = Path("/proc/stat").read_text().splitlines()[0].split()
    swap_out = next(int(line.split()[1]) for line in Path("/proc/vmstat").read_text().splitlines()
                    if line.startswith("pswpout "))
    self = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    peak_rss = next(int(line.split()[1]) for line in Path("/proc/self/status").read_text().splitlines()
                    if line.startswith("VmHWM:"))
    return dict(memory=memory, cpu_ticks=list(map(int, cpu[1:])), swap_out_pages=swap_out,
                disk_free=shutil.disk_usage(root).free, affinity=sorted(os.sched_getaffinity(0)),
                collector=dict(cpu_seconds=self.ru_utime + self.ru_stime + children.ru_utime + children.ru_stime,
                               max_rss_kib=peak_rss, child_max_rss_kib=children.ru_maxrss))


def cgroup(pairs):
    return {name: content for name, content in
            (line.split("=", 1) for line in pairs.splitlines())}


CGROUP = """
for metric in cpu.max cpu.stat memory.current memory.max memory.events cpuset.cpus.effective; do
  printf '%s=' "$metric"
  tr '\n' ';' < "/sys/fs/cgroup/$metric"
  printf '\n'
done
date +wall_ms=%s%3N
df -Pk / | awk 'END{print "disk_kib_free=" $4}'
if [ -d /var/lib/kafka/data ]; then
  du -sk /var/lib/kafka/data | awk '{print "kafka_disk_kib=" $1}'
fi
"""


def fields(value):
    return {key: int(number) for key, number in
            (item.split() for item in value.split(";") if item)}
