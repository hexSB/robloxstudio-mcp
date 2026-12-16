# The detached Windows worker runs the bridge on port 58743, but the built plugin
# connects to 58741. Install a copy that targets 58743 and keeps its remembered
# server URL under port-specific setting keys.
param(
  [Parameter(Mandatory)] [string] $Source,   # node_modules\@chrrxs\robloxstudio-mcp\studio-plugin\MCPPlugin.rbxmx
  [string] $Destination = "$env:LOCALAPPDATA\Roblox\Plugins\MCPPlugin.rbxmx",
  [int] $Port = 58743
)
$ErrorActionPreference = 'Stop'
$t = [IO.File]::ReadAllText($Source)
$n = ([regex]::Matches($t, '58741')).Count
if ($n -ne 2) { throw "expected 2 port references, found $n; the plugin changed, review before patching" }
$t = $t.Replace('58741', "$Port")
$t = $t.Replace('"MCP_LAST_SUCCESSFUL_SERVER_URL_"', "`"MCP_LAST_SUCCESSFUL_SERVER_URL_PORT_${Port}_`"")
$t = $t.Replace('"MCP_LAST_SUCCESSFUL_SERVER_URL_GLOBAL_V1"', "`"MCP_LAST_SUCCESSFUL_SERVER_URL_GLOBAL_V1_PORT_$Port`"")
[IO.File]::WriteAllText($Destination, $t, (New-Object Text.UTF8Encoding $false))
Select-String -Path $Destination -Pattern '5874\d' | % { $_.Line.Trim() }
