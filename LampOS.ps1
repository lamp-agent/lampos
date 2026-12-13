# LampOS Personal. PowerShell 5.1 on Windows or PowerShell 7 on other platforms.
[CmdletBinding()]
param(
    [Parameter(Position=0)]
    [ValidateSet('start','status','stop','login')]
    [string]$Action = 'start',
    [ValidatePattern('^[a-z0-9][a-z0-9-]{0,23}$')]
    [string]$ProfileName = 'default',
    [ValidateSet('demo','ollama','openai')]
    [string]$Provider,
    [switch]$Checkout,
    [switch]$CopyTicket,
    [switch]$NoBrowser,
    [switch]$Rebuild,
    [switch]$Interactive
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$ProfileName = $ProfileName.ToLowerInvariant()
$project = "lampos-personal-$ProfileName"
$state = Join-Path $PSScriptRoot "var/personal/$ProfileName"
$envFile = Join-Path $state '.env'
$starting = $Action -in 'start','login'
$windowsHost = $env:OS -eq 'Windows_NT'
$saved = @{}
$lock = $null
$readyToInspect = $false

function New-PersonalSecret {
    $bytes = [byte[]]::new(32)
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    return [BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant()
}

function Initialize-PrivateFolder {
    foreach ($relative in 'var','var/personal',"var/personal/$ProfileName") {
        $dir = [IO.Directory]::CreateDirectory((Join-Path $PSScriptRoot $relative))
        if ($dir.Attributes -band [IO.FileAttributes]::ReparsePoint) {
            throw 'The personal state path must be a local directory without links.'
        }
    }
    if ($windowsHost) {
        if (Test-Path -LiteralPath $envFile) { return }
        $access = [Security.AccessControl.DirectorySecurity]::new()
        $access.SetAccessRuleProtection($true,$false)
        $owner = [Security.Principal.WindowsIdentity]::GetCurrent().User
        $access.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
            $owner,'FullControl','ContainerInherit,ObjectInherit','None','Allow'))
        if ($PSVersionTable.PSVersion.Major -le 5) {
            $dir.SetAccessControl($access)
        } else {
            [IO.FileSystemAclExtensions]::SetAccessControl($dir,$access)
        }
    } else {
        & chmod 700 $state
        if ($LASTEXITCODE) { throw 'Could not protect the private state directory.' }
    }
}

function Invoke-LampCompose([string[]]$Command) {
    & docker @compose @Command
    if ($LASTEXITCODE) { throw "Compose failed during $($Command[0]) for $project." }
}

function Write-PersonalConfig([string[]]$Lines) {
    # A power interruption during ticket rotation must not truncate the
    # passwords required to reopen the PostgreSQL and object store volumes.
    $staged = Join-Path $state ([IO.Path]::GetRandomFileName())
    try {
        [IO.File]::WriteAllLines($staged, $Lines, [Text.Encoding]::ASCII)
        if ([IO.File]::Exists($envFile)) {
            [IO.File]::Replace($staged, $envFile, [NullString]::Value)
        } else {
            [IO.File]::Move($staged, $envFile)
        }
    } finally {
        if (Test-Path -LiteralPath $staged) { Remove-Item -LiteralPath $staged }
    }
}

function New-PersonalConfig {
    # All profiles have their own volume set. Never reset storage passwords
    # behind an existing stack, including a stack from another checkout.
    $volumes = & docker volume ls --quiet --filter "label=com.docker.compose.project=$project"
    if ($LASTEXITCODE) { throw 'Unable to check existing project volumes.' }
    if ($volumes) { throw "Found existing $project volumes. Restore $envFile or use a different -ProfileName." }
    $mode = if ($Provider) { $Provider.ToLowerInvariant() } else { 'demo' }
    $config = if ($mode -eq 'ollama') { 'ollama' } else { 'quickstart' }
    # Allocate first-start ports using the same transition as an unbound
    # legacy profile. Only the completed v2 profile is ever written.
    return @(
        "# LampOS Personal v1 $mode"
        "LAMP_CONFIG_FILE=./deploy/configs/lamp.$config.yaml"
        "LAMP_DEMO_MODE=$([int]($mode -eq 'demo'))"
        'LAMP_API_PORT=0'
        'LAMP_WEB_PORT=0'
        "LAMP_POSTGRES_PASSWORD=$(New-PersonalSecret)"
        "LAMP_MINIO_PASSWORD=$(New-PersonalSecret)"
        "LAMP_USER_TOKEN=$(New-PersonalSecret)"
        "LAMP_PERSONAL_BOOTSTRAP_TOKEN=$(New-PersonalSecret)"
    )
}

function Get-LoopbackOrigin([string]$Service,[string]$Port) {
    $address = Invoke-LampCompose @('port',$Service,$Port)
    if ("$address" -notmatch '^127\.0\.0\.1:[1-9][0-9]{0,4}$') {
        throw "Expected $Service on IPv4 loopback. Run start and check status."
    }
    return "http://$address"
}

function Get-PersonalPorts([bool]$ExistingProfile) {
    # During a v1 upgrade retain active browser and API origins. A stopped
    # v1 stack has no published ports, so allocate once as on first start.
    $running = @()
    if ($ExistingProfile) {
        $running = @(Invoke-LampCompose @('ps','--services','--status','running'))
    }
    $ports = @{}
    $held = @()
    try {
        foreach ($service in 'lampd','web') {
            if ($service -in $running) {
                $internal = if ($service -eq 'lampd') { '8080' } else { '3000' }
                $ports[$service] = ([Uri](Get-LoopbackOrigin $service $internal)).Port
            } else {
                # Hold both sockets until selection finishes. Compose makes
                # the final bind and fails if another process won the race.
                $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,0)
                $held += $listener
                $listener.ExclusiveAddressUse = $true
                $listener.Start()
                $ports[$service] = $listener.LocalEndpoint.Port
            }
        }
        return $ports
    } finally {
        foreach ($listener in $held) { $listener.Stop() }
    }
}

function Test-PersonalPorts([string[]]$Lines,[bool]$Legacy) {
    if ($Legacy) {
        return $Lines.Length -eq 9 -and $Lines[3] -ceq 'LAMP_API_PORT=0' -and $Lines[4] -ceq 'LAMP_WEB_PORT=0'
    }
    if ($Lines.Length -ne 10 -or $Lines[3] -cnotmatch '^LAMP_API_PORT=([1-9][0-9]{0,4})$') { return $false }
    $apiPort = [int]$Matches[1]
    if ($Lines[4] -cnotmatch '^LAMP_WEB_PORT=([1-9][0-9]{0,4})$') { return $false }
    $webPort = [int]$Matches[1]
    return $apiPort -le 65535 -and $webPort -le 65535 -and $apiPort -ne $webPort -and
        $Lines[9] -ceq "LAMP_INTEROP_PUBLIC_ORIGIN=http://127.0.0.1:$apiPort"
}

function Test-PersonalReady([string]$Api,[string]$Web) {
    Add-Type -AssemblyName System.Net.Http
    $handler = [Net.Http.HttpClientHandler]::new()
    $handler.UseProxy = $false
    $handler.AllowAutoRedirect = $false
    $client = [Net.Http.HttpClient]::new($handler)
    $client.Timeout = [TimeSpan]::FromSeconds(4)
    $deadline = [DateTime]::UtcNow.AddSeconds(30)
    try {
        foreach ($url in "$Api/readyz","$Web/","$Web/bff/v1/me") {
            $want = if ($url.EndsWith('/me')) { 401 } else { 200 }
            do {
                $status = 'unreachable'
                try {
                    $reply = $client.GetAsync($url).GetAwaiter().GetResult()
                    $status = [int]$reply.StatusCode
                    $reply.Dispose()
                } catch [Net.Http.HttpRequestException] {} catch [OperationCanceledException] {}
                if ($status -eq $want) { break }
                if ([DateTime]::UtcNow -ge $deadline) {
                    throw "Readiness failed for $url (got $status, expected $want)."
                }
                Start-Sleep -Milliseconds 500
            } while ($true)
        }
    } finally { $client.Dispose() }
}

try {
    if ($Checkout) {
        if ($Provider -or $CopyTicket -or $Action -eq 'login' -or $ProfileName -ne 'default') {
            throw '-Checkout uses the existing lampos project and its own provider and login settings.'
        }
        $project = 'lampos'
        $envFile = Join-Path $PSScriptRoot '.env'
        if (!(Test-Path -LiteralPath $envFile -PathType Leaf)) {
            throw 'No checkout .env found. Omit -Checkout for an isolated Personal profile.'
        }
    }
    if (!(Get-Command docker -CommandType Application -ErrorAction SilentlyContinue)) {
        throw 'Install Docker Desktop or Docker Engine with Compose v2. Personal requires persistent storage.'
    }
    $endpoint = if ($env:DOCKER_HOST -and !$env:DOCKER_CONTEXT) {
        $env:DOCKER_HOST
    } else {
        & docker context inspect --format '{{.Endpoints.docker.Host}}'
    }
    if ("$endpoint" -notmatch '^(npipe:////\./pipe/|unix:///)') {
        throw 'Switch Docker to a local Linux engine first. Remote contexts are unsupported.'
    }
    $engine = & docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -or $engine -ne 'linux') {
        throw 'Start Docker Desktop in Linux containers mode or start a local Linux Docker Engine.'
    }
    $version = & docker compose version --short
    if ($LASTEXITCODE -or "$version" -notmatch '^v?(\d+)\.(\d+)' -or
        ([int]$Matches[1] -lt 2 -or ([int]$Matches[1] -eq 2 -and [int]$Matches[2] -lt 24))) {
        throw 'Install Docker Compose 2.24 or newer.'
    }
    # Compose gives shell variables precedence over --env-file. Keep the
    # caller's other projects, provider keys and optional profiles separate.
    foreach ($name in [Environment]::GetEnvironmentVariables().Keys) {
        if ($name -match '^(COMPOSE_|LAMP_|(OPENAI|GEMINI|ANTHROPIC)_API_KEY$)') {
            $saved[$name] = [Environment]::GetEnvironmentVariable($name)
            # On .NET 9 an empty string still overrides Compose's env file.
            [Environment]::SetEnvironmentVariable($name,[NullString]::Value)
        }
    }
    $compose = @('compose','--project-directory',$PSScriptRoot,'--env-file',$envFile,
                 '-p',$project,'-f',(Join-Path $PSScriptRoot 'docker-compose.yml'))
    if (!$Checkout) {
        if ($Action -ne 'start' -and !(Test-Path -LiteralPath $envFile -PathType Leaf)) {
            throw "No profile $ProfileName found. Run start first."
        }
        Initialize-PrivateFolder
        $lockPath = Join-Path $state 'launcher.lock'
        foreach ($path in $envFile,$lockPath) {
            if ((Test-Path -LiteralPath $path) -and
                ((Get-Item -Force -LiteralPath $path).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                throw 'Personal state files cannot be links.'
            }
        }
        $lock = [IO.File]::Open($lockPath, 'OpenOrCreate','ReadWrite','None')
        $existing = [IO.File]::Exists($envFile)
        if ($existing) {
            $content = [IO.File]::ReadAllLines($envFile)
        } else {
            if ($Action -ne 'start') { throw "No profile $ProfileName found. Run start first." }
            if ($Provider -eq 'openai' -and !$saved['OPENAI_API_KEY']) {
                throw 'Set OPENAI_API_KEY in this shell before creating an OpenAI profile.'
            }
            $content = New-PersonalConfig
        }
        if (!$content -or $content[0] -cnotmatch '^# LampOS Personal v([12]) (demo|ollama|openai)$') {
            throw 'Unknown profile format. Restore the original Personal configuration.'
        }
        $legacy = $Matches[1] -eq '1'
        $mode = $Matches[2]
        if ($Provider -and $mode -ne $Provider) {
            throw "This profile uses $mode. Use a different -ProfileName for $Provider."
        }
        if ($starting -and $mode -eq 'openai') {
            if (!$saved['OPENAI_API_KEY']) { throw 'Set OPENAI_API_KEY in this shell before starting the OpenAI profile.' }
            $env:OPENAI_API_KEY = $saved['OPENAI_API_KEY']
        }
        $config = if ($mode -eq 'ollama') { 'ollama' } else { 'quickstart' }
        if (!(Test-PersonalPorts $content $legacy) -or
            $content[1] -cne "LAMP_CONFIG_FILE=./deploy/configs/lamp.$config.yaml" -or
            $content[2] -cne "LAMP_DEMO_MODE=$([int]($mode -eq 'demo'))" -or
            $content[5] -cnotmatch '^LAMP_POSTGRES_PASSWORD=[0-9a-f]{64}$' -or
            $content[6] -cnotmatch '^LAMP_MINIO_PASSWORD=[0-9a-f]{64}$' -or
            $content[7] -cnotmatch '^LAMP_USER_TOKEN=[0-9a-f]{64}$' -or
            $content[8] -cnotmatch '^LAMP_PERSONAL_BOOTSTRAP_TOKEN=([0-9a-f]{64})$') {
            throw "Incomplete Personal configuration. Restore $envFile before starting."
        }
        $ticket = $Matches[1]
        # The local demo has only deterministic model routes. Enable the
        # creator workspace here without enrolling any Agent in evolution.
        if ($mode -eq 'demo') {
            if (!$saved.ContainsKey('LAMP_EMBED_EVOLUTION')) {
                $saved['LAMP_EMBED_EVOLUTION'] = [NullString]::Value
            }
            $env:LAMP_EMBED_EVOLUTION = '1'
        }
        if ($legacy -and $starting) {
            $ports = Get-PersonalPorts $existing
            $content[0] = "# LampOS Personal v2 $mode"
            $content[3] = "LAMP_API_PORT=$($ports.lampd)"
            $content[4] = "LAMP_WEB_PORT=$($ports.web)"
            $content += "LAMP_INTEROP_PUBLIC_ORIGIN=http://127.0.0.1:$($ports.lampd)"
        }
        if ($existing -and $Action -eq 'start' -and $Interactive -and ![Console]::IsInputRedirected) {
            if ((Read-Host 'Already used the ticket? Type y to issue a new one and restart lampd [y/N]') -eq 'y') {
                $Action = 'login'
            }
        }
        if ($Action -eq 'login') {
            $ticket = New-PersonalSecret
            $content[8] = 'LAMP_PERSONAL_BOOTSTRAP_TOKEN=' + $ticket
        }
        if (($legacy -and $starting) -or $Action -eq 'login') {
            Write-PersonalConfig $content
        }
        Write-Host "LampOS Personal   $ProfileName   $mode"
        if ($mode -eq 'demo') { Write-Host 'Persistent demo with deterministic replies. No model requests.' }
    }
    Invoke-LampCompose @('config','--quiet')
    $readyToInspect = $true
    if ($Action -eq 'stop') {
        Invoke-LampCompose @('stop','web','lampd','minio-init','minio','valkey','postgres')
        Write-Host 'Stopped. Named volumes and local configuration retained.'
        return
    }
    if ($starting) {
        Write-Host 'Starting the local workbench. Initial image builds may take several minutes.'
        $up = @('up','-d','--wait','--wait-timeout','180')
        if ($Rebuild) { $up += '--build' }
        Invoke-LampCompose ($up + 'web')
        [Environment]::SetEnvironmentVariable('OPENAI_API_KEY',[NullString]::Value)
    } else {
        Invoke-LampCompose @('ps','-a')
    }
    $api = Get-LoopbackOrigin lampd 8080
    $web = Get-LoopbackOrigin web 3000
    if (!$Checkout -and $content.Length -eq 10 -and
        ($content[9] -cne "LAMP_INTEROP_PUBLIC_ORIGIN=$api" -or $content[4] -cne "LAMP_WEB_PORT=$(([Uri]$web).Port)")) {
        throw 'Running ports do not match this profile. Run start to apply the saved addresses.'
    }
    Test-PersonalReady $api $web
    Write-Host "Workbench  $web"
    Write-Host "API        $api"
    if (!$starting) { return }
    if ($Checkout) {
        Write-Host 'Use the handle and one-time bootstrap token from your checkout initialization.'
    } else {
        Write-Host "Sign in as personal. Expand 'Add bootstrap token', paste the ticket and choose 'Enter workspace'."
        if ($mode -eq 'demo') {
            Write-Host 'Create an Agent in Agent Hub, then open Quality Studio. This profile uses a local scripted model.'
        }
        Write-Host "If already used, run LampOS.ps1 login -ProfileName $ProfileName for a new ticket."
        if ($Interactive -and !$CopyTicket -and ![Console]::IsInputRedirected) {
            $CopyTicket = (Read-Host 'Copy the one-time ticket to your clipboard? [y/N]') -eq 'y'
        }
        $copied = $false
        if ($CopyTicket -and (Get-Command Set-Clipboard -ErrorAction SilentlyContinue)) {
            try {
                Set-Clipboard -Value $ticket
                $copied = $true
                Write-Host 'Ticket copied. Clear your clipboard and its history after use.'
            } catch { Write-Warning 'Clipboard unavailable.' }
        }
        if (!$copied) {
            Write-Host "Find LAMP_PERSONAL_BOOTSTRAP_TOKEN in $envFile. Keep this file private."
        }
    }
    if (!$NoBrowser) {
        try {
            if ($windowsHost) { Start-Process $web }
            elseif ($IsMacOS) { & open $web }
            else { & xdg-open $web }
        } catch { Write-Warning "Open $web in a browser." }
    }
} catch {
    Write-Host "LampOS Personal could not complete $Action. $($_.Exception.Message)" -ForegroundColor Red
    if ($readyToInspect) {
        & docker @compose ps -a
        Write-Host "Check the failed service in Docker Desktop under $project. See docs/PERSONAL.md."
    }
    exit 1
} finally {
    if ($lock) { $lock.Dispose() }
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name]) }
}
