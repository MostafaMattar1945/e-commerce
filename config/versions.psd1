# Single source of truth for portable tool versions and download URLs.
# Used by scripts/setup.ps1 and scripts/env.ps1.
@{
    UvVersion          = "latest"
    UvUrl              = "https://github.com/astral-sh/uv/releases/latest/download/uv-x86_64-pc-windows-msvc.zip"

    JavaMajor          = "21"
    JavaUrl            = "https://api.adoptium.net/v3/binary/latest/21/ga/windows/x64/jdk/hotspot/normal/eclipse"

    KafkaVersion       = "4.3.2"
    KafkaScalaVersion  = "2.13"
    KafkaUrl           = "https://archive.apache.org/dist/kafka/4.3.2/kafka_2.13-4.3.2.tgz"

    NiFiVersion        = "2.12.0"
    NiFiUrl            = "https://archive.apache.org/dist/nifi/2.12.0/nifi-2.12.0-bin.zip"

    MySqlVersion       = "8.4.0"
    MySqlUrl           = "https://cdn.mysql.com/Downloads/MySQL-8.4/mysql-8.4.0-winx64.zip"

    PythonVersion      = "3.11"
    PySparkVersion     = "4.2.1"
    KafkaPythonVersion = "2.2.15"
}
