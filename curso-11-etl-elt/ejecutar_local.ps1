<#
Curso 11 · HidroDatos · corrida completa en Windows PowerShell, sin Colab.

Hace lo mismo que el DAG y los tres laboratorios con los datos del curso:
  1. Crea la base hidrodatos con los scripts 01 y 02 del curso (61 918 órdenes) y el script 05 del equipo.
  2. Levanta la API simulada de lecturas del curso (api_lecturas_mock.py) en sus distintos modos.
  3. Corre pruebas/corrida_completa.py: perfilado, corridas, idempotencia, Actividad 2.1, calidad,
     siete fallas simuladas, registro de ejecuciones y linaje. Deja resultados.json y reportes/.

Uso (desde esta carpeta):
  .\ejecutar_local.ps1 -Recursos 'C:\ruta\Recursos-Cuaderno de trabajo'

Requisitos: PostgreSQL 14+ con PostGIS, Python 3.10+ con requirements.txt instalado.
La base no guarda datos reales: use un usuario local; la contraseña va en la variable PGPASSWORD si hace falta.
#>
param(
    [Parameter(Mandatory = $true)][string]$Recursos,          # carpeta «Recursos-Cuaderno de trabajo» del SharePoint del curso
    [string]$Psql = 'psql',
    [string]$Python = 'python',
    [int]$Puerto = 5432,
    [string]$Usuario = 'postgres'
)
$env:PGCLIENTENCODING = 'UTF8'
$env:PGOPTIONS = '-c client_min_messages=warning'
$aqui = $PSScriptRoot
$sqlCurso = Join-Path $Recursos '02 Base de datos'

& $Psql -p $Puerto -U $Usuario -q -c 'DROP DATABASE IF EXISTS hidrodatos'
& $Psql -p $Puerto -U $Usuario -q -c 'CREATE DATABASE hidrodatos'
Push-Location $sqlCurso
& $Psql -p $Puerto -U $Usuario -d hidrodatos -q -v ON_ERROR_STOP=1 -f 01_crear_base_hidrodatos.sql | Out-Null
& $Psql -p $Puerto -U $Usuario -d hidrodatos -q -v ON_ERROR_STOP=1 -f 02_cargar_ordenes_trabajo.sql
Pop-Location
& $Psql -p $Puerto -U $Usuario -d hidrodatos -q -v ON_ERROR_STOP=1 -f (Join-Path $aqui 'sql\05_complementos_equipo.sql') | Out-Null

$env:CURSO_DIR = $Recursos
$env:PSQL = $Psql
$env:PG_URL = "postgresql+psycopg2://${Usuario}@localhost:${Puerto}/hidrodatos"
Set-Location $aqui
& $Python pruebas\corrida_completa.py
