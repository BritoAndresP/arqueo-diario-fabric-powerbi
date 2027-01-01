# Pipeline ETL y Tablero de Control — Arqueo Diario de Producción

Solución **End-to-End** de Ingeniería de Datos y Business Intelligence diseñada para monitorear la carga operativa, el avance diario y los tiempos de firma en múltiples cortes de jornada (`C1`, `C2`, `C3`).

> **Nota de privacidad:** Todos los nombres, siglas, números de trámite y archivos de muestra incluidos en este repositorio han sido **anonimizados** para proteger la confidencialidad institucional.

---

## Arquitectura y Stack Tecnológico

* **Ingesta y Almacenamiento:** Microsoft Fabric (OneLake + Delta Lake)
* **Procesamiento ETL:** PySpark & Pandas (`NB_Arqueo_Diario.py`)
* **Modelado de Datos:** Esquema en Estrella (`fact_arqueo_actas`, `fact_arqueo_tramites`, `fact_productividad_grupos`, `dim_asesor`, `dim_calendario`, `dim_corte`, `dim_estado`)
* **Visualización y Métricas:** Power BI (DAX)

    Excel de Cortes (C1/C2/C3) ──► OneLake (entrada) ──► Notebook PySpark (ETL) ──► Tablas Delta ──► Modelo Semántico & Power BI

### Modelo de Datos (Esquema en Estrella)
Relaciones de uno a muchos (`1:*`) entre las tablas de hechos (`fact_arqueo_actas`, `fact_arqueo_tramites`, `fact_productividad_grupos`) y las dimensiones (`dim_calendario`, `dim_asesor`, `dim_corte`, `dim_estado`), incluyendo relaciones activas e inactivas de fecha para el cálculo de métricas por corte e ingreso.

![Modelo en Estrella](images/modelo_estrella.png)

---

## Retos Técnicos Resueltos

1. **Cargas idempotentes en Delta Lake:** Implementación de borrado y recarga controlada por partición `(FechaCorte, CorteID)`, permitiendo reprocesar cualquier corte histórico sin duplicar registros.
2. **Calidad de datos y deduplicación:** Normalización de texto (eliminación de tildes y espacios múltiples) y limpieza de registros duplicados en trámites firmados, priorizando automáticamente las filas con resultado válido.
3. **Reglas de negocio en el ETL:** Reasignación automática de trámites en etapa de revisión (analista junior vs. revisor senior) antes del cruce con `dim_asesor`, reflejando la productividad real de cada integrante sin alterar la bandeja del revisor.
4. **Alineación dinámica de esquemas:** Ajuste automático de tipos de datos y columnas al esquema real de las tablas Delta para evitar fallos ante cambios menores en los archivos fuente.

---

## Vistas del Dashboard

### 1. Resumen Ejecutivo por Actas
Monitoreo de bandeja inicial, media y final, despachos por jornada (`Mañana` / `Tarde`) y porcentaje de avance por equipo.

![Resumen por Actas](images/dashboard_resumen.png)

### 2. Arqueo de Producción (Mapa de Calor)
Seguimiento detallado de la carga pendiente por fecha de ingreso, grupo operativo y etapa de la jornada.

![Arqueo de Producción](images/dashboard_arqueo.png)

### 3. Control de Firmas y Rezago
Distribución de actas firmadas por resultado (`Inscrito`, `Negado`, `Suspensión`) y monitoreo de días hábiles de rezago en firma electrónica.

![Actas en Firmas](images/dashboard_firmas.png)

---

## Estructura del Repositorio

    ├── notebooks/
    │   └── NB_Arqueo_Diario.py          # Script ETL en PySpark/Pandas (anonimizado)
    ├── data_sample/
    │   ├── 2026-12-30_C1_sample.xlsx    # Archivo de corte ficticio con casos de prueba
    │   └── PARAMETROS_sample.xlsx       # Maestro de asesores y actos ficticios
    ├── images/
    │   ├── modelo_estrella.png          # Modelo de datos en estrella en Power BI
    │   ├── dashboard_resumen.png        # Vista principal del tablero
    │   ├── dashboard_arqueo.png         # Matriz de arqueo de producción
    │   └── dashboard_firmas.png         # Control de firmas y rezago
    └── README.md
