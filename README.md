# Pipeline ETL y Tablero de Control — Arqueo Diario de Producción

Solución **End-to-End** de Ingeniería de Datos y Business Intelligence diseñada para monitorear la carga operativa, el avance diario y los tiempos de firma en múltiples cortes de jornada (`C1`, `C2`, `C3`).

> **Nota de privacidad:** Todos los nombres, siglas, números de trámite y archivos de muestra incluidos en este repositorio han sido **anonimizados** para proteger la confidencialidad institucional.

---

## Arquitectura y Stack Tecnológico

* **Ingesta y Almacenamiento:** Microsoft Fabric (OneLake + Delta Lake)
* **Procesamiento ETL:** PySpark & Pandas (`NB_Arqueo_Diario.py`)
* **Modelado de Datos:** Esquema en Estrella (`fact_arqueo_actas`, `fact_arqueo_tramites`, `fact_productividad_grupos`, `dim_asesor`, `dim_calendario`, `dim_corte`, `dim_estado`)
* **Visualización y Métricas:** Power BI (DAX)

```text
Excel de Cortes (C1/C2/C3) ──► OneLake (entrada) ──► Notebook PySpark (ETL) ──► Tablas Delta ──► Modelo Semántico & Power BI
