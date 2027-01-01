import os
import unicodedata
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, DateType
)

# ==============================================================================
# CONFIGURACIÓN DE IDS DE GOOGLE SHEETS (Usar variables de entorno o secretos)
# ==============================================================================
GOOGLE_SHEETS_IDS = {
    "FOLIO": os.getenv("GSHEET_ID_FOLIO", "<TU_SHEET_ID_FOLIO>"),
    "SRI": os.getenv("GSHEET_ID_SRI", "<TU_SHEET_ID_SRI>"),
    "DINARP": os.getenv("GSHEET_ID_DINARP", "<TU_SHEET_ID_DINARP>"),
    "REINGRESOS": os.getenv("GSHEET_ID_REINGRESOS", "<TU_SHEET_ID_REINGRESOS>"),
    "RECTIFICACION_FOLIOS": os.getenv("GSHEET_ID_RECTIFICACION", "<TU_SHEET_ID_RECTIFICACION>"),
}

ESTADOS_CIERRE_SRI = ("REALIZADO", "ENTREGADO", "ATENDIDO", "FINALIZADO", "COMPLETADO")
MESES_ES = {
    1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril",
    5: "Mayo", 6: "Junio", 7: "Julio", 8: "Agosto",
    9: "Septiembre", 10: "Octubre", 11: "Noviembre", 12: "Diciembre"
}

registros = []


def limpiar_texto(val):
    if pd.isna(val):
        return None
    txt = str(val).strip().upper()
    txt = "".join(c for c in unicodedata.normalize("NFD", txt) if unicodedata.category(c) != "Mn")
    return txt if txt not in ("", "-", "NAN", "NAT", "NONE") else None


def limpiar_id_tramite(val):
    if pd.isna(val):
        return None
    txt = str(val).strip()
    if txt.endswith(".0"):
        txt = txt[:-2]
    return txt if txt not in ("", "-", "nan", "NaN", "None") else None


def parse_fecha(val):
    if pd.isna(val) or str(val).strip() in ("", "-", "NaT", "None"):
        return pd.NaT
    return pd.to_datetime(val, dayfirst=True, errors="coerce")


def parse_num(val):
    num = pd.to_numeric(val, errors="coerce")
    return float(num) if pd.notna(num) else 0.0


def leer_gsheet(sheet_id):
    url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=xlsx"
    return pd.ExcelFile(url)


def construir_diccionario_funcionarios(xls, col_codigo_candidatos):
    dic = {}
    for s in xls.sheet_names:
        df_cat = pd.read_excel(xls, sheet_name=s)
        df_cat.columns = [str(c).strip().upper() for c in df_cat.columns]
        col_cod = next((c for c in col_codigo_candidatos if c in df_cat.columns), None)
        if col_cod and "FUNCIONARIO" in df_cat.columns and len(df_cat.columns) <= 4:
            for _, r in df_cat.dropna(subset=[col_cod, "FUNCIONARIO"]).iterrows():
                k = limpiar_texto(r[col_cod])
                v = limpiar_texto(r["FUNCIONARIO"])
                if k and v:
                    dic[k] = v
    return dic


# ==============================================================================
# 1. FOLIO
# ==============================================================================
xls_folio = leer_gsheet(GOOGLE_SHEETS_IDS["FOLIO"])
dic_folio = construir_diccionario_funcionarios(xls_folio, ["RESPONSABLE DE ACTIVACION"])

for s in xls_folio.sheet_names:
    df = pd.read_excel(xls_folio, sheet_name=s)
    df.columns = [str(c).strip().upper() for c in df.columns]
    if "NO TRAMITE" not in df.columns:
        continue
    df = df[df["NO TRAMITE"].notna()].copy()
    for _, r in df.iterrows():
        sigla = limpiar_texto(r.get("RESPONSABLE DE ACTIVACION"))
        func = dic_folio.get(sigla, sigla) if sigla else "NO REQUIERE ACTIVACION"
        estado_det = limpiar_texto(r.get("ESTADO DE FOLIOS")) or "EN PROCESO"
        estado_std = "ENTREGADO / ACTIVO" if estado_det == "ACTIVO" else "PENDIENTE"
        f_asig = parse_fecha(r.get("FECHA DE ASIGNACIÓN"))
        registros.append({
            "Grupo": "FOLIO",
            "Subtipo": limpiar_texto(r.get("ACTO")),
            "Tramite": limpiar_id_tramite(r.get("NO TRAMITE")),
            "DetalleProyecto": limpiar_texto(r.get("NOMBRE DEL CONJUNTO O EDIFICIO")),
            "Funcionario": func,
            "FechaDocumento": f_asig,
            "FechaAsignacion": f_asig,
            "FechaEntrega": parse_fecha(r.get("FECHA DE RECEPCIÓN")),
            "EstadoDetalle": estado_det,
            "EstadoGestion": estado_std,
            "CantidadRegistros": 1,
            "CantidadUnidades": parse_num(r.get("FOLIOS CREADOS")),
            "TipoUnidad": "FOLIOS",
            "ArchivoOrigen": "GoogleSheets_FOLIO"
        })

# ==============================================================================
# 2. SRI
# ==============================================================================
xls_sri = leer_gsheet(GOOGLE_SHEETS_IDS["SRI"])
dic_sri = construir_diccionario_funcionarios(xls_sri, ["CÓDIGO", "CODIGO"])

for s in xls_sri.sheet_names:
    if s.strip().upper() in ("RESUMEN", "FUNCIONARIOS", "PARAMETROS", "CONSOLIDADO_NOVIEMBRE", "DATOS"):
        continue
    df = pd.read_excel(xls_sri, sheet_name=s)
    df.columns = [str(c).strip().upper() for c in df.columns]
    col_tramite = "NRO TRAMITE" if "NRO TRAMITE" in df.columns else ("NO TRAMITE" if "NO TRAMITE" in df.columns else None)
    if not col_tramite:
        continue
    df = df[df[col_tramite].notna()].copy()
    for _, r in df.iterrows():
        f_insc = parse_fecha(r.get("FECHA DE INSCRIPCION") or r.get("FECHA DE INSCRIPCIÓN"))
        f_ent = parse_fecha(r.get("FECHA DE ENTREGA"))
        f_asig = parse_fecha(r.get("FECHA DE ASIGNACIÓN"))
        estado_det = limpiar_texto(r.get("ESTADO")) or (
            "REALIZADO" if pd.notna(f_ent) else ("ASIGNADO" if pd.notna(f_asig) else "EN PROCESO")
        )
        estado_std = "ENTREGADO / ACTIVO" if (estado_det in ESTADOS_CIERRE_SRI or pd.notna(f_ent)) else "PENDIENTE"
        raw_func = limpiar_texto(r.get("FUNCIONARIO ASIGNADO"))
        if not raw_func and s.strip().upper() != "SIN_ASIGNAR":
            raw_func = limpiar_texto(s)
        func = dic_sri.get(raw_func, raw_func) if raw_func else "SIN ASIGNAR"
        registros.append({
            "Grupo": "SRI",
            "Subtipo": limpiar_texto(r.get("ACTO")),
            "Tramite": limpiar_id_tramite(r.get(col_tramite)),
            "DetalleProyecto": limpiar_texto(r.get("PARENTESCO")),
            "Funcionario": func,
            "FechaDocumento": f_insc if pd.notna(f_insc) else f_asig,
            "FechaAsignacion": f_asig,
            "FechaEntrega": f_ent,
            "EstadoDetalle": estado_det,
            "EstadoGestion": estado_std,
            "CantidadRegistros": 1,
            "CantidadUnidades": parse_num(r.get("FICHAS")),
            "TipoUnidad": "FICHAS",
            "ArchivoOrigen": "GoogleSheets_SRI"
        })

# ==============================================================================
# 3. DINARP
# ==============================================================================
xls_din = leer_gsheet(GOOGLE_SHEETS_IDS["DINARP"])
hoja_din = "DATOS" if "DATOS" in xls_din.sheet_names else xls_din.sheet_names[0]
df_din = pd.read_excel(xls_din, sheet_name=hoja_din)
if sum(str(c).startswith("Unnamed") for c in df_din.columns) >= len(df_din.columns) / 2:
    df_din = pd.read_excel(xls_din, sheet_name=hoja_din, header=1)

df_din.columns = [str(c).strip().upper() for c in df_din.columns]
col_func_din = next((c for c in df_din.columns if "FUNCIONARIO" in c or "ASESOR" in c), None)
if col_func_din:
    df_din = df_din[df_din[col_func_din].notna()].copy()

for _, r in df_din.iterrows():
    f_ent = parse_fecha(r.get("FECHA DE ENTREGA") or r.get("FECHA_ENTREGA"))
    f_asig = parse_fecha(r.get("FECHA DE ASIGNACIÓN") or r.get("FECHA DE ASIGNACION") or r.get("FECHA_ASIGNACION"))
    f_doc = parse_fecha(
        r.get("FECHA TRÁMITES A CARGAR")
        or r.get("FECHA TRAMITES A CARGAR")
        or r.get("FECHA_TRAMITES_ASIGNADOS")
        or r.get("FECHA")
    )
    estado_det = "ENTREGADO" if pd.notna(f_ent) else ("ASIGNADO" if pd.notna(f_asig) else "EN PROCESO")
    estado_std = "ENTREGADO / ACTIVO" if estado_det == "ENTREGADO" else "PENDIENTE"
    func = limpiar_texto(r.get(col_func_din)) if col_func_din else None
    func = func or "SIN ASIGNAR"
    registros.append({
        "Grupo": "DINARP",
        "Subtipo": "REPORTE DINARDAP",
        "Tramite": f"LOTE_{f_doc.strftime('%Y%m%d')}" if pd.notna(f_doc) else None,
        "DetalleProyecto": None,
        "Funcionario": func,
        "FechaDocumento": f_doc if pd.notna(f_doc) else f_asig,
        "FechaAsignacion": f_asig,
        "FechaEntrega": f_ent,
        "EstadoDetalle": estado_det,
        "EstadoGestion": estado_std,
        "CantidadRegistros": 1,
        "CantidadUnidades": 1.0,
        "TipoUnidad": "LOTES",
        "ArchivoOrigen": "GoogleSheets_DINARP"
    })

# ==============================================================================
# 4. REINGRESOS
# ==============================================================================
xls_rein = leer_gsheet(GOOGLE_SHEETS_IDS["REINGRESOS"])
dic_rein = construir_diccionario_funcionarios(xls_rein, ["CÓDIGO", "CODIGO"])

for s in xls_rein.sheet_names:
    hoja_norm = s.strip().upper()
    if hoja_norm in ("RESUMEN", "RESUMEN_PBI", "FUNCIONARIOS", "PARAMETROS", "DATOS"):
        continue
    df = pd.read_excel(xls_rein, sheet_name=s)
    df.columns = [str(c).strip().upper() for c in df.columns]
    col_tram_r = "TRÁMITE" if "TRÁMITE" in df.columns else ("TRAMITE" if "TRAMITE" in df.columns else None)
    if not col_tram_r:
        continue
    df = df[df[col_tram_r].notna()].copy()
    for _, r in df.iterrows():
        f_ent = parse_fecha(r.get("FECHA DE ENTREGA"))
        f_asig = parse_fecha(r.get("FECHA DE ASIGNACIÓN"))

        raw_func = limpiar_texto(r.get("FUNCIONARIO ASIGNADO"))
        if not raw_func and hoja_norm != "SIN_ASIGNAR":
            raw_func = limpiar_texto(s)
        func = dic_rein.get(raw_func, raw_func) if raw_func else "SIN ASIGNAR"

        est_excel = limpiar_texto(r.get("ESTADO"))
        if est_excel == "NO REINGRESA":
            estado_det = "NO REINGRESA"
            estado_std = "ENTREGADO / ACTIVO"
        elif est_excel == "REINGRESA":
            estado_det = "REINGRESA"
            estado_std = "ENTREGADO / ACTIVO"
        else:
            estado_det = "PENDIENTE"
            estado_std = "PENDIENTE"

        num_r = parse_num(r.get("N° REINGRESOS"))
        registros.append({
            "Grupo": "REINGRESOS",
            "Subtipo": limpiar_texto(r.get("ACTOS")),
            "Tramite": limpiar_id_tramite(r.get(col_tram_r)),
            "DetalleProyecto": limpiar_texto(r.get("MOTIVO REINGRESO")),
            "Funcionario": func,
            "FechaDocumento": f_asig,
            "FechaAsignacion": f_asig,
            "FechaEntrega": f_ent,
            "EstadoDetalle": estado_det,
            "EstadoGestion": estado_std,
            "CantidadRegistros": 1,
            "CantidadUnidades": num_r if num_r > 0 else 1.0,
            "TipoUnidad": "REINGRESOS",
            "ArchivoOrigen": "GoogleSheets_REINGRESOS"
        })

# ==============================================================================
# 5. RECTIFICACION FOLIOS
# ==============================================================================
xls_rect = leer_gsheet(GOOGLE_SHEETS_IDS["RECTIFICACION_FOLIOS"])
df_rect = pd.read_excel(xls_rect, sheet_name="DATOS")
df_rect.columns = [str(c).strip().upper() for c in df_rect.columns]
df_rect = df_rect[df_rect["TIPO DE RECTIFICABILIDAD"].notna() | df_rect["RESPONSABLE DE RECTIFICACIÓN"].notna()].copy()

for _, r in df_rect.iterrows():
    f_rect = parse_fecha(r.get("FECHA RECTIFICABILIDAD"))
    func = limpiar_texto(r.get("RESPONSABLE DE RECTIFICACIÓN")) or "SIN ASIGNAR"
    folios_txt = limpiar_texto(r.get("FOLIOS RECTIFICADOS O ACTIVADOS"))
    unidades = parse_num(r.get("NRO FOLIOS RECTIFICADOS"))
    registros.append({
        "Grupo": "RECTIFICACION FOLIOS",
        "Subtipo": limpiar_texto(r.get("TIPO DE RECTIFICABILIDAD")),
        "Tramite": folios_txt,
        "DetalleProyecto": limpiar_texto(r.get("CAMPO DE RECTIFICABILIDAD")),
        "Funcionario": func,
        "FechaDocumento": f_rect,
        "FechaAsignacion": f_rect,
        "FechaEntrega": f_rect,
        "EstadoDetalle": "RECTIFICADO / ACTIVADO",
        "EstadoGestion": "ENTREGADO / ACTIVO",
        "CantidadRegistros": 1,
        "CantidadUnidades": unidades if unidades > 0 else 1.0,
        "TipoUnidad": "FOLIOS",
        "ArchivoOrigen": "GoogleSheets_RECTIFICACION"
    })

# ==============================================================================
# NORMALIZACIÓN, MES DE INSCRIPCIÓN Y GUARDADO EN DELTA
# ==============================================================================
df_final = pd.DataFrame(registros)

dt_doc = pd.to_datetime(df_final["FechaDocumento"], errors="coerce")
df_final["MesInscripcionNum"] = dt_doc.dt.month.where(dt_doc.notna(), None)
df_final["MesInscripcion"] = dt_doc.dt.month.map(MESES_ES).where(dt_doc.notna(), None)

for col_f in ["FechaDocumento", "FechaAsignacion", "FechaEntrega"]:
    df_final[col_f] = pd.to_datetime(df_final[col_f], errors="coerce").dt.date
    df_final[col_f] = df_final[col_f].where(df_final[col_f].notna(), None)

esquema_delta = StructType([
    StructField("Grupo", StringType(), True),
    StructField("Subtipo", StringType(), True),
    StructField("Tramite", StringType(), True),
    StructField("DetalleProyecto", StringType(), True),
    StructField("Funcionario", StringType(), True),
    StructField("FechaDocumento", DateType(), True),
    StructField("FechaAsignacion", DateType(), True),
    StructField("FechaEntrega", DateType(), True),
    StructField("EstadoDetalle", StringType(), True),
    StructField("EstadoGestion", StringType(), True),
    StructField("CantidadRegistros", IntegerType(), True),
    StructField("CantidadUnidades", DoubleType(), True),
    StructField("TipoUnidad", StringType(), True),
    StructField("ArchivoOrigen", StringType(), True),
    StructField("MesInscripcionNum", IntegerType(), True),
    StructField("MesInscripcion", StringType(), True),
])

spark_df = spark.createDataFrame(df_final, schema=esquema_delta)
spark_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("fact_productividad_grupos")

display(
    spark_df.groupBy("Grupo", "TipoUnidad")
    .agg(
        F.sum("CantidadRegistros").alias("Registros"),
        F.sum(F.when(F.col("EstadoGestion") == "ENTREGADO / ACTIVO", 1).otherwise(0)).alias("Entregados"),
        F.sum(F.when(F.col("EstadoGestion") == "PENDIENTE", 1).otherwise(0)).alias("Pendientes"),
        F.sum("CantidadUnidades").alias("Unidades")
    )
)