import re
import unicodedata
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import functions as F

# 1. Mapeos puntuales adicionales (nombre normalizado -> sigla oficial)
MAPEO_ASESORES_EXTRA = {
    "ANALISTA EJEMPLO UNO": "AEU1",
}

def limpiar_texto_python(val):
    """Normaliza mayúsculas, quita tildes y colapsa espacios múltiples."""
    if val is None:
        return ""
    s = str(val).strip().upper()
    if s in ("", "NAN", "NONE", "NAT"):
        return ""
    s = re.sub(r"\s+", " ", s)
    s = "".join(
        c for c in unicodedata.normalize("NFD", s)
        if unicodedata.category(c) != "Mn"
    )
    return s

def construir_mapa_asesores():
    """Construye diccionario {nombre_normalizado: sigla} desde dim_asesor + extras."""
    mapa = {}
    if spark.catalog.tableExists("dim_asesor"):
        filas = spark.table("dim_asesor").select("Siglas", "ApellidosYNombres").collect()
        for r in filas:
            sigla = limpiar_texto_python(r["Siglas"])
            nombre = limpiar_texto_python(r["ApellidosYNombres"])
            if sigla:
                mapa[sigla] = sigla
            if nombre and sigla:
                mapa[nombre] = sigla

    for k, v in MAPEO_ASESORES_EXTRA.items():
        k_limpio = limpiar_texto_python(k)
        v_limpio = limpiar_texto_python(v)
        if k_limpio and v_limpio:
            mapa[k_limpio] = v_limpio

    return mapa

MAPA_COMPLETO_ASESORES = construir_mapa_asesores()

@F.udf("string")
def mapear_asesor_udf(valor):
    limpio = limpiar_texto_python(valor)
    if not limpio:
        return "SIN ASIGNAR"
    if limpio in MAPA_COMPLETO_ASESORES:
        return MAPA_COMPLETO_ASESORES[limpio]
    if " " not in limpio and len(limpio) <= 6:
        return limpio
    return limpio

def buscar_hoja(xls, candidatos, obligatoria=False):
    """Devuelve el nombre exacto de la primera hoja que coincida, o None si no es obligatoria."""
    hojas_map = {h.strip().upper(): h for h in xls.sheet_names}
    for cand in candidatos:
        if cand.strip().upper() in hojas_map:
            return hojas_map[cand.strip().upper()]
    if obligatoria:
        raise ValueError(f"No se encontró ninguna de las hojas {candidatos} en {xls.sheet_names}")
    return None

def corte_a_long(corte_codigo):
    """Convierte 'C1', 'C2' o 'C3' a entero largo (1, 2, 3) para coincidir con LongType()."""
    digitos = re.sub(r"\D", "", str(corte_codigo))
    return int(digitos) if digitos else 1

def limpiar_duplicados_corte(pdf):
    """Limpia espacios, reasigna casos bajo revisión y elimina duplicados de FIRMADA."""
    for col in ["Estado", "AsignadoPor", "Asesor", "EstadoPeticion", "Resultado", "FirmadoPor", "Acto"]:
        if col in pdf.columns:
            pdf[col] = pdf[col].apply(lambda x: x.strip() if isinstance(x, str) else x)

    # Regla de negocio: reasignar a analista junior los trámites bajo supervisión de un revisor
    if "AsignadoPor" in pdf.columns and "Asesor" in pdf.columns:
        mask_revision = (
            pdf["AsignadoPor"].apply(limpiar_texto_python).eq("ANALISTA JUNIOR 01")
            & pdf["Asesor"].apply(limpiar_texto_python).eq("REVISOR SENIOR 01")
        )
        pdf.loc[mask_revision, "Asesor"] = "AJ01"

    clave_evento = [
        c for c in ["Tramite", "Peticion", "FechaIngresoReingreso", "EstadoPeticion", "FechaFirma", "Acto"]
        if c in pdf.columns
    ]
    if "Resultado" in pdf.columns and clave_evento:
        pdf = (
            pdf.sort_values(by=["Resultado"], na_position="last")
            .drop_duplicates(subset=clave_evento, keep="first")
            .reset_index(drop=True)
        )
    return pdf

def alinear_a_tabla_delta(df, nombre_tabla, fecha_corte_str, corte_num):
    """Alinea columnas, orden y tipos al esquema real de la tabla Delta."""
    df_out = (
        df
        .withColumn("AsesorKey", mapear_asesor_udf(F.col("Asesor")))
        .withColumn("FechaCorte", F.to_date(F.lit(fecha_corte_str), "yyyy-MM-dd"))
        .withColumn("CorteID", F.lit(int(corte_num)).cast("long"))
    )

    if not spark.catalog.tableExists(nombre_tabla):
        return df_out

    tabla_fields = spark.table(nombre_tabla).schema.fields
    cols = []

    for campo in tabla_fields:
        if campo.name == "CorteID":
            cols.append(F.lit(int(corte_num)).cast(campo.dataType).alias("CorteID"))
        elif campo.name == "FechaCorte":
            cols.append(F.to_date(F.lit(fecha_corte_str), "yyyy-MM-dd").cast(campo.dataType).alias("FechaCorte"))
        elif campo.name == "AsesorKey":
            cols.append(mapear_asesor_udf(F.col("Asesor")).cast(campo.dataType).alias("AsesorKey"))
        elif campo.name in df_out.columns:
            cols.append(F.col(campo.name).cast(campo.dataType).alias(campo.name))
        else:
            cols.append(F.lit(None).cast(campo.dataType).alias(campo.name))

    existentes = {c.name for c in tabla_fields}
    for extra in df_out.columns:
        if extra not in existentes:
            cols.append(F.col(extra))

    return df_out.select(*cols)

def guardar_particion_idempotente(df_corte, nombre_tabla, fecha_corte_str, corte_codigo):
    """Borra la partición (FechaCorte, CorteID) si existe y agrega la versión normalizada."""
    corte_num = corte_a_long(corte_codigo)
    df_preparado = alinear_a_tabla_delta(df_corte, nombre_tabla, fecha_corte_str, corte_num)

    if spark.catalog.tableExists(nombre_tabla):
        dt = DeltaTable.forName(spark, nombre_tabla)
        dt.delete(
            (F.col("FechaCorte") == F.to_date(F.lit(fecha_corte_str), "yyyy-MM-dd"))
            & (F.col("CorteID") == F.lit(int(corte_num)).cast("long"))
        )
        (
            df_preparado
            .write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(nombre_tabla)
        )
    else:
        (
            df_preparado
            .write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(nombre_tabla)
        )

# 2. Detectar archivos de entrada en OneLake (formato YYYY-MM-DD_C[1-3].xlsx)
RUTA_ENTRADA = "Files/arqueo_diario/entrada"
RUTA_PROCESADOS = "Files/arqueo_diario/procesados"
patron_archivo = re.compile(r"^(\d{4}-\d{2}-\d{2})_(C[1-3])\.xlsx$", re.IGNORECASE)

archivos = [
    f for f in mssparkutils.fs.ls(RUTA_ENTRADA)
    if patron_archivo.match(f.name)
]

if not archivos:
    raise FileNotFoundError(f"No se encontraron archivos con formato YYYY-MM-DD_C[1-3].xlsx en {RUTA_ENTRADA}")

# 3. Procesar cada archivo, guardar las hojas disponibles y mover a procesados
particiones_cargadas = []

for arch in sorted(archivos, key=lambda x: x.name):
    match = patron_archivo.match(arch.name)
    fecha_corte = match.group(1)
    corte_codigo = match.group(2).upper()

    ruta_tmp = f"/tmp/{arch.name}"
    mssparkutils.fs.cp(arch.path, f"file:{ruta_tmp}", recurse=False)

    xls = pd.ExcelFile(ruta_tmp)
    hoja_actas = buscar_hoja(xls, ["DATA_ACTOS_POR_TRAMITES", "Listado Arqueo ACTAS"], obligatoria=False)
    hoja_tramites = buscar_hoja(xls, ["DATA_TRAMITES", "Listado Arqueo TRAMITES"], obligatoria=False)

    if not hoja_actas and not hoja_tramites:
        raise ValueError(f"El archivo {arch.name} no contiene hojas válidas. Hojas encontradas: {xls.sheet_names}")

    tablas_actualizadas = []

    # --- Hoja de ACTAS ---
    if hoja_actas:
        pdf_actas = pd.read_excel(ruta_tmp, sheet_name=hoja_actas)
        pdf_actas.columns = [str(c).strip() for c in pdf_actas.columns]
        pdf_actas = limpiar_duplicados_corte(pdf_actas)
        df_a = spark.createDataFrame(pdf_actas)

        col_fecha_a = "FechaIngresoReingreso" if "FechaIngresoReingreso" in df_a.columns else "FechaIngreso"
        df_a = (
            df_a
            .withColumn("FechaCorte", F.to_date(F.lit(fecha_corte), "yyyy-MM-dd"))
            .withColumn("CorteID", F.lit(corte_a_long(corte_codigo)).cast("long"))
            .withColumn("AsesorKey", mapear_asesor_udf(F.col("Asesor")))
            .withColumn("FechaIngreso", F.to_date(F.col(col_fecha_a)))
            .withColumn("Estado", F.upper(F.trim(F.col("Estado").cast("string"))))
        )
        guardar_particion_idempotente(df_a, "fact_arqueo_actas", fecha_corte, corte_codigo)
        tablas_actualizadas.append("fact_arqueo_actas")
    else:
        print(f"Aviso: {arch.name} no trae hoja de actas; se omite fact_arqueo_actas.")

    # --- Hoja de TRÁMITES ---
    if hoja_tramites:
        pdf_tramites = pd.read_excel(ruta_tmp, sheet_name=hoja_tramites)
        pdf_tramites.columns = [str(c).strip() for c in pdf_tramites.columns]
        pdf_tramites = limpiar_duplicados_corte(pdf_tramites)
        df_t = spark.createDataFrame(pdf_tramites)

        col_fecha_t = "FechaIngresoReingreso" if "FechaIngresoReingreso" in df_t.columns else "FechaIngreso"
        df_t = (
            df_t
            .withColumn("FechaCorte", F.to_date(F.lit(fecha_corte), "yyyy-MM-dd"))
            .withColumn("CorteID", F.lit(corte_a_long(corte_codigo)).cast("long"))
            .withColumn("AsesorKey", mapear_asesor_udf(F.col("Asesor")))
            .withColumn("FechaIngreso", F.to_date(F.col(col_fecha_t)))
            .withColumn("Estado", F.upper(F.trim(F.col("Estado").cast("string"))))
        )
        guardar_particion_idempotente(df_t, "fact_arqueo_tramites", fecha_corte, corte_codigo)
        tablas_actualizadas.append("fact_arqueo_tramites")
    else:
        print(f"Aviso: {arch.name} no trae hoja de trámites; se omite fact_arqueo_tramites.")

    # Mover archivo procesado a la carpeta de histórico
    destino = f"{RUTA_PROCESADOS}/{arch.name}"
    mssparkutils.fs.mv(arch.path, destino, overwrite=True)

    particiones_cargadas.append((fecha_corte, corte_codigo, tablas_actualizadas))

print("Carga completada y archivos movidos a procesados:", particiones_cargadas)