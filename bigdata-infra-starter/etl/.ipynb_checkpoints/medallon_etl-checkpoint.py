#!/usr/bin/env python3
"""
Medallion ETL (Bronze -> Silver -> Gold) con PySpark.

- Lee todos los CSV de /opt/lake/bronze
- Limpia nombres de columnas, castea tipos básicos
- Escribe Parquet en /opt/lake/silver
- Calcula métricas simples y escribe en /opt/lake/gold
"""
from pyspark.sql import SparkSession, functions as F, types as T
import re, os, glob

def sanitize(name: str) -> str:
    """Convierte cualquier string a un identificador 'snake_case' alfanumérico."""
    s = re.sub(r'[^0-9A-Za-z]+', '_', name.strip())
    s = re.sub(r'_+', '_', s)
    s = re.sub(r'^_|_$', '', s)
    if re.match(r'^\d', s):
        s = f"c_{s}"
    return s.lower() or "col"

def sanitize_columns(df):
    return df.toDF(*[sanitize(c) for c in df.columns])

def guess_casts(df):
    """
    Intenta castear columnas string a tipos más útiles:
    - fechas si parecen 'yyyy-MM-dd'/'yyyy/MM/dd' o 'dd/MM/yyyy'
    - numéricos si >95% parsean como float
    Regresa un nuevo DF casteado y un dict con los tipos aplicados.
    """
    casts = {}
    out = df
    for c, t in df.dtypes:
        if t != "string":
            casts[c] = t
            continue
        col = F.col(c)

        # Fechas comunes
        date_patterns = ["yyyy-MM-dd", "yyyy/MM/dd", "dd-MM-yyyy", "dd/MM/yyyy", "yyyy-MM-dd HH:mm:ss"]
        casted = None
        for p in date_patterns:
            tmp = F.to_timestamp(col, p)
            # Heurística: proporción de no-nulos al castear
            nonnull = out.select(tmp.alias("ts")).where(F.col("ts").isNotNull()).count()
            total = out.count()
            if total > 0 and nonnull / total > 0.85:
                out = out.withColumn(c, tmp.cast(T.TimestampType()))
                casts[c] = "timestamp"
                casted = True
                break
        if casted:
            continue

        # Numéricos
        clean = F.regexp_replace(col, ",", ".")
        tmp = clean.cast("double")
        nonnull = out.select(tmp.alias("x")).where(F.col("x").isNotNull()).count()
        total = out.count()
        if total > 0 and nonnull / total > 0.95:
            out = out.withColumn(c, tmp)
            casts[c] = "double"
        else:
            casts[c] = "string"
    return out, casts

def main():
    spark = (
        SparkSession.builder
        .appName("Medallion-ETL")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    bronze_path = "/opt/lake/bronze"
    silver_path = "/opt/lake/silver"
    gold_path   = "/opt/lake/gold"

    files = sorted(glob.glob(os.path.join(bronze_path, "*.csv")) + glob.glob(os.path.join(bronze_path, "*.CSV")))
    if not files:
        print(f"[WARN] No hay CSV en {bronze_path}. Copia tus datos primero.")
        spark.stop()
        return

    spark.sparkContext.setLogLevel("WARN")
    print("✅ Archivos detectados (máx 10):")
    for f in files[:10]: print(" -", os.path.basename(f))

    # BRONZE -> SILVER (limpieza mínima + castings)
    silver_tables = []
    for f in files:
        name = os.path.splitext(os.path.basename(f))[0]
        table = sanitize(name)
        df = spark.read.option("header", True).option("inferSchema", True).csv(f)
        df = sanitize_columns(df)

        # Deduplicación básica por todas las columnas (si no hay PK conocida)
        df = df.dropDuplicates()

        # Castings heurísticos
        df2, casts = guess_casts(df)
        print(f"Tabla {table}: {len(df.columns)} cols -> guardando en silver ({casts})")

        out_dir = os.path.join(silver_path, table)
        (df2.coalesce(1)
            .write.mode("overwrite")
            .option("compression","snappy")
            .parquet(out_dir))
        silver_tables.append(table)

    # GOLD (ejemplo): si existen tablas 'sales' y 'products', calcula top ventas
    if "sales" in silver_tables and "products" in silver_tables:
        sales = spark.read.parquet(os.path.join(silver_path, "sales"))
        products = spark.read.parquet(os.path.join(silver_path, "products"))

        # Normaliza nombres esperados
        # Busca columnas que contengan 'product' y 'amount/total'
        pkey = [c for c in sales.columns if "product" in c and c.endswith("_sk")] or \
               [c for c in sales.columns if "product" in c and c.endswith("_id")]
        amt  = [c for c in sales.columns if "amount" in c or "total" in c]
        pname= [c for c in products.columns if "product_name" in c or c.endswith("name")]
        pid  = [c for c in products.columns if c.endswith("_sk") or c.endswith("_id")]

        if pkey and amt and pname and pid:
            sales2 = sales.groupBy(pkey[0]).agg(F.sum( F.col(amt[0]).cast("double") ).alias("total_sales"))
            gold = (sales2
                    .join(products.select(pid[0].alias("pid"), F.col(pname[0]).alias("product_name")),
                          sales2[pkey[0]]==F.col("pid"), "inner")
                    .select("product_name","total_sales")
                    .orderBy(F.desc("total_sales"))
                   )
            gold_out = os.path.join(gold_path, "top_products")
            gold.coalesce(1).write.mode("overwrite").parquet(gold_out)
            print("🏆 Gold: top_products generado.")
        else:
            print("[INFO] No se encontraron columnas estándar para generar GOLD de ejemplo. Se omite.")

    print("✔ Pipeline terminado.")
    spark.stop()

if __name__ == "__main__":
    main()
