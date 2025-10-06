# Infra Big Data local (Spark + Jupyter)

Este starter despliega un mini-clúster **Spark** (master + worker) y **Jupyter** con Docker Compose. 
Usa un *data lake* local en `./lake` con capas `bronze/`, `silver/` y `gold/`.

## Requisitos
- Docker Desktop 4.x (Windows/Mac) o Docker Engine (Linux)
- 4 GB RAM libres
- (Windows) WSL2 habilitado

## Paso 1. Clonar o copiar este folder
```
# si descargaste el .zip, omite
git clone <tu-repo> bigdata-infra-starter
cd bigdata-infra-starter
```

## Paso 2. Arrancar el stack
```
docker compose up -d
```
- Spark Master UI: http://localhost:8080
- Spark Worker UI: http://localhost:8081
- Jupyter: http://localhost:8888 (sin token)

## Paso 3. Colocar datos en BRONZE
Copia tus CSV a `./lake/bronze/`. Ejemplo:
```
cp datasets/*.csv lake/bronze/
```

## Paso 4. Ejecutar el ETL (Bronze->Silver->Gold)
Opción A - Jupyter:
1. Abre Jupyter en http://localhost:8888
2. Crea un notebook y ejecuta:
```python
!spark-submit /home/jovyan/etl/medallon_etl.py
```
Opción B - CLI:
```
docker exec -it spark-master spark-submit /opt/etl/medallon_etl.py
```

## Paso 5. Ver resultados
- Silver: `./lake/silver/<tabla>/` (parquet)
- Gold (si aplica): `./lake/gold/top_products/`

## Apagar
```
docker compose down
```

## Ajustes
- Edita `docker-compose.yml` para agregar más workers (duplica el servicio `spark-worker-1` y cambia puertos).
- El script `etl/medallon_etl.py` tiene heurísticas simples de cast; personalízalas según tu dataset.

---
© 2025-09-17
