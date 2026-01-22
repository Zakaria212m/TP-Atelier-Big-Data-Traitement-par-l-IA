from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1. Configuration de la session Spark avec les accès MinIO
spark = SparkSession.builder \
    .appName("AnalyseIntrusionPays") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# 2. Chemins des fichiers
PATH_LOGS = "s3a://demo-bucket/Network_logs.csv"
PATH_PAYS = "s3a://demo-bucket/dbip-country-lite-2026-01.csv"
PATH_OUTPUT = "s3a://demo-bucket/entrepot_final_pays"

print("Chargement et Nettoyage des données...")
# 3. Chargement
df_logs = spark.read.csv(PATH_LOGS, header=True, inferSchema=True)
df_pays = spark.read.csv(PATH_PAYS, header=False).toDF("ip_start", "ip_end", "country")

# 4. Jointure et Nettoyage
# On remplace Source_IP par country, on supprime les colonnes inutiles 
# et on remplace les NULL par 'Unknown'
df_final = df_logs.join(df_pays, df_logs["Source_IP"] == df_pays.ip_start, "left") \
    .drop("Source_IP", "ip_start", "ip_end") \
    .fillna({"country": "Unknown"})

print("Sauvegarde de l'entrepôt propre dans MinIO...")
df_final.write.mode("overwrite").parquet(PATH_OUTPUT)

print("Données prêtes pour l'évaluation !")
df_final.show(10)

spark.stop()