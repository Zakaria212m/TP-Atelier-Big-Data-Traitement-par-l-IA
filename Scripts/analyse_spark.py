from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract, when

# Initialisation de la session Spark
spark = SparkSession.builder \
    .appName("EntrepôtDonnéesIntrusion") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio-server:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", True) \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# --- 1. CHARGEMENT DES DONNÉES CSV ---
print("Chargement des fichiers CSV...")
# Vérifie bien que le nom du fichier est exact (majuscules/minuscules)
df_intrusion = spark.read.csv("s3a://demo-bucket/Network_logs.csv", header=True, inferSchema=True)

# --- 2. TRAITEMENT DES LOGS WEB ---
print("Traitement du fichier de logs web...")
raw_logs = spark.read.text("s3a://demo-bucket/access.log")

df_web_logs = raw_logs.select(
    regexp_extract('value', r'^([^ ]*)', 1).alias('ip'),
    regexp_extract('value', r'\"(.*?)\"', 1).alias('requete')
)

# --- 3. CRÉATION DE L'ENTREPÔT FINAL ---
df_final = df_web_logs.withColumn("classification", 
    when(col("requete").contains("admin") | col("requete").contains("password"), "SUSPECT")
    .otherwise("LEGITIME")
)

# --- 4. SAUVEGARDE ---
print("Sauvegarde dans l'entrepôt final...")
# J'ai enlevé l'accent sur "entrepot" pour éviter tout bug de caractère spécial
df_final.write.mode("overwrite").parquet("s3a://demo-bucket/entrepot_final")

print("Terminé ! Voici un aperçu des données :")
df_final.show(10)
