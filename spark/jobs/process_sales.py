from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr

# Initialisation de la session Spark
spark = (
    SparkSession.builder
    .appName("Mini Big Data Project - Superstore")
    .getOrCreate()
)

print("=" * 50)
print("Spark fonctionne !")
print("Version :", spark.version)
print("=" * 50)

# 1. Chargement des données
df = spark.read.csv(
    "hdfs://namenode:9000/data/sales.csv",
    header=True,
    inferSchema=True
)

df.printSchema()

# 2. Nettoyage et Cast des types de données
df_clean = (
    df
    # Nettoyage des doublons exacts
    .dropDuplicates()
    .filter(col("Product Name").isNotNull())
    .withColumn("Sales", expr("try_cast(Sales as double)"))
    .withColumn("Quantity", expr("try_cast(Quantity as int)"))
    .withColumn("Discount", expr("try_cast(Discount as double)"))
    # Filtrage des ventes valides
    .filter(col("Sales") > 0)
    .filter(col("Quantity") > 0)
)

print("=== DONNÉES NETTOYÉES ===")
df_clean.show(5)

# 3. Agrégation par Produit
# Calcul du Chiffre d'Affaires total et du nombre total d'unités vendues
df_result = (
    df_clean
    .groupBy("Category", "Sub-Category", "Product Name")
    .agg(
        expr("sum(Sales)").alias("Total_Sales"),
        expr("sum(Quantity)").alias("Total_Quantity"),
        expr("avg(Discount)").alias("Avg_Discount"),
        expr("sum(Profit)").alias("Total_Profit")
    )
    .orderBy(col("Total_Sales").desc())
)

print("=== RÉSULTATS PAR PRODUIT ===")
df_result.show(10, truncate=False)

# 4. Sauvegarde au format Parquet dans HDFS
df_result.write.mode("overwrite").parquet(
    "hdfs://namenode:9000/processed/sales_result"
)

print("=== RÉSULTAT SAUVEGARDÉ DANS HDFS ===")
spark.stop()