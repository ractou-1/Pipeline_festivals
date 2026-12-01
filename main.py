import logging
import os

from pyspark.sql import SparkSession
from bronze import ingest_bronze
from silver import transform_silver
from gold import build_gold
from quality import check_quality

# Journal d'exécution
# chaque message est écrit dans logs/pipeline.log et affiché à l'écran
os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.FileHandler("logs/pipeline.log", encoding="utf-8"), logging.StreamHandler()],
)

spark = SparkSession.builder.appName("pipeline_festivals").master("local[*]").getOrCreate()

etape = "démarrage"
try:
    etape = "Bronze"
    logging.info("Début de la couche Bronze")
    ingest_bronze(spark)

    etape = "Silver"
    logging.info("Début de la couche Silver")
    transform_silver(spark)

    etape = "Gold"
    logging.info("Début de la couche Gold")
    build_gold(spark)

    etape = "Contrôles qualité"
    logging.info("Début des contrôles qualité")
    check_quality(spark)

    logging.info("Pipeline terminé avec succès")
except Exception as erreur:
    # En cas d'erreur, on note l'étape concernée puis on arrête le pipeline
    logging.error(f"Le pipeline s'est arrêté à l'étape {etape} : {erreur}")
    raise
finally:
    spark.stop()