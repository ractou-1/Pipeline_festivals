import logging
from pyspark.sql import functions as F


def check_quality(spark):
    # Lecture des tables de chaque couche
    bronze_billetterie = spark.read.parquet("data/bronze/billetterie")
    bronze_evenements = spark.read.parquet("data/bronze/evenements")
    bronze_lieux = spark.read.parquet("data/bronze/lieux")

    silver_billetterie = spark.read.parquet("data/silver/billetterie_nettoyee")
    silver_evenements = spark.read.parquet("data/silver/evenements_nettoyes")
    silver_lieux = spark.read.parquet("data/silver/lieux_nettoyes")
    ventes_complete = spark.read.parquet("data/silver/ventes_complete")

    rejets_billetterie = spark.read.parquet("data/silver/rejets/billetterie")
    rejets_evenements = spark.read.parquet("data/silver/rejets/evenements")
    rejets_lieux = spark.read.parquet("data/silver/rejets/lieux")

    gold_ca = spark.read.parquet("data/gold/chiffre_affaires_evenement")
    gold_ville = spark.read.parquet("data/gold/performances_ville_categorie")
    gold_jour = spark.read.parquet("data/gold/evolution_ventes")
    gold_taux = spark.read.parquet("data/gold/taux_remplissage_evenement")

    # Volumes entre couche
    #lignes Bronze = lignes Silver + lignes rejetées + doublons supprimés.
    # On connaît tout sauf les doublons, qu'on déduit par différence.
    logging.info("--- Comparaison des volumes entre couches ---")

    n_bronze = bronze_billetterie.count()
    n_silver_billetterie = silver_billetterie.count()
    n_rejets = rejets_billetterie.count()
    n_doublons = n_bronze - n_silver_billetterie - n_rejets
    logging.info(f"Billetterie : Bronze {n_bronze} = Silver {n_silver_billetterie} + rejets {n_rejets} + doublons supprimés {n_doublons}")
    if n_doublons < 0:
        logging.warning("ANOMALIE billetterie : il y a plus de lignes en sortie qu'en entrée")

    n_bronze = bronze_evenements.count()
    n_silver = silver_evenements.count()
    n_rejets = rejets_evenements.count()
    n_doublons = n_bronze - n_silver - n_rejets
    logging.info(f"Evenements : Bronze {n_bronze} = Silver {n_silver} + rejets {n_rejets} + doublons supprimés {n_doublons}")
    if n_doublons < 0:
        logging.warning("ANOMALIE evenements : il y a plus de lignes en sortie qu'en entrée")

    n_bronze = bronze_lieux.count()
    n_silver = silver_lieux.count()
    n_rejets = rejets_lieux.count()
    n_doublons = n_bronze - n_silver - n_rejets
    logging.info(f"Lieux : Bronze {n_bronze} = Silver {n_silver} + rejets {n_rejets} + doublons supprimés {n_doublons}")
    if n_doublons < 0:
        logging.warning("ANOMALIE lieux : il y a plus de lignes en sortie qu'en entrée")

    # Le rapprochement ne doit perdre aucune vente
    n_complete = ventes_complete.count()
    if n_complete == n_silver_billetterie:
        logging.info(f"OK : ventes_complete contient bien toutes les ventes nettoyées ({n_complete})")
    else:
        logging.warning(f"ANOMALIE : ventes_complete a {n_complete} lignes, billetterie nettoyée {n_silver_billetterie}")

    # Gold doit contenir un seul enregistrement par événement
    if gold_ca.count() == silver_evenements.count():
        logging.info(f"OK : le chiffre d'affaires est calculé pour les {gold_ca.count()} événements")
    else:
        logging.warning("ANOMALIE : le nombre d'événements dans Gold est différent de Silver")

    # Un taux de remplissage doit rester entre 0 et 100 %
    n_taux_trop_eleves = gold_taux.filter(F.col("taux_remplissage") > 100).count()
    if n_taux_trop_eleves == 0:
        logging.info("OK : aucun taux de remplissage ne dépasse 100 %")
    else:
        logging.warning(f"ANOMALIE : {n_taux_trop_eleves} événement(s) avec un taux de remplissage supérieur à 100 %")