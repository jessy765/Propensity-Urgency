"""
fm1/fm1_pipeline.py
-------------------
FM1 Client Match and Deduplication Filter

Orchestrates the two FM1 sub-steps in sequence:
  Step 1. Client matching       (fm1/client_matcher.py)
  Step 2. Deduplication         (fm1/deduplicator.py)

Only records NOT filtered by Step 1 are passed into Step 2.
The union of both steps' filtered records is returned as this FM's filtered output.

Client data source
------------------
The existing-client list is loaded directly from lead_master (all rows
where gci_number IS NOT NULL). No separate client table is required.
"""

import logging
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from core.base_filter import BaseFMFilter
from fm1.client_matcher import match_existing_clients
from fm1.deduplicator import find_duplicates

logger = logging.getLogger(__name__)


class FM1Pipeline(BaseFMFilter):

    @property
    def filter_id(self) -> str:
        return "FM1"

    @property
    def filter_name(self) -> str:
        return "Client Match and Deduplication Filter"

    # -------------------------------------------------------------------------
    # Internal helper - load the existing-client subset from lead_master
    # -------------------------------------------------------------------------

    @staticmethod
    def _load_client_data(spark: SparkSession, db: str, table: str) -> DataFrame:
        """
        Read existing-client rows from lead_master.

        Returns rows where gci_number IS NOT NULL with the columns
        needed by the GCI 3-step filter: gci_number, prospect_pco,
        portfolio_owner, entity_owner.
        """
        query = f"""
            SELECT DISTINCT gci_number,
                   prospect_pco,
                   portfolio_owner,
                   entity_owner
            FROM   {db}.{table}
            WHERE  gci_number IS NOT NULL
        """
        logger.info("Loading client data (GCI-populated rows) from %s.%s", db, table)
        df = spark.sql(query)
        count = df.count()
        logger.info("Client data loaded | count=%d", count)
        return df

    # -------------------------------------------------------------------------
    # Main run
    # -------------------------------------------------------------------------

    def run(
        self,
        spark: SparkSession,
        prospect_df: DataFrame,
        **kwargs,
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Execute FM1.

        Returns
        -------
        (filtered_df, clean_df)
        """
        db_cfg = self.config["database"]
        fm1_cfg = self.config["fm1"]

        all_filtered = []

        # -------------------------------------------------------------------------
        # Step 1 - Existing client matching
        # -------------------------------------------------------------------------
        self.logger.info("[FM1] Step 1: Existing client matching")
        client_df = self._load_client_data(
            spark, db_cfg["source_db"], db_cfg["source_table"]
        )
        client_filtered_df, after_client_df = match_existing_clients(
            spark, prospect_df, client_df, fm1_cfg
        )
        if client_filtered_df.count() > 0:
            all_filtered.append(client_filtered_df)

        # -------------------------------------------------------------------------
        # Step 2 - Intra-list and recent-match deduplication
        # -------------------------------------------------------------------------
        self.logger.info("[FM1] Step 2: Duplicate detection")
        dup_filtered_df, clean_df = find_duplicates(
            spark,
            after_client_df,
            fm1_cfg,
            db_cfg["source_db"],
            db_cfg["source_table"],
        )

        if dup_filtered_df.count() > 0:
            all_filtered.append(dup_filtered_df)

        # -------------------------------------------------------------------------
        # Combine filtered records from both steps
        # -------------------------------------------------------------------------
        if all_filtered:
            from functools import reduce
            filtered_df = reduce(DataFrame.union, all_filtered)
        else:
            filtered_df = spark.createDataFrame([], prospect_df.schema)

        self.logger.info(
            "[FM1] Complete | total_filtered=%d | total_clean=%d",
            filtered_df.count(), clean_df.count(),
        )

        return filtered_df, clean_df