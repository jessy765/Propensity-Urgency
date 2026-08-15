"""
registry.py
-----------
Central registry of all active Feature Module (FM) pipelines.

HOW TO ADD A NEW FILTER FM (FM1, FM2, ...)
-----------------------------------------
1. Create a folder fm<N>/ with your filter logic.
2. Implement a class extending BaseFMFilter (see core/base_filter.py).
3. Import it below and append it to FM_FILTER_PIPELINE.

HOW TO REPLACE THE ASSIGNMENT PIPELINE (FM10, ...)
--------------------------------------------------
1. Create a folder fm<N>/ with your assignment logic.
2. Implement a class with .run(spark, prospect_df, me_df) -> (assigned_df, unmatched_df).
3. Import it below and replace FM_ASSIGNMENT_PIPELINE with the new class.

That is the ONLY file that needs to change to activate or swap a pipeline.
"""

from fm1.fm1_pipeline import FM1Pipeline
from fm2.fm2_pipeline import FM2Pipeline
from fm4.fm4_pipeline import FM4Pipeline
from fm10.fm10_pipeline import FM10Pipeline

# -------------------------------------------------------------------------
# FM1/FM2 filter pipeline - runs on READY prospects; order = execution sequence
# -------------------------------------------------------------------------
FM_FILTER_PIPELINE = [
    FM1Pipeline,   # Existing client match + intra-list deduplication
    FM2Pipeline,   # Hierarchy resolution + revenue eligibility
    FM4Pipeline,   # Decline check + accelerated resurfacing (FM9)
]

# -------------------------------------------------------------------------
# ME assignment pipeline - runs on clean prospects after FM1/FM2/FM4 filters.
# Region-only matching: joins prospect.region == me_profile.region.
# -------------------------------------------------------------------------
FM_ASSIGNMENT_PIPELINE = FM10Pipeline  # Swap class here to replace ME routing logic

# -------------------------------------------------------------------------
# Legacy alias so any external code using FM_PIPELINE keeps working
# -------------------------------------------------------------------------
FM_PIPELINE = FM_FILTER_PIPELINE