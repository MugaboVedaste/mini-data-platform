"""Apply the Pandera schemas and split rows into valid and rejected."""

import pandas as pd
import pandera.pandas as pa

from sales_etl.schemas import CleanSalesSchema, RawSalesSchema


def validate_raw(raw: pd.DataFrame) -> pd.DataFrame:
    """Fail fast if the file itself is broken (e.g. missing columns)."""
    return RawSalesSchema.validate(raw)


def split_valid_invalid(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Validate every row against CleanSalesSchema.

    Returns (valid_rows, rejected_rows). Rejected rows get an extra
    `rejection_reason` column listing every check they failed.
    """
    try:
        valid = CleanSalesSchema.validate(df, lazy=True)  # lazy = collect ALL errors
        return valid, df.iloc[0:0].assign(rejection_reason=pd.Series(dtype=str))
    except pa.errors.SchemaErrors as err:
        failures = err.failure_cases

        # Errors that are not tied to a row (e.g. a missing column) mean the
        # whole batch is broken, so re-raise instead of quarantining rows.
        if failures["index"].isna().any():
            raise

        # Whole-row checks are reported once per column; label them "row" instead
        is_row_check = failures["schema_context"].eq("DataFrameSchema")
        target = failures["column"].where(~is_row_check, "row").fillna("row")
        reasons = (
            failures.assign(reason=target + ": " + failures["check"].astype(str))
            .groupby("index")["reason"]
            .apply(lambda r: "; ".join(sorted(set(r))))
        )

        bad_index = reasons.index.astype(int)
        rejected = df.loc[bad_index].assign(rejection_reason=reasons.values)
        valid = CleanSalesSchema.validate(df.drop(index=bad_index))
        return valid, rejected
