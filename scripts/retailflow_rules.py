"""Shared RetailFlow business rules for both Lambda paths.

The batch path (``build_gold_ml.py``) and the speed path
(``stream_stock_alerts.py``) import these Spark Column expressions so that
stockout risk and alert levels are computed identically. This is the
mitigation described in the project proposal for the Lambda architecture's
main limitation: business logic duplicated across the two paths.

The rules are pure Column expressions (no Python UDFs), so executors do not
need to import this module.
"""

from typing import Union

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import col, greatest, lit, when


FORECAST_HORIZON_DAYS = 7
# Stock covering fewer than this many days of forecast demand is critical.
CRITICAL_COVER_DAYS = 2.0

ALERT_OUT_OF_STOCK = "OUT_OF_STOCK"
ALERT_CRITICAL = "CRITICAL"
ALERT_WARNING = "WARNING"
ALERT_OK = "OK"
ALERT_NO_FORECAST = "NO_FORECAST"

# Levels that require replenishment action, most urgent first.
ACTIONABLE_ALERT_LEVELS = (ALERT_OUT_OF_STOCK, ALERT_CRITICAL, ALERT_WARNING)

ColumnOrName = Union[Column, str]


def _column(value: ColumnOrName) -> Column:
    return col(value) if isinstance(value, str) else value


def _horizon(value: Union[Column, int, float]) -> Column:
    return value if isinstance(value, Column) else lit(float(value))


def predicted_shortage_units(stock: ColumnOrName, forecast: ColumnOrName) -> Column:
    """Units missing to cover the forecast horizon (never negative)."""
    return greatest(lit(0), _column(forecast) - _column(stock))


def stockout_risk(stock: ColumnOrName, forecast: ColumnOrName) -> Column:
    """True when current stock does not cover forecast demand."""
    return _column(stock) < _column(forecast)


def days_of_cover(
    stock: ColumnOrName,
    forecast: ColumnOrName,
    horizon_days: Union[Column, int, float] = FORECAST_HORIZON_DAYS,
) -> Column:
    """Days of forecast demand covered by current stock; null without demand."""
    forecast_column = _column(forecast)
    return when(
        forecast_column > 0,
        _column(stock).cast("double")
        * _horizon(horizon_days).cast("double")
        / forecast_column.cast("double"),
    )


def alert_level(
    stock: ColumnOrName,
    forecast: ColumnOrName,
    horizon_days: Union[Column, int, float] = FORECAST_HORIZON_DAYS,
) -> Column:
    """Replenishment alert level for one product/store.

    OUT_OF_STOCK  stock is zero (an observed fact, independent of forecast)
    NO_FORECAST   no batch-layer forecast is available for this product/store
    CRITICAL      stock covers fewer than CRITICAL_COVER_DAYS of demand
    WARNING       stock will run out before the end of the forecast horizon
    OK            stock covers the whole horizon
    """
    stock_column = _column(stock)
    forecast_column = _column(forecast)
    critical_threshold = (
        forecast_column.cast("double")
        * lit(CRITICAL_COVER_DAYS)
        / _horizon(horizon_days).cast("double")
    )
    return (
        when(stock_column <= 0, lit(ALERT_OUT_OF_STOCK))
        .when(forecast_column.isNull(), lit(ALERT_NO_FORECAST))
        .when(stock_column < critical_threshold, lit(ALERT_CRITICAL))
        .when(stockout_risk(stock_column, forecast_column), lit(ALERT_WARNING))
        .otherwise(lit(ALERT_OK))
    )


def apply_stock_risk_rules(
    frame: DataFrame,
    stock_column: str = "stock_quantity",
    forecast_column: str = "forecast_units_7d",
    horizon_days: Union[Column, int, float] = FORECAST_HORIZON_DAYS,
) -> DataFrame:
    """Add shortage, risk, cover and alert-level columns to a stock frame."""
    return (
        frame.withColumn(
            "predicted_shortage_units",
            predicted_shortage_units(stock_column, forecast_column),
        )
        .withColumn("stockout_risk", stockout_risk(stock_column, forecast_column))
        .withColumn(
            "days_of_cover",
            days_of_cover(stock_column, forecast_column, horizon_days),
        )
        .withColumn(
            "alert_level",
            alert_level(stock_column, forecast_column, horizon_days),
        )
    )
