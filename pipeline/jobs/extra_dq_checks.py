"""Tarefa 3 do Lakeflow Job: checagens extras de qualidade (nível de tabela/negócio) na Gold.

Diferente das Expectations do Lakeflow (que validam linha a linha), esta tarefa valida
invariantes agregados após a atualização da camada Gold:
  1. Unicidade de order_id na fct_orders (zero duplicatas / zero fan-out)
  2. Reconciliação financeira de GMV entre Silver e Gold (tolerância <= R$ 0,05)
  3. Volume mínimo de pedidos no dia mais recente (detecta carga parcial/truncada)
"""

from __future__ import annotations

from pyspark.sql import SparkSession

MIN_DAILY_ORDERS = 50
GMV_TOLERANCE_BRL = 0.05


def run_gold_dq_checks(spark: SparkSession) -> None:
    failures: list[str] = []

    # Check 1: Unicidade de order_id na fct_orders
    dup_row = spark.sql(
        """
        SELECT
          COUNT(*)                 AS total_rows,
          COUNT(DISTINCT order_id) AS distinct_orders
        FROM workspace.olist_gold.fct_orders
        """
    ).first()
    if dup_row["total_rows"] != dup_row["distinct_orders"]:
        failures.append(
            f"[DUPLICIDADE] fct_orders tem {dup_row['total_rows']} linhas para "
            f"{dup_row['distinct_orders']} order_ids distintos."
        )
    else:
        print(f"[OK] Check 1 (Unicidade fct_orders): {dup_row['total_rows']} pedidos únicos.")

    # Check 2: Reconciliação de GMV (Silver vs Gold KPIs)
    recon_row = spark.sql(
        """
        WITH slv AS (
          SELECT ROUND(SUM(i.price), 2) AS gmv_silver
          FROM workspace.olist_silver.slv_order_items i
          INNER JOIN workspace.olist_silver.slv_orders o
            ON i.order_id = o.order_id
          WHERE o.order_status NOT IN ('canceled', 'unavailable')
        ),
        gld AS (
          SELECT ROUND(SUM(gmv_brl), 2) AS gmv_gold
          FROM workspace.olist_gold.gld_growth_kpis_daily
        )
        SELECT slv.gmv_silver, gld.gmv_gold, ABS(slv.gmv_silver - gld.gmv_gold) AS diff_brl
        FROM slv CROSS JOIN gld
        """
    ).first()
    diff = float(recon_row["diff_brl"] or 0.0)
    if diff > GMV_TOLERANCE_BRL:
        failures.append(
            f"[RECONCILIAÇÃO GMV] Divergência de R$ {diff:.2f} "
            f"(Silver={recon_row['gmv_silver']}, Gold={recon_row['gmv_gold']})."
        )
    else:
        print(
            f"[OK] Check 2 (Reconciliação GMV): Silver=R$ {recon_row['gmv_silver']:.2f} | "
            f"Gold=R$ {recon_row['gmv_gold']:.2f} (diff=R$ {diff:.2f})."
        )

    # Check 3: Freshness e volume mínimo no último dia carregado
    latest_row = spark.sql(
        """
        SELECT order_date, orders_count, gmv_brl, avg_ticket_brl, delay_rate, avg_review_score
        FROM workspace.olist_gold.gld_growth_kpis_daily
        ORDER BY order_date DESC
        LIMIT 1
        """
    ).first()
    if latest_row is None:
        failures.append("[VOLUME] gld_growth_kpis_daily está vazia.")
    elif latest_row["orders_count"] < MIN_DAILY_ORDERS:
        failures.append(
            f"[VOLUME BAIXO] Dia {latest_row['order_date']} teve apenas "
            f"{latest_row['orders_count']} pedidos (mínimo esperado: {MIN_DAILY_ORDERS})."
        )
    else:
        print(
            f"[OK] Check 3 (Freshness/Volume): último dia={latest_row['order_date']} | "
            f"pedidos={latest_row['orders_count']} | GMV=R$ {latest_row['gmv_brl']:.2f} | "
            f"ticket=R$ {latest_row['avg_ticket_brl']:.2f} | atraso={latest_row['delay_rate']:.2%} | "
            f"nota={latest_row['avg_review_score']:.2f}"
        )

    if failures:
        report = "\n".join(failures)
        raise RuntimeError(f"Checagens extras de qualidade na Gold falharam:\n{report}")

    print("\n[SUCESSO] Todas as checagens extras de qualidade na camada Gold passaram!")


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    run_gold_dq_checks(spark)


if __name__ == "__main__":
    main()
