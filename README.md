# ⚡ Benchmark SQL vs. NoSQL em Big Data: Apache Cassandra vs. PostgreSQL

Projeto experimental desenvolvido na disciplina **DS340 — Banco de Dados 3 (UFPR)** para avaliar comparativamente o desempenho, a escalabilidade, o custo de modelagem e o consumo de recursos entre um banco relacional (**PostgreSQL 16**) e um banco NoSQL orientado a famílias de colunas (**Apache Cassandra 4.1**) utilizando uma base real de **5,33 milhões de voos comerciais**.

---

## 🏗️ Arquitetura e Fluxo Experimental

Os ambientes foram provisionados em contêineres **Docker** e orquestrados via scripts **Python** para automação de carga, execução de consultas, testes de concorrência e telemetria de hardware:

```text
[Kaggle Dataset: 5.819.079 registros (592,43 MB)]
                     │
                     ▼ (Limpeza & Validação em Python)
      [5.332.914 voos comerciais válidos]
               │               │
      (COPY em lote)    (Ingestão paralela)
               ▼               ▼
       [PostgreSQL 16]   [Apache Cassandra 4.1]
       (3 Tabelas SQL)   (9 Tabelas CQL Desnormalizadas)
               │               │
               └───────┬───────┘
                       ▼
   [Benchmark Python: Latência P50/P95/P99, Concorrência (1, 4, 8) e Docker Stats]