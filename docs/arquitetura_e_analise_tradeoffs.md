# Arquitetura de Dados, Modelagem Comparada e Analise de Trade-offs

Este documento detalha as diferencas estruturais entre o modelo relacional (**PostgreSQL 16**) e o modelo orientado a familias de colunas (**Apache Cassandra 4.1**) adotados no benchmark com **5.332.914 voos comerciais**.

---

## 1. Contraste Visual das Modelagens

### 1.1 PostgreSQL — Modelo Relacional Normalizado (3 Tabelas)
Foco em integridade referencial, ausencia de redundancia e flexibilidade de consulta via `JOIN` e indices B-Tree:

```mermaid
erDiagram
    AIRLINES {
        varchar iata_code PK
        varchar airline
    }
    AIRPORTS {
        varchar iata_code PK
        varchar airport
        varchar city
        varchar state
        numeric latitude
        numeric longitude
    }
    FLIGHTS {
        int id PK
        int year
        int month
        int day
        varchar airline FK
        varchar origin_airport FK
        varchar destination_airport FK
        int departure_delay
        int arrival_delay
        int cancelled
    }

    AIRLINES ||--o{ FLIGHTS : "opera"
    AIRPORTS ||--o{ FLIGHTS : "origem / destino"