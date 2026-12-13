
# Catálogo de UC Functions — Analista de Fundos CVM

> Fronteira governada entre o agente LangGraph e as 9 tabelas Gold.
> O router do agente consulta este catálogo para decidir qual function chamar.
> Última atualização: 2026-09-20 · F2 Parte 1 + Parte 2

## Visão Geral

7 functions parametrizadas organizadas em 3 domínios:
- **Triagem** (screening): 1 function
- **Diagnóstico** (fundo específico): 5 functions
- **Ranking** (comparativo de mercado): 1 function

Regras absolutas do catálogo:
1. O agente NUNCA escreve SQL livre.
2. Toda consulta à Gold passa por uma function deste catálogo.
3. Cada function tem COMMENT descritivo (visível via `DESCRIBE FUNCTION`).
4. LIMIT dinâmico proibido em UC TVFs — use `ROW_NUMBER() + rn <= N`.
5. Fundos inexistentes retornam 0 linhas (NUNCA exceção).

---

## Triagem

### 1. `screen_funds(risco_filter, sharpe_filter)`

**Domínio:** Triagem · **Tabelas Gold:** `gold_cubo_risco_retorno` + `gold_cubo_risco` + `gold_dim_fundo`

**Pergunta-tipo:** "Quais os fundos com risco BAIXO e Sharpe EXCELENTE?"

**Parâmetros:**
| Parâmetro | Tipo | Obrigatório | Valores aceitos |
|---|---|---|---|
| `risco_filter` | STRING | Não | `BAIXO`, `MÉDIO`, `ALTO`, `NULL` (todos) |
| `sharpe_filter` | STRING | Não | `RUIM`, `REGULAR`, `BOM`, `EXCELENTE`, `NULL` (todos) |

**Retorno:** `cnpj_fundo_classe`, `tipo_classe`, `sharpe_252d`, `classificacao_sharpe`, `classificacao_risco` — ordenado por `sharpe_252d DESC NULLS LAST`, limitado a 100 linhas de segurança (cliente aplica `.limit(N)`).

**Dataset dourado:** Q1, Q2, Q3, Q4

**Observações:**
- Sharpes extremos (700+, 200+) ocorrem quando volatilidade ≈ 0 — o rank é válido, mas a magnitude não é comparável entre fundos de liquidez distinta.
- O cliente (agente) aplica o LIMIT final com `df.limit(top_n)`.

---

## Diagnóstico

### 2. `get_fund_metrics(cnpj_input)`

**Domínio:** Diagnóstico · **Tabelas Gold:** `gold_cubo_risco_retorno` + `gold_cubo_risco` + `gold_cubo_rentabilidade`

**Pergunta-tipo:** "Como está o fundo X em termos de risco e retorno?"

**Parâmetros:**
| Parâmetro | Tipo | Obrigatório | Descrição |
|---|---|---|---|
| `cnpj_input` | STRING | Sim | CNPJ de 14 dígitos |

**Retorno:** 1 linha com 10 métricas — `sharpe_252d`, `sortino_252d`, `volatilidade_252d`, `drawdown_maximo_252d`, `drawdown_maximo_historico`, `retorno_252d`, `alpha_252d`, `classificacao_risco`, `classificacao_sharpe`

**Dataset dourado:** Q7 (demo matadora)

**Observações pedagógicas:**
- `sortino_252d = NULL` quando downside deviation ≈ 0 (volatilidade negativa quase inexistente).
- Sharpe negativo + volatilidade quase nula + retorno positivo = caso real de fundo onde a taxa livre de risco superou o retorno (ex: `00017024000153`).

### 3. `get_fund_flow(cnpj_input, meses)`

**Domínio:** Diagnóstico · **Tabela Gold:** `gold_cubo_captacao_pl`

**Pergunta-tipo:** "O fundo X vem sofrendo resgates consistentes?"

**Parâmetros:**
| Parâmetro | Tipo | Obrigatório | Default |
|---|---|---|---|
| `cnpj_input` | STRING | Sim | — |
| `meses` | INT | Não | 12 |

**Retorno:** até N linhas com `ano_mes`, `captacao_liquida_mes`, `flag_captacao_negativa`, `variacao_cotistas_mes` — ordenadas por `ano_mes DESC`.

**Dataset dourado:** Q5

**Observações:**
- `variacao_cotistas_mes = 0` com `flag_captacao_negativa = 'S'` é possível lacuna da fonte (registrar no nó de Síntese).
- LIMIT dinâmico implementado via `ROW_NUMBER() OVER (ORDER BY ano_mes DESC) AS rn` + `WHERE rn <= meses`.

### 4. `get_risk_metrics(cnpj_input)`

**Domínio:** Diagnóstico · **Tabela Gold:** `gold_cubo_risco`

**Pergunta-tipo:** "Qual o pior drawdown histórico do fundo X e quando aconteceu?"

**Parâmetros:** `cnpj_input` (STRING, obrigatório)

**Retorno:** `volatilidade_252d`, `drawdown_maximo_252d`, `drawdown_maximo_historico`, `data_drawdown_maximo`, `var_95_252d`, `classificacao_risco`

**Dataset dourado:** Q6

### 5. `get_rentabilidade(cnpj_input)`

**Domínio:** Diagnóstico · **Tabela Gold:** `gold_cubo_rentabilidade`

**Pergunta-tipo:** "O fundo X bate o benchmark? Com que consistência?"

**Parâmetros:** `cnpj_input` (STRING, obrigatório)

**Retorno:** `retorno_252d`, `alpha_252d`, `benchmark_normalizado`, `consistencia_retorno`

**Dataset dourado:** Q4, Q7

### 6. `get_fii_mensal(cnpj_input, meses)`

**Domínio:** Diagnóstico específico para FIIs · **Tabela Gold:** `gold_cubo_fii_mensal`

**Pergunta-tipo:** "Como está o FII X: DY, VPC, composição?"

**Parâmetros:**
| Parâmetro | Tipo | Default |
|---|---|---|
| `cnpj_input` | STRING | — |
| `meses` | INT | 12 |

**Retorno:** até N linhas com `data_referencia`, `dividend_yield_mes`, `valor_patrimonial_cotas`, `rentabilidade_efetiva_mes`.

**Regra de borda:** fundos que não são FII retornam **0 linhas** (sem exceção). O nó Router deve usar a dimensão do fundo (`gold_dim_fundo.tipo_classe LIKE '%FII%'`) para decidir se chama esta function.

**Dataset dourado:** Q específica de FIIs (evolução do dataset)

---

## Ranking

### 7. `get_comparativo(cnpj_input)`

**Domínio:** Ranking · **Tabela Gold:** `gold_cubo_comparativo`

**Pergunta-tipo:** "Onde o fundo X está no ranking do mercado?"

**Parâmetros:** `cnpj_input` (STRING, obrigatório)

**Retorno:** 1 linha com 4 rankings — `rank_retorno_1a`, `rank_captacao_1a`, `rank_sharpe_1a`, `rank_volatilidade`

**Dataset dourado:** Q3

---

## Padrões Descobertos na Fase 2

### 1. LIMIT vs ROW_NUMBER em UC TVFs

**Problema:** `LIMIT <parametro>` falha com `[INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE]`.

**Solução (duas abordagens):**
```sql
-- Abordagem 1: LIMIT fixo de segurança + slice no cliente (screen_funds)
SELECT ... ORDER BY sharpe_252d DESC NULLS LAST LIMIT 100
-- Cliente aplica df.limit(N)

-- Abordagem 2: ROW_NUMBER + predicado (get_fund_flow, get_fii_mensal)
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (ORDER BY ano_mes DESC) AS rn
  FROM tabela
  WHERE cnpj_fundo_classe = cnpj_input
)
SELECT * FROM ranked WHERE rn <= meses
```

**Regra:** se o parâmetro controla "quantos mais recentes" (histórico), use ROW_NUMBER. Se controla "quantos melhores" (ranking global), use LIMIT fixo + slice no cliente.

### 2. NULL Handling

| Padrão | Interpretação |
|---|---|
| `sortino_252d = NULL` | downside deviation ≈ 0; volatilidade negativa inexistente |
| `variacao_cotistas_mes = 0` + `flag='S'` | lacuna possível da fonte CVM; nó Síntese deve tratar como "dado ausente", não "cotistas estáveis" |
| `alpha_252d = NULL` | benchmark não disponível para aquele fundo |

### 3. Sharpes Extremos

Valores >100 em Sharpe 252d ocorrem em fundos com volatilidade próxima de zero (ex: fundos cambiais, fundos de liquidez diária). O **ranking** entre esses fundos é válido, mas a **magnitude absoluta** não é comparável com fundos de renda variável. A síntese do agente deve explicitar: "entre os fundos de baixíssima volatilidade, este está em Xº".

### 4. Funções de Borda

- **CNPJ inexistente:** retorna 0 linhas, nunca exceção. O agente deve interpretar `df.count() == 0` como "fundo não encontrado no dataset".
- **Fundo não-FII chamando `get_fii_mensal`:** retorna 0 linhas. O Router deve pré-filtrar pela dimensão.

---

## Matriz de Roteamento para o Nó Router (Fase 3)

| Intenção detectada | Functions a chamar | Dataset |
|---|---|---|
| Triagem de fundos por métrica | `screen_funds` | Q1, Q2, Q3, Q4 |
| Diagnóstico completo de 1 fundo | `get_fund_metrics` + `get_fund_flow` + `get_rentabilidade` | Q5, Q7 |
| Risco específico de 1 fundo | `get_risk_metrics` | Q6 |
| Ranking de 1 fundo | `get_comparativo` | Q3 |
| Análise de FII específico | `get_fii_mensal` (só se tipo_classe contém FII) | — |

---

## Grants (a aplicar na Fase 8)

```sql
GRANT EXECUTE ON FUNCTION workspace.case_spark_cvm.screen_funds TO `analista_fundos_sp`;
GRANT EXECUTE ON FUNCTION workspace.case_spark_cvm.get_fund_metrics TO `analista_fundos_sp`;
GRANT EXECUTE ON FUNCTION workspace.case_spark_cvm.get_fund_flow TO `analista_fundos_sp`;
GRANT EXECUTE ON FUNCTION workspace.case_spark_cvm.get_risk_metrics TO `analista_fundos_sp`;
GRANT EXECUTE ON FUNCTION workspace.case_spark_cvm.get_rentabilidade TO `analista_fundos_sp`;
GRANT EXECUTE ON FUNCTION workspace.case_spark_cvm.get_comparativo TO `analista_fundos_sp`;
GRANT EXECUTE ON FUNCTION workspace.case_spark_cvm.get_fii_mensal TO `analista_fundos_sp`;
```

**Princípio:** apenas `EXECUTE` na SP do agente. Sem `SELECT` direto em tabelas Gold, sem `MODIFY` em lugar nenhum.
