-- Segunda tabela gold: receita mensal por categoria (últimos 12 meses do dataset).
SELECT ano_mes, category, revenue, compras, ticket_medio
FROM receita_mensal_por_categoria
ORDER BY ano_mes DESC, category
LIMIT 60
