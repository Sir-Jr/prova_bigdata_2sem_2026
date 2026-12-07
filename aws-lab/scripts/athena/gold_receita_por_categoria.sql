-- Evidência 5: a gold de receita por categoria (mesma regra do estágio sql).
SELECT category, revenue, compras
FROM receita_por_categoria
ORDER BY revenue DESC
