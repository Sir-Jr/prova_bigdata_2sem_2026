-- Comparação de organização física, consulta 1: filtro de UM mês.
-- Na tabela particionada, o filtro em ano_mes poda as outras partições.
SELECT event_type, COUNT(*) AS eventos, SUM(price) AS receita
FROM {tabela}
WHERE ano_mes = '{mes}'
GROUP BY event_type
ORDER BY event_type
