-- Comparação de organização física, consulta 2: TODO o período, uma coluna.
-- Sem filtro de partição: as duas tabelas devem ler quase o mesmo volume.
SELECT event_type, COUNT(*) AS eventos
FROM {tabela}
GROUP BY event_type
ORDER BY event_type
