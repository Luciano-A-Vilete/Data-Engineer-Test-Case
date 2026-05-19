-- ============================================================================
-- 04_consultas.sql  —  As tres consultas solicitadas
-- ----------------------------------------------------------------------------
-- Leem dos marts da Gold. Como os marts ja estao pre-agregados e ordenados,
-- as consultas finais sao triviais - essa e a recompensa do design Medallion.
-- ============================================================================

-- a) Quais sao as 5 operadoras com maior numero de beneficiarios ativos?
SELECT nm_operadora, qt_beneficiarios_ativos
FROM act_digital.gold.top5_operadoras
ORDER BY qt_beneficiarios_ativos DESC;

-- b) Qual e a faixa etaria com mais beneficiarios e quantos sao?
SELECT de_faixa_etaria, qt_beneficiarios_ativos
FROM act_digital.gold.faixa_etaria_ranking
ORDER BY qt_beneficiarios_ativos DESC
LIMIT 1;

-- c) Liste, de forma decrescente, a quantidade de beneficiarios por municipio.
SELECT nm_municipio, qt_beneficiarios_ativos
FROM act_digital.gold.beneficiarios_por_municipio
ORDER BY qt_beneficiarios_ativos DESC;
