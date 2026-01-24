SELECT 
  id,
  json_extract_string(info, '$.produto') AS produto,
  json_extract_string(info, '$.tags[0]') AS tag_principal,
  valor * 1.10 AS valor_reajustado
FROM df_raw;
