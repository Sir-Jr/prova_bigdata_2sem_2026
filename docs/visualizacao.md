# Visualização

Dois gráficos, gerados a partir das saídas dos estágios, na amostra e em
escala. Os dois contam uma única história: **a amostra de 60 eventos engana
quem tira conclusões dela**. As decisões do estágio `viz` estão em
`docs/DECISOES.md`, e as de cada gráfico estão abaixo.

## Por que estas duas perguntas

Antes de escolher o tipo de gráfico, escolhi a pergunta. Descartei duas
candidatas porque a resposta já está no gerador (`gerar_dados.py`) e o
gráfico mostraria só isso:

| Pergunta descartada | Por que descartei |
|---|---|
| "Quais categorias concentram a receita?" (só em escala) | O gerador sorteia a categoria de forma uniforme: as 5 ficam perto de 20% cada. O gráfico só diria "tudo igual" |
| "Em que etapa do funil os clientes param?" | Não há funil no dado: o `event_type` é sorteado com pesos fixos 6:3:1, e nenhuma das 6 compras da amostra tem um `view` anterior do mesmo usuário e produto. A "conversão" seria a razão dos pesos (1/6), igual em todas as categorias (`docs/modelo-dimensional.md` §7) |

As duas perguntas escolhidas têm resposta que só aparece rodando o pipeline
nas duas bases, e que o leitor não deduziria sozinho.

## G1. A participação por categoria na amostra vale para a operação inteira?

![Participação na receita do Top-5, amostra × escala](img/g1_participacao_amostra_escala.png)

**Leitura:** não vale. Na amostra, `livros` tem 48,76% da receita do Top-5,
e só 3 das 5 categorias tiveram compras. Em escala, as 5 categorias ficam
entre 19,66% e 20,20%, quase em partes iguais. Quem decidisse com a amostra
apostaria em `livros` por causa de **2 compras** (das 6 da amostra inteira;
`docs/modelo-dimensional.md` §7).

**Por que barras horizontais agrupadas:**
- **Barras**, porque a pergunta compara magnitudes (porcentagens) entre
  categorias, e o comprimento a partir do zero é a leitura mais precisa.
- **Agrupadas por categoria** (amostra ao lado da escala), porque a
  comparação que importa é a da mesma categoria nas duas bases.
- **Horizontais**, porque os nomes das categorias cabem na horizontal sem
  girar o texto.
- **Não pizza:** comparar ângulos de fatias de ~20% é impreciso, e duas
  pizzas lado a lado (amostra e escala) obrigariam a casar fatias por cor.
- **Não linha:** não há tempo nem ordem entre as categorias.
- **Não só tabela:** a tabela dá os números, mas não mostra de imediato a
  diferença entre as bases. Os números estão escritos em cada barra.

**Escolhas de honestidade:**
- O eixo começa em zero e vai até 60%. A unidade (%) está no eixo e em cada
  rótulo.
- A linha tracejada em 20% marca a divisão igual entre 5 categorias, a
  referência para ler a escala.
- Categoria sem compra na amostra aparece escrita ("sem compras na
  amostra"), e não como uma barra de 0% que pareceria um valor medido.
- A ordem das categorias segue a da escala (maior participação em cima),
  porque a escala é a referência.

**O que é o `pct_share`:** é a participação **dentro do Top-5**
(`revenue / soma das revenue do top_categories.csv × 100`), e não no total
de receitas. Como o gerador tem exatamente 5 categorias, aqui as duas
coincidem. Cada porcentagem é arredondada sozinha, como o contrato manda.
Por isso a soma pode não dar 100: na amostra dá **100,01** (48,76 + 37,42 +
13,83), e em escala dá 100,00. O estágio não força a soma em 100.

## G2. O modelo de conversão é melhor que prever "ninguém converte"?

![Acurácia do modelo × linha de base, amostra × escala](img/g2_modelo_linha_de_base.png)

**Leitura:** não é. Na amostra, a árvore (0,9444) parece melhor que a linha
de base (0,8889), mas a diferença é **um único acerto** em 18 linhas de
teste. Em escala, com 1,5 milhão de linhas de teste, a árvore (0,8112) fica
**9 pontos abaixo** de prever sempre "não converte" (0,9000). As features
não têm sinal sobre a compra, e a árvore decora o treino (análise completa
em `docs/analise.md` §2).

**Por que barras verticais agrupadas:**
- **Barras**, porque a acurácia é uma magnitude, e o eixo a partir do zero
  mostra a proporção real entre os valores.
- **Agrupadas por base**, com o modelo ao lado da linha de base, porque a
  pergunta é "o modelo supera a referência?", e a comparação precisa ficar
  lado a lado em cada base.
- **A linha de base em cinza**, porque é a referência, e não uma segunda
  série de mesmo peso.
- **Não linha:** amostra e escala não são pontos de uma sequência, então
  ligar os dois sugeriria uma tendência que não existe.
- **Não tabela:** os 4 números estão escritos nas barras; o gráfico
  acrescenta a inversão visual entre amostra e escala.

**Escolhas de honestidade:**
- O eixo começa em zero. Com o eixo cortado em 0,8, a diferença de 0,06 na
  amostra pareceria enorme.
- O rótulo de cada grupo traz o tamanho do teste (18 linhas × 1,5 M), que é
  o que explica a diferença de confiança entre as duas bases.

## Cores e acessibilidade

- **Origem das cores:** azul `#257de0` (amostra, modelo) e laranja
  `#f47230` (escala) são as duas primeiras cores da paleta categórica de
  referência da *skill* `dataviz` do Claude Code, o assistente de IA usado
  neste projeto (registro em `docs/USO_DE_IA.md`). O par foi conferido com o
  validador da mesma *skill* (`validate_palette.js "#257de0,#f47230" --mode
  light`), que aprovou a separação para daltonismo (ΔE 26,6 na protanopia) e
  para a visão normal (ΔE 35,2). **Esses ΔE não são verificáveis a partir
  deste repositório**: o validador não está versionado.
- **Contraste, verificável:** pela fórmula de contraste do WCAG 2.x contra o
  branco, o azul dá 4,13:1, o laranja 2,88:1 e o cinza `#9c9c9c` (linha de
  base) 2,75:1. Os dois últimos ficam abaixo de 3:1. Por isso **todo valor
  está escrito** junto da barra, e cada série tem legenda: a identificação
  nunca depende só da cor. Os textos usam `#191919` (17,58:1) e `#666666`
  (5,74:1).

## Como os gráficos são gerados

Os gráficos são **documentação**, gerados uma vez, e **não** fazem parte do
pipeline nem da imagem da prova. O matplotlib não está no `requirements.txt`
da prova, e acrescentá-lo ao `Dockerfile` da raiz mudaria o ambiente pedido
(README, "Ambiente de execução"). Os arquivos ficam em `scripts/graficos/`:

| Arquivo | Papel |
|---|---|
| `coletar.py` | Passo 1, na **imagem da prova**: roda `sql → dw → viz` e a divisão do `ml` na amostra e na escala, e grava `dados_graficos.csv` |
| `dados_graficos.csv` | Os 12 números dos gráficos, versionados: permitem regerar os PNG sem a escala |
| `graficos.py` | Passo 2, na **imagem dos gráficos**: lê o CSV e grava os PNG em `docs/img/` |
| `Dockerfile` | Imagem dos gráficos. Fica fora da raiz para a correção não construí-la |
| `requirements.txt` | Todas as dependências, inclusive as transitivas (`pip freeze`), com versão fixa |

**Reprodutibilidade:**
- a imagem base é fixada por **digest**;
- as dependências estão todas fixadas;
- a fonte é a DejaVu Sans **embutida no matplotlib**, e não uma fonte do
  sistema (o script confere o arquivo escolhido);
- o PNG sai sem o metadado de versão.

Duas gerações seguidas deram PNG idênticos:

| Arquivo | sha256 |
|---|---|
| `docs/img/g1_participacao_amostra_escala.png` | `497d82a3ce08049c566692e7b4573f1d5b435f6823752723ea8a007534e0dfc3` |
| `docs/img/g2_modelo_linha_de_base.png` | `7baae47dd84e07c3dda7d35e940a7d311a9cc9ee92b7fa2b91042684b51beacb` |

**Comandos** (na raiz do projeto):

```bash
# 0. Dados em escala (não versionados; ~35 s). O features.parquet vem do B7
#    (comando em docs/analise.md §7).
docker run --rm --network none --user "$(id -u):$(id -g)" \
  -v "$PWD/aws-lab/data/escala:/saida" mercadofacil \
  python gerar_dados.py --modo escala --seed 42 --saida /saida \
  --formatos events.parquet products.parquet

# 1. Coleta, na imagem da prova (como root: o Spark não sobe com um UID sem
#    entrada no /etc/passwd; o chown devolve o CSV ao seu usuário)
docker run --rm --network none -e PYTHONPATH=src -e DONO="$(id -u):$(id -g)" \
  -v "$PWD:/app" -w /app -v "$PWD/aws-lab/data/escala:/escala:ro" mercadofacil \
  bash -c 'python scripts/graficos/coletar.py --amostra data/amostra --escala /escala \
           && chown "$DONO" scripts/graficos/dados_graficos.csv'

# 2. Gráficos, na imagem dos gráficos (o build precisa de rede uma vez)
docker build -t mercadofacil-graficos scripts/graficos
docker run --rm --network none --user "$(id -u):$(id -g)" -v "$PWD:/app" -w /app \
  mercadofacil-graficos python scripts/graficos/graficos.py
sha256sum docs/img/g1_participacao_amostra_escala.png docs/img/g2_modelo_linha_de_base.png
```

**Limitações:**
- A imagem base fixada por digest pode deixar de existir no Docker Hub
  depois de anos. Nesse caso, a tag `python:3.10-slim-bookworm` com as
  mesmas dependências deve dar o mesmo PNG, mas isso não está garantido.
- O passo 1 depende dos dados em escala. Sem eles, o `dados_graficos.csv`
  versionado basta para o passo 2.
