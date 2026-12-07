# Análise dos resultados: modelo de conversão e sentimento

Este documento analisa as saídas dos estágios `ml` e `nlp`: os resultados
na amostra e em escala, a avaliação crítica do modelo contra uma linha de
base, o vazamento de `event_type_idx`, a relação entre o sentimento
calculado e o `rating`, as limitações da abordagem de sentimento e o que eu
melhoraria. As decisões de implementação estão em `docs/DECISOES.md`
(seções ML e NLP). A seção 7, "Como reproduzir", traz os comandos que
geram cada número; os tempos e a memória dependem da máquina.

## 1. Resultados

| Estágio | Medida | Amostra (`data/amostra/`) | Escala (`aws-lab/data/escala/`) |
|---|---|---|---|
| `ml` | linhas em `features.parquet` | 60 (54 com `converteu=0`, 6 com `1`) | 5.000.000 (4.499.662 com `0`, 500.338 com `1`: 10,0%) |
| `ml` | treino / teste | 42 / 18 (2 positivos no teste) | 3.500.000 / 1.500.000 (149.927 positivos no teste) |
| `ml` | `accuracy` (saída do estágio) | **0.9444** | **0.8112** |
| `ml` | linha de base "sempre 0" no mesmo teste | 0.8889 | 0.9000 (1.350.073 / 1.500.000) |
| `ml` | tempo do estágio e pico de memória (seção 7, passo 4) | ~0,9 s, 175 MiB | ~40 s, 2,4 GiB |
| `nlp` | reviews | 15 | 1.250.000 |
| `nlp` | `sentiment_counts` | `neg` 10, `neu` 3, `pos` 2 | `neg` 416.584, `neu` 416.760, `pos` 416.656 |
| `nlp` | tempo do estágio e pico de memória (seção 7, passo 4) | ~0,1 s, 19 MiB | ~12 s, 354 MiB |

Os tempos contam só a execução do estágio, sem a partida do Python e da
imagem. Com o `./run.sh` inteiro, medido com `time`, o `ml` leva ~1,1 s e
o `nlp` ~0,2 s na amostra (`docs/DECISOES.md`).
Os arquivos em escala foram gerados com o mesmo gerador e a mesma semente
da amostra, em ~42 s no container (41,6 s e 42,2 s em duas gerações). Os arquivos não são versionados: o
comando e os sha256 completos estão na seção 7.

## 2. Avaliação crítica do modelo

### 2.1 Linha de base escolhida: a classe majoritária

A linha de base é **prever sempre a classe mais frequente no treino**
(`converteu = 0`). Escolhi essa porque as classes são muito desbalanceadas:
10% de conversões na amostra (6 de 60). Um modelo que não aprende nada já
acerta cerca de 90% só dizendo "não converte". Qualquer acurácia precisa
ser lida contra esse piso, e não contra 50%. A alternativa de uma regra
simples sobre uma feature (ex.: "converte se `price_ratio` < 1") exigiria
escolher um limiar olhando os dados de teste, o que contamina a
comparação.

### 2.2 Na amostra, o modelo não se distingue da linha de base

| | Acertos no teste (18) | Acurácia |
|---|---|---|
| Árvore do contrato | 17 | 0.9444 |
| Sempre 0 | 16 | 0.8889 |

**Um único exemplo** separa os dois. A matriz de confusão mostra o que a
acurácia esconde:

| | previsto 0 | previsto 1 |
|---|---|---|
| **real 0** | 16 | 0 |
| **real 1** | 1 | 1 |

Para a classe que interessa ao negócio (conversão), a precisão é 1,0, o
recall é 0,5 e o F1 é 0,67. O modelo achou **1 de 2** conversões, e a
estimativa vem de dois casos.

A divisão do contrato (`random_state=42`) é uma entre muitas. Mantive a
árvore e mudei só a semente da divisão:

| Semente da divisão | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 |
|---|---|---|---|---|---|---|---|---|---|---|
| Árvore | 0.9444 | 0.9444 | 0.8889 | 0.8889 | 0.6667 | 0.7778 | 0.8333 | 0.8333 | 0.7778 | 0.8889 |
| Sempre 0 | 1.0 | 0.9444 | 0.8889 | 0.9444 | 1.0 | 0.8333 | 0.8889 | 0.8889 | 0.8889 | 0.8889 |
| Positivos no teste | 0 | 1 | 2 | 1 | 0 | 3 | 2 | 2 | 2 | 2 |

Em **nenhuma** das 10 sementes a árvore supera a linha de base: empata em
3 e perde em 7. Só a semente 42 do contrato fica acima, por um exemplo.
Inverter a ordem das linhas do arquivo leva a acurácia de 0.9444 a 0.8333
(medido no B7).

**Conclusão na amostra:** a acurácia de 0.9444 **não** mostra que o modelo
aprendeu a prever conversão. Ela está dentro da variação da divisão e não
supera de forma consistente a regra "ninguém converte". Com 60 linhas e 6
positivos, a amostra não basta para separar sinal de acaso. A árvore
acerta 100% do **treino** (profundidade 4, 7 folhas) e 94% do teste: o
sobreajuste já aparece aqui, e em escala (seção 2.3) fica evidente.

### 2.3 Em escala

Com 1,5 milhão de linhas no teste, o ruído da divisão some, e o resultado
fica claro: **a árvore é pior que a linha de base**.

| | Acurácia no teste |
|---|---|
| Árvore do contrato | 0.8112 |
| Sempre 0 | 0.9000 |

| | previsto 0 | previsto 1 |
|---|---|---|
| **real 0** | 1.200.281 | 149.792 |
| **real 1** | 133.479 | 16.448 |

- **Classe 1:** precisão 0,099, recall 0,110 e F1 0,104. A precisão é
  praticamente a taxa de conversão da base (10,0%). Um alerta do modelo
  acerta tanto quanto sortear eventos ao acaso.
- **Sobreajuste:** a acurácia no **treino** é 0,9995. A árvore, sem limite
  de profundidade, chega a 143 níveis e 644.969 folhas. Ela decora o treino
  (`price` tem 53.987 valores distintos) e erra no teste, porque não há
  padrão a generalizar.
- **Leitura:** a acurácia de 0,8112 parece razoável isolada, mas está 9
  pontos **abaixo** de não prever nada. É o caso que a linha de base existe
  para mostrar.

### 2.4 Por que as features não bastam

O gerador cria as três features sem relação com a compra
(`gerar_dados.py`, `derivar_features`): `user_bucket` é `user_id % 10`,
`price` é o preço do evento e `price_ratio` é esse preço dividido pelo de
catálogo. Em `_montar_events`, o `event_type` é sorteado com pesos fixos
(`rnd.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS)`), sem depender do
usuário, do produto nem do preço, que é o preço de catálogo × um fator
sorteado entre 0,9 e 1,1. Nada nas features depende de o evento ser
compra. O resultado esperado é um modelo que não supera a linha de base,
e foi o que a escala mostrou: os dados não têm sinal para encontrar.

## 3. Por que `event_type_idx` não pode ser feature

**É vazamento de alvo (target leakage):** a coluna é o próprio rótulo
escrito de outra forma, e só é conhecida no mesmo instante do resultado.

1. **Pela definição** (`gerar_dados.py`, linhas 310 a 312): `event_type_idx`
   é a posição do `event_type` em `("view", "add_to_cart", "purchase")`, e
   `converteu = 1` se e só se `event_type == "purchase"`. Logo,
   `event_type_idx == 2` equivale a `converteu == 1`.
2. **Nos dados** (amostra, 60 linhas):

   | `event_type_idx` | `converteu = 0` | `converteu = 1` |
   |---|---|---|
   | 0 (`view`) | 40 | 0 |
   | 1 (`add_to_cart`) | 14 | 0 |
   | 2 (`purchase`) | 0 | 6 |

3. **No modelo** (mesma configuração do contrato):

   | Features | Acurácia |
   |---|---|
   | `price`, `price_ratio`, `user_bucket` (contrato) | 0.9444 |
   | as 3 + `event_type_idx` | **1.0** |
   | só `event_type_idx` | **1.0** |

Com a coluna, o modelo acerta tudo porque lê a resposta. Em produção, para
prever se um evento vai virar compra, o tipo do evento ainda não existe
como `purchase` no momento da previsão. Quando existe, a pergunta já foi
respondida. Uma acurácia de 1.0 com essa coluna mediria a cópia do
rótulo, e não a capacidade de prever.

O teste `tests/test_ml.py::test_event_type_idx_vaza_o_rotulo` verifica os
itens 2 e 3 a cada execução da suíte. O estágio monta X a partir de uma
lista fixa (`FEATURES`), e outro teste espia as colunas que chegam ao
`train_test_split`.

## 4. Sentimento calculado × `rating`

Na amostra, cruzando `sentiment.csv` com o `rating` de `reviews.jsonl`:

| `sentiment` | `rating` 1 | 2 | 3 | 4 | 5 | Média |
|---|---|---|---|---|---|---|
| `neg` | 5 | 5 | 0 | 0 | 0 | 1,5 |
| `neu` | 0 | 0 | 3 | 0 | 0 | 3,0 |
| `pos` | 0 | 0 | 0 | 2 | 0 | 4,0 |

A separação é perfeita: todo `neg` tem nota 1 ou 2, todo `neu` tem nota 3 e
todo `pos` tem nota 4. A correlação de Spearman entre o sentimento
(−1, 0, 1) e o `rating` é 0,87; não chega a 1 só por causa dos empates.

Em escala (1.250.000 reviews), o padrão se repete:

| `sentiment` | `rating` 1 | 2 | 3 | 4 | 5 | Média |
|---|---|---|---|---|---|---|
| `neg` | 207.701 | 208.883 | 0 | 0 | 0 | 1,5 |
| `neu` | 0 | 0 | 416.760 | 0 | 0 | 3,0 |
| `pos` | 0 | 0 | 0 | 208.363 | 208.293 | 4,5 |

Nenhuma review tem sentimento e nota em conflito, e a correlação de
Spearman é 0,97. As 1,25 milhão de reviews usam só 9 textos distintos.

**Essa relação existe por construção, e não por mérito do léxico.** O
gerador escolhe cada review de um vocabulário fixo de 9 frases, cada uma
com um sentimento (`REVIEW_VOCAB`), e sorteia o `rating` a partir desse
sentimento: `pos` dá 4 ou 5, `neg` dá 1 ou 2 e `neu` dá 3
(`gerar_dados.py`, `_montar_reviews`). O léxico do contrato classifica as 9
frases igual ao rótulo do gerador. Por isso a concordância com o `rating`
é total. Com texto real, escrito por clientes, essa concordância não se
repetiria. Correlação aqui não indica que o léxico "entende" a opinião: os
dois lados vêm da mesma regra.

## 5. Limitações da abordagem de sentimento

| Limitação | Exemplo | Efeito |
|---|---|---|
| Negação não tratada | `"pessimo quebrou rapido nao recomendo"`: o `recomendo` negado conta como positivo | Sai `neg` só porque há 3 negativos; `"nao gostei"` sai `neu` |
| Intensificador conta como opinião | `"muito ruim"`: `muito` é positivo | `neu` em vez de `neg` |
| Flexão | `rapido` não casa com `rapida` | Palavras do mesmo sentido não contam |
| Casamento exato (sem normalizar) | `"Ótima!"`, `"não"` | Não casam com `otima` e `nao`; o estágio avisa no log quantos tokens casariam |
| Ironia e contexto | `"ótimo, quebrou no primeiro dia"` | Fica `pos` ou `neu` |
| Léxico pequeno e fixo | 14 positivos e 9 negativos | Textos fora do vocabulário ficam `neu`; o `neu` mistura "neutro" com "não reconhecido" |
| `text` ausente ou nulo | Review sem texto | Fica `neu` com 0 tokens, igual a um texto vazio; só o log distingue |

## 6. O que eu melhoraria

1. **Modelo:**
   - Reportar precisão, recall e F1 da classe 1 junto com a acurácia.
   - Usar validação cruzada estratificada em vez de uma divisão única.
   - Limitar a profundidade da árvore (`max_depth`) para não decorar o
     treino.
   - Principalmente, buscar features com sinal de comportamento anterior
     ao evento: compras anteriores do usuário, visualizações do produto na
     sessão, tempo desde o último `add_to_cart`. Todas precisam ser
     calculadas com dados **anteriores** ao evento, para não reintroduzir
     o vazamento.
2. **Sentimento:**
   - Normalizar o texto na camada silver (B11), antes do estágio, para que
     contagem e casamento continuem sobre o mesmo token.
   - Tratar negação numa janela curta (`nao` inverte o próximo termo).
   - Lematizar ("rapido" e "rapida").
   - Tirar os intensificadores (`muito`, `super`, `bastante`) do léxico e
     usá-los como multiplicadores.
   - Com o `rating` como rótulo, treinar um classificador com TF-IDF e
     medir a concordância num conjunto de teste, com texto real.

## 7. Como reproduzir

Tudo roda no container, sem rede. Os números das seções 1 a 4 saem dos
comandos abaixo. Os tempos e a memória (seção 1) dependem da máquina e
foram medidos com o último comando desta seção. A contagem do léxico (14
positivos e 9 negativos, seção 5) é a lista do README.

**1. Imagem e saídas dos estágios na amostra** (o log traz treino, teste e a
linha de base):

```bash
docker build -t mercadofacil .
docker run --rm --network none mercadofacil bash -c '
  ./run.sh ml  --input data/amostra --output /tmp/ml_metrics.json && cat /tmp/ml_metrics.json
  ./run.sh nlp --input data/amostra --output /tmp/sentiment.csv  && cat /tmp/sentiment.csv'
docker run --rm --network none mercadofacil python -m pytest -q tests/test_ml.py -k vaza
```

**2. Dados em escala** (não versionados: `aws-lab/data/` está no
`.gitignore`; o `events.jsonl` foi gerado no B3). Este comando gera os
arquivos e mede o tempo da geração:

```bash
docker run --rm --network none --user "$(id -u):$(id -g)" \
  -v "$PWD/aws-lab/data/escala:/saida" mercadofacil bash -c 'TIMEFORMAT="geração: %R s"; time \
  python gerar_dados.py --modo escala --seed 42 --saida /saida --formatos features.parquet reviews.jsonl'

sha256sum aws-lab/data/escala/features.parquet aws-lab/data/escala/reviews.jsonl
# e9dcde60d458070127cf0b6a8abbc8f7cd07b35bbda4812f52e923a311d63824  features.parquet
# 3d462788ea1daef735ddc0127cd9a7a03187c179efa92725dfe285d6f1aca884  reviews.jsonl
```

**3. Script de análise** (seções 1 a 4). Grave o script e rode-o sobre a
amostra e sobre a escala. As sementes da divisão (seção 2.2) só rodam na
amostra:

```bash
cat > /tmp/analise_b7.py <<'EOF'
"""Números do docs/analise.md para um diretório com features.parquet e reviews.jsonl."""
import sys
from pathlib import Path

import pandas as pd
from sklearn.metrics import accuracy_score, confusion_matrix, f1_score, precision_score, recall_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

from mercadofacil.estagios import nlp

base = Path(sys.argv[1])
df = pd.read_parquet(base / "features.parquet")
X, y = df[["price", "price_ratio", "user_bucket"]], df["converteu"]
print("linhas", len(df), "| converteu=1:", int(y.sum()), f"({y.mean():.1%})")
print(pd.crosstab(df["event_type_idx"], y))                                   # seção 3

def dividir(colunas, semente=42):
    return train_test_split(df[colunas], y, test_size=0.3, random_state=semente, shuffle=True)

xtr, xte, ytr, yte = dividir(list(X.columns))
arvore = DecisionTreeClassifier(random_state=42).fit(xtr, ytr)
previsto = arvore.predict(xte)
maioria = int(ytr.mode().min())
print("treino", len(ytr), "| teste", len(yte), "| positivos no teste", int(yte.sum()))
print("acurácia", round(accuracy_score(yte, previsto), 4),
      "| sempre", maioria, round(accuracy_score(yte, [maioria] * len(yte)), 4))
print("matriz [[VN, FP], [FN, VP]]", confusion_matrix(yte, previsto).tolist())  # 2.2 e 2.3
print("classe 1: precisão %.3f, recall %.3f, F1 %.3f" % (
    precision_score(yte, previsto), recall_score(yte, previsto), f1_score(yte, previsto)))
print("acurácia no treino", round(accuracy_score(ytr, arvore.predict(xtr)), 4),
      "| profundidade", arvore.get_depth(), "| folhas", arvore.get_n_leaves(),
      "| price distintos", df["price"].nunique())                             # 2.3
for colunas in (list(X.columns) + ["event_type_idx"], ["event_type_idx"]):      # seção 3
    a, b, c, d = dividir(colunas)
    print("com", colunas, round(accuracy_score(d, DecisionTreeClassifier(random_state=42).fit(a, c).predict(b)), 4))
if len(df) < 1000:                                                              # 2.2
    for semente in range(10):
        a, b, c, d = dividir(list(X.columns), semente)
        acc = accuracy_score(d, DecisionTreeClassifier(random_state=42).fit(a, c).predict(b))
        print("semente", semente, round(acc, 4), "| sempre 0", round(accuracy_score(d, [0] * len(d)), 4),
              "| positivos", int(d.sum()))

with open(base / "reviews.jsonl", encoding="utf-8") as linhas:                 # seção 4
    saida = pd.DataFrame(nlp.analisar(linhas))
reviews = pd.read_json(base / "reviews.jsonl", lines=True, dtype={"review_id": str})
juntos = reviews.merge(saida, on="review_id", validate="one_to_one")
assert len(juntos) == len(reviews) == len(saida)
print(pd.crosstab(juntos["sentiment"], juntos["rating"], margins=True))
print("rating médio", juntos.groupby("sentiment")["rating"].mean().round(2).to_dict())
escala = juntos["sentiment"].map({"neg": -1, "neu": 0, "pos": 1})
print("Spearman", round(juntos["rating"].corr(escala, method="spearman"), 2),
      "| textos distintos", reviews["text"].nunique(),
      "| contagem", saida["sentiment"].value_counts().sort_index().to_dict())
EOF

docker run --rm --network none -e PYTHONPATH=src -v /tmp/analise_b7.py:/tmp/analise_b7.py:ro \
  mercadofacil python /tmp/analise_b7.py data/amostra
docker run --rm --network none -e PYTHONPATH=src -v /tmp/analise_b7.py:/tmp/analise_b7.py:ro \
  -v "$PWD/aws-lab/data/escala:/escala:ro" mercadofacil python /tmp/analise_b7.py /escala
```

**4. Tempo e pico de memória de cada estágio** (seção 1). Troque `ml` por
`nlp` e `data/amostra` por `/escala`, com o volume do passo 3:

```bash
docker run --rm --network none -e PYTHONPATH=src mercadofacil python -c '
import resource, sys, time
from mercadofacil import cli
inicio = time.perf_counter()
codigo = cli.main(["ml", "--input", "data/amostra", "--output", "/tmp/saida"])
print(f"código {codigo}; {time.perf_counter() - inicio:.1f} s; "
      f"pico {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.0f} MiB")'
```
