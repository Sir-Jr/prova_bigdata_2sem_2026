# API de consulta (estágio `api`)

Serviço HTTP local, **somente leitura**, que expõe os resultados já agregados
do pipeline. Lê 4 arquivos na inicialização e não escreve nada. Funciona no
container, sem rede e sem AWS. Decisões e medições em `docs/DECISOES.md`
(seção "api"); código em `src/mercadofacil/estagios/api.py`.

## Como subir

```bash
./run.sh api --input <diretório> [--port <porta>]
```

- `--input`: diretório com os 4 arquivos abaixo, com estes nomes.
- `--port`: de 0 a 65535 (padrão `8000`). Com `0`, o sistema escolhe uma porta
  livre e o log informa qual. Fora da faixa, ou não inteira: código `2`.
- Escuta em `0.0.0.0`, em primeiro plano, até receber **SIGTERM** (`docker
  stop`) ou **Ctrl+C**. Nos dois casos, fecha a porta e termina com código `0`.
- O log (carga, acessos, encerramento) vai para o **stderr**; o stdout fica
  vazio.

| Arquivo | Estágio que gera | Usado em |
|---|---|---|
| `revenue_by_category.csv` | `sql` | `/receita-por-categoria` e `/receita-por-categoria/{categoria}` |
| `top_categories.csv` | `dw` | nenhuma rota: só validado e conferido com o painel |
| `dashboard_dataset.csv` | `viz` | `/top-categorias` |
| `pipeline_summary.json` | `pipeline` | `/resumo` |

Gerando os 4 arquivos a partir da amostra e subindo a API no container:

```bash
docker build -t mercadofacil .
mkdir -p saida_api
docker run --rm --network none -v "$PWD/saida_api:/out" \
  mercadofacil bash -c '
    ./run.sh sql      --input data/amostra --output /out/revenue_by_category.csv &&
    ./run.sh dw       --input /out/revenue_by_category.csv --output /out/top_categories.csv &&
    ./run.sh viz      --input /out/top_categories.csv --output /out/dashboard_dataset.csv &&
    ./run.sh pipeline --input data/amostra --output /out/pipeline_summary.json'
```

> Sem `--user` de propósito: os estágios Spark (`sql`, `dw`, `pipeline`) não
> rodam com um UID que não existe no `/etc/passwd` da imagem (limitação
> registrada no `DECISOES.md`, "Ambiente"). Os arquivos saem com dono root no
> host; para apagá-los depois, `docker run --rm -v "$PWD/saida_api:/out"
> mercadofacil bash -c 'rm -f /out/*'`.

```bash
docker run --rm -p 8000:8000 -v "$PWD/saida_api:/entrada:ro" \
  mercadofacil ./run.sh api --input /entrada
# [mercadofacil.api] INFO: API pronta em http://0.0.0.0:8000 (carga e abertura em 0.00 s)
```

O `-p 8000:8000` publica a porta no host; o `:ro` monta a entrada somente para
leitura, o que reforça que a API não escreve nada. Para encerrar: Ctrl+C no
terminal ou `docker stop <container>`.

## Contrato

Todas as respostas são JSON em UTF-8, com **chaves ordenadas**, indentação de
2 espaços e quebra de linha no fim (o mesmo formato do `pipeline_summary.json`).
Cabeçalhos em toda resposta: `Content-Type: application/json; charset=utf-8` e
`Content-Length`.

| Método e caminho | Resposta |
|---|---|
| `GET /health` | `{"status": "ok"}` |
| `GET /receita-por-categoria` | lista de `{"category", "revenue"}`, ordenada por `category` |
| `GET /receita-por-categoria/{categoria}` | um objeto `{"category", "revenue"}`; se não existir, `404` |
| `GET /top-categorias` | linhas de `dashboard_dataset.csv`: `{"category", "pct_share", "rank", "revenue"}` por `rank` |
| `GET /resumo` | o conteúdo de `pipeline_summary.json` |

- `revenue` e `pct_share` saem como **texto com 2 casas**, exatamente como
  estão nos arquivos (sem passar por float: `12345678901234567.89` continua
  assim). `rank` sai como **inteiro**. Duas exceções, no
  `revenue_by_category.csv`, ambas para mostrar a mesma receita que o `dw`
  usou para ranquear: categoria repetida tem as receitas **somadas** (soma
  exata) e `-0.00` sai como `0.00`.
- A ordem por `category` é a dos code points do Unicode (`"Zebra"` antes de
  `"livros"`; `"eletrônicos"` depois de `"eletronicos"`), a mesma do `ORDER BY`
  do `sql`.
- `HEAD` em qualquer caminho: mesmo status e mesmos cabeçalhos do `GET`
  (inclusive o `Content-Length`), **sem corpo**.

### Regras de caminho

- Caminhos **exatos**: `/health/` (barra no fim), `/HEALTH` e `/top-categorias/`
  respondem `404`.
- A **query string é ignorada**: `/health?x=1` responde como `/health`.
- Barras iniciais repetidas são reduzidas a uma pelo próprio `http.server`
  (proteção contra redirecionamento aberto): `//health` responde como
  `/health`.
- `{categoria}` é o único segmento depois de `/receita-por-categoria/`,
  decodificado de percent-encoding em UTF-8 **depois** de separar os segmentos.
  Assim, uma categoria com barra é pedida como `a%2Fb`, e `+` continua sendo
  `+` (espaço é `%20`).
- A comparação é **exata**, diferenciando maiúsculas: `Livros` não é `livros`.
- `/receita-por-categoria/` (categoria vazia) responde `404` de categoria
  inexistente; `/receita-por-categoria/a/b` (dois segmentos) responde `404` de
  caminho inexistente.

### Erros

Corpo de todo erro: `{"erro": "<mensagem>"}`. Numa requisição `HEAD`, o status e
os cabeçalhos são os mesmos, mas sem corpo (uma resposta a `HEAD` nunca tem
corpo).

| Situação | Status |
|---|---|
| Caminho inexistente (com qualquer método) | `404` |
| Categoria inexistente | `404` |
| Caminho existente com método diferente de `GET`/`HEAD` (`POST`, `PUT`, `DELETE`, `PATCH`, `OPTIONS` e métodos inventados) | `405`, com `Allow: GET, HEAD` |
| `{categoria}` com percent-encoding que não é UTF-8 válido (`%FF`) | `400` |
| Linha de requisição malformada | `400` |
| Exceção dentro do serviço | `500`, `{"erro": "erro interno"}` (detalhe só no log) |

O `404` do caminho é decidido **antes** do `405`: `POST /nao-existe` é `404`.

### Inicialização (falha cedo)

Os 4 arquivos são lidos e validados **antes de abrir a porta**. Se um faltar ou
estiver fora do formato (cabeçalho, `revenue`/`pct_share` sem 2 casas, `rank`
que não é inteiro ≥ 1, `rank` repetido, categoria vazia, JSON que não
é objeto ou contém `NaN`), o processo termina com código `1` e uma mensagem com
o arquivo e o motivo. Porta em uso também termina com código `1`.

`rank` repetido é recusado tanto no `dashboard_dataset.csv` quanto no
`top_categories.csv` (a ordem ficaria ambígua).

Casos que **não** impedem a subida, com aviso no log:
- categoria repetida em `revenue_by_category.csv`: as receitas são **somadas**,
  a mesma regra do `dw`, que lê o mesmo arquivo (a receita é aditiva; duas
  linhas da mesma categoria são somas parciais). Assim `/receita-por-categoria`
  mostra a receita que o `dw` usou para ranquear;
- categoria repetida em `dashboard_dataset.csv`: fica a de menor `rank`;
- linhas do painel que não existem em `top_categories.csv` com o mesmo `rank` e
  `revenue` (os arquivos podem vir de execuções diferentes).

## Exemplos (arquivos gerados da amostra)

```bash
curl -s localhost:8000/health
```
```json
{
  "status": "ok"
}
```

```bash
curl -s localhost:8000/receita-por-categoria
```
```json
[
  {
    "category": "eletronicos",
    "revenue": "679.58"
  },
  {
    "category": "livros",
    "revenue": "885.52"
  },
  {
    "category": "moda",
    "revenue": "251.16"
  }
]
```

```bash
curl -s localhost:8000/receita-por-categoria/livros
```
```json
{
  "category": "livros",
  "revenue": "885.52"
}
```

```bash
curl -s localhost:8000/top-categorias
```
```json
[
  {
    "category": "livros",
    "pct_share": "48.76",
    "rank": 1,
    "revenue": "885.52"
  },
  {
    "category": "eletronicos",
    "pct_share": "37.42",
    "rank": 2,
    "revenue": "679.58"
  },
  {
    "category": "moda",
    "pct_share": "13.83",
    "rank": 3,
    "revenue": "251.16"
  }
]
```

```bash
curl -s localhost:8000/resumo
```
```json
{
  "categorias_ranqueadas": [
    "livros",
    "eletronicos",
    "moda"
  ],
  "event_counts": {
    "add_to_cart": 14,
    "purchase": 6,
    "view": 40
  },
  "ml_accuracy": 0.9444,
  "products_por_categoria": {
    "eletronicos": 4,
    "livros": 3,
    "moda": 3
  },
  "sentiment_counts": {
    "neg": 10,
    "neu": 3,
    "pos": 2
  },
  "top_category": "livros",
  "usuarios_com_receita": 6
}
```

Erros:

```bash
curl -s -i localhost:8000/receita-por-categoria/Livros   # 404
curl -s -i localhost:8000/x                              # 404
curl -s -i -X POST localhost:8000/resumo                 # 405, Allow: GET, HEAD
curl -s -I localhost:8000/resumo                         # HEAD: cabeçalhos, sem corpo
```
```json
{
  "erro": "categoria não encontrada: Livros"
}
{
  "erro": "caminho inexistente: /x"
}
{
  "erro": "método POST não permitido; use GET ou HEAD"
}
```

## Concorrência

`ThreadingHTTPServer` da biblioteca padrão: **uma thread por conexão**. As
respostas são montadas e serializadas uma vez, na carga; depois disso nenhuma
thread escreve estado compartilhado, então não há lock. O GIL não atrapalha:
as threads passam o tempo esperando o socket, e o GIL é liberado durante o
I/O. Uma conexão que não completa a requisição é encerrada depois de 10 s, sem
bloquear as outras.

## Limitações

- Threads sem limite: cada conexão abre uma thread, então uma enxurrada de
  conexões lentas consome memória até o timeout de 10 s de cada uma. Atrás de
  um proxy (nginx) ou com um pool de threads, isso teria um teto.
- HTTP/1.0: uma requisição por conexão (sem keep-alive).
- Sem autenticação nem TLS: é um serviço local, para consulta.
- Os dados são lidos uma vez: se os arquivos mudarem, é preciso reiniciar.
