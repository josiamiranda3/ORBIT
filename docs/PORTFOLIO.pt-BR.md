# ORBIT — Descrição para Portfólio

> Uma plataforma backend distribuída construída para demonstrar, com código
> executável e evidências registradas, como serviços independentes coordenam uma
> transação de negócio com múltiplas etapas sem banco de dados compartilhado e sem
> transação distribuída.

---

## Nome do projeto

**ORBIT — Distributed Systems Orchestrator** (Orquestrador de Sistemas
Distribuídos)

## Categoria técnica

Engenharia backend · sistemas distribuídos · microsserviços · arquitetura
orientada a eventos · orquestração de workflows.

Não é uma aplicação CRUD com microsserviços empacotados. Os problemas que resolve
são os que só aparecem quando os serviços são de fato independentes: falha
parcial, compensação, reentrega de mensagens, entrega duplicada e observabilidade
honesta quando uma dependência está degradada.

## Arquitetura

Seis **processos independentes**, cada um com seu próprio banco de dados e seu
próprio domínio de falha:

| Processo | Runtime | Porta | Domínio |
| --- | --- | --- | --- |
| API Gateway | Node.js / TypeScript | 18080 | Roteamento, autenticação, rate limit, idempotência, circuit breaker |
| Service Registry | Node.js / TypeScript | 18081 | Registro, TTL, máquina de estados de saúde, discovery |
| Orchestrator | Node.js / TypeScript | 18082 | DAG de workflow, coordenação de saga, outbox, recuperação |
| Payment Service | Python / FastAPI | 18091 | `orbit_payment` |
| Inventory Service | Python / FastAPI | 18092 | `orbit_inventory` |
| Notification Service | Python / FastAPI | 18093 | `orbit_notification` |

Dois runtimes distintos são uma escolha deliberada, não um acidente histórico:
prova que os contratos entre serviços são de nível de transporte (HTTP + AMQP +
HMAC), e não de linguagem.

A comunicação é mista por projeto:
- **síncrona** via HTTP para etapas de requisição/resposta, com timeouts e
  circuit breakers;
- **assíncrona** via eventos AMQP para efeitos colaterais, publicados através de
  um outbox transacional.

## Principais desafios de engenharia resolvidos

1. **Transação distribuída sem 2PC.** Um workflow de quatro etapas (reservar
   estoque → cobrar pagamento → confirmar reserva → notificar) compensa em ordem
   inversa quando uma etapa falha. Verificado lendo o **banco do serviço
   proprietário**, não a resposta HTTP: a reserva fica `RELEASED`, a quantidade
   volta fisicamente ao estoque, o pagamento fica `REJECTED` e a saga registra
   `COMPENSATED` com a etapa que falhou.

2. **Problema da escrita dupla (dual-write).** Gravar no banco e publicar no
   broker não pode ser atômico. Um outbox transacional com lease `DISPATCHING` e
   claim via `FOR UPDATE SKIP LOCKED` garante publicação ao menos uma vez e que
   dois dispatchers nunca pegam a mesma linha. Verificado disputando dois
   dispatchers e pausando o broker: os workflows continuam completando e o outbox
   drena sem perder eventos.

3. **Exactly-once é uma mentira.** A plataforma promete entrega *at-least-once* e
   torna os consumidores idempotentes, em vez de fingir o contrário. Entrega
   duplicada é um cenário testado, não um detalhe esquecido.

4. **Degradação honesta.** Pausar o Redis (aceitando TCP e nunca respondendo)
   travava o gateway indefinidamente — a auditoria encontrou isso. Toda chamada ao
   Redis no caminho de requisição agora tem deadline, então uma dependência
   travada degrada para o fallback local, e a resposta informa
   `x-ratelimit-mode: local-fallback`.

5. **Recuperação após queda.** Um segundo processo do orquestrador detecta uma
   execução abandonada por instância morta (heartbeat antigo) e a retoma até o
   fim. Demonstrado com dois processos reais, não com linhas injetadas.

6. **Observabilidade confiável.** Métricas com cardinalidade de labels limitada,
   propagação de contexto W3C atravessando três serviços em um único trace, e um
   dashboard Grafana cujas consultas de todos os painéis foram executadas contra o
   Prometheus real.

## Tecnologias

Node.js 24 · TypeScript 5 (strict) · Express 5 · Zod · PostgreSQL 16 · Redis 7 ·
RabbitMQ 4 · Python 3.12 · FastAPI · SQLAlchemy async · Pydantic · OpenTelemetry ·
Prometheus · Grafana · Docker Compose · GitHub Actions · Vitest · Pytest · Ruff ·
Mypy · ESLint.

A lista importa menos que o critério de escolha: migrations SQL puras em vez de ORM
nos serviços Node, máquinas de estado explícitas em vez de booleanos espalhados, e
primitivas de resiliência escritas à mão (circuit breaker, token bucket, lock com
fencing token) em vez de bibliotecas, para que o comportamento seja inspecionável.

## Resultados verificados

Todo número abaixo veio de um comando executado contra a stack real durante a
auditoria. Onde algo não foi executado, este documento diz isso.

| Propriedade | Resultado |
| --- | --- |
| Testes automatizados | **412** (322 Vitest unit, 38 Vitest integration, 52 Pytest) |
| Cobertura de linhas | **85,28 %** |
| Análise estática | ESLint, `tsc --strict`, Ruff (lint + format), Mypy — todos limpos |
| Auditoria funcional | **59/59** verificações independentes |
| Auditoria de falha/recuperação | **33/33** verificações em seis cenários reais de falha |
| Cenários de demonstração | **5/5** (A–E) mais handover de crash (6/6) |
| Circuit breaker | **6/6** asserções, CLOSED → OPEN → fast-fail → HALF_OPEN → CLOSED |
| Tracing distribuído | **4/4** verificações; 6/6 serviços exportam; um trace cobre 3 serviços, 21 spans, profundidade 5 |
| Imagens Docker | Ambas constroem, iniciam contra PostgreSQL real, servem tráfego e encerram graciosamente em ~1,1 s |
| Prometheus | 7/7 alvos de scrape ativos |

## Limitações conhecidas

Declaradas abertamente, porque um projeto de portfólio que esconde suas arestas
não é crível:

- **A CI nunca rodou no GitHub.** O workflow é validado localmente e todos os
  scripts referenciados existem, mas não há remote. Classificado como *bloqueado
  por dependência externa*, não como aprovado.
- **Os benchmarks vêm de um notebook compartilhado e sem memória** (5,8 GiB, 11
  containers de outros projetos). Os números de throughput descrevem essa máquina.
  O resultado transferível é a *razão*: tracing custa ~2,2× de throughput.
- **Sem benchmark de 1 000 concorrentes.** A máquina não sustenta.
- Redis é nó único; o cache de nonce do service-auth é por processo; o JWT é HS256
  com segredo compartilhado; não há mTLS nem manifestos Kubernetes.
- A execução de workflow é in-process, então a recuperação espera o intervalo de
  sweep (60 s por padrão) em vez de retomar instantaneamente.

## Instruções do repositório

```bash
git clone <repo> && cd ORBIT
cp .env.example .env
npm ci
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # Windows
docker compose up -d postgres redis rabbitmq prometheus grafana
npx tsx scripts/start-local.ts          # inicia os seis serviços
npx tsx scripts/seed-demo.ts            # usuário admin, rotas, definição de workflow
npx tsx scripts/demo-scenarios.ts       # cenários A–E, grava evidências
npx tsx tests/audit/functional-audit.ts # 59 verificações independentes
```

Documentação completa: [`README.md`](../README.md), [`docs/`](.),
[`docs/FINAL_ENGINEERING_AUDIT.md`](FINAL_ENGINEERING_AUDIT.md).
